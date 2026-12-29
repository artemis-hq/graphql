-------------------- MODULE DetachedListWork --------------------
\* Explicit state-machine model of detached + boxed concurrent list and
\* stream-item execution in `crates/artemis-core`:
\*   - `src/executor/complete.rs`: `DetachedWorkShape`, `DetachedDispatchStrategy`,
\*     `detached_dispatch_strategy`, `DetachedStagePhase`, `DetachedStageEvent`,
\*     `DetachedStageAction`, `detached_stage_transition`,
\*     `finish_detached_item_object`, `run_single_detached_item`,
\*     `run_pure_detached_items`, `merge_detached_and_pending_in_index_order`,
\*     `finalize_list_mixed_detached`, `finalize_list_detached`
\*   - `src/executor/stream_items.rs`: `PendingStreamItems::shape`,
\*     `complete_stream_items_inner`, `await_stream_items_pending`
\*   - `src/executor/fields.rs`: `PendingObjectFields::push_detached`
\*   - `src/executor/wrapped.rs`: `ObjectResult`, `ResultSlot`
\*
\* `DispatchStrategy(sh)` mirrors `detached_dispatch_strategy` (5/5 rows), pinned
\* by `executor::complete::tests::detached_dispatch_strategy_agrees_with_spec_on_every_shape`.
\* `StageTransition(p, ev)` mirrors `detached_stage_transition` (25/25 pairs), pinned
\* by `executor::complete::tests::detached_stage_transition_agrees_with_spec_on_every_pair`.
EXTENDS Sequences, Naturals

Entries == {"Complete", "Stream"}
WorkShapes == {"SyncOnly", "PendingOnly", "OneDetached", "ManyPureDetached", "Mixed"}
Scenarios == {"SyncOnly", "PendingOnly", "OneDetached", "PureDetached", "MixedDetFirst", "MixedPenFirst"}

\* Pure dispatch table mirroring `detached_dispatch_strategy` (complete.rs).
DispatchStrategy(sh) ==
    CASE sh = "SyncOnly"         -> "Immediate"
      [] sh = "PendingOnly"      -> "AwaitPending"
      [] sh = "OneDetached"      -> "TwoStageDetached"
      [] sh = "ManyPureDetached" -> "TwoStageDetached"
      [] sh = "Mixed"            -> "MergedIndexOrder"

ScenarioWorkShape(sc) ==
    CASE sc = "SyncOnly"      -> "SyncOnly"
      [] sc = "PendingOnly"   -> "PendingOnly"
      [] sc = "OneDetached"   -> "OneDetached"
      [] sc = "PureDetached"  -> "ManyPureDetached"
      [] sc = "MixedDetFirst" -> "Mixed"
      [] sc = "MixedPenFirst" -> "Mixed"

StagePhases == {
    "AwaitingStage1",
    "CompletingStage2",
    "AwaitingStage2Children",
    "Completed",
    "Cancelled"
}

StageEvents == {
    "Stage1Resolved",
    "CancelledObserved",
    "Stage2AllSync",
    "Stage2HasChildren",
    "Stage2ChildrenResolved"
}

StageActions == {
    "RunStage2Step",
    "AwaitChildren",
    "FinalizeOk",
    "AbortCancelled",
    "Invalid"
}

\* Pure 25-row transition table mirroring `detached_stage_transition` (complete.rs).
StageTransition(p, ev) ==
    CASE p = "AwaitingStage1" /\ ev = "Stage1Resolved" ->
            [phase |-> "CompletingStage2", action |-> "RunStage2Step"]
      [] p = "AwaitingStage1" /\ ev = "CancelledObserved" ->
            [phase |-> "Cancelled", action |-> "AbortCancelled"]
      [] p = "AwaitingStage1" ->
            [phase |-> "AwaitingStage1", action |-> "Invalid"]

      [] p = "CompletingStage2" /\ ev = "CancelledObserved" ->
            [phase |-> "Cancelled", action |-> "AbortCancelled"]
      [] p = "CompletingStage2" /\ ev = "Stage2AllSync" ->
            [phase |-> "Completed", action |-> "FinalizeOk"]
      [] p = "CompletingStage2" /\ ev = "Stage2HasChildren" ->
            [phase |-> "AwaitingStage2Children", action |-> "AwaitChildren"]
      [] p = "CompletingStage2" ->
            [phase |-> "CompletingStage2", action |-> "Invalid"]

      [] p = "AwaitingStage2Children" /\ ev = "CancelledObserved" ->
            [phase |-> "Cancelled", action |-> "AbortCancelled"]
      [] p = "AwaitingStage2Children" /\ ev = "Stage2ChildrenResolved" ->
            [phase |-> "Completed", action |-> "FinalizeOk"]
      [] p = "AwaitingStage2Children" ->
            [phase |-> "AwaitingStage2Children", action |-> "Invalid"]

      [] p = "Completed" ->
            [phase |-> "Completed", action |-> "Invalid"]
      [] p = "Cancelled" ->
            [phase |-> "Cancelled", action |-> "Invalid"]

Item0Kinds == {"OkChildWave", "ErrStage1", "PreBubbled"}
Item1Kinds == {"OkSync", "OkChildWave", "ErrStage1"}

IsDetached(sc, i) ==
    \/ (sc = "OneDetached" /\ i = 0)
    \/ sc = "PureDetached"
    \/ (sc = "MixedDetFirst" /\ i = 0)
    \/ (sc = "MixedPenFirst" /\ i = 1)

IsMixed(sc) == sc \in {"MixedDetFirst", "MixedPenFirst"}

ItemBubbles(kind) == kind \in {"ErrStage1", "PreBubbled"}

ExpectedFirstFailed(k0, k1, nn) ==
    IF ~nn THEN 2
    ELSE IF ItemBubbles(k0) THEN 0
    ELSE IF ItemBubbles(k1) THEN 1
    ELSE 2

MinIdx(a, b) == IF a < b THEN a ELSE b

VARIABLES
    \* Immutable scenario chosen in Init
    entry,              \* "Complete" | "Stream"
    scenario,           \* Scenarios
    itemNonNull,        \* BOOLEAN
    k0,                 \* Item0Kinds
    k1,                 \* Item1Kinds
    \* Explicit state-machine phase (`DetachedStagePhase`)
    stagePhase,         \* StagePhases
    \* Ghost flag recording if `StageTransition` ever returned "Invalid"
    invalidTransition,  \* BOOLEAN
    \* Cooperative cancellation flag (hostile environment may latch TRUE at any point)
    cancelled,          \* BOOLEAN
    \* Observable properties
    wavesUsed,          \* 0..2
    errLog,             \* Seq of {0, 1} in exact push order
    stage2AfterCancel,  \* BOOLEAN
    wroteDiscardedSlot, \* BOOLEAN
    bubbled,            \* BOOLEAN (`complete.rs` list bubble flag)
    failRel,            \* 0 | 1 | 2 (`stream_items.rs` `fail_rel`; 2 = None)
    finalOutcome        \* "Running" | "Ok" | "Bubbled" | "Cancelled"

vars == <<
    entry, scenario, itemNonNull, k0, k1, stagePhase, invalidTransition,
    cancelled, wavesUsed, errLog, stage2AfterCancel, wroteDiscardedSlot,
    bubbled, failRel, finalOutcome
>>

IsTerminal == stagePhase \in {"Completed", "Cancelled"}

TypeOK ==
    /\ entry \in Entries
    /\ scenario \in Scenarios
    /\ itemNonNull \in BOOLEAN
    /\ k0 \in Item0Kinds
    /\ k1 \in Item1Kinds
    /\ stagePhase \in StagePhases
    /\ invalidTransition \in BOOLEAN
    /\ cancelled \in BOOLEAN
    /\ wavesUsed \in 0..2
    /\ Len(errLog) <= 2
    /\ \A j \in 1..Len(errLog) : errLog[j] \in {0, 1}
    /\ stage2AfterCancel \in BOOLEAN
    /\ wroteDiscardedSlot \in BOOLEAN
    /\ bubbled \in BOOLEAN
    /\ failRel \in 0..2
    /\ finalOutcome \in {"Running", "Ok", "Bubbled", "Cancelled"}

Init ==
    /\ entry \in Entries
    /\ scenario \in Scenarios
    /\ itemNonNull \in BOOLEAN
    /\ k0 \in Item0Kinds
    /\ k1 \in Item1Kinds
    \* `PreBubbled` is only meaningful on a detached object item (`ObjectResult::Bubbled`, `ResultSlot::Discarded`)
    /\ (k0 = "PreBubbled") => IsDetached(scenario, 0)
    \* `SyncOnly` completes without Stage-2 child waves
    /\ (scenario = "SyncOnly") => (k0 # "OkChildWave" /\ k1 # "OkChildWave")
    /\ LET strat == DispatchStrategy(ScenarioWorkShape(scenario))
           syncErr0 == (scenario = "SyncOnly" /\ k0 = "ErrStage1")
           syncErr1 == (scenario \in {"SyncOnly", "OneDetached"} /\ k1 = "ErrStage1")
           syncBub0 == (scenario = "SyncOnly" /\ itemNonNull /\ ItemBubbles(k0))
           syncBub1 == (scenario \in {"SyncOnly", "OneDetached"} /\ itemNonNull /\ ItemBubbles(k1))
           initErr0 == IF syncErr0 THEN <<0>> ELSE <<>>
           initErr == IF syncErr1 THEN Append(initErr0, 1) ELSE initErr0
           initBub == syncBub0 \/ syncBub1
           initFail == IF syncBub0 THEN 0 ELSE IF syncBub1 THEN 1 ELSE 2
       IN /\ stagePhase = IF strat = "Immediate" THEN "Completed" ELSE "AwaitingStage1"
          /\ errLog = initErr
          /\ bubbled = initBub
          /\ failRel = initFail
          /\ finalOutcome =
                IF strat # "Immediate" THEN "Running"
                ELSE IF entry = "Complete"
                     THEN (IF initBub THEN "Bubbled" ELSE "Ok")
                     ELSE (IF initFail < 2 THEN "Bubbled" ELSE "Ok")
    /\ invalidTransition = FALSE
    /\ cancelled = FALSE
    /\ wavesUsed = 0
    /\ stage2AfterCancel = FALSE
    /\ wroteDiscardedSlot = FALSE

\* ---------------------------------------------------------------------------
\* Hostile environment: cooperative cancellation may latch while work is running.
\* ---------------------------------------------------------------------------
TriggerCancel ==
    /\ ~IsTerminal
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<
        entry, scenario, itemNonNull, k0, k1, stagePhase, invalidTransition,
        wavesUsed, errLog, stage2AfterCancel, wroteDiscardedSlot,
        bubbled, failRel, finalOutcome
       >>

\* ---------------------------------------------------------------------------
\* STRATEGY 1: `AwaitPending` (`PendingOnly`: no detached items; awaits boxed
\* pending futures in list-index order via `JoinAll`, checking `ctx.is_cancelled()`
\* before finalizing).
\* ---------------------------------------------------------------------------
AwaitPendingComplete ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "AwaitPending"
    /\ stagePhase = "AwaitingStage1"
    /\ wavesUsed' = IF k0 = "OkChildWave" \/ k1 = "OkChildWave" THEN 2 ELSE 1
    /\ IF cancelled THEN
         /\ stagePhase' = "Cancelled"
         /\ finalOutcome' = "Cancelled"
         /\ UNCHANGED <<errLog, bubbled, failRel, invalidTransition, stage2AfterCancel>>
       ELSE
         /\ LET e0 == IF k0 = "ErrStage1" THEN Append(errLog, 0) ELSE errLog
                e1 == IF k1 = "ErrStage1" THEN Append(e0, 1) ELSE e0
                newBub == bubbled \/ (itemNonNull /\ (ItemBubbles(k0) \/ ItemBubbles(k1)))
                f0 == IF itemNonNull /\ ItemBubbles(k0) THEN MinIdx(failRel, 0) ELSE failRel
                f1 == IF itemNonNull /\ ItemBubbles(k1) THEN MinIdx(f0, 1) ELSE f0
            IN /\ errLog' = e1
               /\ bubbled' = newBub
               /\ failRel' = f1
               /\ stagePhase' = "Completed"
               /\ finalOutcome' =
                    IF entry = "Complete"
                    THEN (IF newBub THEN "Bubbled" ELSE "Ok")
                    ELSE (IF f1 < 2 THEN "Bubbled" ELSE "Ok")
         /\ UNCHANGED <<invalidTransition, stage2AfterCancel>>
    /\ UNCHANGED <<entry, scenario, itemNonNull, k0, k1, cancelled, wroteDiscardedSlot>>

\* ---------------------------------------------------------------------------
\* STRATEGY 2: `TwoStageDetached` (`OneDetached` and `ManyPureDetached`) —
\* shared by `complete.rs::finalize_list_detached` and
\* `stream_items.rs::await_stream_items_pending` via `run_single_detached_item`
\* and `run_pure_detached_items`.
\*
\* Step 2a: Stage 1 resolves -> drive `StageTransition(stagePhase, ev)`.
\* ---------------------------------------------------------------------------
TwoStageStage1Finish ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "TwoStageDetached"
    /\ stagePhase = "AwaitingStage1"
    /\ LET ev == IF cancelled THEN "CancelledObserved" ELSE "Stage1Resolved"
           tr == StageTransition(stagePhase, ev)
       IN /\ stagePhase' = tr.phase
          /\ invalidTransition' = (invalidTransition \/ tr.action = "Invalid")
          /\ wavesUsed' = 1
          /\ finalOutcome' = IF tr.action = "AbortCancelled" THEN "Cancelled" ELSE finalOutcome
    /\ UNCHANGED <<
        entry, scenario, itemNonNull, k0, k1, cancelled,
        errLog, stage2AfterCancel, wroteDiscardedSlot, bubbled, failRel
       >>

\* Step 2b: Stage 2 (`complete_detached_field_step` loop) -> checks
\* `ctx.is_cancelled()` BEFORE running any item step and before awaiting `child_futs`.
TwoStageStage2Step ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "TwoStageDetached"
    /\ stagePhase = "CompletingStage2"
    /\ IF cancelled THEN
         /\ LET tr == StageTransition(stagePhase, "CancelledObserved")
            IN /\ stagePhase' = tr.phase
               /\ invalidTransition' = (invalidTransition \/ tr.action = "Invalid")
               /\ finalOutcome' = "Cancelled"
         /\ UNCHANGED <<errLog, bubbled, failRel, stage2AfterCancel>>
       ELSE
         /\ LET det0 == IsDetached(scenario, 0)
                det1 == IsDetached(scenario, 1)
                c0 == det0 /\ k0 = "OkChildWave"
                c1 == det1 /\ k1 = "OkChildWave"
                hasChildren == c0 \/ c1
                ev == IF hasChildren THEN "Stage2HasChildren" ELSE "Stage2AllSync"
                tr == StageTransition(stagePhase, ev)
                e0 == IF det0 /\ k0 = "ErrStage1" THEN Append(errLog, 0) ELSE errLog
                e1 == IF det1 /\ k1 = "ErrStage1" THEN Append(e0, 1) ELSE e0
                b0 == det0 /\ ~c0 /\ ItemBubbles(k0)
                b1 == det1 /\ ~c1 /\ ItemBubbles(k1)
                newBub == bubbled \/ (itemNonNull /\ (b0 \/ b1))
                f0 == IF b0 /\ itemNonNull THEN MinIdx(failRel, 0) ELSE failRel
                f1 == IF b1 /\ itemNonNull THEN MinIdx(f0, 1) ELSE f0
            IN /\ stagePhase' = tr.phase
               /\ invalidTransition' = (invalidTransition \/ tr.action = "Invalid")
               /\ errLog' = e1
               /\ bubbled' = newBub
               /\ failRel' = f1
               /\ stage2AfterCancel' = (stage2AfterCancel \/ cancelled)
               /\ finalOutcome' =
                    IF tr.action = "FinalizeOk" THEN
                        IF entry = "Complete"
                        THEN (IF newBub THEN "Bubbled" ELSE "Ok")
                        ELSE (IF f1 < 2 THEN "Bubbled" ELSE "Ok")
                    ELSE "Running"
    /\ UNCHANGED <<entry, scenario, itemNonNull, k0, k1, cancelled, wavesUsed, wroteDiscardedSlot>>

\* Step 2c: Stage 2 children (`child_fut.await` / `JoinAll(child_futs)`).
TwoStageChildrenFinish ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "TwoStageDetached"
    /\ stagePhase = "AwaitingStage2Children"
    /\ LET ev == IF cancelled THEN "CancelledObserved" ELSE "Stage2ChildrenResolved"
           tr == StageTransition(stagePhase, ev)
       IN /\ stagePhase' = tr.phase
          /\ invalidTransition' = (invalidTransition \/ tr.action = "Invalid")
          /\ IF tr.action = "AbortCancelled" THEN
                /\ finalOutcome' = "Cancelled"
                /\ UNCHANGED wavesUsed
             ELSE
                /\ wavesUsed' = wavesUsed + 1
                /\ finalOutcome' =
                    IF entry = "Complete"
                    THEN (IF bubbled THEN "Bubbled" ELSE "Ok")
                    ELSE (IF failRel < 2 THEN "Bubbled" ELSE "Ok")
    /\ UNCHANGED <<
        entry, scenario, itemNonNull, k0, k1, cancelled,
        errLog, stage2AfterCancel, wroteDiscardedSlot, bubbled, failRel
       >>

\* ---------------------------------------------------------------------------
\* STRATEGY 3: `MergedIndexOrder` (`MixedDetFirst` and `MixedPenFirst`) —
\* shared by `complete.rs::finalize_list_mixed_detached` AND
\* `stream_items.rs::await_stream_items_pending` via
\* `merge_detached_and_pending_in_index_order`!
\*
\* Both detached items (wrapped in `run_single_detached_item`, driven by
\* `StageTransition`) and pending items are polled in list-index order inside
\* ONE `JoinAll`:
\*   - Cancellation checked before Stage 2 (`StageTransition(AwaitingStage1, CancelledObserved)`).
\*   - Errors pushed in list-index order (0 before 1).
\*   - Stage-2 child DataLoader loads of detached AND pending items coalesce into Wave 2!
\* ---------------------------------------------------------------------------
MergedWave1 ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "MergedIndexOrder"
    /\ stagePhase = "AwaitingStage1"
    /\ wavesUsed' = 1
    /\ LET ev1 == IF cancelled THEN "CancelledObserved" ELSE "Stage1Resolved"
           tr1 == StageTransition(stagePhase, ev1)
       IN IF tr1.action = "AbortCancelled" THEN
            /\ stagePhase' = tr1.phase
            /\ invalidTransition' = (invalidTransition \/ tr1.action = "Invalid")
            /\ finalOutcome' = "Cancelled"
            /\ UNCHANGED <<errLog, bubbled, failRel, stage2AfterCancel>>
          ELSE
            /\ LET hasChildren == (k0 = "OkChildWave" \/ k1 = "OkChildWave")
                   ev2 == IF hasChildren THEN "Stage2HasChildren" ELSE "Stage2AllSync"
                   tr2 == StageTransition(tr1.phase, ev2)
                   e0 == IF k0 = "ErrStage1" THEN Append(errLog, 0) ELSE errLog
                   e1 == IF k1 = "ErrStage1" THEN Append(e0, 1) ELSE e0
                   b0 == k0 # "OkChildWave" /\ ItemBubbles(k0)
                   b1 == k1 # "OkChildWave" /\ ItemBubbles(k1)
                   newBub == bubbled \/ (itemNonNull /\ (b0 \/ b1))
                   f0 == IF b0 /\ itemNonNull THEN MinIdx(failRel, 0) ELSE failRel
                   f1 == IF b1 /\ itemNonNull THEN MinIdx(f0, 1) ELSE f0
               IN /\ stagePhase' = tr2.phase
                  /\ invalidTransition' =
                        (invalidTransition \/ tr1.action = "Invalid" \/ tr2.action = "Invalid")
                  /\ errLog' = e1
                  /\ bubbled' = newBub
                  /\ failRel' = f1
                  /\ stage2AfterCancel' = (stage2AfterCancel \/ cancelled)
                  /\ finalOutcome' =
                        IF tr2.action = "FinalizeOk" THEN
                            IF entry = "Complete"
                            THEN (IF newBub THEN "Bubbled" ELSE "Ok")
                            ELSE (IF f1 < 2 THEN "Bubbled" ELSE "Ok")
                        ELSE "Running"
    /\ UNCHANGED <<entry, scenario, itemNonNull, k0, k1, cancelled, wroteDiscardedSlot>>

MergedWave2Children ==
    /\ DispatchStrategy(ScenarioWorkShape(scenario)) = "MergedIndexOrder"
    /\ stagePhase = "AwaitingStage2Children"
    /\ LET ev == IF cancelled THEN "CancelledObserved" ELSE "Stage2ChildrenResolved"
           tr == StageTransition(stagePhase, ev)
       IN /\ stagePhase' = tr.phase
          /\ invalidTransition' = (invalidTransition \/ tr.action = "Invalid")
          /\ IF tr.action = "AbortCancelled" THEN
                /\ finalOutcome' = "Cancelled"
                /\ UNCHANGED wavesUsed
             ELSE
                /\ wavesUsed' = wavesUsed + 1
                /\ finalOutcome' =
                    IF entry = "Complete"
                    THEN (IF bubbled THEN "Bubbled" ELSE "Ok")
                    ELSE (IF failRel < 2 THEN "Bubbled" ELSE "Ok")
    /\ UNCHANGED <<
        entry, scenario, itemNonNull, k0, k1, cancelled,
        errLog, stage2AfterCancel, wroteDiscardedSlot, bubbled, failRel
       >>

Terminated ==
    /\ IsTerminal
    /\ UNCHANGED vars

Next ==
    \/ TriggerCancel
    \/ AwaitPendingComplete
    \/ TwoStageStage1Finish
    \/ TwoStageStage2Step
    \/ TwoStageChildrenFinish
    \/ MergedWave1
    \/ MergedWave2Children
    \/ Terminated

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(AwaitPendingComplete)
    /\ WF_vars(TwoStageStage1Finish)
    /\ WF_vars(TwoStageStage2Step)
    /\ WF_vars(TwoStageChildrenFinish)
    /\ WF_vars(MergedWave1)
    /\ WF_vars(MergedWave2Children)

\* ===========================================================================
\* PROPERTIES
\* ===========================================================================

NoInvalidTransition == ~invalidTransition

\* Rule 1a: On both `Complete` and `Stream`, whenever both items fail in Stage 1
\* (outside `OneDetached` where item 1 was already sync during accumulation),
\* error order matches list-index order `<<0, 1>>`.
ErrorOrderMatchesListIndex ==
    (stagePhase = "Completed" /\ k0 = "ErrStage1" /\ k1 = "ErrStage1" /\ scenario # "OneDetached")
        => errLog = <<0, 1>>

\* Rule 1b: In mixed detached + pending mode (both `Complete` and `Stream`),
\* Stage-2 child DataLoader loads coalesce into Wave 2 (`wavesUsed <= 2`).
MixedWavesCoalesced ==
    (stagePhase = "Completed" /\ IsMixed(scenario) /\ k0 = "OkChildWave" /\ k1 = "OkChildWave")
        => wavesUsed <= 2

\* Rule 2: Stage 2 (`complete_detached_field_step` or `child_futs`) never runs
\* once cooperative cancellation has latched.
NoStage2WorkWhenCancelled ==
    ~stage2AfterCancel

\* Rule 3: `ResultSlot::Discarded` (`PreBubbled` / `ObjectResult::Bubbled`) is never indexed.
DiscardedSlotNeverWritten ==
    ~wroteDiscardedSlot

\* Rule 4: Non-null bubbling & `first_failed` exactness on uncancelled completions,
\* and clean `Cancelled` outcome when cancelled before terminal.
OutcomeAndBubblingExact ==
    /\ (stagePhase = "Completed" =>
            /\ (entry = "Complete" =>
                    (finalOutcome = "Bubbled" <=> (itemNonNull /\ (ItemBubbles(k0) \/ ItemBubbles(k1)))))
            /\ (entry = "Stream" =>
                    /\ failRel = ExpectedFirstFailed(k0, k1, itemNonNull)
                    /\ (finalOutcome = "Bubbled" <=> failRel < 2)))
    /\ (stagePhase = "Cancelled" => finalOutcome = "Cancelled")

\* Liveness: every list/stream work eventually reaches a terminal phase.
EventuallyTerminal == <>IsTerminal

\* ===========================================================================
\* PROBES (must all be reachable)
\* ===========================================================================
ProbeSyncOnlyDone             == ~(stagePhase = "Completed" /\ scenario = "SyncOnly")
ProbePendingOnlyDone          == ~(stagePhase = "Completed" /\ scenario = "PendingOnly")
ProbeCompleteOneDetachedDone  == ~(stagePhase = "Completed" /\ entry = "Complete" /\ scenario = "OneDetached")
ProbeCompletePureDetachedDone == ~(stagePhase = "Completed" /\ entry = "Complete" /\ scenario = "PureDetached")
ProbeCompleteMixedDone        == ~(stagePhase = "Completed" /\ entry = "Complete" /\ scenario = "MixedDetFirst")
ProbeStreamOneDetachedDone    == ~(stagePhase = "Completed" /\ entry = "Stream" /\ scenario = "OneDetached")
ProbeStreamPureDetachedDone   == ~(stagePhase = "Completed" /\ entry = "Stream" /\ scenario = "PureDetached")
ProbeStreamMixedDetFirstDone  == ~(stagePhase = "Completed" /\ entry = "Stream" /\ scenario = "MixedDetFirst" /\ k0 = "OkChildWave" /\ k1 = "OkChildWave" /\ wavesUsed = 2)
ProbeStreamMixedPenFirstDone  == ~(stagePhase = "Completed" /\ entry = "Stream" /\ scenario = "MixedPenFirst" /\ k0 = "ErrStage1" /\ k1 = "ErrStage1" /\ errLog = <<0, 1>>)
ProbePreBubbledDone           == ~(stagePhase = "Completed" /\ k0 = "PreBubbled")
ProbeCancelledBeforeStage2    == ~(stagePhase = "Cancelled" /\ entry = "Complete" /\ scenario = "PureDetached")
ProbeCancelledInStreamMixed   == ~(stagePhase = "Cancelled" /\ entry = "Stream" /\ scenario = "MixedDetFirst")
ProbeCancelledBeforeChildren  == ~(stagePhase = "Cancelled" /\ wavesUsed = 1 /\ scenario = "PureDetached" /\ k0 = "OkChildWave")

=============================================================================
