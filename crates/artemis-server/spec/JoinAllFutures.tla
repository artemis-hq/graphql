-------------------------- MODULE JoinAllFutures ---------------------------
\* Model of the explicit multi-future join combinator state machine shared by:
\*   - `JoinAllSum` (`crates/artemis-server/src/context.rs`) for concurrent
\*     multi-loader dispatch (`RequestScope::dispatch`)
\*   - `JoinAll` (`crates/artemis-server/src/entity.rs`) for concurrent
\*     federation entity resolution (`EntityAsyncFn`, `EntityTryAsyncFn`,
\*     `BorrowingEntityAsyncFn`)
\*
\* Governed by `join_transition(phase, event)` in `crates/artemis-server/src/join.rs`
\* (pinned row-for-row across all 3 x 5 = 15 pairs by
\* `join::tests::join_transition_agrees_with_spec_on_every_pair`).
\* The as-is model before this pass is `asis/JoinAllFuturesAsIs.tla`.
\*
\* Key structural guarantees modeled:
\*   - `Running { ... }` is moved out via `std::mem::replace(this, Self::Completed)`
\*     before polling any child slot (`selfState = "Completed"` while `phase = "Polling"`).
\*   - Any child panic unwinds with `selfState = "Completed"` already in place and
\*     automatically drops the moved-out local `Running` state (immediately dropping
\*     all sibling futures, already-resolved `Slot::Ready` values, and the backing `Vec`).
\*   - Normal completion consumes/drops the moved-out `Running` state (`Slot::Taken`
\*     removed; zero `Vec` storage retained after completion).
\*   - `JoinAllSum` accumulates counts with `saturating_add`.
\*   - Any re-poll after normal completion or a caught panic hits
\*     `(Completed, PollEntered) -> (Completed, Trap)` without touching any child.
EXTENDS Naturals

CONSTANTS MaxSpuriousWakes, MaxRepolls

Slots == {1, 2}
Kinds == {"JoinAllSum", "JoinAll"}
Phases == {"Running", "Polling", "Completed"}
SelfStates == {"Running", "Completed"}
SlotStates == {"Pending", "None", "Ready"}
ChildStatuses == {"Waiting", "Ready", "Panicking", "Dropped"}
Totals == {"0", "1", "MAX", "OVERFLOW"}

-----------------------------------------------------------------------------
\* Pure transition table (exact 15-pair match with src/join.rs::join_transition):
JoinTransition(p, e) ==
    CASE p = "Running"   /\ e = "PollEntered"  -> [ok |-> TRUE,  next |-> "Polling",   act |-> "PollSlots"]
      [] p = "Running"   /\ e = "Dropped"      -> [ok |-> TRUE,  next |-> "Completed", act |-> "Dispose"]
      [] p = "Polling"   /\ e = "PassPending"  -> [ok |-> TRUE,  next |-> "Running",   act |-> "RestorePending"]
      [] p = "Polling"   /\ e = "PassAllReady" -> [ok |-> TRUE,  next |-> "Completed", act |-> "FinishReady"]
      [] p = "Polling"   /\ e = "PassPanicked" -> [ok |-> TRUE,  next |-> "Completed", act |-> "UnwindCompleted"]
      [] p = "Completed" /\ e = "PollEntered"  -> [ok |-> TRUE,  next |-> "Completed", act |-> "Trap"]
      [] p = "Completed" /\ e = "Dropped"      -> [ok |-> TRUE,  next |-> "Completed", act |-> "Dispose"]
      [] OTHER                                 -> [ok |-> FALSE, next |-> p,           act |-> "None"]

AddSaturating(cur, inc) ==
    CASE cur = "MAX" \/ inc = "MAX" -> "MAX"
      [] cur = "0" -> inc
      [] OTHER -> "1"

-----------------------------------------------------------------------------
VARIABLES
    kind,               \* "JoinAllSum" | "JoinAll"
    phase,              \* JoinPhase: "Running" | "Polling" | "Completed"
    selfState,          \* Actual enum stored in `self`: "Running" | "Completed"
    slotState,          \* [Slots -> SlotStates] (active moved-out or owned slots)
    childStatus,        \* [Slots -> ChildStatuses] (environment future state)
    total,              \* Totals (`JoinAllSum` saturating sum)
    pollIdx,            \* 0 = outside poll, 1..2 = polling slot i, 3 = post-loop
    sawPending,         \* local `pending: bool` inside poll
    storageAllocated,   \* whether the backing `Vec` allocation is live
    woken,              \* task waker armed for Running poll
    spuriousLeft,       \* model-only bound on spurious wakeups while Waiting
    repollsLeft,        \* model-only bound on hostile re-polls after Completed
    completions,        \* number of times poll returned Poll::Ready
    trapped,            \* whether `(Completed, PollEntered) -> Trap` fired
    caughtPanic,        \* whether a child panic unwound and was caught
    repolledPanicked,   \* detector: whether a panicked child was ever polled again
    droppedOuter,       \* whether caller dropped the outer future
    invalidTx,          \* detector: JoinTransition returned ok = FALSE
    preReadyStart,      \* probe witness: EntityTryAsyncFn started with Slot::Ready
    sawPendingPass,     \* probe witness: at least one pass returned Poll::Pending
    sawReadyBeforePanic \* probe witness: slot 1 Ready then slot 2 panicked in JoinAll

vars == <<kind, phase, selfState, slotState, childStatus, total, pollIdx,
          sawPending, storageAllocated, woken, spuriousLeft, repollsLeft,
          completions, trapped, caughtPanic, repolledPanicked, droppedOuter,
          invalidTx, preReadyStart, sawPendingPass, sawReadyBeforePanic>>

TypeOK ==
    /\ kind \in Kinds
    /\ phase \in Phases
    /\ selfState \in SelfStates
    /\ slotState \in [Slots -> SlotStates]
    /\ childStatus \in [Slots -> ChildStatuses]
    /\ total \in Totals
    /\ pollIdx \in 0..3
    /\ sawPending \in BOOLEAN
    /\ storageAllocated \in BOOLEAN
    /\ woken \in BOOLEAN
    /\ spuriousLeft \in 0..MaxSpuriousWakes
    /\ repollsLeft \in 0..MaxRepolls
    /\ completions \in 0..2
    /\ trapped \in BOOLEAN
    /\ caughtPanic \in BOOLEAN
    /\ repolledPanicked \in BOOLEAN
    /\ droppedOuter \in BOOLEAN
    /\ invalidTx \in BOOLEAN
    /\ preReadyStart \in BOOLEAN
    /\ sawPendingPass \in BOOLEAN
    /\ sawReadyBeforePanic \in BOOLEAN

Init ==
    /\ kind \in Kinds
    /\ phase = "Running"
    /\ selfState = "Running"
    /\ IF kind = "JoinAllSum"
       THEN /\ slotState = [i \in Slots |-> "Pending"]
            /\ childStatus \in [Slots -> {"Waiting", "Ready", "Panicking"}]
            /\ preReadyStart = FALSE
       ELSE /\ slotState \in [Slots -> {"Pending", "Ready"}]
            /\ childStatus \in [Slots -> {"Waiting", "Ready", "Panicking", "Dropped"}]
            /\ \A i \in Slots :
                   IF slotState[i] = "Pending"
                   THEN childStatus[i] \in {"Waiting", "Ready", "Panicking"}
                   ELSE childStatus[i] = "Dropped"
            /\ preReadyStart = (\E i \in Slots : slotState[i] = "Ready")
    /\ total = "0"
    /\ pollIdx = 0
    /\ sawPending = FALSE
    /\ storageAllocated = TRUE
    /\ woken = TRUE
    /\ spuriousLeft = MaxSpuriousWakes
    /\ repollsLeft = MaxRepolls
    /\ completions = 0
    /\ trapped = FALSE
    /\ caughtPanic = FALSE
    /\ repolledPanicked = FALSE
    /\ droppedOuter = FALSE
    /\ invalidTx = FALSE
    /\ sawPendingPass = FALSE
    /\ sawReadyBeforePanic = FALSE

\* Environment: a waiting child becomes Ready and wakes the task.
ChildBecomesReady(i) ==
    /\ pollIdx = 0
    /\ ~droppedOuter
    /\ childStatus[i] = "Waiting"
    /\ childStatus' = [childStatus EXCEPT ![i] = "Ready"]
    /\ woken' = TRUE
    /\ UNCHANGED <<kind, phase, selfState, slotState, total, pollIdx,
                   sawPending, storageAllocated, spuriousLeft, repollsLeft,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, invalidTx, preReadyStart, sawPendingPass,
                   sawReadyBeforePanic>>

\* Hostile environment: spurious wake while Running.
SpuriousWake ==
    /\ pollIdx = 0
    /\ phase = "Running"
    /\ ~droppedOuter
    /\ ~woken
    /\ spuriousLeft > 0
    /\ woken' = TRUE
    /\ spuriousLeft' = spuriousLeft - 1
    /\ UNCHANGED <<kind, phase, selfState, slotState, childStatus, total,
                   pollIdx, sawPending, storageAllocated, repollsLeft,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, invalidTx, preReadyStart, sawPendingPass,
                   sawReadyBeforePanic>>

\* Caller calls Future::poll while Running:
\* std::mem::replace(this, Self::Completed) -> JoinTransition("Running", "PollEntered").
EnterPollRunning ==
    /\ pollIdx = 0
    /\ phase = "Running"
    /\ ~droppedOuter
    /\ woken
    /\ LET tr == JoinTransition(phase, "PollEntered") IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "PollSlots")
       /\ phase' = tr.next
       /\ selfState' = "Completed"
       /\ pollIdx' = 1
       /\ sawPending' = FALSE
       /\ woken' = FALSE
    /\ UNCHANGED <<kind, slotState, childStatus, total, storageAllocated,
                   spuriousLeft, repollsLeft, completions, trapped,
                   caughtPanic, repolledPanicked, droppedOuter, preReadyStart,
                   sawPendingPass, sawReadyBeforePanic>>

\* Hostile caller re-polls after Completed (either normal Ready or caught panic):
\* JoinTransition("Completed", "PollEntered") -> (Completed, Trap).
EnterPollCompleted ==
    /\ pollIdx = 0
    /\ phase = "Completed"
    /\ ~droppedOuter
    /\ repollsLeft > 0
    /\ LET tr == JoinTransition(phase, "PollEntered") IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "Trap")
       /\ phase' = tr.next
       /\ trapped' = TRUE
       /\ repollsLeft' = repollsLeft - 1
    /\ UNCHANGED <<kind, selfState, slotState, childStatus, total, pollIdx,
                   sawPending, storageAllocated, woken, spuriousLeft,
                   completions, caughtPanic, repolledPanicked, droppedOuter,
                   preReadyStart, sawPendingPass, sawReadyBeforePanic>>

\* Inside poll loop: slot i is not Pending -> skip.
PollSlotSkip(i) ==
    /\ phase = "Polling"
    /\ pollIdx = i
    /\ slotState[i] /= "Pending"
    /\ pollIdx' = i + 1
    /\ UNCHANGED <<kind, phase, selfState, slotState, childStatus, total,
                   sawPending, storageAllocated, woken, spuriousLeft,
                   repollsLeft, completions, trapped, caughtPanic,
                   repolledPanicked, droppedOuter, invalidTx, preReadyStart,
                   sawPendingPass, sawReadyBeforePanic>>

\* Inside poll loop: slot i returns Poll::Pending.
PollSlotPending(i) ==
    /\ phase = "Polling"
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] = "Waiting"
    /\ sawPending' = TRUE
    /\ pollIdx' = i + 1
    /\ UNCHANGED <<kind, phase, selfState, slotState, childStatus, total,
                   storageAllocated, woken, spuriousLeft, repollsLeft,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, invalidTx, preReadyStart, sawPendingPass,
                   sawReadyBeforePanic>>

\* Inside poll loop: slot i returns Poll::Ready.
PollSlotReady(i) ==
    /\ phase = "Polling"
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] = "Ready"
    /\ childStatus' = [childStatus EXCEPT ![i] = "Dropped"]
    /\ pollIdx' = i + 1
    /\ IF kind = "JoinAllSum"
       THEN /\ slotState' = [slotState EXCEPT ![i] = "None"]
            /\ \E inc \in {"1", "MAX"} : total' = AddSaturating(total, inc)
       ELSE /\ slotState' = [slotState EXCEPT ![i] = "Ready"]
            /\ UNCHANGED total
    /\ UNCHANGED <<kind, phase, selfState, sawPending, storageAllocated,
                   woken, spuriousLeft, repollsLeft, completions, trapped,
                   caughtPanic, repolledPanicked, droppedOuter, invalidTx,
                   preReadyStart, sawPendingPass, sawReadyBeforePanic>>

\* Inside poll loop: slot i panics during poll(cx)!
\* Because `prev` was moved out via `std::mem::replace(this, Self::Completed)`,
\* unwinding automatically drops `prev` (every sibling future, every Ready value,
\* and the backing Vec) and leaves `selfState = "Completed"`.
PollSlotPanics(i) ==
    /\ phase = "Polling"
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] = "Panicking"
    /\ LET tr == JoinTransition(phase, "PassPanicked")
           hadReady == (kind = "JoinAll" /\ \E j \in Slots : slotState[j] = "Ready")
       IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "UnwindCompleted")
       /\ phase' = tr.next
       /\ selfState' = "Completed"
       /\ slotState' = [j \in Slots |-> "None"]
       /\ childStatus' = [j \in Slots |-> "Dropped"]
       /\ storageAllocated' = FALSE
       /\ pollIdx' = 0
       /\ sawPending' = FALSE
       /\ caughtPanic' = TRUE
       /\ sawReadyBeforePanic' = (sawReadyBeforePanic \/ hadReady)
    /\ UNCHANGED <<kind, total, woken, spuriousLeft, repollsLeft, completions,
                   trapped, repolledPanicked, droppedOuter, preReadyStart,
                   sawPendingPass>>

\* Post-loop: >= 1 child returned Poll::Pending -> RestorePending.
FinishPollPending ==
    /\ phase = "Polling"
    /\ pollIdx = 3
    /\ sawPending
    /\ LET tr == JoinTransition(phase, "PassPending") IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "RestorePending")
       /\ phase' = tr.next
       /\ selfState' = "Running"
       /\ pollIdx' = 0
       /\ sawPending' = FALSE
       /\ sawPendingPass' = TRUE
    /\ UNCHANGED <<kind, slotState, childStatus, total, storageAllocated,
                   woken, spuriousLeft, repollsLeft, completions, trapped,
                   caughtPanic, repolledPanicked, droppedOuter, preReadyStart,
                   sawReadyBeforePanic>>

\* Post-loop: 0 children returned Poll::Pending -> FinishReady.
\* `selfState` is already "Completed"; `prev` is consumed/dropped freeing the Vec.
FinishPollReady ==
    /\ phase = "Polling"
    /\ pollIdx = 3
    /\ ~sawPending
    /\ LET tr == JoinTransition(phase, "PassAllReady") IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "FinishReady")
       /\ phase' = tr.next
       /\ selfState' = "Completed"
       /\ slotState' = [i \in Slots |-> "None"]
       /\ storageAllocated' = FALSE
       /\ pollIdx' = 0
       /\ sawPending' = FALSE
       /\ completions' = completions + 1
    /\ UNCHANGED <<kind, childStatus, total, woken, spuriousLeft, repollsLeft,
                   trapped, caughtPanic, repolledPanicked, droppedOuter,
                   preReadyStart, sawPendingPass, sawReadyBeforePanic>>

\* Caller drops the outer future between polls (Running or Completed):
\* JoinTransition(phase, "Dropped") -> (Completed, Dispose).
DropOuter ==
    /\ pollIdx = 0
    /\ ~droppedOuter
    /\ LET tr == JoinTransition(phase, "Dropped") IN
       /\ invalidTx' = (invalidTx \/ ~tr.ok \/ tr.act /= "Dispose")
       /\ phase' = tr.next
       /\ selfState' = "Completed"
       /\ slotState' = [i \in Slots |-> "None"]
       /\ childStatus' = [i \in Slots |-> "Dropped"]
       /\ storageAllocated' = FALSE
       /\ droppedOuter' = TRUE
    /\ UNCHANGED <<kind, total, pollIdx, sawPending, woken, spuriousLeft,
                   repollsLeft, completions, trapped, caughtPanic,
                   repolledPanicked, preReadyStart, sawPendingPass,
                   sawReadyBeforePanic>>

Terminated ==
    /\ phase = "Completed"
    /\ (droppedOuter \/ repollsLeft = 0)
    /\ UNCHANGED vars

Next ==
    \/ \E i \in Slots : ChildBecomesReady(i)
    \/ SpuriousWake
    \/ EnterPollRunning
    \/ EnterPollCompleted
    \/ \E i \in Slots :
           PollSlotSkip(i) \/ PollSlotPending(i) \/ PollSlotReady(i) \/ PollSlotPanics(i)
    \/ FinishPollPending
    \/ FinishPollReady
    \/ DropOuter
    \/ Terminated

Fairness ==
    /\ \A i \in Slots : WF_vars(ChildBecomesReady(i))
    /\ WF_vars(EnterPollRunning)
    /\ \A i \in Slots :
           /\ WF_vars(PollSlotSkip(i))
           /\ WF_vars(PollSlotPending(i))
           /\ WF_vars(PollSlotReady(i))
           /\ WF_vars(PollSlotPanics(i))
    /\ WF_vars(FinishPollPending)
    /\ WF_vars(FinishPollReady)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety invariants (ALL must hold in every reachable state):

NoInvalidTransition == ~invalidTx

NoDoubleCompletion == completions <= 1

JoinAllSumNoTotalOverflow ==
    kind = "JoinAllSum" => total /= "OVERFLOW"

JoinAllSumPanicDropsSiblings ==
    (kind = "JoinAllSum" /\ caughtPanic /\ pollIdx = 0) =>
        (\A i \in Slots : childStatus[i] = "Dropped")

JoinAllPanicDropsSiblings ==
    (kind = "JoinAll" /\ caughtPanic /\ pollIdx = 0) =>
        (\A i \in Slots : childStatus[i] = "Dropped" /\ slotState[i] /= "Ready")

NoRepollPanickedChild == ~repolledPanicked

CompletedFreesStorage ==
    phase = "Completed" =>
        /\ ~storageAllocated
        /\ selfState = "Completed"
        /\ \A i \in Slots : childStatus[i] = "Dropped" /\ slotState[i] = "None"

SelfStateMatchesPhase ==
    /\ (phase = "Running" => selfState = "Running" /\ pollIdx = 0 /\ storageAllocated)
    /\ (phase = "Polling" => selfState = "Completed" /\ pollIdx \in 1..3 /\ storageAllocated)
    /\ (phase = "Completed" => selfState = "Completed" /\ pollIdx = 0 /\ ~storageAllocated)

-----------------------------------------------------------------------------
\* Temporal properties (ALL must hold):

CompletedIsTerminal ==
    [][phase = "Completed" => phase' = "Completed" /\ selfState' = "Completed"]_vars

EventuallyCompleted ==
    <>(phase = "Completed")

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; ALL must be REACHABLE):
ProbeJoinAllPreReadyStart == ~(kind = "JoinAll" /\ preReadyStart /\ completions = 1 /\ ~caughtPanic)
ProbeJoinAllPanicAfterSlot1Ready == ~(kind = "JoinAll" /\ sawReadyBeforePanic)
ProbeJoinAllSumRepollAfterCompleteTrapped == ~(kind = "JoinAllSum" /\ completions = 1 /\ trapped)
ProbeJoinAllSumRepollAfterPanicTrapped == ~(kind = "JoinAllSum" /\ caughtPanic /\ trapped)
ProbeJoinAllRepollAfterCompleteTrapped == ~(kind = "JoinAll" /\ completions = 1 /\ trapped)
ProbeJoinAllRepollAfterPanicTrapped == ~(kind = "JoinAll" /\ caughtPanic /\ trapped)
ProbeJoinAllSumSaturatedMax == ~(kind = "JoinAllSum" /\ total = "MAX" /\ completions = 1)
ProbeMultiPollPendingThenReady == ~(sawPendingPass /\ completions = 1)
ProbeOuterDroppedMidFlight == ~(droppedOuter /\ completions = 0 /\ ~caughtPanic)
ProbePhasePolling == phase /= "Polling"
ProbePhaseRunning == phase /= "Running"
ProbePhaseCompleted == phase /= "Completed"
=============================================================================
