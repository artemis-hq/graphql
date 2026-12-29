------------------------- MODULE ResolveFuture --------------------------
\* Model of the explicit `ResolveFuture` state machine in
\* `crates/artemis-core/src/resolver.rs`.
\*
\* `Transition(p, ev)` mirrors `resolve_future_transition` row-for-row across
\* all 21 `(ResolveFuturePhase, ResolveFutureEvent)` pairs, pinned by
\* `resolver::resolve_future_state_tests::resolve_future_transition_agrees_with_spec_on_every_pair`.
\*
\* `Future::poll` parks the slot in `Done` (`std::mem::replace`) while it polls
\* the inner future. `poll` holds `&mut self`, so no other operation can observe
\* that window; `PollPending*` therefore run `PollEntered` and the inner result
\* as one atomic step whose panic outcome is `Done`.
\*
\* `map` and `into_step` take `self` by value: `into_step`, and either call
\* panicking, consumes the future (`dropped`), so only `poll` can be repeated.
EXTENDS Naturals

MaxPendingPolls == 2
MaxMaps == 1
MaxHostileDoneOps == 2

\* ---------------------------------------------------------------------------
\* Pure transition table (3 phases x 7 events = 21 pairs).

Transition(p, ev) ==
    CASE p = "Ready" /\ ev = "PollEntered"   -> [ph |-> "Done",    act |-> "ReturnReady"]
      [] p = "Ready" /\ ev \in {"InnerPending", "InnerReady", "InnerPanic"}
                                             -> [ph |-> "Ready",   act |-> "Invalid"]
      [] p = "Ready" /\ ev = "Map"           -> [ph |-> "Ready",   act |-> "MapReady"]
      [] p = "Ready" /\ ev = "IntoStep"      -> [ph |-> "Done",    act |-> "UnpackReady"]
      [] p = "Ready" /\ ev = "Drop"          -> [ph |-> "Done",    act |-> "DropPayload"]

      [] p = "Pending" /\ ev = "PollEntered"  -> [ph |-> "Pending", act |-> "PollInner"]
      [] p = "Pending" /\ ev = "InnerPending" -> [ph |-> "Pending", act |-> "RestorePending"]
      [] p = "Pending" /\ ev = "InnerReady"   -> [ph |-> "Done",    act |-> "DropInnerReturnReady"]
      [] p = "Pending" /\ ev = "InnerPanic"   -> [ph |-> "Done",    act |-> "DisposeOnUnwind"]
      [] p = "Pending" /\ ev = "Map"          -> [ph |-> "Pending", act |-> "MapPending"]
      [] p = "Pending" /\ ev = "IntoStep"     -> [ph |-> "Done",    act |-> "UnpackPending"]
      [] p = "Pending" /\ ev = "Drop"         -> [ph |-> "Done",    act |-> "DropPayload"]

      [] p = "Done" /\ ev \in {"PollEntered", "Map", "IntoStep"}
                                             -> [ph |-> "Done",    act |-> "PanicDone"]
      [] p = "Done" /\ ev \in {"InnerPending", "InnerReady", "InnerPanic"}
                                             -> [ph |-> "Done",    act |-> "Invalid"]
      [] p = "Done" /\ ev = "Drop"           -> [ph |-> "Done",    act |-> "Noop"]
      [] OTHER                               -> [ph |-> "invalid", act |-> "Invalid"]

VARIABLES
    phase,               \* "Ready" | "Pending" | "Done" (ResolveFutureState)
    dropped,             \* ResolveFuture consumed by Drop, into_step, or a panicking map
    unpacked,            \* ResolveFuture unpacked into ResolveStep via into_step
    readyAlive,          \* Ready(Result<ResolvedValue, FieldError>) owned by ResolveFuture
    innerAlive,          \* BoxFuture owned by ResolveFuture
    innerState,          \* "None" | "Active" | "Completed" | "Panicked" | "Transferred"
    outcome,             \* "Fresh" | "Pending" | "ReturnedReal" | "Panicked" | "Unpacked" | "Dropped"
    deliveries,          \* count of Poll::Ready deliveries from ResolveFuture::poll
    polledDeadInner,     \* inner BoxFuture::poll invoked after Completed/Panicked
    trappedDonePoll,     \* hostile poll in Done hit PanicDone
    trappedDoneMap,      \* hostile map in Done hit PanicDone
    trappedDoneIntoStep, \* hostile into_step in Done hit PanicDone
    invalidTransition,   \* Transition ever returned Invalid
    pendingPolls,        \* model-only bound on Poll::Pending yields
    mapCount,            \* model-only bound on map/map_value calls
    doneOpCount          \* model-only bound on hostile ops in Done

vars == <<
    phase, dropped, unpacked, readyAlive, innerAlive, innerState, outcome,
    deliveries, polledDeadInner, trappedDonePoll, trappedDoneMap,
    trappedDoneIntoStep, invalidTransition, pendingPolls, mapCount, doneOpCount
>>

TypeOK ==
    /\ phase \in {"Ready", "Pending", "Done"}
    /\ dropped \in BOOLEAN
    /\ unpacked \in BOOLEAN
    /\ readyAlive \in BOOLEAN
    /\ innerAlive \in BOOLEAN
    /\ innerState \in {"None", "Active", "Completed", "Panicked", "Transferred"}
    /\ outcome \in {"Fresh", "Pending", "ReturnedReal", "Panicked", "Unpacked", "Dropped"}
    /\ deliveries \in 0..2
    /\ polledDeadInner \in BOOLEAN
    /\ trappedDonePoll \in BOOLEAN
    /\ trappedDoneMap \in BOOLEAN
    /\ trappedDoneIntoStep \in BOOLEAN
    /\ invalidTransition \in BOOLEAN
    /\ pendingPolls \in 0..MaxPendingPolls
    /\ mapCount \in 0..MaxMaps
    /\ doneOpCount \in 0..MaxHostileDoneOps

\* Opaque `ResolveFuture` can only be constructed in `Ready` or `Pending` —
\* never directly in `Done`.
Init ==
    /\ \/ /\ phase = "Ready"
          /\ readyAlive = TRUE
          /\ innerAlive = FALSE
          /\ innerState = "None"
       \/ /\ phase = "Pending"
          /\ readyAlive = FALSE
          /\ innerAlive = TRUE
          /\ innerState = "Active"
    /\ dropped = FALSE
    /\ unpacked = FALSE
    /\ outcome = "Fresh"
    /\ deliveries = 0
    /\ polledDeadInner = FALSE
    /\ trappedDonePoll = FALSE
    /\ trappedDoneMap = FALSE
    /\ trappedDoneIntoStep = FALSE
    /\ invalidTransition = FALSE
    /\ pendingPolls = 0
    /\ mapCount = 0
    /\ doneOpCount = 0

\* ---------------------------------------------------------------------------
\* Future::poll actions

PollReady ==
    /\ ~dropped
    /\ phase = "Ready"
    /\ LET r == Transition(phase, "PollEntered")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ readyAlive' = FALSE
          /\ outcome' = "ReturnedReal"
          /\ deliveries' = deliveries + 1
    /\ UNCHANGED <<dropped, unpacked, innerAlive, innerState, polledDeadInner,
                   trappedDonePoll, trappedDoneMap, trappedDoneIntoStep,
                   pendingPolls, mapCount, doneOpCount>>

PollPendingYieldsPending ==
    /\ ~dropped
    /\ phase = "Pending"
    /\ pendingPolls < MaxPendingPolls
    /\ LET r0 == Transition(phase, "PollEntered")
           r1 == Transition(r0.ph, "InnerPending")
       IN /\ r0.act = "PollInner"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadInner' = (polledDeadInner \/ innerState /= "Active")
          /\ outcome' = "Pending"
          /\ pendingPolls' = pendingPolls + 1
    /\ UNCHANGED <<dropped, unpacked, readyAlive, innerAlive, innerState, deliveries,
                   trappedDonePoll, trappedDoneMap, trappedDoneIntoStep,
                   mapCount, doneOpCount>>

PollPendingCompletes ==
    /\ ~dropped
    /\ phase = "Pending"
    /\ LET r0 == Transition(phase, "PollEntered")
           r1 == Transition(r0.ph, "InnerReady")
       IN /\ r0.act = "PollInner"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadInner' = (polledDeadInner \/ innerState /= "Active")
          /\ innerAlive' = FALSE
          /\ innerState' = "Completed"
          /\ outcome' = "ReturnedReal"
          /\ deliveries' = deliveries + 1
    /\ UNCHANGED <<dropped, unpacked, readyAlive, trappedDonePoll, trappedDoneMap,
                   trappedDoneIntoStep, pendingPolls, mapCount, doneOpCount>>

PollPendingPanics ==
    /\ ~dropped
    /\ phase = "Pending"
    /\ LET r0 == Transition(phase, "PollEntered")
           r1 == Transition(r0.ph, "InnerPanic")
       IN /\ r0.act = "PollInner"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadInner' = (polledDeadInner \/ innerState /= "Active")
          /\ innerAlive' = FALSE
          /\ innerState' = "Panicked"
          /\ outcome' = "Panicked"
    /\ UNCHANGED <<dropped, unpacked, readyAlive, deliveries, trappedDonePoll,
                   trappedDoneMap, trappedDoneIntoStep, pendingPolls, mapCount, doneOpCount>>

PollInDone ==
    /\ ~dropped
    /\ phase = "Done"
    /\ doneOpCount < MaxHostileDoneOps
    /\ LET r == Transition(phase, "PollEntered")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ trappedDonePoll' = (trappedDonePoll \/ r.act = "PanicDone")
          /\ doneOpCount' = doneOpCount + 1
    /\ UNCHANGED <<dropped, unpacked, readyAlive, innerAlive, innerState, outcome,
                   deliveries, polledDeadInner, trappedDoneMap, trappedDoneIntoStep,
                   pendingPolls, mapCount>>

\* ---------------------------------------------------------------------------
\* ResolveFuture::map / map_value

MapInReadyOrPending ==
    /\ ~dropped
    /\ phase \in {"Ready", "Pending"}
    /\ mapCount < MaxMaps
    /\ LET r == Transition(phase, "Map")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ mapCount' = mapCount + 1
    /\ UNCHANGED <<dropped, unpacked, readyAlive, innerAlive, innerState, outcome,
                   deliveries, polledDeadInner, trappedDonePoll, trappedDoneMap,
                   trappedDoneIntoStep, pendingPolls, doneOpCount>>

\* The user closure panics while `map` runs it on a Ready payload. The payload
\* and the future are dropped by unwinding. (On Pending the closure runs inside
\* the boxed future, which is `PollPendingPanics`.)
MapInReadyPanics ==
    /\ ~dropped
    /\ phase = "Ready"
    /\ mapCount < MaxMaps
    /\ LET r == Transition(phase, "Drop")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ dropped' = TRUE
          /\ readyAlive' = FALSE
          /\ outcome' = "Panicked"
          /\ mapCount' = mapCount + 1
    /\ UNCHANGED <<unpacked, innerAlive, innerState, deliveries, polledDeadInner,
                   trappedDonePoll, trappedDoneMap, trappedDoneIntoStep,
                   pendingPolls, doneOpCount>>

MapInDone ==
    /\ ~dropped
    /\ phase = "Done"
    /\ doneOpCount < MaxHostileDoneOps
    /\ LET r == Transition(phase, "Map")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ trappedDoneMap' = (trappedDoneMap \/ r.act = "PanicDone")
          /\ dropped' = TRUE
          /\ doneOpCount' = doneOpCount + 1
    /\ UNCHANGED <<unpacked, readyAlive, innerAlive, innerState, outcome,
                   deliveries, polledDeadInner, trappedDonePoll, trappedDoneIntoStep,
                   pendingPolls, mapCount>>

\* ---------------------------------------------------------------------------
\* ResolveFuture::into_step

IntoStepInReadyOrPending ==
    /\ ~dropped
    /\ phase \in {"Ready", "Pending"}
    /\ LET r == Transition(phase, "IntoStep")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ dropped' = TRUE
          /\ unpacked' = TRUE
          /\ readyAlive' = FALSE
          /\ innerAlive' = FALSE
          /\ innerState' = IF phase = "Pending" THEN "Transferred" ELSE innerState
          /\ outcome' = "Unpacked"
    /\ UNCHANGED <<deliveries, polledDeadInner, trappedDonePoll, trappedDoneMap,
                   trappedDoneIntoStep, pendingPolls, mapCount, doneOpCount>>

IntoStepInDone ==
    /\ ~dropped
    /\ phase = "Done"
    /\ doneOpCount < MaxHostileDoneOps
    /\ LET r == Transition(phase, "IntoStep")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ trappedDoneIntoStep' = (trappedDoneIntoStep \/ r.act = "PanicDone")
          /\ dropped' = TRUE
          /\ doneOpCount' = doneOpCount + 1
    /\ UNCHANGED <<unpacked, readyAlive, innerAlive, innerState, outcome,
                   deliveries, polledDeadInner, trappedDonePoll, trappedDoneMap,
                   pendingPolls, mapCount>>

\* ---------------------------------------------------------------------------
\* Drop

DropFuture ==
    /\ ~dropped
    /\ LET r == Transition(phase, "Drop")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ dropped' = TRUE
          /\ readyAlive' = FALSE
          /\ innerAlive' = FALSE
          /\ outcome' = IF phase = "Done" THEN outcome ELSE "Dropped"
    /\ UNCHANGED <<unpacked, innerState, deliveries, polledDeadInner,
                   trappedDonePoll, trappedDoneMap, trappedDoneIntoStep,
                   pendingPolls, mapCount, doneOpCount>>

Terminated ==
    /\ dropped
    /\ UNCHANGED vars

Next ==
    \/ PollReady
    \/ PollPendingYieldsPending
    \/ PollPendingCompletes
    \/ PollPendingPanics
    \/ PollInDone
    \/ MapInReadyOrPending
    \/ MapInReadyPanics
    \/ MapInDone
    \/ IntoStepInReadyOrPending
    \/ IntoStepInDone
    \/ DropFuture
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Safety invariants and temporal properties

NoInvalidTransition == ~invalidTransition

PhaseMatchesOwnership ==
    /\ (phase = "Ready") <=> readyAlive
    /\ (phase = "Pending") <=> innerAlive
    /\ (phase = "Done") => (~readyAlive /\ ~innerAlive)

AtMostOneDelivery == deliveries <= 1

InnerDroppedOnCompletion == innerState = "Completed" => ~innerAlive

InnerDroppedOnPanic == innerState = "Panicked" => ~innerAlive

NeverPollDeadInner == ~polledDeadInner

TerminalIsDone ==
    outcome \in {"ReturnedReal", "Panicked", "Unpacked", "Dropped"} => phase = "Done"

\* A trapped by-value call leaves nothing behind to poll again.
TrappedConsumerIsGone == (trappedDoneMap \/ trappedDoneIntoStep) => dropped

DoneIsTerminal == [][phase = "Done" => phase' = "Done"]_vars

\* ---------------------------------------------------------------------------
\* Reachability probes (all must fail = be reached)

ProbeReadyMappedThenPolled ==
    ~(phase = "Done" /\ outcome = "ReturnedReal" /\ innerState = "None" /\ mapCount > 0)

ProbeReadyPolled ==
    ~(phase = "Done" /\ outcome = "ReturnedReal" /\ innerState = "None")

ProbeReadyUnpacked ==
    ~(unpacked /\ innerState = "None")

ProbePendingYieldedThenCompleted ==
    ~(phase = "Done" /\ innerState = "Completed" /\ pendingPolls > 0)

ProbePendingMappedThenCompleted ==
    ~(phase = "Done" /\ innerState = "Completed" /\ mapCount > 0)

ProbePendingPanicked ==
    ~(phase = "Done" /\ innerState = "Panicked")

ProbePendingUnpacked ==
    ~(unpacked /\ innerState = "Transferred")

ProbeDroppedMidFlight ==
    ~(dropped /\ ~unpacked /\ innerState = "Active")

ProbeReadyMapPanicked ==
    ~(phase = "Done" /\ outcome = "Panicked" /\ innerState = "None")

ProbeDonePollTrappedTwice ==
    ~(trappedDonePoll /\ ~trappedDoneMap /\ ~trappedDoneIntoStep /\ doneOpCount = 2)

ProbeDonePollThenMapTrapped == ~(trappedDonePoll /\ trappedDoneMap)

ProbeDonePollThenIntoStepTrapped == ~(trappedDonePoll /\ trappedDoneIntoStep)

ProbeDonePollTrapped == ~trappedDonePoll

ProbeDoneMapTrapped == ~trappedDoneMap

ProbeDoneIntoStepTrapped == ~trappedDoneIntoStep
=============================================================================
