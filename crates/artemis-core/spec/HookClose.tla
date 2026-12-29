------------------------------ MODULE HookClose ------------------------------
\* The close half and ownership-handoff half of the wrapping hooks' pairing
\* guarantee: every instrumentation whose `on_request_start` returned
\* `Continue` (and every one whose `on_execute_start` ran) receives exactly
\* one of `on_*_end` and `on_*_cancelled`, including across the streaming
\* handoff from `RequestHooks` -> `OwnedRequestHooks` -> `SourceEventMapper` /
\* `IncrementalStream`.
\*
\* One guard closes `N` open hooks in reverse (onion) order. The guards are
\* `RequestHooks`, `OwnedRequestHooks`, `ExecuteHooksRange`, the
\* subscription's `finish_request` / `cancel_request` (`Subscription::drop` /
\* `SourceEventMapper::drop`), the `RequestAction::Respond` loop of
\* `start_request_mut` / `start_request_ref`, and `RequestStartGuard`
\* (src/instrumentation/runners.rs, src/stream_setup.rs, src/subscription.rs,
\* src/incremental/mod.rs). They all share `close_transition` and `close_hooks`,
\* and streaming handoffs share `hook_owner_transition` and
\* `handoff_to_owned_hooks`.
\*
\* The environment is hostile: the request either completes (Finish), is
\* handed off to a stream (`HandoffToOwned` -> user `Drop` of unused
\* `ExecutionRequest` fields -> `BatchDispatcher::is_active` / inactive drop
\* -> `Instrumentation::field_wrapper` -> `TransferToStream`), or its future /
\* stream is dropped (Cancel) at any point, and any user step or close hook
\* may panic. A panic inside a close hook while the thread is already
\* unwinding aborts the process ("aborted"), so the properties are checked
\* only for runs that did not abort.
\*
\* `Transition(p, ev)` is the exact 16-pair table of `close_transition`.
\* `OwnerTransition(o, ev)` is the exact 12-pair table of
\* `hook_owner_transition` (no `Unguarded` phase exists).
EXTENDS Naturals, Sequences

CONSTANTS N,          \* hooks open when the guard closes
          MaxPanics   \* hook calls or user steps that may panic in one run

Phases  == {"Open", "Ending", "Cancelling", "Closed"}
Events  == {"Finish", "Cancel", "HookPanicked", "Drained"}
Actions == {"EndRest", "CancelRest", "Nothing"}

OwnerPhases  == {"SetupGuard", "OwnedGuard", "StreamGuard", "Closed"}
OwnerEvents  == {"HandoffToOwned", "TransferToStream", "Close"}
OwnerActions == {"ArmOwnedGuard", "ArmStreamGuard", "CloseActiveGuard", "Noop", "Invalid"}
HandoffSteps == {"None", "DropUnused", "CheckDispatcher", "CheckFieldWrapper", "Ready"}

\* close_transition(phase, event) -> (phase', action). In Ending each hook
\* still open is ended, in Cancelling each is cancelled.
Transition(p, ev) ==
    CASE p = "Open" /\ ev = "Finish"                    -> <<"Ending", "EndRest">>
      [] p = "Open" /\ ev = "Cancel"                    -> <<"Cancelling", "CancelRest">>
      [] p = "Open" /\ ev = "HookPanicked"              -> <<"Open", "Nothing">>
      [] p \in {"Ending", "Cancelling"} /\ ev = "HookPanicked"
                                                       -> <<"Cancelling", "CancelRest">>
      [] p \in {"Open", "Ending", "Cancelling"} /\ ev = "Drained"
                                                       -> <<"Closed", "Nothing">>
      [] p = "Ending" /\ ev \in {"Finish", "Cancel"}     -> <<"Ending", "Nothing">>
      [] p = "Cancelling" /\ ev \in {"Finish", "Cancel"} -> <<"Cancelling", "Nothing">>
      [] p = "Closed"                                   -> <<"Closed", "Nothing">>

\* hook_owner_transition(owner, event) -> (owner', action).
OwnerTransition(o, ev) ==
    CASE o = "SetupGuard"  /\ ev = "HandoffToOwned"   -> <<"OwnedGuard", "ArmOwnedGuard">>
      [] o = "SetupGuard"  /\ ev = "Close"            -> <<"Closed", "CloseActiveGuard">>
      [] o = "SetupGuard"  /\ ev = "TransferToStream" -> <<"SetupGuard", "Invalid">>
      [] o = "OwnedGuard"  /\ ev = "TransferToStream" -> <<"StreamGuard", "ArmStreamGuard">>
      [] o = "OwnedGuard"  /\ ev = "Close"            -> <<"Closed", "CloseActiveGuard">>
      [] o = "OwnedGuard"  /\ ev = "HandoffToOwned"   -> <<"OwnedGuard", "Invalid">>
      [] o = "StreamGuard" /\ ev = "Close"            -> <<"Closed", "CloseActiveGuard">>
      [] o = "StreamGuard" /\ ev \in {"HandoffToOwned", "TransferToStream"}
                                                     -> <<"StreamGuard", "Invalid">>
      [] o = "Closed"      /\ ev = "Close"            -> <<"Closed", "Noop">>
      [] o = "Closed"      /\ ev \in {"HandoffToOwned", "TransferToStream"}
                                                     -> <<"Closed", "Invalid">>

VARIABLES
    owner,       \* HookOwnerPhase of the active RAII guard
    ownerAction, \* last HookOwnerAction executed
    handoffStep, \* progress through post-handoff setup steps while OwnedGuard is armed
    panicSite,   \* user handoff step that panicked ("none" | "drop_unused" | "dispatcher" | "field_wrapper")
    phase,       \* the guard's ClosePhase
    next,        \* hooks N-1 .. 0 still to be closed are 0..next-1 (pop before call)
    closes,      \* per hook: the close calls it received, in order
    panics,      \* hook calls / user steps that panicked so far
    unwinding,   \* a panic is propagating through the guard
    payload,     \* a caught close-hook panic waits to be resumed
    status       \* "running" | "returned" | "unwound" | "aborted"

vars == <<owner, ownerAction, handoffStep, panicSite, phase, next, closes, panics, unwinding, payload, status>>

Hooks == 0..(N - 1)

TypeOK ==
    /\ owner \in OwnerPhases
    /\ ownerAction \in OwnerActions
    /\ handoffStep \in HandoffSteps
    /\ panicSite \in {"none", "drop_unused", "dispatcher", "field_wrapper"}
    /\ phase \in Phases
    /\ next \in 0..N
    /\ closes \in [Hooks -> Seq({"end", "cancel"})]
    /\ panics \in 0..MaxPanics
    /\ unwinding \in BOOLEAN
    /\ payload \in BOOLEAN
    /\ status \in {"running", "returned", "unwound", "aborted"}

Init ==
    /\ owner = "SetupGuard"
    /\ ownerAction = "Noop"
    /\ handoffStep = "None"
    /\ panicSite = "none"
    /\ phase = "Open"
    /\ next = N
    /\ closes = [h \in Hooks |-> <<>>]
    /\ panics = 0
    /\ unwinding = FALSE
    /\ payload = FALSE
    /\ status = "running"

\* ------------------------------------------------------- Handoff actions ----
\* Atomic SetupGuard -> OwnedGuard transfer (`handoff_to_owned_hooks`,
\* zero user code or user drops between `RequestHooks::into_handoff` and
\* `OwnedRequestHooks::from_handoff`).
HandoffToOwned ==
    /\ status = "running" /\ phase = "Open" /\ owner = "SetupGuard" /\ handoffStep = "None"
    /\ LET res == OwnerTransition(owner, "HandoffToOwned")
       IN /\ owner' = res[1]
          /\ ownerAction' = res[2]
    /\ handoffStep' = "DropUnused"
    /\ UNCHANGED <<panicSite, phase, next, closes, panics, unwinding, payload, status>>

\* Post-handoff user steps execute while `OwnedRequestHooks` (`OwnedGuard`) is
\* live on the stack; a panic in any step unwinds through `OwnedRequestHooks::drop`.
HandoffUserStep(step, nextStep, site, panicked) ==
    /\ status = "running" /\ phase = "Open" /\ owner = "OwnedGuard" /\ handoffStep = step
    /\ panicked => (panics < MaxPanics /\ ~unwinding)
    /\ IF panicked
         THEN LET res == OwnerTransition(owner, "Close")
              IN /\ owner' = res[1]
                 /\ ownerAction' = res[2]
                 /\ panics' = panics + 1
                 /\ unwinding' = TRUE
                 /\ panicSite' = site
                 /\ phase' = Transition(phase, "Cancel")[1]
                 /\ UNCHANGED <<handoffStep, next, closes, payload, status>>
         ELSE /\ handoffStep' = nextStep
              /\ UNCHANGED <<owner, ownerAction, panicSite, phase, next, closes, panics, unwinding, payload, status>>

DropUnused(panicked)        == HandoffUserStep("DropUnused",        "CheckDispatcher",   "drop_unused",   panicked)
CheckDispatcher(panicked)   == HandoffUserStep("CheckDispatcher",   "CheckFieldWrapper", "dispatcher",    panicked)
CheckFieldWrapper(panicked) == HandoffUserStep("CheckFieldWrapper", "Ready",             "field_wrapper", panicked)

\* Atomic OwnedGuard -> StreamGuard transfer (`OwnedRequestHooks::into_parts`
\* into `Subscription` / `SourceEventMapper`, or moving `OwnedRequestHooks` into
\* the `IncrementalStream` publisher, where the Rust guard is the same value and
\* still closes through its `OwnedGuard` row).
TransferToStream ==
    /\ status = "running" /\ phase = "Open" /\ owner = "OwnedGuard" /\ handoffStep = "Ready"
    /\ LET res == OwnerTransition(owner, "TransferToStream")
       IN /\ owner' = res[1]
          /\ ownerAction' = res[2]
    /\ UNCHANGED <<handoffStep, panicSite, phase, next, closes, panics, unwinding, payload, status>>

\* ------------------------------------------------------------- Close ----
\* close_hooks: disarm active guard (`owner -> Closed`), then pop each open
\* hook and call it under `catch_unwind`.

Begin(ev) ==
    /\ status = "running" /\ phase = "Open"
    /\ owner \in {"SetupGuard", "StreamGuard"}
    /\ LET res == OwnerTransition(owner, "Close")
       IN /\ owner' = res[1]
          /\ ownerAction' = res[2]
    /\ phase' = Transition(phase, ev)[1]
    /\ UNCHANGED <<handoffStep, panicSite, next, closes, panics, unwinding, payload, status>>

Call(panicked) ==
    /\ status = "running"
    /\ phase \in {"Ending", "Cancelling"}
    /\ next > 0
    /\ panicked => panics < MaxPanics
    /\ closes' = [closes EXCEPT ![next - 1] =
                     Append(@, IF phase = "Ending" THEN "end" ELSE "cancel")]
    /\ next' = next - 1
    /\ IF panicked
         THEN \* a panic while already unwinding aborts (Rust runtime)
              IF unwinding
                THEN /\ status' = "aborted"
                     /\ UNCHANGED <<phase, payload, panics>>
                ELSE /\ phase' = Transition(phase, "HookPanicked")[1]
                     /\ payload' = TRUE
                     /\ panics' = panics + 1
                     /\ UNCHANGED status
         ELSE UNCHANGED <<phase, payload, panics, status>>
    /\ UNCHANGED <<owner, ownerAction, handoffStep, panicSite, unwinding>>

Drain ==
    /\ status = "running"
    /\ phase \in {"Ending", "Cancelling"}
    /\ next = 0
    /\ phase' = Transition(phase, "Drained")[1]
    /\ status' = IF payload \/ unwinding THEN "unwound" ELSE "returned"
    /\ UNCHANGED <<owner, ownerAction, handoffStep, panicSite, next, closes, panics, unwinding, payload>>

\* The guard is dropped while the thread unwinds from a panic elsewhere (a
\* resolver): the guard is still Open and cancels everything.
UnwindThrough ==
    /\ status = "running" /\ phase = "Open" /\ ~unwinding
    /\ owner \in {"SetupGuard", "StreamGuard"}
    /\ panics < MaxPanics
    /\ LET res == OwnerTransition(owner, "Close")
       IN /\ owner' = res[1]
          /\ ownerAction' = res[2]
    /\ panics' = panics + 1
    /\ unwinding' = TRUE
    /\ phase' = Transition(phase, "Cancel")[1]
    /\ UNCHANGED <<handoffStep, panicSite, next, closes, payload, status>>

Done == status # "running" /\ UNCHANGED vars

Next ==
    \/ HandoffToOwned
    \/ DropUnused(FALSE) \/ DropUnused(TRUE)
    \/ CheckDispatcher(FALSE) \/ CheckDispatcher(TRUE)
    \/ CheckFieldWrapper(FALSE) \/ CheckFieldWrapper(TRUE)
    \/ TransferToStream
    \/ Begin("Finish") \/ Begin("Cancel")
    \/ Call(FALSE) \/ Call(TRUE) \/ Drain \/ UnwindThrough
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* No invalid owner-handoff transition is ever taken.
NoInvalidOwnerTransition == ownerAction # "Invalid"

\* While hooks are Open, an armed RAII guard always owns them (never unguarded).
OpenAlwaysGuarded ==
    phase = "Open" => owner \in {"SetupGuard", "OwnedGuard", "StreamGuard"}

\* No hook is closed twice (no `on_request_end` followed by
\* `on_request_cancelled`, no double end).
AtMostOneClose == \A h \in Hooks : Len(closes[h]) <= 1

\* Once the guard is done (returned or unwound, not aborted), every open hook
\* got exactly one close.
ExactlyOneClose ==
    status \in {"returned", "unwound"} => \A h \in Hooks : Len(closes[h]) = 1

\* A guard that returned normally ended every hook (no spurious cancel) when
\* it finished; one that was cancelled cancelled every hook.
NoCancelOnCleanFinish ==
    (status = "returned" /\ panics = 0 /\ closes[0] # <<>> /\ closes[0][1] = "end")
        => \A h \in Hooks : closes[h] = <<"end">>

\* Closes run outermost-last: once one hook was cancelled, no hook outer to
\* it is ended (a panic in an end hook cancels the rest).
EndsThenCancels ==
    \A h, g \in Hooks :
        (h > g /\ closes[h] = <<"cancel">>) => closes[g] # <<"end">>

\* The guard's phase and owner are Closed when done.
ClosedWhenDone ==
    status \in {"returned", "unwound"} => (phase = "Closed" /\ owner = "Closed")

ProbeHandoffCompleted     == ~(handoffStep = "Ready" /\ status = "returned")
ProbePanicDropUnused      == ~(panicSite = "drop_unused" /\ status = "unwound")
ProbePanicDispatcher      == ~(panicSite = "dispatcher" /\ status = "unwound")
ProbePanicFieldWrapper    == ~(panicSite = "field_wrapper" /\ status = "unwound")
ProbeUnwoundEnding        == ~(status = "unwound" /\ \E h \in Hooks : closes[h] = <<"end">>
                                                  /\ \E g \in Hooks : closes[g] = <<"cancel">>)
ProbeCancelled            == ~(status = "returned" /\ \A h \in Hooks : closes[h] = <<"cancel">>)
ProbeReturned             == status # "returned"
ProbeAborted              == status # "aborted"
=============================================================================
