----------------------------- MODULE WrappedField -----------------------------
\* Explicit TLA+ specification of the field-wrapper onion chain, deferred
\* `on_field_end` (`FieldLayerStep`), `NextField::resolve` dispatch, and
\* wrapped object/list execution (`WrappedListPhase`, `ObjectResult`,
\* `ResultSlot`, `ListFieldPath`) in `crates/artemis-core`:
\*   - `crates/artemis-core/src/instrumentation/runners.rs`:
\*     `NextFieldDispatch`, `next_field_dispatch`, `FieldLayerStep`,
\*     `DeferredFieldEnds`, `run_field_layer_split`, `run_field_layer_root`,
\*     `run_field_layer_eager`, `run_field_layer_async`
\*   - `crates/artemis-core/src/instrumentation/mod.rs`:
\*     `NextField::resolve`, `NextField::resolve_with_parent`, `DynFieldBase::is_always_sync`
\*   - `crates/artemis-core/src/executor/wrapped.rs`:
\*     `ResultSlot`, `ListFieldPath`, `ObjectResult`, `WrappedListPhase`,
\*     `WrappedListEvent`, `WrappedListAction`, `wrapped_list_transition`,
\*     `execute_compiled_fields_wrapped`, `execute_list_objects_wrapped`,
\*     `finish_wrapped_list_async_tail`, `execute_field_wrapped`
\*   - `crates/artemis-core/src/executor/complete.rs`:
\*     `complete_abstract_list_step`
\*
\* Transition tables pinned row-for-row by Rust unit tests:
\*   - `NextFieldDispatch(rem, cbs, maySusp)` <-> `next_field_dispatch`
\*     (`instrumentation::runners::tests::next_field_dispatch_agrees_with_spec_on_every_triple`)
\*   - `WrappedListTransition(p, ev)` <-> `wrapped_list_transition`
\*     (`executor::wrapped::tests::wrapped_list_transition_agrees_with_spec_on_every_pair`)
\*
\* Compare `spec/asis/WrappedFieldAsIs.tla` (kept as evidence), which violates
\* `NoUnpolledInnerStartLeak` (WF-1), `NoWrappedListSyncWorkWhenCancelled` (WF-2),
\* `NoWrappedListTailWorkWhenCancelled` (WF-3), `NoWrappedSingleWorkWhenCancelled`
\* (WF-4a), and `NoAbstractListWorkWhenCancelled` (WF-4b).
EXTENDS Naturals

CONSTANTS MaxItems,   \* list length bound (2)
          MaxFields   \* fields per object bound (2)

\* ---------------------------------------------------------------------------
\* Pure transition table 1: next_field_dispatch (instrumentation/runners.rs)
\* ---------------------------------------------------------------------------
NextFieldDispatch(rem, cbs, maySusp) ==
    CASE ~rem                    -> "DirectBase"
      [] rem /\ ~cbs             -> "EagerLayer"
      [] rem /\ cbs /\ ~maySusp  -> "EagerSyncLayer"
      [] rem /\ cbs /\ maySusp   -> "LazyAsyncLayer"

\* ---------------------------------------------------------------------------
\* Pure transition table 2: wrapped_list_transition (executor/wrapped.rs)
\* ---------------------------------------------------------------------------
WrappedListTransition(p, ev) ==
    CASE p = "SyncScan"   /\ ev = "Cancel"        -> <<"Cancelled",  "AbortCancelled">>
      [] p = "SyncScan"   /\ ev = "FieldReady"    -> <<"SyncScan",   "Continue">>
      [] p = "SyncScan"   /\ ev = "FieldPending"  -> <<"AsyncTail",  "EnterAsyncTail">>
      [] p = "SyncScan"   /\ ev = "ScanExhausted" -> <<"Completing", "StartCompleting">>
      [] p = "SyncScan"   /\ ev \in {"PollFinished", "CompsFinished"}
                                                  -> <<"SyncScan",   "Invalid">>

      [] p = "AsyncTail"  /\ ev = "Cancel"        -> <<"Cancelled",  "AbortCancelled">>
      [] p = "AsyncTail"  /\ ev = "FieldReady"    -> <<"AsyncTail",  "Continue">>
      [] p = "AsyncTail"  /\ ev = "FieldPending"  -> <<"AsyncTail",  "QueuePending">>
      [] p = "AsyncTail"  /\ ev = "ScanExhausted" -> <<"Polling",    "StartPolling">>
      [] p = "AsyncTail"  /\ ev \in {"PollFinished", "CompsFinished"}
                                                  -> <<"AsyncTail",  "Invalid">>

      [] p = "Polling"    /\ ev = "Cancel"        -> <<"Cancelled",  "AbortCancelled">>
      [] p = "Polling"    /\ ev = "PollFinished"  -> <<"Completing", "StartCompleting">>
      [] p = "Polling"    /\ ev \in {"FieldReady", "FieldPending", "ScanExhausted", "CompsFinished"}
                                                  -> <<"Polling",    "Invalid">>

      [] p = "Completing" /\ ev = "Cancel"        -> <<"Cancelled",  "AbortCancelled">>
      [] p = "Completing" /\ ev = "CompsFinished" -> <<"Done",       "Finish">>
      [] p = "Completing" /\ ev \in {"FieldReady", "FieldPending", "ScanExhausted", "PollFinished"}
                                                  -> <<"Completing", "Invalid">>

      [] p = "Done"                               -> <<"Done",       "Invalid">>
      [] p = "Cancelled"                          -> <<"Cancelled",  "Invalid">>

VARIABLES
    site,            \* "onion_resolve" | "onion_with_parent" | "wrapped_object"
                     \* | "wrapped_list" | "wrapped_single" | "abstract_list"
    phase,           \* onion: "Init" | "InOuterWrap" | "HaveInnerFut" | "InnerPolled" | "Done"
                     \* exec:  "SyncScan" | "AsyncTail" | "Polling" | "Completing" | "Done" | "Cancelled"
    dispatchKind,    \* "none" | "DirectBase" | "EagerLayer" | "EagerSyncLayer"
                     \* | "LazyAsyncLayer" | "WithParent"
    outerState,      \* "none" | "started" | "ended"
    innerState,      \* "none" | "started" | "ended"
    innerHasCbs,     \* TRUE when an inner on_field_start/on_field_end callback exists
    innerPolled,     \* OuterWrap polled the ResolveFuture returned by NextField
    itemIdx,         \* current item index: 0..MaxItems
    fieldIdx,        \* current field index: 0..MaxFields
    cancelled,       \* ctx.is_cancelled()
    workWhileCancel, \* witness: invoked wrapper/hooks/resolver while cancelled
    invalidTrans,    \* witness: transition table returned "Invalid"
    objState,        \* ObjectResult: "Building" | "Bubbled"
    hasDiscarded,    \* at least one pending field reserved ResultSlot::Discarded
    enteredTail,     \* wrapped_list entered AsyncTail (FirstPendingListField handoff)
    cancelledFrom    \* "none" | "SyncScan" | "AsyncTail" | "Polling" | "Completing"

vars == <<site, phase, dispatchKind, outerState, innerState, innerHasCbs,
          innerPolled, itemIdx, fieldIdx, cancelled, workWhileCancel,
          invalidTrans, objState, hasDiscarded, enteredTail, cancelledFrom>>

Init ==
    /\ site \in {"onion_resolve", "onion_with_parent", "wrapped_object",
                 "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase = IF site \in {"onion_resolve", "onion_with_parent"}
               THEN "Init" ELSE "SyncScan"
    /\ dispatchKind = "none"
    /\ outerState = "none"
    /\ innerState = "none"
    /\ innerHasCbs = FALSE
    /\ innerPolled = FALSE
    /\ itemIdx = 0
    /\ fieldIdx = 0
    /\ cancelled \in BOOLEAN
    /\ workWhileCancel = FALSE
    /\ invalidTrans = FALSE
    /\ objState = "Building"
    /\ hasDiscarded = FALSE
    /\ enteredTail = FALSE
    /\ cancelledFrom = "none"

\* ===========================================================================
\* Subsystem A: Field-wrapper onion chain (`NextField::resolve`,
\*              `NextField::resolve_with_parent`, `FieldLayerStep`)
\* ===========================================================================

OnionEnterOuter ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "Init"
    /\ outerState' = "started"
    /\ phase' = "InOuterWrap"
    /\ UNCHANGED <<site, dispatchKind, innerState, innerHasCbs, innerPolled,
                   itemIdx, fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

OnionShortCircuitBeforeNext ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "InOuterWrap"
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, dispatchKind, innerState, innerHasCbs, innerPolled,
                   itemIdx, fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

\* NextField::resolve(ctx) driven by `next_field_dispatch(rem, cbs, maySusp)`.
OnionCallNextResolve(rem, cbs, maySusp) ==
    /\ site = "onion_resolve"
    /\ phase = "InOuterWrap"
    /\ LET d == NextFieldDispatch(rem, cbs, maySusp) IN
       /\ dispatchKind' = d
       /\ innerHasCbs' = (rem /\ cbs)
       \* DirectBase & EagerLayer: no inner callbacks exist -> innerState stays "none".
       \* EagerSyncLayer: guaranteed Ready -> inner start & end both run synchronously!
       \* LazyAsyncLayer: deferred inside Box::pin(run_field_layer_async) -> inner start
       \*                 does NOT run until first poll!
       /\ innerState' = IF d = "EagerSyncLayer" THEN "ended" ELSE "none"
    /\ phase' = "HaveInnerFut"
    /\ UNCHANGED <<site, outerState, innerPolled, itemIdx, fieldIdx, cancelled,
                   workWhileCancel, invalidTrans, objState, hasDiscarded,
                   enteredTail, cancelledFrom>>

\* NextField::resolve_with_parent(ctx, parent): defers `run_field_layer_async`
\* until first poll.
OnionCallNextResolveWithParent(hasCbs) ==
    /\ site = "onion_with_parent"
    /\ phase = "InOuterWrap"
    /\ dispatchKind' = "WithParent"
    /\ innerHasCbs' = hasCbs
    /\ phase' = "HaveInnerFut"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

\* OuterWrap drops the unpolled ResolveFuture and returns a fallback value.
OnionDropUnpolledAndFallback ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "HaveInnerFut"
    /\ ~innerPolled
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, dispatchKind, innerState, innerHasCbs, innerPolled,
                   itemIdx, fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

\* OuterWrap polls the inner ResolveFuture to completion.
OnionPollInnerToCompletion ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "HaveInnerFut"
    /\ innerPolled' = TRUE
    /\ innerState' = IF innerHasCbs THEN "ended" ELSE "none"
    /\ phase' = "InnerPolled"
    /\ UNCHANGED <<site, dispatchKind, outerState, innerHasCbs, itemIdx,
                   fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

OnionFinishAfterInner ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "InnerPolled"
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, dispatchKind, innerState, innerHasCbs, innerPolled,
                   itemIdx, fieldIdx, cancelled, workWhileCancel, invalidTrans,
                   objState, hasDiscarded, enteredTail, cancelledFrom>>

\* ===========================================================================
\* Subsystem B: Executor wrapped loops, explicit WrappedListTransition,
\*              ObjectResult / ResultSlot, and cooperative cancellation
\* ===========================================================================

ExecCancelFires ==
    /\ site \in {"wrapped_object", "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase \in {"SyncScan", "AsyncTail", "Polling", "Completing"}
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<site, phase, dispatchKind, outerState, innerState,
                   innerHasCbs, innerPolled, itemIdx, fieldIdx, workWhileCancel,
                   invalidTrans, objState, hasDiscarded, enteredTail, cancelledFrom>>

\* ---- wrapped_object: execute_compiled_fields_wrapped ----------------------
WrappedObjectStep(outcome) ==
    /\ site = "wrapped_object"
    /\ phase = "SyncScan"
    /\ fieldIdx < MaxFields
    /\ IF cancelled
       THEN /\ phase' = "Cancelled"
            /\ cancelledFrom' = "SyncScan"
            /\ UNCHANGED <<fieldIdx, workWhileCancel, objState, hasDiscarded>>
       ELSE /\ fieldIdx' = fieldIdx + 1
            /\ workWhileCancel' = (workWhileCancel \/ cancelled)
            /\ IF outcome = "ReadyBubble"
               THEN /\ objState' = "Bubbled"
                    /\ UNCHANGED hasDiscarded
               ELSE IF outcome = "Pending"
                    THEN /\ hasDiscarded' = (hasDiscarded \/ objState = "Bubbled")
                         /\ UNCHANGED objState
                    ELSE UNCHANGED <<objState, hasDiscarded>>
            /\ UNCHANGED <<phase, cancelledFrom>>
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, cancelled, invalidTrans, enteredTail>>

WrappedObjectFinishScan ==
    /\ site = "wrapped_object"
    /\ phase = "SyncScan"
    /\ fieldIdx = MaxFields
    /\ IF cancelled
       THEN /\ phase' = "Cancelled"
            /\ cancelledFrom' = "SyncScan"
       ELSE /\ phase' = "Done"
            /\ UNCHANGED cancelledFrom
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, fieldIdx, cancelled, workWhileCancel,
                   invalidTrans, objState, hasDiscarded, enteredTail>>

\* ---- wrapped_list: driven exclusively through WrappedListTransition -------
WrappedListSyncStep(outcome) ==
    /\ site = "wrapped_list"
    /\ phase = "SyncScan"
    /\ itemIdx < MaxItems
    /\ fieldIdx < MaxFields
    /\ IF cancelled
       THEN LET tr == WrappedListTransition(phase, "Cancel") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ cancelledFrom' = "SyncScan"
            /\ UNCHANGED <<fieldIdx, workWhileCancel, objState, hasDiscarded, enteredTail>>
       ELSE IF outcome = "Pending"
            THEN LET tr == WrappedListTransition(phase, "FieldPending") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ workWhileCancel' = (workWhileCancel \/ cancelled)
                 /\ enteredTail' = TRUE
                 /\ hasDiscarded' = (hasDiscarded \/ objState = "Bubbled")
                 /\ fieldIdx' = fieldIdx + 1
                 /\ UNCHANGED <<objState, cancelledFrom>>
            ELSE LET tr == WrappedListTransition(phase, "FieldReady") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ workWhileCancel' = (workWhileCancel \/ cancelled)
                 /\ objState' = IF outcome = "ReadyBubble" THEN "Bubbled" ELSE objState
                 /\ fieldIdx' = fieldIdx + 1
                 /\ UNCHANGED <<hasDiscarded, enteredTail, cancelledFrom>>
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, cancelled>>

WrappedListSyncNextItem ==
    /\ site = "wrapped_list"
    /\ phase = "SyncScan"
    /\ itemIdx < MaxItems
    /\ fieldIdx = MaxFields
    /\ itemIdx' = itemIdx + 1
    /\ fieldIdx' = 0
    /\ objState' = "Building"
    /\ IF itemIdx + 1 = MaxItems
       THEN LET tr == WrappedListTransition(phase, "ScanExhausted") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
       ELSE UNCHANGED <<phase, invalidTrans>>
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, cancelled, workWhileCancel, hasDiscarded,
                   enteredTail, cancelledFrom>>

WrappedListTailStep(outcome) ==
    /\ site = "wrapped_list"
    /\ phase = "AsyncTail"
    /\ itemIdx < MaxItems
    /\ fieldIdx < MaxFields
    /\ IF cancelled
       THEN LET tr == WrappedListTransition(phase, "Cancel") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ cancelledFrom' = "AsyncTail"
            /\ UNCHANGED <<fieldIdx, workWhileCancel, objState, hasDiscarded>>
       ELSE IF outcome = "Pending"
            THEN LET tr == WrappedListTransition(phase, "FieldPending") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ workWhileCancel' = (workWhileCancel \/ cancelled)
                 /\ hasDiscarded' = (hasDiscarded \/ objState = "Bubbled")
                 /\ fieldIdx' = fieldIdx + 1
                 /\ UNCHANGED <<objState, cancelledFrom>>
            ELSE LET tr == WrappedListTransition(phase, "FieldReady") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ workWhileCancel' = (workWhileCancel \/ cancelled)
                 /\ objState' = IF outcome = "ReadyBubble" THEN "Bubbled" ELSE objState
                 /\ fieldIdx' = fieldIdx + 1
                 /\ UNCHANGED <<hasDiscarded, cancelledFrom>>
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, cancelled, enteredTail>>

WrappedListTailNextItem ==
    /\ site = "wrapped_list"
    /\ phase = "AsyncTail"
    /\ itemIdx < MaxItems
    /\ fieldIdx = MaxFields
    /\ IF itemIdx + 1 = MaxItems
       THEN IF cancelled
            THEN LET tr == WrappedListTransition(phase, "Cancel") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ cancelledFrom' = "AsyncTail"
                 /\ UNCHANGED <<itemIdx, fieldIdx, objState>>
            ELSE LET tr == WrappedListTransition(phase, "ScanExhausted") IN
                 /\ phase' = tr[1]
                 /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
                 /\ itemIdx' = itemIdx + 1
                 /\ fieldIdx' = 0
                 /\ objState' = "Building"
                 /\ UNCHANGED cancelledFrom
       ELSE /\ itemIdx' = itemIdx + 1
            /\ fieldIdx' = 0
            /\ objState' = "Building"
            /\ UNCHANGED <<phase, invalidTrans, cancelledFrom>>
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, cancelled, workWhileCancel, hasDiscarded, enteredTail>>

WrappedListPollStep ==
    /\ site = "wrapped_list"
    /\ phase = "Polling"
    /\ IF cancelled
       THEN LET tr == WrappedListTransition(phase, "Cancel") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ cancelledFrom' = "Polling"
       ELSE LET tr == WrappedListTransition(phase, "PollFinished") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ UNCHANGED cancelledFrom
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, fieldIdx, cancelled, workWhileCancel,
                   objState, hasDiscarded, enteredTail>>

WrappedListCompleteStep ==
    /\ site = "wrapped_list"
    /\ phase = "Completing"
    /\ IF cancelled
       THEN LET tr == WrappedListTransition(phase, "Cancel") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ cancelledFrom' = "Completing"
       ELSE LET tr == WrappedListTransition(phase, "CompsFinished") IN
            /\ phase' = tr[1]
            /\ invalidTrans' = (invalidTrans \/ tr[2] = "Invalid")
            /\ UNCHANGED cancelledFrom
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, fieldIdx, cancelled, workWhileCancel,
                   objState, hasDiscarded, enteredTail>>

\* ---- wrapped_single: execute_field_wrapped --------------------------------
WrappedSinglePoll ==
    /\ site = "wrapped_single"
    /\ phase = "SyncScan"
    /\ IF cancelled
       THEN /\ phase' = "Cancelled"
            /\ cancelledFrom' = "SyncScan"
            /\ UNCHANGED workWhileCancel
       ELSE /\ phase' = "Done"
            /\ workWhileCancel' = (workWhileCancel \/ cancelled)
            /\ UNCHANGED cancelledFrom
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, itemIdx, fieldIdx, cancelled,
                   invalidTrans, objState, hasDiscarded, enteredTail>>

\* ---- abstract_list: complete_abstract_list_step ---------------------------
AbstractListStep ==
    /\ site = "abstract_list"
    /\ phase = "SyncScan"
    /\ itemIdx < MaxItems
    /\ IF cancelled
       THEN /\ phase' = "Cancelled"
            /\ cancelledFrom' = "SyncScan"
            /\ UNCHANGED <<itemIdx, workWhileCancel>>
       ELSE /\ itemIdx' = itemIdx + 1
            /\ workWhileCancel' = (workWhileCancel \/ cancelled)
            /\ phase' = IF itemIdx + 1 = MaxItems THEN "Done" ELSE "SyncScan"
            /\ UNCHANGED cancelledFrom
    /\ UNCHANGED <<site, dispatchKind, outerState, innerState, innerHasCbs,
                   innerPolled, fieldIdx, cancelled,
                   invalidTrans, objState, hasDiscarded, enteredTail>>

Terminated ==
    /\ phase \in {"Done", "Cancelled"}
    /\ UNCHANGED vars

Next ==
    \/ OnionEnterOuter
    \/ OnionShortCircuitBeforeNext
    \/ OnionCallNextResolve(FALSE, FALSE, FALSE)
    \/ OnionCallNextResolve(TRUE,  FALSE, FALSE)
    \/ OnionCallNextResolve(TRUE,  FALSE, TRUE)
    \/ OnionCallNextResolve(TRUE,  TRUE,  FALSE)
    \/ OnionCallNextResolve(TRUE,  TRUE,  TRUE)
    \/ OnionCallNextResolveWithParent(FALSE)
    \/ OnionCallNextResolveWithParent(TRUE)
    \/ OnionDropUnpolledAndFallback
    \/ OnionPollInnerToCompletion
    \/ OnionFinishAfterInner
    \/ ExecCancelFires
    \/ WrappedObjectStep("ReadyOk")
    \/ WrappedObjectStep("ReadyBubble")
    \/ WrappedObjectStep("Pending")
    \/ WrappedObjectFinishScan
    \/ WrappedListSyncStep("ReadyOk")
    \/ WrappedListSyncStep("ReadyBubble")
    \/ WrappedListSyncStep("Pending")
    \/ WrappedListSyncNextItem
    \/ WrappedListTailStep("ReadyOk")
    \/ WrappedListTailStep("ReadyBubble")
    \/ WrappedListTailStep("Pending")
    \/ WrappedListTailNextItem
    \/ WrappedListPollStep
    \/ WrappedListCompleteStep
    \/ WrappedSinglePoll
    \/ AbstractListStep
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

TypeOK ==
    /\ site \in {"onion_resolve", "onion_with_parent", "wrapped_object",
                 "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase \in {"Init", "InOuterWrap", "HaveInnerFut", "InnerPolled",
                  "SyncScan", "AsyncTail", "Polling", "Completing",
                  "Done", "Cancelled"}
    /\ dispatchKind \in {"none", "DirectBase", "EagerLayer", "EagerSyncLayer",
                         "LazyAsyncLayer", "WithParent"}
    /\ outerState \in {"none", "started", "ended"}
    /\ innerState \in {"none", "started", "ended"}
    /\ innerHasCbs \in BOOLEAN
    /\ innerPolled \in BOOLEAN
    /\ itemIdx \in 0..MaxItems
    /\ fieldIdx \in 0..MaxFields
    /\ cancelled \in BOOLEAN
    /\ workWhileCancel \in BOOLEAN
    /\ invalidTrans \in BOOLEAN
    /\ objState \in {"Building", "Bubbled"}
    /\ hasDiscarded \in BOOLEAN
    /\ enteredTail \in BOOLEAN
    /\ cancelledFrom \in {"none", "SyncScan", "AsyncTail", "Polling", "Completing"}

\* WF-1: An unpolled NextField future never leaves inner on_field_start unpaired
\* (started without matching on_field_end) when the field completes.
NoUnpolledInnerStartLeak ==
    /\ ~(site = "onion_resolve" /\ phase = "Done" /\ ~innerPolled /\ innerState = "started")
    /\ ~(site = "onion_with_parent" /\ phase = "Done" /\ ~innerPolled /\ innerState = "started")

\* WF-2 / WF-3 / WF-4: No wrapper, on_field_start, or resolver runs once cancelled.
NoWorkWhenCancelled == ~workWhileCancel

\* Every transition applied to WrappedListPhase is valid in WrappedListTransition.
NoInvalidTransition == ~invalidTrans

\* Outer on_field_start and on_field_end are always paired when field completes.
OuterHooksPairedOnCompletion ==
    /\ ~(site = "onion_resolve" /\ phase = "Done" /\ outerState # "ended")
    /\ ~(site = "onion_with_parent" /\ phase = "Done" /\ outerState # "ended")

\* When inner callbacks exist and NextField was polled to completion, inner
\* on_field_start and on_field_end both ran; when none exist, neither ran.
InnerHooksMatchCallbacksWhenPolled ==
    (site \in {"onion_resolve", "onion_with_parent"} /\ phase = "Done" /\ innerPolled)
        => (innerState = IF innerHasCbs THEN "ended" ELSE "none")

\* EagerSyncLayer completes inner hooks immediately before returning Ready.
EagerSyncEndsImmediately ==
    (dispatchKind = "EagerSyncLayer") => (innerState = "ended")

\* LazyAsyncLayer and WithParent never start inner hooks before polling.
LazyNeverStartsBeforePoll ==
    (dispatchKind \in {"LazyAsyncLayer", "WithParent"} /\ ~innerPolled)
        => (innerState = "none")

\* Reachability probes (most specific first)
ProbeDispatchDirectBase ==
    ~(site = "onion_resolve" /\ dispatchKind = "DirectBase" /\ phase = "Done")
ProbeDispatchEagerLayer ==
    ~(site = "onion_resolve" /\ dispatchKind = "EagerLayer" /\ phase = "Done")
ProbeDispatchEagerSyncDropUnpolled ==
    ~(site = "onion_resolve" /\ dispatchKind = "EagerSyncLayer"
      /\ phase = "Done" /\ ~innerPolled /\ innerState = "ended")
ProbeDispatchLazyAsyncDropUnpolled ==
    ~(site = "onion_resolve" /\ dispatchKind = "LazyAsyncLayer"
      /\ phase = "Done" /\ ~innerPolled /\ innerState = "none")
ProbeResolveWithParentDropUnpolled ==
    ~(site = "onion_with_parent" /\ phase = "Done" /\ ~innerPolled /\ innerState = "none")
ProbePolledOnionComplete ==
    ~(site = "onion_resolve" /\ dispatchKind = "LazyAsyncLayer"
      /\ phase = "Done" /\ innerPolled /\ innerState = "ended")
ProbeListSyncCompleted ==
    ~(site = "wrapped_list" /\ phase = "Done" /\ ~enteredTail)
ProbeListTailWithDiscardedSlot ==
    ~(site = "wrapped_list" /\ phase = "Done" /\ enteredTail /\ hasDiscarded)
ProbeListSyncCancelled ==
    ~(site = "wrapped_list" /\ phase = "Cancelled" /\ cancelledFrom = "SyncScan")
ProbeListTailCancelled ==
    ~(site = "wrapped_list" /\ phase = "Cancelled" /\ cancelledFrom = "AsyncTail")
ProbeListPollingCancelled ==
    ~(site = "wrapped_list" /\ phase = "Cancelled" /\ cancelledFrom = "Polling")
ProbeListCompletingCancelled ==
    ~(site = "wrapped_list" /\ phase = "Cancelled" /\ cancelledFrom = "Completing")
ProbeWrappedObjectCancelled ==
    ~(site = "wrapped_object" /\ phase = "Cancelled")
ProbeWrappedSingleCancelled ==
    ~(site = "wrapped_single" /\ phase = "Cancelled")
ProbeAbstractListCancelled ==
    ~(site = "abstract_list" /\ phase = "Cancelled")
=============================================================================
