--------------------------- MODULE WrappedFieldAsIs ---------------------------
\* As-is TLA+ model of the field-wrapper onion chain, deferred `on_field_end`,
\* and wrapped object/list sync-to-async execution in `crates/artemis-core`
\* BEFORE the explicit-state refactor:
\*   - `crates/artemis-core/src/instrumentation/mod.rs` (`NextField::resolve`
\*     at :2005-2023, `NextField::resolve_with_parent` at :2041-2077)
\*   - `crates/artemis-core/src/instrumentation/runners.rs` (`DeferredFieldEnds`
\*     at :803-864, `run_field_layer_split` at :878-1042, `run_field_layer_root`
\*     at :1048-1069, `run_field_layer` at :1073-1114)
\*   - `crates/artemis-core/src/executor/wrapped.rs` (`execute_compiled_fields_wrapped`
\*     at :428-662, `finish_wrapped_list_async_tail` at :1048-1348,
\*     `execute_list_objects_wrapped` at :1360-1635, `execute_field_wrapped`
\*     at :1720-1823)
\*   - `crates/artemis-core/src/executor/complete.rs` (`complete_abstract_list_step`
\*     at :1350-1622)
\*
\* Kept as evidence of confirmed bugs:
\*   - WF-1 (`NoUnpolledInnerStartLeak`): `NextField::resolve` (:2005-2023)
\*     calls `run_field_layer` (:1073-1114) eagerly, invoking inner
\*     `on_field_start` hooks before returning `ResolveFuture::Pending`. If the
\*     outer `FieldWrapper` short-circuits / drops that `ResolveFuture` without
\*     ever polling it and returns a fallback value, inner `on_field_start` ran
\*     without a matching `on_field_end` even though the field and request
\*     completed normally (contrast `NextField::resolve_with_parent` at
\*     :2060-2076, which defers `run_field_layer` until first poll).
\*   - WF-2 (`NoWrappedListSyncWorkWhenCancelled`): `execute_list_objects_wrapped`
\*     (:1430-1616) never checks `ctx.is_cancelled()` in its item or field loops,
\*     continuing to invoke `FieldWrapper`, `on_field_start`, and resolvers after
\*     timeout expiry.
\*   - WF-3 (`NoWrappedListTailWorkWhenCancelled`): `finish_wrapped_list_async_tail`
\*     (:1095-1267) never checks `ctx.is_cancelled()` in its tail item or field
\*     loops, continuing to invoke `FieldWrapper`, `on_field_start`, and resolvers
\*     for all remaining items after timeout expiry.
\*   - WF-4 (`NoWrappedSingleWorkWhenCancelled`, `NoAbstractListWorkWhenCancelled`):
\*     `execute_field_wrapped` (:1746) does not check `ctx.is_cancelled()` on
\*     poll before `run_field_layer_root`, and `complete_abstract_list_step`
\*     (:1369, :1493) omits `ctx.is_cancelled()` in both its Owned and Borrowed
\*     list loops.
EXTENDS Naturals

CONSTANTS MaxItems,   \* list length bound (2)
          MaxFields   \* fields per object bound (2)

VARIABLES
    site,            \* "onion_resolve" | "onion_with_parent" | "wrapped_object"
                     \* | "wrapped_list" | "wrapped_single" | "abstract_list"
    phase,           \* onion: "Init" | "InOuterWrap" | "HaveInnerFut" | "InnerPolled" | "Done"
                     \* exec:  "Init" | "Scan" | "AsyncTail" | "Polling" | "Done" | "Cancelled"
    outerState,      \* "none" | "started" | "ended"
    innerState,      \* "none" | "started" | "ended"
    innerPolled,     \* OuterWrap polled the ResolveFuture returned by NextField
    itemIdx,         \* current item index: 0..MaxItems
    fieldIdx,        \* current field index: 0..MaxFields
    cancelled,       \* ctx.is_cancelled() (deadline passed)
    workSite,        \* "none" | "wrapped_list_sync" | "wrapped_list_tail"
                     \* | "wrapped_single" | "abstract_list"
    itemBubbled,     \* current object / item bubbled non-null error
    hasDiscarded,    \* at least one pending field registered with DISCARDED_SLOT
    pendingCount     \* number of pending resolves queued

vars == <<site, phase, outerState, innerState, innerPolled,
          itemIdx, fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
          pendingCount>>

Init ==
    /\ site \in {"onion_resolve", "onion_with_parent", "wrapped_object",
                 "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase = "Init"
    /\ outerState = "none"
    /\ innerState = "none"
    /\ innerPolled = FALSE
    /\ itemIdx = 0
    /\ fieldIdx = 0
    /\ cancelled \in BOOLEAN
    /\ workSite = "none"
    /\ itemBubbled = FALSE
    /\ hasDiscarded = FALSE
    /\ pendingCount = 0

\* ===========================================================================
\* Subsystem A: Field-wrapper onion chain (runners.rs:878-1114, mod.rs:2005-2077)
\* ===========================================================================

\* run_field_layer_root (runners.rs:1048): runs OuterObs::on_field_start,
\* then enters OuterWrap::wrap_field(ctx, next) (runners.rs:974-994).
OnionEnterOuter ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "Init"
    /\ outerState' = "started"
    /\ phase' = "InOuterWrap"
    /\ UNCHANGED <<site, innerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

\* OuterWrap short-circuits without calling NextField at all.
OnionShortCircuitBeforeNext ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "InOuterWrap"
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, innerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

\* OuterWrap calls NextField::resolve(ctx) (mod.rs:2005-2023) ->
\* run_field_layer (runners.rs:1073-1114) -> run_field_layer_split (runners.rs:878-1042).
\* AS-IS: eagerly runs InnerObs::on_field_start BEFORE returning ResolveFuture!
\*   - innerSync = TRUE  -> Ready, runs InnerObs::on_field_end immediately.
\*   - innerSync = FALSE -> Pending, attaches DeferredFieldEnds via .map().
OnionCallNextResolve(isSync) ==
    /\ site = "onion_resolve"
    /\ phase = "InOuterWrap"
    /\ innerState' = IF isSync THEN "ended" ELSE "started"
    /\ phase' = "HaveInnerFut"
    /\ UNCHANGED <<site, outerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

\* OuterWrap calls NextField::resolve_with_parent(ctx, parent) (mod.rs:2041-2077).
\* AS-IS: wraps run_field_layer inside Box::pin(async move { ... }), so inner
\* on_field_start does NOT run until first poll.
OnionCallNextResolveWithParent ==
    /\ site = "onion_with_parent"
    /\ phase = "InOuterWrap"
    /\ phase' = "HaveInnerFut"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, cancelled, workSite, itemBubbled,
                   hasDiscarded, pendingCount>>

\* OuterWrap drops the unpolled ResolveFuture and returns a fallback value.
\* OuterObs::on_field_end runs; any deferred inner ends are dropped!
\* WF-1: on site = "onion_resolve" /\ ~isSync, innerState stays "started"!
OnionDropUnpolledAndFallback ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "HaveInnerFut"
    /\ ~innerPolled
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, innerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

\* OuterWrap polls the inner ResolveFuture to completion (normal await path).
OnionPollInnerToCompletion ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "HaveInnerFut"
    /\ innerPolled' = TRUE
    /\ innerState' = "ended"
    /\ phase' = "InnerPolled"
    /\ UNCHANGED <<site, outerState, itemIdx, fieldIdx, cancelled,
                   workSite, itemBubbled, hasDiscarded, pendingCount>>

\* OuterWrap returns the awaited result; run_field_layer_root finishes OuterObs.
OnionFinishAfterInner ==
    /\ site \in {"onion_resolve", "onion_with_parent"}
    /\ phase = "InnerPolled"
    /\ outerState' = "ended"
    /\ phase' = "Done"
    /\ UNCHANGED <<site, innerState, innerPolled, itemIdx,
                   fieldIdx, cancelled, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

\* ===========================================================================
\* Subsystem B: Executor wrapped loops, sync->async tail, and cancellation
\* ===========================================================================

\* Cooperative timeout deadline expires while scanning items/fields.
ExecCancelFires ==
    /\ site \in {"wrapped_object", "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase \in {"Init", "Scan", "AsyncTail"}
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<site, phase, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, workSite, itemBubbled, hasDiscarded,
                   pendingCount>>

ExecStartScan ==
    /\ site \in {"wrapped_object", "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase = "Init"
    /\ phase' = "Scan"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, cancelled, workSite, itemBubbled,
                   hasDiscarded, pendingCount>>

\* ---- wrapped_object: execute_compiled_fields_wrapped (wrapped.rs:462-590) ----
\* Line 463 checks `if ctx.is_cancelled() { return Err(NullBubble); }`.
WrappedObjectStep(outcome) ==
    /\ site = "wrapped_object"
    /\ phase = "Scan"
    /\ fieldIdx < MaxFields
    /\ IF cancelled
       THEN /\ phase' = "Cancelled"
            /\ UNCHANGED <<fieldIdx, itemBubbled, hasDiscarded, pendingCount>>
       ELSE /\ fieldIdx' = fieldIdx + 1
            /\ IF outcome = "ReadyBubble"
               THEN /\ itemBubbled' = TRUE
                    /\ UNCHANGED <<hasDiscarded, pendingCount>>
               ELSE IF outcome = "Pending"
                    THEN /\ pendingCount' = pendingCount + 1
                         /\ hasDiscarded' = (hasDiscarded \/ itemBubbled)
                         /\ UNCHANGED itemBubbled
                    ELSE UNCHANGED <<itemBubbled, hasDiscarded, pendingCount>>
            /\ UNCHANGED phase
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, cancelled, workSite>>

WrappedObjectFinishScan ==
    /\ site = "wrapped_object"
    /\ phase = "Scan"
    /\ fieldIdx = MaxFields
    /\ phase' = IF pendingCount > 0 THEN "Polling" ELSE "Done"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, cancelled, workSite, itemBubbled,
                   hasDiscarded, pendingCount>>

\* ---- wrapped_list: execute_list_objects_wrapped (wrapped.rs:1430-1616) ----
\* AS-IS BUG (WF-2): NO `ctx.is_cancelled()` check in item or field loop!
WrappedListSyncStep(outcome) ==
    /\ site = "wrapped_list"
    /\ phase = "Scan"
    /\ itemIdx < MaxItems
    /\ fieldIdx < MaxFields
    /\ workSite' = IF cancelled /\ workSite = "none" THEN "wrapped_list_sync" ELSE workSite
    /\ IF outcome = "Pending"
       THEN \* Transition to finish_wrapped_list_async_tail (wrapped.rs:1555-1604)
            /\ phase' = "AsyncTail"
            /\ pendingCount' = pendingCount + 1
            /\ hasDiscarded' = (hasDiscarded \/ itemBubbled)
            /\ fieldIdx' = fieldIdx + 1
            /\ UNCHANGED itemBubbled
       ELSE /\ IF outcome = "ReadyBubble"
               THEN itemBubbled' = TRUE
               ELSE UNCHANGED itemBubbled
            /\ fieldIdx' = fieldIdx + 1
            /\ UNCHANGED <<phase, hasDiscarded, pendingCount>>
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, cancelled>>

WrappedListSyncNextItem ==
    /\ site = "wrapped_list"
    /\ phase = "Scan"
    /\ itemIdx < MaxItems
    /\ fieldIdx = MaxFields
    /\ itemIdx' = itemIdx + 1
    /\ fieldIdx' = 0
    /\ itemBubbled' = FALSE
    /\ phase' = IF itemIdx + 1 = MaxItems THEN "Done" ELSE "Scan"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   cancelled, workSite, hasDiscarded, pendingCount>>

\* ---- wrapped_list tail: finish_wrapped_list_async_tail (wrapped.rs:1095-1267) ----
\* AS-IS BUG (WF-3): NO `ctx.is_cancelled()` check in tail item or field loop!
WrappedListTailStep(outcome) ==
    /\ site = "wrapped_list"
    /\ phase = "AsyncTail"
    /\ itemIdx < MaxItems
    /\ fieldIdx < MaxFields
    /\ workSite' = IF cancelled /\ workSite = "none" THEN "wrapped_list_tail" ELSE workSite
    /\ fieldIdx' = fieldIdx + 1
    /\ IF outcome = "ReadyBubble"
       THEN /\ itemBubbled' = TRUE
            /\ UNCHANGED <<hasDiscarded, pendingCount>>
       ELSE IF outcome = "Pending"
            THEN /\ pendingCount' = pendingCount + 1
                 /\ hasDiscarded' = (hasDiscarded \/ itemBubbled)
                 /\ UNCHANGED itemBubbled
            ELSE UNCHANGED <<itemBubbled, hasDiscarded, pendingCount>>
    /\ UNCHANGED <<site, phase, outerState, innerState, innerPolled,
                   itemIdx, cancelled>>

WrappedListTailNextItem ==
    /\ site = "wrapped_list"
    /\ phase = "AsyncTail"
    /\ itemIdx < MaxItems
    /\ fieldIdx = MaxFields
    /\ itemIdx' = itemIdx + 1
    /\ fieldIdx' = 0
    /\ itemBubbled' = FALSE
    /\ phase' = IF itemIdx + 1 = MaxItems THEN "Polling" ELSE "AsyncTail"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   cancelled, workSite, hasDiscarded, pendingCount>>

\* ---- wrapped_single: execute_field_wrapped (wrapped.rs:1746-1822) ----
\* AS-IS BUG (WF-4a): async move does not check `ctx.is_cancelled()` before
\* calling `run_field_layer_root`.
WrappedSinglePoll ==
    /\ site = "wrapped_single"
    /\ phase = "Scan"
    /\ workSite' = IF cancelled /\ workSite = "none" THEN "wrapped_single" ELSE workSite
    /\ phase' = "Done"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, cancelled, itemBubbled, hasDiscarded,
                   pendingCount>>

\* ---- abstract_list: complete_abstract_list_step (complete.rs:1369, 1493) ----
\* AS-IS BUG (WF-4b): neither Owned nor Borrowed loop checks `ctx.is_cancelled()`.
AbstractListStep ==
    /\ site = "abstract_list"
    /\ phase = "Scan"
    /\ itemIdx < MaxItems
    /\ workSite' = IF cancelled /\ workSite = "none" THEN "abstract_list" ELSE workSite
    /\ itemIdx' = itemIdx + 1
    /\ phase' = IF itemIdx + 1 = MaxItems THEN "Done" ELSE "Scan"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   fieldIdx, cancelled, itemBubbled, hasDiscarded, pendingCount>>

\* Poll pending resolves & apply outcomes (wrapped.rs:253-292, 360-417, 945-1020).
ExecFinishPolling ==
    /\ site \in {"wrapped_object", "wrapped_list"}
    /\ phase = "Polling"
    /\ pendingCount' = 0
    /\ phase' = "Done"
    /\ UNCHANGED <<site, outerState, innerState, innerPolled,
                   itemIdx, fieldIdx, cancelled, workSite, itemBubbled,
                   hasDiscarded>>

Terminated ==
    /\ phase \in {"Done", "Cancelled"}
    /\ UNCHANGED vars

Next ==
    \/ OnionEnterOuter
    \/ OnionShortCircuitBeforeNext
    \/ OnionCallNextResolve(TRUE)
    \/ OnionCallNextResolve(FALSE)
    \/ OnionCallNextResolveWithParent
    \/ OnionDropUnpolledAndFallback
    \/ OnionPollInnerToCompletion
    \/ OnionFinishAfterInner
    \/ ExecCancelFires
    \/ ExecStartScan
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
    \/ WrappedSinglePoll
    \/ AbstractListStep
    \/ ExecFinishPolling
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

TypeOK ==
    /\ site \in {"onion_resolve", "onion_with_parent", "wrapped_object",
                 "wrapped_list", "wrapped_single", "abstract_list"}
    /\ phase \in {"Init", "InOuterWrap", "HaveInnerFut", "InnerPolled",
                  "Scan", "AsyncTail", "Polling", "Done", "Cancelled"}
    /\ outerState \in {"none", "started", "ended"}
    /\ innerState \in {"none", "started", "ended"}
    /\ innerPolled \in BOOLEAN
    /\ itemIdx \in 0..MaxItems
    /\ fieldIdx \in 0..MaxFields
    /\ cancelled \in BOOLEAN
    /\ workSite \in {"none", "wrapped_list_sync", "wrapped_list_tail",
                     "wrapped_single", "abstract_list"}
    /\ itemBubbled \in BOOLEAN
    /\ hasDiscarded \in BOOLEAN
    /\ pendingCount \in 0..4

\* WF-1: When a field completes normally and an inner NextField future was
\* never polled, inner on_field_start must never be left unpaired (started
\* without matching on_field_end).
NoUnpolledInnerStartLeak ==
    /\ ~(site = "onion_resolve" /\ phase = "Done" /\ ~innerPolled /\ innerState = "started")
    /\ ~(site = "onion_with_parent" /\ phase = "Done" /\ ~innerPolled /\ innerState = "started")

\* WF-2: execute_list_objects_wrapped must not invoke wrappers/hooks/resolvers
\* after ctx.is_cancelled().
NoWrappedListSyncWorkWhenCancelled ==
    workSite # "wrapped_list_sync"

\* WF-3: finish_wrapped_list_async_tail must not invoke wrappers/hooks/resolvers
\* after ctx.is_cancelled().
NoWrappedListTailWorkWhenCancelled ==
    workSite # "wrapped_list_tail"

\* WF-4a: execute_field_wrapped must not invoke wrappers/hooks/resolvers after
\* ctx.is_cancelled().
NoWrappedSingleWorkWhenCancelled ==
    workSite # "wrapped_single"

\* WF-4b: complete_abstract_list_step must not resolve items after
\* ctx.is_cancelled().
NoAbstractListWorkWhenCancelled ==
    workSite # "abstract_list"

\* Outer on_field_start / on_field_end are always paired when field completes.
OuterHooksPairedOnCompletion ==
    /\ ~(site = "onion_resolve" /\ phase = "Done" /\ outerState # "ended")
    /\ ~(site = "onion_with_parent" /\ phase = "Done" /\ outerState # "ended")

\* Reachability probes (most specific first)
ProbeResolveWithParentDropUnpolled ==
    ~(site = "onion_with_parent" /\ phase = "Done" /\ ~innerPolled /\ innerState = "none")
ProbePolledOnionComplete ==
    ~(site = "onion_resolve" /\ phase = "Done" /\ innerPolled /\ innerState = "ended")
ProbeWrappedListTailDone ==
    ~(site = "wrapped_list" /\ phase = "Done" /\ hasDiscarded /\ workSite = "none")
ProbeWrappedObjectCancelled ==
    ~(site = "wrapped_object" /\ phase = "Cancelled")
=============================================================================
