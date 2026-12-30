--------------------------- MODULE ObjectFieldStaging ---------------------------
\* Explicit TLA+ specification of object field staging, detached-field ownership,
\* `ObjectResult`/`ResultSlot` non-null bubbling, and the hybrid Phase-1 -> Phase-2
\* handoff (`HybridCustomQueue` + RAII `Phase1Errors`) in `crates/artemis-core`:
\*   - `src/executor/wrapped.rs`:
\*     `ObjectResult` (`Building` | `Bubbled`), `ResultSlot` (`Active` | `Discarded`)
\*   - `src/executor/fields/`:
\*     `FieldStep`, `BubbleState`, `ObjectBuilder`,
\*     `PendingFieldsPhase`, `PendingFieldsEvent`, `PendingFieldsAction`,
\*     `pending_fields_transition`, `PendingObjectFields`,
\*     `HybridQueuePhase`, `HybridQueueEvent`, `HybridQueueAction`,
\*     `hybrid_queue_transition`, `HybridCustomQueue`,
\*     `HybridExecPhase`, `HybridExecEvent`, `HybridExecAction`,
\*     `hybrid_exec_transition`, `phase2_checks_cancellation`,
\*     `borrowed_checks_cancellation`, `hybrid_borrowed_checks_cancellation`,
\*     `HybridPhase1`, `HybridPhase2`,
\*     `Phase1Errors` (with `Drop` flush),
\*     `HybridStep`, `PendingListDetached`, `fill_pending_slots`,
\*     `finalize_pending_futures`, `finalize_pending_object_results`,
\*     `execute_compiled_fields_borrowed`, `execute_compiled_fields_borrowed_parallel_raw`,
\*     `execute_compiled_fields_hybrid_borrowed_raw`,
\*     `execute_compiled_fields_hybrid_shared_phase2`,
\*     `execute_compiled_fields_hybrid_unique_shared_phase2`,
\*     `execute_compiled_fields_hybrid_phase1`,
\*     `execute_compiled_fields_hybrid_owned_raw`,
\*     `execute_compiled_fields_hybrid_typed_raw`
\*   - `src/executor/complete.rs`:
\*     `finish_detached_item_object`, `run_single_detached_item`, `PureDetachedFuture`
\*   - `src/executor/stream_items.rs`:
\*     `complete_stream_items_inner`, `delegate_field_step`
\*
\* Transition tables mirrored row-for-row in `src/executor/fields/staging.rs`
\* (behaviour tested in `executor::fields::staging::staging_state_tests`):
\*   - `PendingFieldsTransition(p, ev)` <-> `pending_fields_transition` (8/8 pairs)
\*   - `HybridQueueTransition(p, ev)`   <-> `hybrid_queue_transition`   (30/30 pairs)
\*   - `HybridExecTransition(p, ev)`    <-> `hybrid_exec_transition`    (35/35 pairs)
\*
\* The pre-fix model (`ObjectFieldStagingAsIs.tla`, checked before refactoring)
\* violated `NoPhase2WorkWhenCancelled` (OFS-1), `NoLostPhase1Errors` (OFS-2),
\* `NoDiscardedSlotSentinel` (OFS-3), and `NoMapPushAfterBubble` (OFS-4).
EXTENDS Integers

CONSTANTS MaxFields

\* ---------------------------------------------------------------------------
\* Pure transition table 1: pending_fields_transition (8 pairs)
\* ---------------------------------------------------------------------------
PendingFieldsTransition(p, ev) ==
    CASE p = "None"        /\ ev = "PushDetached" -> <<"OneDetached", "StoreOneDetached">>
      [] p = "None"        /\ ev = "PushFuture"   -> <<"OneFuture",   "StoreOneFuture">>
      [] p = "OneDetached" /\ ev = "PushDetached" -> <<"Many",        "PromoteDetachedAndDetached">>
      [] p = "OneDetached" /\ ev = "PushFuture"   -> <<"Many",        "PromoteDetachedAndFuture">>
      [] p = "OneFuture"   /\ ev = "PushDetached" -> <<"Many",        "PromoteFutureAndDetached">>
      [] p = "OneFuture"   /\ ev = "PushFuture"   -> <<"Many",        "PromoteFutureAndFuture">>
      [] p = "Many"        /\ ev = "PushDetached" -> <<"Many",        "AppendDetachedToMany">>
      [] p = "Many"        /\ ev = "PushFuture"   -> <<"Many",        "AppendFutureToMany">>

\* ---------------------------------------------------------------------------
\* Pure transition table 2: hybrid_queue_transition (30 pairs)
\* ---------------------------------------------------------------------------
HybridQueueTransition(p, ev) ==
    CASE p = "Empty" /\ ev = "PushCompact"          -> <<"OneCompact",       "StoreOne">>
      [] p = "Empty" /\ ev = "PushDetached"         -> <<"OneDetached",      "StoreOne">>
      [] p = "Empty"                                -> <<"Empty",            "Invalid">>

      [] p = "OneCompact" /\ ev = "PushCompact"     -> <<"ManyFutures",      "PromoteToManyFutures">>
      [] p = "OneCompact" /\ ev = "PushDetached"    -> <<"ManyWithDetached", "PromoteToManyWithDetached">>
      [] p = "OneCompact" /\ ev = "TakeCompactLast" -> <<"Empty",            "PopOne">>
      [] p = "OneCompact"                           -> <<"OneCompact",       "Invalid">>

      [] p = "OneDetached" /\ ev = "PushCompact"      -> <<"ManyWithDetached", "PromoteToManyWithDetached">>
      [] p = "OneDetached" /\ ev = "PushDetached"     -> <<"ManyWithDetached", "PromoteDetachedAndBoxIncoming">>
      [] p = "OneDetached" /\ ev = "TakeDetachedLast" -> <<"Empty",            "PopOne">>
      [] p = "OneDetached"                            -> <<"OneDetached",      "Invalid">>

      [] p = "ManyFutures" /\ ev = "PushCompact"     -> <<"ManyFutures",      "AppendCompact">>
      [] p = "ManyFutures" /\ ev = "PushDetached"    -> <<"ManyWithDetached", "AttachDetached">>
      [] p = "ManyFutures" /\ ev = "TakeCompactMore" -> <<"ManyFutures",      "PopEntry">>
      [] p = "ManyFutures" /\ ev = "TakeCompactLast" -> <<"Empty",            "PopEntry">>
      [] p = "ManyFutures"                           -> <<"ManyFutures",      "Invalid">>

      [] p = "ManyWithDetached" /\ ev = "PushCompact"      -> <<"ManyWithDetached", "AppendCompact">>
      [] p = "ManyWithDetached" /\ ev = "PushDetached"     -> <<"ManyWithDetached", "BoxAndAppendIncoming">>
      [] p = "ManyWithDetached" /\ ev = "TakeCompactMore"  -> <<"ManyWithDetached", "PopEntry">>
      [] p = "ManyWithDetached" /\ ev = "TakeDetachedMore" -> <<"ManyFutures",      "PopDetached">>
      [] p = "ManyWithDetached" /\ ev = "TakeDetachedLast" -> <<"Empty",            "PopDetached">>
      [] p = "ManyWithDetached"                            -> <<"ManyWithDetached", "Invalid">>

\* ---------------------------------------------------------------------------
\* Pure transition table 3: hybrid_exec_transition (35 pairs)
\* ---------------------------------------------------------------------------
HybridExecTransition(p, ev) ==
    CASE p = "Phase1" /\ ev = "Cancel"          -> <<"Cancelled",  "FlushAndAbortCancelled">>
      [] p = "Phase1" /\ ev = "Phase1FieldDone" -> <<"Phase1",     "ContinuePhase1">>
      [] p = "Phase1" /\ ev = "Phase1Exhausted" -> <<"Phase2",     "EnterPhase2">>
      [] p = "Phase1"                           -> <<"Phase1",     "Invalid">>

      [] p = "Phase2" /\ ev = "Cancel"           -> <<"Cancelled",  "FlushAndAbortCancelled">>
      [] p = "Phase2" /\ ev = "Phase2FieldDone"  -> <<"Phase2",     "ContinuePhase2">>
      [] p = "Phase2" /\ ev = "Phase2AllSync"    -> <<"Done",       "FinalizeSync">>
      [] p = "Phase2" /\ ev = "Phase2HasPending" -> <<"Finalizing", "AwaitPending">>
      [] p = "Phase2"                            -> <<"Phase2",     "Invalid">>

      [] p = "Finalizing" /\ ev = "Cancel"         -> <<"Cancelled", "FlushAndAbortCancelled">>
      [] p = "Finalizing" /\ ev = "PendingSettled" -> <<"Done",      "CompleteObject">>
      [] p = "Finalizing"                          -> <<"Finalizing","Invalid">>

      [] p = "Done"      -> <<"Done",      "Invalid">>
      [] p = "Cancelled" -> <<"Cancelled", "Invalid">>

VARIABLES
    site,               \* "borrowed_parallel" | "hybrid_owned"
    layout,             \* "CustomDefault" | "DefaultCustom" | "CustomCustom"
    execPhase,          \* "Phase1" | "Phase2" | "Finalizing" | "Done" | "Cancelled" | "Unwound"
    idx,                \* 0..MaxFields
    objState,           \* ObjectResult: "Building" | "Bubbled"
    pendingPhase,       \* PendingFieldsPhase: "None" | "OneDetached" | "OneFuture" | "Many"
    pendingOwnedCount,  \* 0..MaxFields (exact count of owned pending fields)
    queuePhase,         \* HybridQueuePhase: "Empty" | "OneCompact" | "OneDetached" | "ManyFutures" | "ManyWithDetached"
    queueCompactRem,    \* 0..MaxFields (remaining compact entries in HybridCustomQueue)
    queueDetIdx,        \* -1 | 0..(MaxFields-1) (field index owning unboxed detached payload in queue)
    hasDiscardedSlot,   \* BOOLEAN (at least one pending field reserved ResultSlot::Discarded)
    mapLen,             \* 0..MaxFields (entries held by the object map; 0 once dropped)
    oobSlotWrite,       \* BOOLEAN (witness: wrote ResultSlot::Discarded or wrote while Bubbled)
    cancelled,          \* BOOLEAN (ctx.is_cancelled())
    cancelledFrom,      \* "None" | "Phase1" | "Phase2" | "Finalizing"
    fieldsRun,          \* 0..(2 * MaxFields) (fields that ran a resolver, coercer, or child selection)
    runAtCancel,        \* 0..(2 * MaxFields) (`fieldsRun` when cancellation latched)
    invalidTrans,       \* BOOLEAN (witness: any pure transition table returned "Invalid")
    producedErrs,       \* 0..MaxFields
    bufferedErrs,       \* 0..MaxFields (inside Phase1Errors, flushed on Drop/abort)
    emittedErrs         \* 0..MaxFields (in ctx.errors)

vars == <<
    site, layout, execPhase, idx, objState, pendingPhase, pendingOwnedCount,
    queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
    mapLen, oobSlotWrite, cancelled, cancelledFrom, fieldsRun, runAtCancel,
    invalidTrans, producedErrs, bufferedErrs, emittedErrs
>>

\* `ObjectResult` / `ObjectBuilder` `push_value` and `reserve_slot`: both append
\* one map entry while Building and are no-ops once Bubbled.
MapPush(obj, len) == IF obj = "Building" THEN len + 1 ELSE len

IsCustom(lay, i) ==
    \/ (lay = "CustomDefault" /\ i = 0)
    \/ (lay = "DefaultCustom" /\ i = 1)
    \/ (lay = "CustomCustom")

Init ==
    /\ site \in {"borrowed_parallel", "hybrid_owned"}
    /\ layout \in IF site = "hybrid_owned"
                  THEN {"CustomDefault", "DefaultCustom", "CustomCustom"}
                  ELSE {"CustomDefault"}
    /\ execPhase = IF site = "hybrid_owned" THEN "Phase1" ELSE "Phase2"
    /\ idx = 0
    /\ objState = "Building"
    /\ pendingPhase = "None"
    /\ pendingOwnedCount = 0
    /\ queuePhase = "Empty"
    /\ queueCompactRem = 0
    /\ queueDetIdx = -1
    /\ hasDiscardedSlot = FALSE
    /\ mapLen = 0
    /\ oobSlotWrite = FALSE
    /\ cancelled = FALSE
    /\ cancelledFrom = "None"
    /\ fieldsRun = 0
    /\ runAtCancel = 0
    /\ invalidTrans = FALSE
    /\ producedErrs = 0
    /\ bufferedErrs = 0
    /\ emittedErrs = 0

\* Hostile environment: cooperative cancellation may latch at any non-terminal point.
TriggerCancel ==
    /\ execPhase \in {"Phase1", "Phase2", "Finalizing"}
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ runAtCancel' = fieldsRun
    /\ UNCHANGED <<
        site, layout, execPhase, idx, objState, pendingPhase, pendingOwnedCount,
        queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
        mapLen, oobSlotWrite, cancelledFrom, fieldsRun,
        invalidTrans, producedErrs, bufferedErrs, emittedErrs
       >>

\* `phase2_checks_cancellation` / `borrowed_checks_cancellation` /
\* `hybrid_borrowed_checks_cancellation`: observe cancellation once on entry
\* (`idx = 0`), then before every field that can run user code (resolver,
\* argument coercion, custom scalar coercer, field hooks), non-`__typename`
\* introspection, or a child selection. Taking a staged outcome or reading/moving
\* an unhooked argument-free built-in leaf runs none of those.
Phase2Checks(runsCode) == idx = 0 \/ runsCode

\* ===========================================================================
\* Site 1: borrowed_parallel (`execute_compiled_fields_borrowed` /
\*         `execute_compiled_fields_borrowed_parallel_raw` /
\*         `execute_compiled_fields_hybrid_borrowed_raw`)
\* ===========================================================================
BorrowedStep(outcome, runsCode) ==
    /\ site = "borrowed_parallel"
    /\ execPhase = "Phase2"
    /\ idx < MaxFields
    /\ IF cancelled /\ Phase2Checks(runsCode) THEN
         /\ execPhase' = "Cancelled"
         /\ cancelledFrom' = "Phase2"
         /\ UNCHANGED <<idx, objState, pendingPhase, pendingOwnedCount,
                        hasDiscardedSlot, mapLen, fieldsRun, runAtCancel>>
       ELSE
         /\ idx' = idx + 1
         /\ fieldsRun' = IF runsCode THEN fieldsRun + 1 ELSE fieldsRun
         /\ IF outcome = "ReadyOk" THEN
              /\ mapLen' = MapPush(objState, mapLen)
              /\ UNCHANGED <<objState, pendingPhase, pendingOwnedCount,
                             hasDiscardedSlot>>
            ELSE IF outcome = "ReadyBubble" THEN
              /\ objState' = "Bubbled"
              /\ mapLen' = 0
              /\ UNCHANGED <<pendingPhase, pendingOwnedCount, hasDiscardedSlot>>
            ELSE IF outcome = "PendingDetached" THEN
              /\ LET tr == PendingFieldsTransition(pendingPhase, "PushDetached") IN
                 /\ pendingPhase' = tr[1]
                 /\ pendingOwnedCount' = pendingOwnedCount + 1
                 /\ hasDiscardedSlot' = (hasDiscardedSlot \/ objState = "Bubbled")
              /\ mapLen' = MapPush(objState, mapLen)
              /\ UNCHANGED objState
            ELSE \* PendingFuture
              /\ LET tr == PendingFieldsTransition(pendingPhase, "PushFuture") IN
                 /\ pendingPhase' = tr[1]
                 /\ pendingOwnedCount' = pendingOwnedCount + 1
                 /\ hasDiscardedSlot' = (hasDiscardedSlot \/ objState = "Bubbled")
              /\ mapLen' = MapPush(objState, mapLen)
              /\ UNCHANGED objState
         /\ UNCHANGED <<execPhase, cancelledFrom, runAtCancel>>
    /\ UNCHANGED <<site, layout, queuePhase, queueCompactRem, queueDetIdx,
                   oobSlotWrite, cancelled, invalidTrans,
                   producedErrs, bufferedErrs, emittedErrs>>

BorrowedFinishScan ==
    /\ site = "borrowed_parallel"
    /\ execPhase = "Phase2"
    /\ idx = MaxFields
    /\ execPhase' = IF pendingPhase = "None" THEN "Done" ELSE "Finalizing"
    /\ UNCHANGED <<site, layout, idx, objState, pendingPhase, pendingOwnedCount,
                   queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
                   mapLen, oobSlotWrite, cancelled, cancelledFrom,
                   fieldsRun, runAtCancel, invalidTrans, producedErrs, bufferedErrs, emittedErrs>>

\* ===========================================================================
\* Site 2: hybrid_owned (`execute_compiled_fields_hybrid_phase1` -> Phase 2 ->
\*         Finalizing, driven by `HybridExecTransition`, `HybridQueueTransition`,
\*         `PendingFieldsTransition`, `ObjectResult`, `ResultSlot`, `Phase1Errors`)
\* ===========================================================================
HybridPhase1Step(outcome, hasErr) ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase1"
    /\ idx < MaxFields
    /\ IF ~IsCustom(layout, idx) THEN
         /\ idx' = idx + 1
         /\ UNCHANGED <<execPhase, objState, queuePhase, queueCompactRem, queueDetIdx,
                        cancelledFrom, fieldsRun, runAtCancel, invalidTrans,
                        producedErrs, bufferedErrs, emittedErrs>>
       ELSE IF cancelled THEN
         /\ LET etr == HybridExecTransition(execPhase, "Cancel") IN
            /\ execPhase' = etr[1]
            /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
         /\ cancelledFrom' = "Phase1"
         \* Phase1Errors::flush_remaining / Drop flushes all buffered errors
         /\ emittedErrs' = emittedErrs + bufferedErrs
         /\ bufferedErrs' = 0
         /\ queuePhase' = "Empty"
         /\ queueCompactRem' = 0
         /\ queueDetIdx' = -1
         /\ UNCHANGED <<idx, objState, fieldsRun, runAtCancel, producedErrs>>
       ELSE
         /\ LET etr == HybridExecTransition(execPhase, "Phase1FieldDone") IN
            /\ execPhase' = etr[1]
            /\ idx' = idx + 1
            /\ fieldsRun' = fieldsRun + 1
            /\ IF hasErr THEN
                 /\ producedErrs' = producedErrs + 1
                 /\ bufferedErrs' = bufferedErrs + 1
               ELSE
                 /\ UNCHANGED <<producedErrs, bufferedErrs>>
            /\ IF outcome = "PendingDetached" THEN
                 LET qtr == HybridQueueTransition(queuePhase, "PushDetached") IN
                 /\ queuePhase' = qtr[1]
                 /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid" \/ qtr[2] = "Invalid")
                 /\ IF qtr[2] = "StoreOne" THEN
                      /\ queueDetIdx' = idx
                      /\ queueCompactRem' = 0
                    ELSE IF qtr[2] = "PromoteToManyWithDetached" THEN
                      /\ queueDetIdx' = idx
                      /\ queueCompactRem' = 1
                    ELSE IF qtr[2] = "AttachDetached" THEN
                      /\ queueDetIdx' = idx
                      /\ UNCHANGED queueCompactRem
                    ELSE \* PromoteDetachedAndBoxIncoming | BoxAndAppendIncoming
                      /\ queueCompactRem' = queueCompactRem + 1
                      /\ UNCHANGED queueDetIdx
                 /\ UNCHANGED objState
               ELSE
                 LET qtr == HybridQueueTransition(queuePhase, "PushCompact") IN
                 /\ queuePhase' = qtr[1]
                 /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid" \/ qtr[2] = "Invalid")
                 /\ queueCompactRem' = queueCompactRem + 1
                 /\ UNCHANGED queueDetIdx
                 /\ objState' = IF outcome = "ReadyBubble" THEN "Bubbled" ELSE objState
            /\ UNCHANGED <<cancelledFrom, runAtCancel, emittedErrs>>
    /\ UNCHANGED <<site, layout, pendingPhase, pendingOwnedCount, hasDiscardedSlot,
                   mapLen, oobSlotWrite, cancelled>>

HybridPhase1ToPhase2 ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase1"
    /\ idx = MaxFields
    /\ LET etr == HybridExecTransition(execPhase, "Phase1Exhausted") IN
       /\ execPhase' = etr[1]
       /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
       /\ idx' = 0
    /\ UNCHANGED <<site, layout, objState, pendingPhase, pendingOwnedCount,
                   queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
                   mapLen, oobSlotWrite, cancelled, cancelledFrom,
                   fieldsRun, runAtCancel, producedErrs, bufferedErrs, emittedErrs>>

HybridPhase2CustomStep(isPendingFuture) ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase2"
    /\ idx < MaxFields
    /\ IsCustom(layout, idx)
    /\ IF cancelled /\ Phase2Checks(FALSE) THEN
         /\ LET etr == HybridExecTransition(execPhase, "Cancel") IN
            /\ execPhase' = etr[1]
            /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
         /\ cancelledFrom' = "Phase2"
         \* Phase1::abort() / Drop flushes all remaining buffered errors!
         /\ emittedErrs' = emittedErrs + bufferedErrs
         /\ bufferedErrs' = 0
         /\ queuePhase' = "Empty"
         /\ queueCompactRem' = 0
         /\ queueDetIdx' = -1
         /\ UNCHANGED <<idx, pendingPhase, pendingOwnedCount, hasDiscardedSlot,
                        mapLen, fieldsRun, runAtCancel>>
       ELSE
         /\ LET etr == HybridExecTransition(execPhase, "Phase2FieldDone")
                isDet == (queueDetIdx = idx)
                qEv == IF isDet THEN
                           IF queueCompactRem > 0 THEN "TakeDetachedMore" ELSE "TakeDetachedLast"
                       ELSE
                           IF queuePhase = "OneCompact" THEN "TakeCompactLast"
                           ELSE IF queuePhase = "ManyFutures" /\ queueCompactRem = 1 THEN "TakeCompactLast"
                           ELSE "TakeCompactMore"
                qtr == HybridQueueTransition(queuePhase, qEv)
            IN
            /\ execPhase' = etr[1]
            /\ queuePhase' = qtr[1]
            /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid" \/ qtr[2] = "Invalid")
            /\ idx' = idx + 1
            /\ IF bufferedErrs > 0 THEN
                 /\ emittedErrs' = emittedErrs + 1
                 /\ bufferedErrs' = bufferedErrs - 1
               ELSE
                 /\ UNCHANGED <<emittedErrs, bufferedErrs>>
            /\ IF isDet THEN
                 /\ queueDetIdx' = -1
                 /\ UNCHANGED queueCompactRem
                 /\ LET ptr == PendingFieldsTransition(pendingPhase, "PushDetached") IN
                    /\ pendingPhase' = ptr[1]
                    /\ pendingOwnedCount' = pendingOwnedCount + 1
                    /\ hasDiscardedSlot' = (hasDiscardedSlot \/ objState = "Bubbled")
               ELSE
                 /\ queueCompactRem' = queueCompactRem - 1
                 /\ UNCHANGED queueDetIdx
                 /\ IF isPendingFuture THEN
                      LET ptr == PendingFieldsTransition(pendingPhase, "PushFuture") IN
                      /\ pendingPhase' = ptr[1]
                      /\ pendingOwnedCount' = pendingOwnedCount + 1
                      /\ hasDiscardedSlot' = (hasDiscardedSlot \/ objState = "Bubbled")
                    ELSE
                      /\ UNCHANGED <<pendingPhase, pendingOwnedCount, hasDiscardedSlot>>
            /\ mapLen' = MapPush(objState, mapLen)
            /\ UNCHANGED <<cancelledFrom, fieldsRun, runAtCancel>>
    /\ UNCHANGED <<site, layout, objState, oobSlotWrite,
                   cancelled, producedErrs>>

HybridPhase2DefaultStep(outcome, runsCode) ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase2"
    /\ idx < MaxFields
    /\ ~IsCustom(layout, idx)
    /\ IF cancelled /\ Phase2Checks(runsCode) THEN
         /\ LET etr == HybridExecTransition(execPhase, "Cancel") IN
            /\ execPhase' = etr[1]
            /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
         /\ cancelledFrom' = "Phase2"
         \* Phase1::abort() / Drop flushes all remaining buffered errors!
         /\ emittedErrs' = emittedErrs + bufferedErrs
         /\ bufferedErrs' = 0
         /\ queuePhase' = "Empty"
         /\ queueCompactRem' = 0
         /\ queueDetIdx' = -1
         /\ UNCHANGED <<idx, objState, pendingPhase, pendingOwnedCount,
                        hasDiscardedSlot, mapLen, fieldsRun, runAtCancel>>
       ELSE
         /\ LET etr == HybridExecTransition(execPhase, "Phase2FieldDone") IN
            /\ execPhase' = etr[1]
            /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
            /\ idx' = idx + 1
            /\ fieldsRun' = IF runsCode THEN fieldsRun + 1 ELSE fieldsRun
            /\ IF outcome = "ReadyBubble" THEN
                 /\ objState' = "Bubbled"
                 /\ mapLen' = 0
                 /\ UNCHANGED <<pendingPhase, pendingOwnedCount, hasDiscardedSlot>>
               ELSE IF outcome = "PendingFuture" THEN
                 /\ LET ptr == PendingFieldsTransition(pendingPhase, "PushFuture") IN
                    /\ pendingPhase' = ptr[1]
                    /\ pendingOwnedCount' = pendingOwnedCount + 1
                    /\ hasDiscardedSlot' = (hasDiscardedSlot \/ objState = "Bubbled")
                 /\ mapLen' = MapPush(objState, mapLen)
                 /\ UNCHANGED objState
               ELSE
                 /\ mapLen' = MapPush(objState, mapLen)
                 /\ UNCHANGED <<objState, pendingPhase, pendingOwnedCount, hasDiscardedSlot>>
            /\ UNCHANGED <<queuePhase, queueCompactRem, queueDetIdx, cancelledFrom, runAtCancel,
                           bufferedErrs, emittedErrs>>
    /\ UNCHANGED <<site, layout, oobSlotWrite, cancelled, producedErrs>>

\* Hostile unwind during Phase 2: Phase1Errors::Drop flushes all buffered errors!
HybridPhase2Unwind ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase2"
    /\ idx < MaxFields
    /\ ~IsCustom(layout, idx)
    /\ execPhase' = "Unwound"
    /\ emittedErrs' = emittedErrs + bufferedErrs
    /\ bufferedErrs' = 0
    /\ queuePhase' = "Empty"
    /\ queueCompactRem' = 0
    /\ queueDetIdx' = -1
    /\ UNCHANGED <<site, layout, idx, objState, pendingPhase, pendingOwnedCount,
                   hasDiscardedSlot, mapLen, oobSlotWrite, cancelled,
                   cancelledFrom, fieldsRun, runAtCancel, invalidTrans, producedErrs>>

HybridPhase2Finish ==
    /\ site = "hybrid_owned"
    /\ execPhase = "Phase2"
    /\ idx = MaxFields
    /\ LET ev == IF pendingPhase = "None" THEN "Phase2AllSync" ELSE "Phase2HasPending"
           etr == HybridExecTransition(execPhase, ev)
       IN
       /\ execPhase' = etr[1]
       /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
    /\ UNCHANGED <<site, layout, idx, objState, pendingPhase, pendingOwnedCount,
                   queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
                   mapLen, oobSlotWrite, cancelled, cancelledFrom,
                   fieldsRun, runAtCancel, producedErrs, bufferedErrs, emittedErrs>>

\* ---- Finalization (`finalize_pending_object_results` / `fill_pending_slots`)
\* ObjectResult::set_slot only writes when (Building, Active); Discarded or
\* Bubbled never performs an OOB write.
FinalizeSettle(pendingBubbled) ==
    /\ execPhase = "Finalizing"
    /\ IF cancelled THEN
         /\ IF site = "hybrid_owned" THEN
              LET etr == HybridExecTransition(execPhase, "Cancel") IN
              /\ execPhase' = etr[1]
              /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
            ELSE
              /\ execPhase' = "Cancelled"
              /\ UNCHANGED invalidTrans
         /\ cancelledFrom' = "Finalizing"
         /\ UNCHANGED <<objState, mapLen, oobSlotWrite>>
       ELSE
         /\ IF site = "hybrid_owned" THEN
              LET etr == HybridExecTransition(execPhase, "PendingSettled") IN
              /\ execPhase' = etr[1]
              /\ invalidTrans' = (invalidTrans \/ etr[2] = "Invalid")
            ELSE
              /\ execPhase' = "Done"
              /\ UNCHANGED invalidTrans
         /\ cancelledFrom' = cancelledFrom
         /\ objState' = IF pendingBubbled THEN "Bubbled" ELSE objState
         /\ mapLen' = IF pendingBubbled THEN 0 ELSE mapLen
         /\ oobSlotWrite' = (oobSlotWrite \/ (objState = "Building" /\ hasDiscardedSlot))
    /\ UNCHANGED <<site, layout, idx, pendingPhase, pendingOwnedCount,
                   queuePhase, queueCompactRem, queueDetIdx, hasDiscardedSlot,
                   cancelled, fieldsRun, runAtCancel,
                   producedErrs, bufferedErrs, emittedErrs>>

Terminated ==
    /\ execPhase \in {"Done", "Cancelled", "Unwound"}
    /\ UNCHANGED vars

Next ==
    \/ TriggerCancel
    \/ BorrowedStep("ReadyOk", FALSE)
    \/ BorrowedStep("ReadyOk", TRUE)
    \/ BorrowedStep("ReadyBubble", FALSE)
    \/ BorrowedStep("ReadyBubble", TRUE)
    \/ BorrowedStep("PendingDetached", TRUE)
    \/ BorrowedStep("PendingFuture", TRUE)
    \/ BorrowedFinishScan
    \/ HybridPhase1Step("ReadyOk", FALSE)
    \/ HybridPhase1Step("ReadyOk", TRUE)
    \/ HybridPhase1Step("ReadyBubble", TRUE)
    \/ HybridPhase1Step("PendingDetached", FALSE)
    \/ HybridPhase1Step("PendingFuture", FALSE)
    \/ HybridPhase1ToPhase2
    \/ HybridPhase2CustomStep(FALSE)
    \/ HybridPhase2CustomStep(TRUE)
    \/ HybridPhase2DefaultStep("ReadyOk", FALSE)
    \/ HybridPhase2DefaultStep("ReadyOk", TRUE)
    \/ HybridPhase2DefaultStep("ReadyBubble", FALSE)
    \/ HybridPhase2DefaultStep("ReadyBubble", TRUE)
    \/ HybridPhase2DefaultStep("PendingFuture", TRUE)
    \/ HybridPhase2Unwind
    \/ HybridPhase2Finish
    \/ FinalizeSettle(FALSE)
    \/ FinalizeSettle(TRUE)
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

TypeOK ==
    /\ site \in {"borrowed_parallel", "hybrid_owned"}
    /\ layout \in {"CustomDefault", "DefaultCustom", "CustomCustom"}
    /\ execPhase \in {"Phase1", "Phase2", "Finalizing", "Done", "Cancelled", "Unwound"}
    /\ idx \in 0..MaxFields
    /\ objState \in {"Building", "Bubbled"}
    /\ pendingPhase \in {"None", "OneDetached", "OneFuture", "Many"}
    /\ pendingOwnedCount \in 0..MaxFields
    /\ queuePhase \in {"Empty", "OneCompact", "OneDetached", "ManyFutures", "ManyWithDetached"}
    /\ queueCompactRem \in 0..MaxFields
    /\ queueDetIdx \in -1..(MaxFields - 1)
    /\ hasDiscardedSlot \in BOOLEAN
    /\ mapLen \in 0..MaxFields
    /\ oobSlotWrite \in BOOLEAN
    /\ cancelled \in BOOLEAN
    /\ cancelledFrom \in {"None", "Phase1", "Phase2", "Finalizing"}
    /\ fieldsRun \in 0..(2 * MaxFields)
    /\ runAtCancel \in 0..(2 * MaxFields)
    /\ invalidTrans \in BOOLEAN
    /\ producedErrs \in 0..MaxFields
    /\ bufferedErrs \in 0..MaxFields
    /\ emittedErrs \in 0..MaxFields

\* Every pure transition table invocation is valid.
NoInvalidTransition == ~invalidTrans

\* OFS-1: No resolver, coercer, or child selection runs once cooperative
\* cancellation has latched: their count stays frozen at its value at that point.
NoPhase2WorkWhenCancelled == cancelled => fieldsRun = runAtCancel

\* OFS-2: On every terminal state (Done, Cancelled, Unwound), all Phase-1 errors
\* have been flushed to ctx.errors (zero lost errors, zero remaining buffered).
NoLostPhase1Errors ==
    /\ (bufferedErrs + emittedErrs = producedErrs)
    /\ (execPhase \in {"Done", "Cancelled", "Unwound"}) =>
         (bufferedErrs = 0 /\ emittedErrs = producedErrs)

\* OFS-3: ResultSlot::Discarded is only ever issued for an ObjectResult::Bubbled
\* object, and ObjectResult::set_slot never performs an OOB write.
DiscardedOnlyWhenBubbled ==
    /\ (hasDiscardedSlot => objState = "Bubbled")
    /\ ~oobSlotWrite

\* OFS-4: Once ObjectResult transitions to Bubbled its map is dropped and no entry
\* is pushed again.
NoMapPushAfterBubble == (objState = "Bubbled") => (mapLen = 0)

\* While Building, every scanned field owns exactly one map entry, so the slot
\* reserved for field `i` is entry `i`.
MapLenMatchesScan ==
    objState = "Building" =>
        /\ (execPhase = "Phase1" => mapLen = 0)
        /\ (execPhase \in {"Phase2", "Finalizing", "Done"} => mapLen = idx)

\* Structural alignment: PendingObjectFields phase matches owned pending count.
PendingPhaseMatchesCount ==
    /\ (pendingPhase = "None")        <=> (pendingOwnedCount = 0)
    /\ (pendingPhase \in {"OneDetached", "OneFuture"}) <=> (pendingOwnedCount = 1)
    /\ (pendingPhase = "Many")        <=> (pendingOwnedCount >= 2)

\* Structural alignment: HybridCustomQueue phase matches detached payload & count.
QueuePhaseMatchesPayload ==
    /\ (queuePhase = "Empty")            <=> (queueCompactRem = 0 /\ queueDetIdx = -1)
    /\ (queuePhase = "OneCompact")       =>  (queueCompactRem = 1 /\ queueDetIdx = -1)
    /\ (queuePhase = "OneDetached")      =>  (queueCompactRem = 0 /\ queueDetIdx >= 0)
    /\ (queuePhase = "ManyFutures")      =>  (queueCompactRem >= 1 /\ queueDetIdx = -1)
    /\ (queuePhase = "ManyWithDetached") =>  (queueDetIdx >= 0)

\* When hybrid execution finishes Phase 2 (Finalizing or Done), the Phase-1 queue
\* and Phase1Errors buffer are completely drained.
QueueDrainedAfterPhase2 ==
    (site = "hybrid_owned" /\ execPhase \in {"Finalizing", "Done"}) =>
        (queuePhase = "Empty" /\ bufferedErrs = 0)

\* ---------------------------------------------------------------------------
\* Reachability probes (most specific first)
\* ---------------------------------------------------------------------------
ProbeBorrowedOneDetachedBubbled ==
    ~(site = "borrowed_parallel" /\ execPhase = "Done"
      /\ pendingPhase = "OneDetached" /\ hasDiscardedSlot)
ProbeBorrowedManyPending ==
    ~(site = "borrowed_parallel" /\ execPhase = "Done" /\ pendingPhase = "Many")
ProbeBorrowedCancelled ==
    ~(site = "borrowed_parallel" /\ execPhase = "Cancelled" /\ cancelledFrom = "Phase2")
ProbeHybridManyWithDetachedPromoted ==
    ~(site = "hybrid_owned" /\ queuePhase = "ManyWithDetached" /\ queueCompactRem >= 1)
ProbeHybridOneDetachedBubbled ==
    ~(site = "hybrid_owned" /\ execPhase = "Done"
      /\ pendingPhase = "OneDetached" /\ hasDiscardedSlot)
ProbeHybridOneDetachedActive ==
    ~(site = "hybrid_owned" /\ execPhase = "Done"
      /\ pendingPhase = "OneDetached" /\ ~hasDiscardedSlot)
ProbeHybridManyPendingDone ==
    ~(site = "hybrid_owned" /\ execPhase = "Done" /\ pendingPhase = "Many")
ProbeHybridPhase1CancelledWithErrors ==
    ~(site = "hybrid_owned" /\ execPhase = "Cancelled"
      /\ cancelledFrom = "Phase1" /\ producedErrs > 0 /\ emittedErrs = producedErrs)
ProbeHybridPhase2CancelledWithErrors ==
    ~(site = "hybrid_owned" /\ execPhase = "Cancelled"
      /\ cancelledFrom = "Phase2" /\ producedErrs > 0 /\ emittedErrs = producedErrs)
ProbeHybridFinalizingCancelled ==
    ~(site = "hybrid_owned" /\ execPhase = "Cancelled" /\ cancelledFrom = "Finalizing")
ProbeHybridPhase2UnwoundWithErrors ==
    ~(site = "hybrid_owned" /\ execPhase = "Unwound" /\ producedErrs > 0 /\ emittedErrs = producedErrs)
ProbeHybridSyncDone ==
    ~(site = "hybrid_owned" /\ execPhase = "Done" /\ pendingPhase = "None")
=============================================================================
