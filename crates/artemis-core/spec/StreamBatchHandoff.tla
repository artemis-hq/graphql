---------------------- MODULE StreamBatchHandoff ----------------------
\* Explicit single-owner state machine for the `StreamRecord` / `(BatchEnd,
\* Vec<NewRecord>)` handoff across `run_execute_chain(...).await` in
\* `run_stream_batch_instrumented` (`crates/artemis-core/src/incremental/exec.rs`):
\*   - `StreamBatchHandoffPhase`, `StreamBatchHandoffEvent`,
\*     `StreamBatchHandoffAction`
\*   - `stream_batch_handoff_transition` (16-pair table over
\*     `(StreamBatchHandoffPhase, StreamBatchHandoffEvent)`)
\*   - `StreamBatchHandoff` (`Pending(Box<StreamRecord>) | Running(StreamSourceKind)
\*     | Completed { end, records } | Collected`, with `Drop` driving `OuterDrop`)
\*   - `stream_batch_transition` (`WrapShortCircuit` / `WrapCancelled` ->
\*     `FinishExhausted`)
EXTENDS FiniteSets

SourceKinds == {"Empty", "Sync", "SyncScoped", "Async"}

CanSuspend(sk) == sk \in {"Sync", "SyncScoped", "Async"}

BodyEndsFor(sk) ==
    IF sk = "Empty" THEN {"Exhausted"}
    ELSE IF sk \in {"Sync", "SyncScoped"} THEN {"Exhausted", "Failed"}
    ELSE {"More", "Exhausted", "Failed"}

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE 1: stream_batch_handoff_transition (exec.rs)
\* Exact 16-pair table over (StreamBatchHandoffPhase, StreamBatchHandoffEvent).
\* Returns [phase |-> "Invalid", action |-> "Invalid"] for impossible pairs
\* (Rust returns None).
\* ---------------------------------------------------------------------------
HandoffTransition(p, ev) ==
    IF p = "Pending" THEN
        IF ev = "BodyStart" THEN [phase |-> "Running", action |-> "TakeRecord"]
        ELSE IF ev = "Collect" THEN [phase |-> "Collected", action |-> "CollectShortCircuited"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "Running" THEN
        IF ev = "BodyFinish" THEN [phase |-> "Completed", action |-> "StoreCompletion"]
        ELSE IF ev = "Collect" THEN [phase |-> "Collected", action |-> "CollectCancelled"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "Completed" THEN
        IF ev = "Collect" THEN [phase |-> "Collected", action |-> "CollectCompleted"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE
        [phase |-> "Invalid", action |-> "Invalid"]

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE 2: stream_batch_transition (wrap abort subset)
\* Matches `BatchTransition(srcKind, ev)` in `StreamLocal.tla`.
\* ---------------------------------------------------------------------------
WrapAbortBatchOutcome(sk, ev) ==
    IF sk \in SourceKinds /\ ev \in {"WrapShortCircuit", "WrapCancelled"}
    THEN "FinishExhausted"
    ELSE "Invalid"

VARIABLES
    \* Immutable test-case configuration chosen in Init
    sourceKind,       \* "Empty" | "Sync" | "SyncScoped" | "Async"
    \* Explicit `StreamBatchHandoff` state
    handoffPhase,     \* "Pending" | "Running" | "Completed" | "Collected" | "Invalid"
    runningKind,      \* "None" | SourceKinds (carried in `Running(StreamSourceKind)`)
    completedEnd,     \* "None" | "More" | "Exhausted" | "Failed"
    completedRecords, \* BOOLEAN
    lastAction,       \* "None" | "TakeRecord" | "StoreCompletion" | "CollectShortCircuited"
                      \* | "CollectCancelled" | "CollectCompleted" | "DropOwned" | "Invalid"
    lastBatchOutcome, \* "None" | "FinishExhausted" | "Invalid"
    \* Execution / wrapper environment state
    pc,               \* "Enter" | "WrapAsync" | "BodyPending" | "WrapAfterBody"
                      \* | "Collect" | "Done" | "OuterDropped"
    innerCalled,      \* BOOLEAN
    bodyCompleted,    \* BOOLEAN
    bodyEnd,          \* "None" | "More" | "Exhausted" | "Failed"
    bodyHasRecords,   \* BOOLEAN
    wrapAborted,      \* "None" | "ShortCircuit" | "Cancelled" | "CaughtUnwind"
    \* Delivered output to `publisher.rs::stream_done`
    deliveredEnd,     \* "None" | "More" | "Exhausted" | "Failed"
    deliveredRecords, \* BOOLEAN
    \* Ghost single-owner tracker for `StreamRecord` / `ItemStream`
    recordOwner       \* "Pending" | "Body" | "Completed" | "Publisher" | "Dropped"

vars == <<
    sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
    lastAction, lastBatchOutcome, pc, innerCalled, bodyCompleted, bodyEnd,
    bodyHasRecords, wrapAborted, deliveredEnd, deliveredRecords, recordOwner
>>

TypeOK ==
    /\ sourceKind \in SourceKinds
    /\ handoffPhase \in {"Pending", "Running", "Completed", "Collected", "Invalid"}
    /\ runningKind \in ({"None"} \cup SourceKinds)
    /\ completedEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ completedRecords \in BOOLEAN
    /\ lastAction \in {"None", "TakeRecord", "StoreCompletion",
                       "CollectShortCircuited", "CollectCancelled",
                       "CollectCompleted", "DropOwned", "Invalid"}
    /\ lastBatchOutcome \in {"None", "FinishExhausted", "Invalid"}
    /\ pc \in {"Enter", "WrapAsync", "BodyPending", "WrapAfterBody",
               "Collect", "Done", "OuterDropped"}
    /\ innerCalled \in BOOLEAN
    /\ bodyCompleted \in BOOLEAN
    /\ bodyEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ bodyHasRecords \in BOOLEAN
    /\ wrapAborted \in {"None", "ShortCircuit", "Cancelled", "CaughtUnwind"}
    /\ deliveredEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ deliveredRecords \in BOOLEAN
    /\ recordOwner \in {"Pending", "Body", "Completed", "Publisher", "Dropped"}

Init ==
    /\ sourceKind \in SourceKinds
    /\ handoffPhase = "Pending"
    /\ runningKind = "None"
    /\ completedEnd = "None"
    /\ completedRecords = FALSE
    /\ lastAction = "None"
    /\ lastBatchOutcome = "None"
    /\ pc = "Enter"
    /\ innerCalled = FALSE
    /\ bodyCompleted = FALSE
    /\ bodyEnd = "None"
    /\ bodyHasRecords = FALSE
    /\ wrapAborted = "None"
    /\ deliveredEnd = "None"
    /\ deliveredRecords = FALSE
    /\ recordOwner = "Pending"

\* ---------------------------------------------------------------------------
\* ACTION 1: `wrap_execute` returns `ExecuteControl::Respond` (sync short-circuit).
\* ---------------------------------------------------------------------------
WrapRespondSync ==
    /\ pc = "Enter"
    /\ pc' = "Collect"
    /\ wrapAborted' = "ShortCircuit"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
        lastAction, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyHasRecords, deliveredEnd, deliveredRecords, recordOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 2: `wrap_execute` returns `Continue` or `Future`.
\* ---------------------------------------------------------------------------
WrapEnterAsync ==
    /\ pc = "Enter"
    /\ pc' = "WrapAsync"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
        lastAction, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyHasRecords, wrapAborted, deliveredEnd, deliveredRecords,
        recordOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 3: Async `wrap_execute` short-circuits without polling `next.run(ctx)`.
\* ---------------------------------------------------------------------------
WrapAsyncShortCircuit ==
    /\ pc = "WrapAsync"
    /\ \E called \in BOOLEAN :
        /\ innerCalled' = called
        /\ pc' = "Collect"
        /\ wrapAborted' = "ShortCircuit"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
        lastAction, lastBatchOutcome, bodyCompleted, bodyEnd, bodyHasRecords,
        deliveredEnd, deliveredRecords, recordOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 4: Base closure first poll calls `take_record()` (`BodyStart`) and
\* suspends inside `run_stream_batch_body(unit, rec).await`.
\* ---------------------------------------------------------------------------
BodyStartAndSuspend ==
    /\ pc = "WrapAsync"
    /\ CanSuspend(sourceKind)
    /\ LET tr == HandoffTransition(handoffPhase, "BodyStart") IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ runningKind' = IF tr.action = "TakeRecord" THEN sourceKind ELSE runningKind
       /\ innerCalled' = TRUE
       /\ recordOwner' = "Body"
       /\ pc' = "BodyPending"
    /\ UNCHANGED <<
        sourceKind, completedEnd, completedRecords, lastBatchOutcome,
        bodyCompleted, bodyEnd, bodyHasRecords, wrapAborted, deliveredEnd,
        deliveredRecords
       >>

\* ---------------------------------------------------------------------------
\* ACTION 5: Base closure starts (`BodyStart`) and finishes synchronously
\* (`BodyFinish`) in a single poll.
\* ---------------------------------------------------------------------------
BodyStartAndFinishSync ==
    /\ pc = "WrapAsync"
    /\ \E end \in BodyEndsFor(sourceKind), hasRecs \in BOOLEAN :
        /\ (sourceKind = "Empty" => ~hasRecs)
        /\ LET tr1 == HandoffTransition(handoffPhase, "BodyStart")
               tr2 == HandoffTransition(tr1.phase, "BodyFinish")
           IN
           /\ handoffPhase' = tr2.phase
           /\ lastAction' = tr2.action
           /\ runningKind' = "None"
           /\ completedEnd' = end
           /\ completedRecords' = hasRecs
           /\ innerCalled' = TRUE
           /\ bodyCompleted' = TRUE
           /\ bodyEnd' = end
           /\ bodyHasRecords' = hasRecs
           /\ recordOwner' = IF end = "More" THEN "Completed" ELSE "Dropped"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, wrapAborted, deliveredEnd,
        deliveredRecords
       >>

\* ---------------------------------------------------------------------------
\* ACTION 6: Suspended `run_stream_batch_body` completes and calls
\* `store_completion(done.end, done.records)` (`BodyFinish`).
\* ---------------------------------------------------------------------------
BodyResumeAndFinish ==
    /\ pc = "BodyPending"
    /\ \E end \in BodyEndsFor(sourceKind), hasRecs \in BOOLEAN :
        /\ LET tr == HandoffTransition(handoffPhase, "BodyFinish") IN
           /\ handoffPhase' = tr.phase
           /\ lastAction' = tr.action
           /\ runningKind' = "None"
           /\ completedEnd' = end
           /\ completedRecords' = hasRecs
           /\ bodyCompleted' = TRUE
           /\ bodyEnd' = end
           /\ bodyHasRecords' = hasRecs
           /\ recordOwner' = IF end = "More" THEN "Completed" ELSE "Dropped"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, innerCalled, wrapAborted, deliveredEnd,
        deliveredRecords
       >>

\* ---------------------------------------------------------------------------
\* ACTION 7: Async `wrap_execute` cancels/drops the pending inner future or
\* catches an unwind from it, dropping `rec` (and its `ItemStream`) with the
\* inner future, and returns a fallback `ExecutionResponse`.
\* ---------------------------------------------------------------------------
WrapCancelOrCatchPendingBody ==
    /\ pc = "BodyPending"
    /\ \E reason \in {"Cancelled", "CaughtUnwind"} :
        /\ wrapAborted' = reason
        /\ recordOwner' = "Dropped"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
        lastAction, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyHasRecords, deliveredEnd, deliveredRecords
       >>

\* ---------------------------------------------------------------------------
\* ACTION 8: `wrap_execute` returns after awaiting the body to completion.
\* ---------------------------------------------------------------------------
WrapReturnAfterBody ==
    /\ pc = "WrapAfterBody"
    /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedEnd, completedRecords,
        lastAction, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyHasRecords, wrapAborted, deliveredEnd, deliveredRecords,
        recordOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 9: Post-`await` `StreamBatchHandoff::collect` (`Collect`).
\* Driven exclusively by `HandoffTransition(handoffPhase, "Collect")` and
\* `WrapAbortBatchOutcome`.
\* ---------------------------------------------------------------------------
CollectExplicit ==
    /\ pc = "Collect"
    /\ LET tr == HandoffTransition(handoffPhase, "Collect") IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ IF tr.action = "CollectCompleted" THEN
            /\ deliveredEnd' = completedEnd
            /\ deliveredRecords' = completedRecords
            /\ completedEnd' = "None"
            /\ completedRecords' = FALSE
            /\ recordOwner' = IF completedEnd = "More" THEN "Publisher" ELSE "Dropped"
            /\ UNCHANGED <<runningKind, lastBatchOutcome>>
          ELSE IF tr.action = "CollectShortCircuited" THEN
            /\ lastBatchOutcome' = WrapAbortBatchOutcome(sourceKind, "WrapShortCircuit")
            /\ deliveredEnd' = "Exhausted"
            /\ deliveredRecords' = FALSE
            /\ recordOwner' = "Dropped"
            /\ UNCHANGED <<runningKind, completedEnd, completedRecords>>
          ELSE IF tr.action = "CollectCancelled" THEN
            /\ lastBatchOutcome' = WrapAbortBatchOutcome(runningKind, "WrapCancelled")
            /\ runningKind' = "None"
            /\ deliveredEnd' = "Exhausted"
            /\ deliveredRecords' = FALSE
            /\ recordOwner' = "Dropped"
            /\ UNCHANGED <<completedEnd, completedRecords>>
          ELSE
            /\ UNCHANGED <<runningKind, completedEnd, completedRecords,
                           lastBatchOutcome, deliveredEnd, deliveredRecords,
                           recordOwner>>
       /\ pc' = "Done"
    /\ UNCHANGED <<
        sourceKind, innerCalled, bodyCompleted, bodyEnd, bodyHasRecords,
        wrapAborted
       >>

\* ---------------------------------------------------------------------------
\* ACTION 10: Outer `run_stream_batch_instrumented` future dropped before
\* `Collect` runs (`Drop for StreamBatchHandoff` -> `OuterDrop`).
\* ---------------------------------------------------------------------------
OuterFutureDrop ==
    /\ pc \in {"WrapAsync", "BodyPending", "WrapAfterBody"}
    /\ LET tr == HandoffTransition(handoffPhase, "OuterDrop") IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ runningKind' = "None"
       /\ completedEnd' = "None"
       /\ completedRecords' = FALSE
       /\ recordOwner' = "Dropped"
       /\ pc' = "OuterDropped"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyHasRecords, wrapAborted, deliveredEnd, deliveredRecords
       >>

Terminated ==
    /\ pc \in {"Done", "OuterDropped"}
    /\ UNCHANGED vars

Next ==
    \/ WrapRespondSync
    \/ WrapEnterAsync
    \/ WrapAsyncShortCircuit
    \/ BodyStartAndSuspend
    \/ BodyStartAndFinishSync
    \/ BodyResumeAndFinish
    \/ WrapCancelOrCatchPendingBody
    \/ WrapReturnAfterBody
    \/ CollectExplicit
    \/ OuterFutureDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* INVARIANTS
\* ---------------------------------------------------------------------------

NoInvalidHandoffTransition ==
    /\ handoffPhase # "Invalid"
    /\ lastAction # "Invalid"

NoInvalidBatchTransition ==
    lastBatchOutcome # "Invalid"

\* Variant payload alignment: each variant carries only the data valid for its phase.
VariantPayloadMatchesPhase ==
    /\ (runningKind # "None") <=> (handoffPhase = "Running")
    /\ (handoffPhase = "Running") => (runningKind = sourceKind)
    /\ (completedEnd # "None") <=> (handoffPhase = "Completed")
    /\ completedRecords => (handoffPhase = "Completed")

\* Single-owner discipline for `StreamRecord` / `ItemStream`.
RecordOwnershipExact ==
    /\ (recordOwner = "Pending") <=> (handoffPhase = "Pending")
    /\ (recordOwner = "Body") <=> (pc = "BodyPending")
    /\ (recordOwner = "Completed") <=> (handoffPhase = "Completed" /\ completedEnd = "More")
    /\ (recordOwner = "Publisher") <=> (pc = "Done" /\ deliveredEnd = "More")
    /\ (pc = "OuterDropped") => (recordOwner = "Dropped" /\ handoffPhase = "Collected")
    /\ (pc = "Done") => (handoffPhase = "Collected")
    /\ (pc = "Done" /\ deliveredEnd \in {"Exhausted", "Failed"}) => (recordOwner = "Dropped")

\* When the body completed and `run_execute_chain` returned, its exact
\* `(end, records)` reach the publisher.
CompletedPreservesEndAndRecords ==
    (pc = "Done" /\ bodyCompleted) =>
        (deliveredEnd = bodyEnd /\ deliveredRecords = bodyHasRecords)

\* When `wrap_execute` aborted (short-circuit, cancel, or caught unwind),
\* the record is dropped and the stream completes as Exhausted with no records.
AbortedEndsExhausted ==
    (pc = "Done" /\ wrapAborted # "None") =>
        (deliveredEnd = "Exhausted" /\ ~deliveredRecords /\ recordOwner = "Dropped")

\* ---------------------------------------------------------------------------
\* PROBES (most-specific to least-specific; all must be REACHABLE)
\* ---------------------------------------------------------------------------

ProbeCancelAsyncBody == ~(pc = "Done" /\ wrapAborted = "Cancelled" /\ sourceKind = "Async" /\ lastAction = "CollectCancelled")
ProbeCancelSyncBody == ~(pc = "Done" /\ wrapAborted = "Cancelled" /\ sourceKind = "Sync" /\ lastAction = "CollectCancelled")
ProbeCancelSyncScopedBody == ~(pc = "Done" /\ wrapAborted = "Cancelled" /\ sourceKind = "SyncScoped" /\ lastAction = "CollectCancelled")
ProbeCaughtUnwind == ~(pc = "Done" /\ wrapAborted = "CaughtUnwind" /\ lastAction = "CollectCancelled")
ProbeShortCircuitSync == ~(pc = "Done" /\ wrapAborted = "ShortCircuit" /\ ~innerCalled /\ lastAction = "CollectShortCircuited")
ProbeShortCircuitUnpolled == ~(pc = "Done" /\ wrapAborted = "ShortCircuit" /\ innerCalled /\ lastAction = "CollectShortCircuited")
ProbeCompletedMore == ~(pc = "Done" /\ bodyCompleted /\ deliveredEnd = "More" /\ deliveredRecords /\ lastAction = "CollectCompleted")
ProbeCompletedFailed == ~(pc = "Done" /\ bodyCompleted /\ deliveredEnd = "Failed" /\ lastAction = "CollectCompleted")
ProbeCompletedExhausted == ~(pc = "Done" /\ bodyCompleted /\ deliveredEnd = "Exhausted" /\ lastAction = "CollectCompleted")
ProbeOuterDropRunning == ~(pc = "OuterDropped" /\ innerCalled /\ ~bodyCompleted /\ lastAction = "DropOwned")
ProbeOuterDropCompleted == ~(pc = "OuterDropped" /\ bodyCompleted /\ lastAction = "DropOwned")
ProbeOuterDropPending == ~(pc = "OuterDropped" /\ ~innerCalled /\ lastAction = "DropOwned")

=============================================================================
