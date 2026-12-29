---------------------- MODULE StreamBatchHandoff ----------------------
\* Explicit single-owner state machine for the `StreamRecord` handoff and
\* hook/response reconciliation across `run_execute_chain(...).await` in
\* `run_stream_batch_instrumented` (`crates/artemis-core/src/incremental/exec.rs`)
\* and `Graph::stream_done` (`crates/artemis-core/src/incremental/publisher.rs`):
\*   - `StreamBodyEndKind`, `StreamResponseDataKind`, `StreamResponseErrorsKind`
\*   - `StreamBatchHandoffPhase`, `StreamBatchHandoffEvent`,
\*     `StreamBatchHandoffAction`
\*   - `stream_batch_handoff_transition` (66-pair table over
\*     `(StreamBatchHandoffPhase, StreamBatchHandoffEvent)`)
\*   - `StreamBatchHandoff` (`Pending(Box<StreamRecord>) | Running(StreamSourceKind)
\*     | CompletedMore { record, records }
\*     | CompletedExhausted { stream_path, start_index, records }
\*     | CompletedFailed { stream_path, start_index, failed_at, records }
\*     | Collected`, with `Drop` driving `OuterDrop`)
\*   - `stream_batch_transition` (`WrapShortCircuit` / `WrapCancelled` ->
\*     `FinishExhausted`)
\*   - `StreamDone { delivered: Option<StreamDeliveredItems>, extensions, end }`
\*     (making empty-items delivery with dangling item errors or orphaned nested
\*     records unrepresentable at the type level).
EXTENDS Naturals, FiniteSets

SourceKinds == {"Empty", "Sync", "SyncScoped", "Async"}

CanSuspend(sk) == sk \in {"Sync", "SyncScoped", "Async"}

BodyEndsFor(sk) ==
    IF sk = "Empty" THEN {"Exhausted"}
    ELSE IF sk \in {"Sync", "SyncScoped"} THEN {"Exhausted", "Failed"}
    ELSE {"More", "Exhausted", "Failed"}

RecordKinds == {"SubObj", "SubStream"}

AllBodyRecordSets == {{}, {"SubObj"}, {"SubStream"}, {"SubObj", "SubStream"}}

DataShapes == {
    "None", "Null", "NonList", "ListEmpty",
    "ListAll", "ListPrunedSub", "ListPrunedStream", "ListWrongType",
    "ListExtraItem"
}

NonListShapes == {"None", "Null", "NonList"}

ListLen(d) ==
    IF d \in {"None", "Null", "NonList", "ListEmpty"} THEN 0
    ELSE IF d = "ListExtraItem" THEN 2
    ELSE 1

DataKindOf(d) ==
    IF d \in NonListShapes THEN "NonList"
    ELSE IF d = "ListEmpty" THEN "ListEmpty"
    ELSE "ListNonEmpty"

\* Ground-truth reachability (`filter_reachable_records` / `record_reachable`):
\*   - Fragment/Group targets MUST resolve to `Value::Object`
\*   - Stream targets MUST resolve to `Value::List`
IsRecordReachable(d, r) ==
    IF d \in {"ListAll", "ListExtraItem"} THEN r \in RecordKinds
    ELSE IF d = "ListPrunedSub" THEN r = "SubStream"
    ELSE IF d = "ListPrunedStream" THEN r = "SubObj"
    ELSE FALSE

FilterReachable(recs, d) ==
    { r \in recs : IsRecordReachable(d, r) }

\* Abstract error sets carried in `ExecutionResponse.errors`:
\*   - "Item": error located at a list item other than `failed_at`
\*   - "Term": error at `failed_at` (or async source error when `failed_at = None`)
\*   - "Unloc": error not located at any list item (only hooks produce these,
\*     e.g. by rebuilding errors without paths to mask them)
ErrKinds == {"Item", "Term", "Unloc"}

ErrKindOf(errs) ==
    IF errs = {} THEN "Empty" ELSE "NonEmpty"

\* `split_terminal_errors` (`exec.rs`):
\*   - `failedAt = "None"` (AsyncSourceError): all errors become terminal
\*   - `failedAt = "Item"` (`Some(failed)`): `"Term"` errors become terminal; when
\*     none is left, `"Unloc"` errors become terminal instead. The rest stay on
\*     `incremental[].errors`
SplitTerminalErrors(failedAt, errs) ==
    IF failedAt = "None" THEN errs
    ELSE IF "Term" \in errs THEN {"Term"}
    ELSE errs \cap {"Unloc"}

SplitItemErrors(failedAt, errs) ==
    errs \ SplitTerminalErrors(failedAt, errs)

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE 1: stream_batch_handoff_transition (exec.rs)
\* Exact 66-pair table over (StreamBatchHandoffPhase, StreamBatchHandoffEvent).
\* Event encoding:
\*   "BodyStart"
\*   "BodyFinishMore" | "BodyFinishExhausted" | "BodyFinishFailed"
\*   "CollectListNonEmptyEmpty" | "CollectListNonEmptyNonEmpty"
\*   "CollectListEmptyEmpty"    | "CollectListEmptyNonEmpty"
\*   "CollectNonListEmpty"      | "CollectNonListNonEmpty"
\*   "OuterDrop"
\* Returns [phase |-> "Invalid", action |-> "Invalid"] for impossible pairs
\* (Rust returns None).
\* ---------------------------------------------------------------------------
BodyFinishEvent(end) ==
    IF end = "More" THEN "BodyFinishMore"
    ELSE IF end = "Exhausted" THEN "BodyFinishExhausted"
    ELSE "BodyFinishFailed"

CollectEvent(dk, ek) ==
    IF dk = "ListNonEmpty" THEN
        IF ek = "Empty" THEN "CollectListNonEmptyEmpty" ELSE "CollectListNonEmptyNonEmpty"
    ELSE IF dk = "ListEmpty" THEN
        IF ek = "Empty" THEN "CollectListEmptyEmpty" ELSE "CollectListEmptyNonEmpty"
    ELSE
        IF ek = "Empty" THEN "CollectNonListEmpty" ELSE "CollectNonListNonEmpty"

HandoffTransition(p, ev) ==
    IF p = "Pending" THEN
        IF ev = "BodyStart" THEN [phase |-> "Running", action |-> "TakeRecord"]
        ELSE IF ev \in {"CollectListNonEmptyEmpty", "CollectListNonEmptyNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectShortCircuitedDeliver"]
        ELSE IF ev \in {"CollectListEmptyEmpty", "CollectNonListEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectShortCircuitedExhausted"]
        ELSE IF ev \in {"CollectListEmptyNonEmpty", "CollectNonListNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectShortCircuitedFailed"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "Running" THEN
        IF ev = "BodyFinishMore" THEN [phase |-> "CompletedMore", action |-> "StoreCompletion"]
        ELSE IF ev = "BodyFinishExhausted" THEN [phase |-> "CompletedExhausted", action |-> "StoreCompletion"]
        ELSE IF ev = "BodyFinishFailed" THEN [phase |-> "CompletedFailed", action |-> "StoreCompletion"]
        ELSE IF ev \in {"CollectListNonEmptyEmpty", "CollectListNonEmptyNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectCancelledDeliver"]
        ELSE IF ev \in {"CollectListEmptyEmpty", "CollectNonListEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectCancelledExhausted"]
        ELSE IF ev \in {"CollectListEmptyNonEmpty", "CollectNonListNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectCancelledFailed"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "CompletedMore" THEN
        IF ev \in {"CollectListNonEmptyEmpty", "CollectListNonEmptyNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectMoreFilterAndAdvance"]
        ELSE IF ev = "CollectListEmptyEmpty" THEN
            [phase |-> "Collected", action |-> "CollectMoreEmptyContinue"]
        ELSE IF ev = "CollectNonListEmpty" THEN
            [phase |-> "Collected", action |-> "CollectDropAndExhaust"]
        ELSE IF ev \in {"CollectListEmptyNonEmpty", "CollectNonListNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectDropAndFail"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "CompletedExhausted" THEN
        IF ev \in {"CollectListNonEmptyEmpty", "CollectListNonEmptyNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectExhaustedFilterRecords"]
        ELSE IF ev \in {"CollectListEmptyEmpty", "CollectNonListEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectDropAndExhaust"]
        ELSE IF ev \in {"CollectListEmptyNonEmpty", "CollectNonListNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectDropAndFail"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "CompletedFailed" THEN
        IF ev = "CollectListNonEmptyEmpty" THEN
            [phase |-> "Collected", action |-> "CollectExhaustedFilterRecords"]
        ELSE IF ev = "CollectListNonEmptyNonEmpty" THEN
            [phase |-> "Collected", action |-> "CollectFailedFilterAndSplit"]
        ELSE IF ev \in {"CollectListEmptyEmpty", "CollectNonListEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectDropAndExhaust"]
        ELSE IF ev \in {"CollectListEmptyNonEmpty", "CollectNonListNonEmpty"} THEN
            [phase |-> "Collected", action |-> "CollectDropAndFail"]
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
    sourceKind,          \* "Empty" | "Sync" | "SyncScoped" | "Async"
    \* Explicit `StreamBatchHandoff` state
    handoffPhase,        \* "Pending" | "Running" | "CompletedMore" | "CompletedExhausted"
                         \* | "CompletedFailed" | "Collected" | "Invalid"
    runningKind,         \* "None" | SourceKinds (payload of `Running`)
    completedFailedAt,   \* "Unset" | "None" | "Item" (payload of `CompletedFailed`)
    completedRecords,    \* SUBSET RecordKinds (payload of `Completed*`)
    lastAction,          \* action name | "None" | "Invalid"
    lastBatchOutcome,    \* "None" | "FinishExhausted" | "Invalid"
    \* Execution / wrapper environment state
    pc,                  \* "Enter" | "WrapAsync" | "BodyPending" | "WrapAfterBody"
                         \* | "Collect" | "Done" | "OuterDropped"
    innerCalled,         \* BOOLEAN
    bodyCompleted,       \* BOOLEAN
    bodyEnd,             \* "None" | "More" | "Exhausted" | "Failed"
    bodyData,            \* DataShapes
    bodyErrors,          \* SUBSET ErrKinds
    bodyRecords,         \* SUBSET RecordKinds
    bodyHadPendingNestedStream, \* BOOLEAN
    respData,            \* DataShapes
    respErrors,          \* SUBSET ErrKinds
    hookSawTermErr,      \* BOOLEAN
    wrapOutcome,         \* "None" | "RespondSync" | "ShortCircuitAsync"
                         \* | "Cancelled" | "CaughtUnwind" | "Normal"
    wrapModified,        \* BOOLEAN
    \* Delivered output to `Graph::stream_done` (`StreamDone`)
    deliveredItemsLen,   \* 0..2
    deliveredEnd,        \* "None" | "More" | "Exhausted" | "Failed"
    deliveredNextIndex,  \* 0..2 (continuation `record.next_index` when `deliveredEnd = "More"`)
    deliveredRecords,    \* SUBSET RecordKinds
    emittedItemErrs,     \* SUBSET ErrKinds
    emittedCompletedErrs,\* SUBSET ErrKinds
    \* Ghost single-owner trackers
    recordOwner,         \* "Pending" | "Body" | "Completed" | "Publisher" | "Dropped"
    nestedStreamOwner    \* "None" | "Body" | "Completed" | "Publisher" | "Dropped"

vars == <<
    sourceKind, handoffPhase, runningKind, completedFailedAt, completedRecords,
    lastAction, lastBatchOutcome, pc, innerCalled, bodyCompleted, bodyEnd,
    bodyData, bodyErrors, bodyRecords, bodyHadPendingNestedStream, respData,
    respErrors, hookSawTermErr, wrapOutcome, wrapModified, deliveredItemsLen,
    deliveredEnd, deliveredNextIndex, deliveredRecords, emittedItemErrs,
    emittedCompletedErrs, recordOwner, nestedStreamOwner
>>

TypeOK ==
    /\ sourceKind \in SourceKinds
    /\ handoffPhase \in {"Pending", "Running", "CompletedMore",
                         "CompletedExhausted", "CompletedFailed",
                         "Collected", "Invalid"}
    /\ runningKind \in ({"None"} \cup SourceKinds)
    /\ completedFailedAt \in {"Unset", "None", "Item"}
    /\ completedRecords \subseteq RecordKinds
    /\ lastAction \in {
        "None", "TakeRecord", "StoreCompletion",
        "CollectShortCircuitedDeliver", "CollectShortCircuitedExhausted",
        "CollectShortCircuitedFailed",
        "CollectCancelledDeliver", "CollectCancelledExhausted",
        "CollectCancelledFailed",
        "CollectMoreFilterAndAdvance", "CollectMoreEmptyContinue",
        "CollectExhaustedFilterRecords", "CollectFailedFilterAndSplit",
        "CollectDropAndExhaust", "CollectDropAndFail",
        "DropOwned", "Invalid"
       }
    /\ lastBatchOutcome \in {"None", "FinishExhausted", "Invalid"}
    /\ pc \in {"Enter", "WrapAsync", "BodyPending", "WrapAfterBody",
               "Collect", "Done", "OuterDropped"}
    /\ innerCalled \in BOOLEAN
    /\ bodyCompleted \in BOOLEAN
    /\ bodyEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ bodyData \in DataShapes
    /\ bodyErrors \subseteq ErrKinds
    /\ bodyRecords \subseteq RecordKinds
    /\ bodyHadPendingNestedStream \in BOOLEAN
    /\ respData \in DataShapes
    /\ respErrors \subseteq ErrKinds
    /\ hookSawTermErr \in BOOLEAN
    /\ wrapOutcome \in {"None", "RespondSync", "ShortCircuitAsync",
                        "Cancelled", "CaughtUnwind", "Normal"}
    /\ wrapModified \in BOOLEAN
    /\ deliveredItemsLen \in 0..2
    /\ deliveredEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ deliveredNextIndex \in 0..2
    /\ deliveredRecords \subseteq RecordKinds
    /\ emittedItemErrs \subseteq ErrKinds
    /\ emittedCompletedErrs \subseteq ErrKinds
    /\ recordOwner \in {"Pending", "Body", "Completed", "Publisher", "Dropped"}
    /\ nestedStreamOwner \in {"None", "Body", "Completed", "Publisher", "Dropped"}

Init ==
    /\ sourceKind \in SourceKinds
    /\ handoffPhase = "Pending"
    /\ runningKind = "None"
    /\ completedFailedAt = "Unset"
    /\ completedRecords = {}
    /\ lastAction = "None"
    /\ lastBatchOutcome = "None"
    /\ pc = "Enter"
    /\ innerCalled = FALSE
    /\ bodyCompleted = FALSE
    /\ bodyEnd = "None"
    /\ bodyData = "None"
    /\ bodyErrors = {}
    /\ bodyRecords = {}
    /\ bodyHadPendingNestedStream = FALSE
    /\ respData = "None"
    /\ respErrors = {}
    /\ hookSawTermErr = FALSE
    /\ wrapOutcome = "None"
    /\ wrapModified = FALSE
    /\ deliveredItemsLen = 0
    /\ deliveredEnd = "None"
    /\ deliveredNextIndex = 0
    /\ deliveredRecords = {}
    /\ emittedItemErrs = {}
    /\ emittedCompletedErrs = {}
    /\ recordOwner = "Pending"
    /\ nestedStreamOwner = "None"

\* ---------------------------------------------------------------------------
\* ACTION 1: `wrap_execute` returns `ExecuteAction::Respond(resp)` synchronously.
\* ---------------------------------------------------------------------------
WrapRespondSync ==
    /\ pc = "Enter"
    /\ \E d \in DataShapes, errs \in {{}, {"Item"}, {"Unloc"}} :
        /\ respData' = d
        /\ respErrors' = errs
        /\ wrapOutcome' = "RespondSync"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedFailedAt,
        completedRecords, lastAction, lastBatchOutcome, innerCalled,
        bodyCompleted, bodyEnd, bodyData, bodyErrors, bodyRecords,
        bodyHadPendingNestedStream, hookSawTermErr, wrapModified,
        deliveredItemsLen, deliveredEnd, deliveredNextIndex, deliveredRecords,
        emittedItemErrs, emittedCompletedErrs, recordOwner, nestedStreamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 2: `wrap_execute` returns `Continue` or `Future`.
\* ---------------------------------------------------------------------------
WrapEnterAsync ==
    /\ pc = "Enter"
    /\ pc' = "WrapAsync"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedFailedAt,
        completedRecords, lastAction, lastBatchOutcome, innerCalled,
        bodyCompleted, bodyEnd, bodyData, bodyErrors, bodyRecords,
        bodyHadPendingNestedStream, respData, respErrors, hookSawTermErr,
        wrapOutcome, wrapModified, deliveredItemsLen, deliveredEnd,
        deliveredNextIndex, deliveredRecords, emittedItemErrs,
        emittedCompletedErrs, recordOwner, nestedStreamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 3: Async `wrap_execute` short-circuits without polling `next.run(ctx)`.
\* ---------------------------------------------------------------------------
WrapAsyncShortCircuit ==
    /\ pc = "WrapAsync"
    /\ \E called \in BOOLEAN, d \in DataShapes, errs \in {{}, {"Item"}, {"Unloc"}} :
        /\ innerCalled' = called
        /\ respData' = d
        /\ respErrors' = errs
        /\ wrapOutcome' = "ShortCircuitAsync"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedFailedAt,
        completedRecords, lastAction, lastBatchOutcome, bodyCompleted,
        bodyEnd, bodyData, bodyErrors, bodyRecords, bodyHadPendingNestedStream,
        hookSawTermErr, wrapModified, deliveredItemsLen, deliveredEnd,
        deliveredNextIndex, deliveredRecords, emittedItemErrs,
        emittedCompletedErrs, recordOwner, nestedStreamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 4: Base closure first poll calls `take_record()` (`BodyStart`) and
\* suspends inside `run_stream_batch_body(unit, rec).await`.
\* ---------------------------------------------------------------------------
BodyStartAndSuspend ==
    /\ pc = "WrapAsync"
    /\ CanSuspend(sourceKind)
    /\ \E hasNestedStream \in BOOLEAN :
        LET tr == HandoffTransition(handoffPhase, "BodyStart") IN
        /\ handoffPhase' = tr.phase
        /\ lastAction' = tr.action
        /\ runningKind' = IF tr.action = "TakeRecord" THEN sourceKind ELSE runningKind
        /\ innerCalled' = TRUE
        /\ bodyHadPendingNestedStream' = hasNestedStream
        /\ recordOwner' = "Body"
        /\ nestedStreamOwner' = IF hasNestedStream THEN "Body" ELSE "None"
        /\ pc' = "BodyPending"
    /\ UNCHANGED <<
        sourceKind, completedFailedAt, completedRecords, lastBatchOutcome,
        bodyCompleted, bodyEnd, bodyData, bodyErrors, bodyRecords, respData,
        respErrors, hookSawTermErr, wrapOutcome, wrapModified,
        deliveredItemsLen, deliveredEnd, deliveredNextIndex, deliveredRecords,
        emittedItemErrs, emittedCompletedErrs
       >>

\* Valid body outcomes produced by `run_stream_batch_body`:
\*   - `Empty`: Exhausted, ListEmpty, no errors, no records
\*   - `More`: Async only, ListAll, optional item error
\*   - `Exhausted`: ListEmpty (no errors/records) or ListAll (optional item error)
\*   - `Failed`:
\*       * `failedAt = "None"` (AsyncSourceError): Async only, None data, {"Term"}, no records
\*       * `failedAt = "Item"` (non-null item failure):
\*           - ListEmpty -> None data, {"Term"}, no records
\*           - ListAll (Sync/SyncScoped partial batch) -> ListAll, {"Term"} or {"Item", "Term"}
BodyOutputValid(sk, end, failedAt, d, errs, recs) ==
    /\ end \in BodyEndsFor(sk)
    /\ IF end = "Failed" THEN
         /\ failedAt \in {"None", "Item"}
         /\ (failedAt = "None" => sk = "Async" /\ d = "None" /\ errs = {"Term"} /\ recs = {})
         /\ (failedAt = "Item" =>
               /\ d \in {"None", "ListAll"}
               /\ (sk = "Async" => d = "None")
               /\ (d = "None" => errs = {"Term"} /\ recs = {})
               /\ (d = "ListAll" => errs \in {{"Term"}, {"Item", "Term"}}))
       ELSE
         /\ failedAt = "Unset"
         /\ d \in {"ListEmpty", "ListAll"}
         /\ (sk = "Empty" => d = "ListEmpty")
         /\ (end = "More" => d = "ListAll")
         /\ (d = "ListEmpty" => errs = {} /\ recs = {})
         /\ (d = "ListAll" => errs \in {{}, {"Item"}})

\* ---------------------------------------------------------------------------
\* ACTION 5: Base closure starts (`BodyStart`) and finishes synchronously
\* (`BodyFinish`) in a single poll.
\* ---------------------------------------------------------------------------
BodyStartAndFinishSync ==
    /\ pc = "WrapAsync"
    /\ \E end \in BodyEndsFor(sourceKind),
          failedAt \in {"Unset", "None", "Item"},
          d \in {"None", "ListEmpty", "ListAll"},
          errs \in SUBSET ErrKinds,
          recs \in AllBodyRecordSets :
        /\ BodyOutputValid(sourceKind, end, failedAt, d, errs, recs)
        /\ LET tr1 == HandoffTransition(handoffPhase, "BodyStart")
               tr2 == HandoffTransition(tr1.phase, BodyFinishEvent(end))
           IN
           /\ handoffPhase' = tr2.phase
           /\ lastAction' = tr2.action
           /\ runningKind' = "None"
           /\ completedFailedAt' = failedAt
           /\ completedRecords' = recs
           /\ innerCalled' = TRUE
           /\ bodyCompleted' = TRUE
           /\ bodyEnd' = end
           /\ bodyData' = d
           /\ bodyErrors' = errs
           /\ bodyRecords' = recs
           /\ respData' = d
           /\ respErrors' = errs
           /\ hookSawTermErr' = ("Term" \in errs)
           /\ recordOwner' = IF end = "More" THEN "Completed" ELSE "Dropped"
           /\ nestedStreamOwner' = IF "SubStream" \in recs THEN "Completed" ELSE "None"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, bodyHadPendingNestedStream, wrapOutcome,
        wrapModified, deliveredItemsLen, deliveredEnd, deliveredNextIndex,
        deliveredRecords, emittedItemErrs, emittedCompletedErrs
       >>

\* ---------------------------------------------------------------------------
\* ACTION 6: Suspended `run_stream_batch_body` completes and calls
\* `store_completion(...)` (`BodyFinish`).
\* ---------------------------------------------------------------------------
BodyResumeAndFinish ==
    /\ pc = "BodyPending"
    /\ \E end \in BodyEndsFor(sourceKind),
          failedAt \in {"Unset", "None", "Item"},
          d \in {"None", "ListEmpty", "ListAll"},
          errs \in SUBSET ErrKinds,
          recs \in AllBodyRecordSets :
        /\ BodyOutputValid(sourceKind, end, failedAt, d, errs, recs)
        /\ (bodyHadPendingNestedStream /\ d = "ListAll" => "SubStream" \in recs)
        /\ LET tr == HandoffTransition(handoffPhase, BodyFinishEvent(end)) IN
           /\ handoffPhase' = tr.phase
           /\ lastAction' = tr.action
           /\ runningKind' = "None"
           /\ completedFailedAt' = failedAt
           /\ completedRecords' = recs
           /\ bodyCompleted' = TRUE
           /\ bodyEnd' = end
           /\ bodyData' = d
           /\ bodyErrors' = errs
           /\ bodyRecords' = recs
           /\ respData' = d
           /\ respErrors' = errs
           /\ hookSawTermErr' = ("Term" \in errs)
           /\ recordOwner' = IF end = "More" THEN "Completed" ELSE "Dropped"
           /\ nestedStreamOwner' =
                IF "SubStream" \in recs THEN "Completed"
                ELSE IF bodyHadPendingNestedStream THEN "Dropped"
                ELSE "None"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, innerCalled, bodyHadPendingNestedStream,
        wrapOutcome, wrapModified, deliveredItemsLen, deliveredEnd,
        deliveredNextIndex, deliveredRecords, emittedItemErrs,
        emittedCompletedErrs
       >>

\* ---------------------------------------------------------------------------
\* ACTION 7: Async `wrap_execute` cancels/drops the pending inner future or
\* catches an unwind from it, dropping `rec` (and any partial nested stream),
\* and returns a fallback `ExecutionResponse`.
\* ---------------------------------------------------------------------------
WrapCancelOrCatchPendingBody ==
    /\ pc = "BodyPending"
    /\ \E reason \in {"Cancelled", "CaughtUnwind"},
          d \in DataShapes,
          errs \in {{}, {"Item"}, {"Unloc"}} :
        /\ wrapOutcome' = reason
        /\ respData' = d
        /\ respErrors' = errs
        /\ recordOwner' = "Dropped"
        /\ nestedStreamOwner' = IF bodyHadPendingNestedStream THEN "Dropped" ELSE "None"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedFailedAt,
        completedRecords, lastAction, lastBatchOutcome, innerCalled,
        bodyCompleted, bodyEnd, bodyData, bodyErrors, bodyRecords,
        bodyHadPendingNestedStream, hookSawTermErr, wrapModified,
        deliveredItemsLen, deliveredEnd, deliveredNextIndex, deliveredRecords,
        emittedItemErrs, emittedCompletedErrs
       >>

\* ---------------------------------------------------------------------------
\* ACTION 8: `wrap_execute` / `on_execute_end` returns after awaiting the body.
\* May leave response unchanged or mutate/replace `response.data` and/or
\* `response.errors` (including adding, clearing, or replacing terminal errors).
\* ---------------------------------------------------------------------------
WrapReturnAfterBody ==
    /\ pc = "WrapAfterBody"
    /\ \E d \in DataShapes, errs \in SUBSET ErrKinds :
        /\ respData' = d
        /\ respErrors' = errs
        /\ wrapModified' = (d # bodyData \/ errs # bodyErrors)
        /\ wrapOutcome' = "Normal"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        sourceKind, handoffPhase, runningKind, completedFailedAt,
        completedRecords, lastAction, lastBatchOutcome, innerCalled,
        bodyCompleted, bodyEnd, bodyData, bodyErrors, bodyRecords,
        bodyHadPendingNestedStream, hookSawTermErr, deliveredItemsLen,
        deliveredEnd, deliveredNextIndex, deliveredRecords, emittedItemErrs,
        emittedCompletedErrs, recordOwner, nestedStreamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 9: Post-`await` `StreamBatchHandoff::collect(response)` +
\* `Graph::stream_done`. Driven exclusively by
\* `HandoffTransition(handoffPhase, CollectEvent)` and `WrapAbortBatchOutcome`.
\* ---------------------------------------------------------------------------
CollectExplicit ==
    /\ pc = "Collect"
    /\ LET ev == CollectEvent(DataKindOf(respData), ErrKindOf(respErrors))
           tr == HandoffTransition(handoffPhase, ev)
           len == ListLen(respData)
           kept == IF tr.action \in {
                        "CollectMoreFilterAndAdvance",
                        "CollectExhaustedFilterRecords",
                        "CollectFailedFilterAndSplit"
                      }
                   THEN FilterReachable(completedRecords, respData)
                   ELSE {}
           itemErrs ==
                IF tr.action \in {
                    "CollectShortCircuitedDeliver",
                    "CollectCancelledDeliver",
                    "CollectMoreFilterAndAdvance",
                    "CollectExhaustedFilterRecords"
                  } THEN respErrors
                ELSE IF tr.action = "CollectFailedFilterAndSplit" THEN
                    SplitItemErrors(completedFailedAt, respErrors)
                ELSE {}
           termErrs ==
                IF tr.action \in {
                    "CollectShortCircuitedFailed",
                    "CollectCancelledFailed",
                    "CollectDropAndFail"
                  } THEN respErrors
                ELSE IF tr.action = "CollectFailedFilterAndSplit" THEN
                    SplitTerminalErrors(completedFailedAt, respErrors)
                ELSE {}
           end ==
                IF tr.action \in {"CollectMoreFilterAndAdvance", "CollectMoreEmptyContinue"} THEN "More"
                ELSE IF tr.action = "CollectFailedFilterAndSplit" THEN
                    IF termErrs = {} THEN "Exhausted" ELSE "Failed"
                ELSE IF tr.action \in {
                    "CollectShortCircuitedFailed",
                    "CollectCancelledFailed",
                    "CollectDropAndFail"
                  } THEN "Failed"
                ELSE "Exhausted"
       IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ runningKind' = "None"
       /\ completedFailedAt' = "Unset"
       /\ completedRecords' = {}
       /\ lastBatchOutcome' =
            IF tr.action \in {
                "CollectShortCircuitedDeliver",
                "CollectShortCircuitedExhausted",
                "CollectShortCircuitedFailed"
              } THEN WrapAbortBatchOutcome(sourceKind, "WrapShortCircuit")
            ELSE IF tr.action \in {
                "CollectCancelledDeliver",
                "CollectCancelledExhausted",
                "CollectCancelledFailed"
              } THEN WrapAbortBatchOutcome(runningKind, "WrapCancelled")
            ELSE lastBatchOutcome
       /\ deliveredItemsLen' = IF tr.action \in {
                "CollectShortCircuitedDeliver",
                "CollectCancelledDeliver",
                "CollectMoreFilterAndAdvance",
                "CollectExhaustedFilterRecords",
                "CollectFailedFilterAndSplit"
              } THEN len ELSE 0
       /\ deliveredEnd' = end
       /\ deliveredNextIndex' = IF end = "More" THEN len ELSE 0
       /\ deliveredRecords' = kept
       /\ emittedItemErrs' = itemErrs
       /\ emittedCompletedErrs' = termErrs
       /\ recordOwner' = IF end = "More" THEN "Publisher" ELSE "Dropped"
       /\ nestedStreamOwner' =
            IF "SubStream" \in kept THEN "Publisher"
            ELSE IF nestedStreamOwner = "Completed" THEN "Dropped"
            ELSE nestedStreamOwner
       /\ pc' = "Done"
    /\ UNCHANGED <<
        sourceKind, innerCalled, bodyCompleted, bodyEnd, bodyData, bodyErrors,
        bodyRecords, bodyHadPendingNestedStream, respData, respErrors,
        hookSawTermErr, wrapOutcome, wrapModified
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
       /\ completedFailedAt' = "Unset"
       /\ completedRecords' = {}
       /\ recordOwner' = "Dropped"
       /\ nestedStreamOwner' =
            IF nestedStreamOwner \in {"Body", "Completed"} THEN "Dropped"
            ELSE nestedStreamOwner
       /\ pc' = "OuterDropped"
    /\ UNCHANGED <<
        sourceKind, lastBatchOutcome, innerCalled, bodyCompleted, bodyEnd,
        bodyData, bodyErrors, bodyRecords, bodyHadPendingNestedStream,
        respData, respErrors, hookSawTermErr, wrapOutcome, wrapModified,
        deliveredItemsLen, deliveredEnd, deliveredNextIndex, deliveredRecords,
        emittedItemErrs, emittedCompletedErrs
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
    /\ (completedFailedAt # "Unset") <=> (handoffPhase = "CompletedFailed")
    /\ (completedRecords # {}) =>
         (handoffPhase \in {"CompletedMore", "CompletedExhausted", "CompletedFailed"})

\* Single-owner discipline for outer `StreamRecord` / `ItemStream`.
RecordOwnershipExact ==
    /\ (recordOwner = "Pending") <=> (handoffPhase = "Pending")
    /\ (recordOwner = "Body") <=> (pc = "BodyPending")
    /\ (recordOwner = "Completed") <=> (handoffPhase = "CompletedMore")
    /\ (recordOwner = "Publisher") <=> (pc = "Done" /\ deliveredEnd = "More")
    /\ (pc = "OuterDropped") => (recordOwner = "Dropped" /\ handoffPhase = "Collected")
    /\ (pc = "Done") => (handoffPhase = "Collected")
    /\ (pc = "Done" /\ deliveredEnd \in {"Exhausted", "Failed"}) => (recordOwner = "Dropped")

\* Nested live `ItemStream`s discovered inside streamed items are owned by the
\* publisher iff reachable and delivered; otherwise dropped immediately.
StreamDroppedWhenUnreachableOrAborted ==
    /\ (pc = "Done" /\ "SubStream" \in deliveredRecords) =>
         (nestedStreamOwner = "Publisher" /\ IsRecordReachable(respData, "SubStream"))
    /\ (pc = "Done" /\ "SubStream" \notin deliveredRecords) =>
         (nestedStreamOwner \in {"None", "Dropped"})
    /\ (pc = "OuterDropped") =>
         (nestedStreamOwner \in {"None", "Dropped"})

\* Every record handed to `Graph::add_records` is reachable in final `items`.
AllDeliveredRecordsReachable ==
    (pc = "Done") =>
        \A r \in deliveredRecords : IsRecordReachable(respData, r)

\* Type-level `StreamDone { delivered: Option<StreamDeliveredItems> }` invariant:
\* no item-level errors or nested records when no items are delivered.
DeliveredBundleConsistent ==
    (pc = "Done" /\ deliveredItemsLen = 0) =>
        (deliveredRecords = {} /\ emittedItemErrs = {})

\* Every error in the final `ExecutionResponse.errors` is emitted on the wire
\* (never dropped when `items` is empty or data is non-list), and no fabricated
\* errors are emitted when `respErrors = {}`.
NoDroppedErrors ==
    (pc = "Done") =>
        (emittedItemErrs \cup emittedCompletedErrs = respErrors)

\* When the batch body failed, `wrap_execute` / `on_execute_end` observed the
\* terminal error in `ExecutionResponse.errors`.
HooksSeeTerminalErrors ==
    (pc = "Done" /\ bodyCompleted /\ bodyEnd = "Failed") => hookSawTermErr

\* A failed body never ends `Exhausted` while an error that is not tied to a
\* delivered item survives the hooks (masking errors must not hide the failure).
MaskedFailureStillFails ==
    (pc = "Done" /\ bodyCompleted /\ bodyEnd = "Failed" /\ respErrors \cap {"Term", "Unloc"} # {}) =>
        (deliveredEnd = "Failed" /\ emittedCompletedErrs # {})

\* Continuation `StreamRecord::next_index` always advances by final delivered items.
NextIndexMatchesDelivered ==
    (pc = "Done" /\ deliveredEnd = "More") =>
        (deliveredNextIndex = deliveredItemsLen)

\* Non-list `ExecutionResponse.data` (`None`, `Null`, `NonList`) never continues
\* an async stream (`recordOwner = "Dropped"`).
NonListDataNeverContinues ==
    (pc = "Done" /\ respData \in NonListShapes) =>
        (deliveredEnd # "More" /\ recordOwner = "Dropped")

\* Unmodified body results preserve their exact ending, items length, and records.
UnmodifiedBodyPreservesOutcome ==
    (pc = "Done" /\ bodyCompleted /\ ~wrapModified) =>
        /\ deliveredEnd = bodyEnd
        /\ deliveredRecords = bodyRecords
        /\ deliveredItemsLen = ListLen(bodyData)

\* Aborted batches (`RespondSync`, `ShortCircuitAsync`, `Cancelled`, `CaughtUnwind`)
\* deliver zero nested records and always drop the `StreamRecord`.
AbortedDeliversNoRecordsAndDropsSource ==
    (pc = "Done" /\ wrapOutcome \in {"RespondSync", "ShortCircuitAsync", "Cancelled", "CaughtUnwind"}) =>
        /\ deliveredRecords = {}
        /\ deliveredEnd \in {"Exhausted", "Failed"}
        /\ recordOwner = "Dropped"

\* ---------------------------------------------------------------------------
\* PROBES (most-specific to least-specific; all must be REACHABLE)
\* ---------------------------------------------------------------------------

ProbeMoreExtraItemAdvancesNextIndex ==
    ~(pc = "Done" /\ bodyEnd = "More" /\ respData = "ListExtraItem" /\ deliveredNextIndex = 2 /\ lastAction = "CollectMoreFilterAndAdvance")
ProbeMoreEmptyListContinuesZero ==
    ~(pc = "Done" /\ bodyEnd = "More" /\ respData = "ListEmpty" /\ respErrors = {} /\ deliveredEnd = "More" /\ deliveredNextIndex = 0 /\ lastAction = "CollectMoreEmptyContinue")
ProbeMoreEmptyListWithErrFailsAndDrops ==
    ~(pc = "Done" /\ bodyEnd = "More" /\ respData = "ListEmpty" /\ respErrors # {} /\ deliveredEnd = "Failed" /\ recordOwner = "Dropped" /\ lastAction = "CollectDropAndFail")
ProbeMoreNonListDropsSource ==
    ~(pc = "Done" /\ bodyEnd = "More" /\ respData = "None" /\ respErrors = {} /\ deliveredEnd = "Exhausted" /\ recordOwner = "Dropped" /\ lastAction = "CollectDropAndExhaust")
ProbePrunedSubStreamDropped ==
    ~(pc = "Done" /\ bodyCompleted /\ respData = "ListPrunedStream" /\ "SubStream" \in bodyRecords /\ nestedStreamOwner = "Dropped" /\ deliveredRecords = bodyRecords \ {"SubStream"})
ProbeWrongTypeDropsRecords ==
    ~(pc = "Done" /\ bodyCompleted /\ respData = "ListWrongType" /\ "SubObj" \in bodyRecords /\ deliveredRecords = {})
ProbeFailedPartialSplitsErrors ==
    ~(pc = "Done" /\ bodyEnd = "Failed" /\ respData = "ListAll" /\ emittedItemErrs = {"Item"} /\ emittedCompletedErrs = {"Term"} /\ lastAction = "CollectFailedFilterAndSplit")
ProbeFailedMaskedUnlocatedStillFails ==
    ~(pc = "Done" /\ bodyEnd = "Failed" /\ respData = "ListAll" /\ emittedItemErrs = {"Item"} /\ emittedCompletedErrs = {"Unloc"} /\ lastAction = "CollectFailedFilterAndSplit")
ProbeFailedSourceErrorSeenByHook ==
    ~(pc = "Done" /\ bodyEnd = "Failed" /\ sourceKind = "Async" /\ hookSawTermErr /\ deliveredEnd = "Failed" /\ lastAction = "CollectDropAndFail")
ProbeFailedErrorsClearedEndsExhausted ==
    ~(pc = "Done" /\ bodyEnd = "Failed" /\ respData = "ListAll" /\ respErrors = {} /\ deliveredEnd = "Exhausted" /\ lastAction = "CollectExhaustedFilterRecords")
ProbeShortCircuitWithErrFails ==
    ~(pc = "Done" /\ wrapOutcome = "RespondSync" /\ respData = "None" /\ respErrors # {} /\ deliveredEnd = "Failed" /\ lastAction = "CollectShortCircuitedFailed")
ProbeShortCircuitDeliverItems ==
    ~(pc = "Done" /\ wrapOutcome = "ShortCircuitAsync" /\ respData = "ListAll" /\ deliveredEnd = "Exhausted" /\ lastAction = "CollectShortCircuitedDeliver")
ProbeShortCircuitExhausted ==
    ~(pc = "Done" /\ wrapOutcome = "RespondSync" /\ respData = "None" /\ respErrors = {} /\ deliveredEnd = "Exhausted" /\ lastAction = "CollectShortCircuitedExhausted")
ProbeCancelDeliverItems ==
    ~(pc = "Done" /\ wrapOutcome = "Cancelled" /\ respData = "ListAll" /\ lastAction = "CollectCancelledDeliver")
ProbeCancelWithErrFails ==
    ~(pc = "Done" /\ wrapOutcome = "Cancelled" /\ respData = "None" /\ respErrors # {} /\ deliveredEnd = "Failed" /\ lastAction = "CollectCancelledFailed")
ProbeCaughtUnwindExhausted ==
    ~(pc = "Done" /\ wrapOutcome = "CaughtUnwind" /\ respData = "None" /\ respErrors = {} /\ lastAction = "CollectCancelledExhausted")
ProbeOuterDropPending ==
    ~(pc = "OuterDropped" /\ ~innerCalled /\ lastAction = "DropOwned")
ProbeOuterDropRunning ==
    ~(pc = "OuterDropped" /\ innerCalled /\ ~bodyCompleted /\ lastAction = "DropOwned")
ProbeOuterDropCompletedMore ==
    ~(pc = "OuterDropped" /\ bodyEnd = "More" /\ lastAction = "DropOwned")
ProbeOuterDropCompletedFailed ==
    ~(pc = "OuterDropped" /\ bodyEnd = "Failed" /\ lastAction = "DropOwned")

=============================================================================
