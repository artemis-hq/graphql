------------------- MODULE IncrementalExecuteHandoff -------------------
\* Explicit single-owner state machine for the `Vec<NewRecord>` handoff and
\* response/data reconciliation across `run_execute_chain(...).await` in
\* `run_initial` and `run_group_instrumented`
\* (`crates/artemis-core/src/incremental/exec.rs` and `publisher.rs`):
\*   - `ExecuteUnitKind`, `ExecuteHandoffPhase`, `ExecuteResponseDataKind`,
\*     `ExecuteHandoffEvent`, `ExecuteHandoffAction`
\*   - `execute_handoff_transition` (28-pair table over
\*     `(ExecuteHandoffPhase, ExecuteHandoffEvent)`)
\*   - `IncrementalExecuteHandoff` (`Pending | Running | Completed(Vec<NewRecord>)
\*     | Collected`, with `Drop` driving `OuterDrop`)
\*   - `filter_reachable_records` / `record_reachable` (requires `Value::Object`
\*     for `Fragment`/`Group` and `Value::List` for `Stream`)
\*   - `GroupDone::data: Option<OrderedMap<String, Value>>` (making non-object
\*     settled group data unrepresentable at the type level).
\*
\* The 28-pair pure transition table is pinned row-for-row against the Rust
\* implementation by:
\*   `incremental::exec::tests::execute_handoff_transition_agrees_with_spec_on_every_pair`
EXTENDS FiniteSets

UnitKinds == {"Initial", "Group"}

RecordKinds == {"RootObj", "SubObj", "SubStream"}

DataShapes == {
    "None", "Null", "NonObject",
    "ObjAll", "ObjPrunedSub", "ObjPrunedStream", "ObjWrongType", "ObjEmpty"
}

ObjectDataShapes == {
    "ObjAll", "ObjPrunedSub", "ObjPrunedStream", "ObjWrongType", "ObjEmpty"
}

DataKindOf(d) ==
    IF d \in ObjectDataShapes THEN "Object" ELSE "NonObject"

\* Ground-truth reachability (`record_reachable` in `exec.rs`):
\*   - Fragment/Group targets MUST resolve to `Value::Object`
\*   - Stream targets MUST resolve to `Value::List`
IsRecordReachable(dataShape, rec) ==
    IF dataShape \notin ObjectDataShapes THEN FALSE
    ELSE IF rec = "RootObj" THEN TRUE
    ELSE IF rec = "SubObj" THEN dataShape \in {"ObjAll", "ObjPrunedStream"}
    ELSE IF rec = "SubStream" THEN dataShape \in {"ObjAll", "ObjPrunedSub"}
    ELSE FALSE

FilterReachable(recs, dataShape) ==
    { r \in recs : IsRecordReachable(dataShape, r) }

BodyDataFor(uk) ==
    IF uk = "Initial" THEN {"ObjAll", "Null"}
    ELSE {"ObjAll", "None"}

AllBodyRecordSets == {
    {},
    {"RootObj"},
    {"SubObj"},
    {"SubStream"},
    {"RootObj", "SubObj", "SubStream"}
}

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE: execute_handoff_transition (exec.rs)
\* Exact 28-pair table over (ExecuteHandoffPhase, ExecuteHandoffEvent).
\* Event encoding:
\*   "BodyStart"
\*   "BodyFinish"
\*   "CollectInitialObject"
\*   "CollectInitialNonObject"
\*   "CollectGroupObject"
\*   "CollectGroupNonObject"
\*   "OuterDrop"
\* Returns [phase |-> "Invalid", action |-> "Invalid"] for impossible pairs
\* (Rust returns None).
\* ---------------------------------------------------------------------------
CollectEvent(uk, dk) ==
    IF uk = "Initial" THEN
        IF dk = "Object" THEN "CollectInitialObject" ELSE "CollectInitialNonObject"
    ELSE
        IF dk = "Object" THEN "CollectGroupObject" ELSE "CollectGroupNonObject"

HandoffTransition(p, ev) ==
    IF p = "Pending" THEN
        IF ev = "BodyStart" THEN [phase |-> "Running", action |-> "MarkRunning"]
        ELSE IF ev \in {"CollectInitialObject", "CollectInitialNonObject", "CollectGroupObject"} THEN
            [phase |-> "Collected", action |-> "CollectShortCircuitedOk"]
        ELSE IF ev = "CollectGroupNonObject" THEN
            [phase |-> "Collected", action |-> "CollectShortCircuitedFailGroup"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "Running" THEN
        IF ev = "BodyFinish" THEN [phase |-> "Completed", action |-> "StoreRecords"]
        ELSE IF ev \in {"CollectInitialObject", "CollectInitialNonObject", "CollectGroupObject"} THEN
            [phase |-> "Collected", action |-> "CollectCancelledOk"]
        ELSE IF ev = "CollectGroupNonObject" THEN
            [phase |-> "Collected", action |-> "CollectCancelledFailGroup"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE IF p = "Completed" THEN
        IF ev \in {"CollectInitialObject", "CollectGroupObject"} THEN
            [phase |-> "Collected", action |-> "CollectFilterRecords"]
        ELSE IF ev = "CollectInitialNonObject" THEN
            [phase |-> "Collected", action |-> "CollectDropRecordsOk"]
        ELSE IF ev = "CollectGroupNonObject" THEN
            [phase |-> "Collected", action |-> "CollectDropRecordsFailGroup"]
        ELSE IF ev = "OuterDrop" THEN [phase |-> "Collected", action |-> "DropOwned"]
        ELSE [phase |-> "Invalid", action |-> "Invalid"]
    ELSE
        [phase |-> "Invalid", action |-> "Invalid"]

VARIABLES
    \* Immutable unit kind chosen in Init
    unitKind,                  \* "Initial" | "Group"
    \* Explicit `IncrementalExecuteHandoff` state
    handoffPhase,              \* "Pending" | "Running" | "Completed" | "Collected" | "Invalid"
    completedRecords,          \* SUBSET RecordKinds (payload of `Completed(Vec<NewRecord>)`)
    lastAction,                \* "None" | action names | "Invalid"
    \* Response state crossing `run_execute_chain`
    respData,                  \* DataShapes
    respIncrementalFlag,       \* BOOLEAN (placeholder `response.incremental` in `run_initial_body`)
    \* Execution / wrapper environment state
    pc,                        \* "Enter" | "WrapAsync" | "BodyPending" | "WrapAfterBody"
                               \* | "Collect" | "Done" | "OuterDropped"
    innerCalled,               \* BOOLEAN
    bodyCompleted,             \* BOOLEAN
    bodyData,                  \* DataShapes
    bodyRecords,               \* SUBSET RecordKinds
    bodyHadPendingStream,      \* BOOLEAN
    wrapOutcome,               \* "None" | "RespondSync" | "ShortCircuitAsync"
                               \* | "Cancelled" | "CaughtUnwind" | "Normal"
    wrapModifiedData,          \* BOOLEAN
    \* Delivered outputs to `publisher.rs`
    deliveredRecords,          \* SUBSET RecordKinds
    publishedInitialHasPending,\* BOOLEAN (`Initial` only)
    publishedInitialHasNext,   \* BOOLEAN (`Initial` only)
    groupAction,               \* "None" | "Settle" | "Fail" (`Group` only)
    deliveredGroupData,        \* DataShapes (`Group` only)
    \* Ghost ownership tracker for live `ItemStream` (`SubStream`)
    streamOwner                \* "None" | "Body" | "Completed" | "Publisher" | "Dropped"

vars == <<
    unitKind, handoffPhase, completedRecords, lastAction, respData,
    respIncrementalFlag, pc, innerCalled, bodyCompleted, bodyData, bodyRecords,
    bodyHadPendingStream, wrapOutcome, wrapModifiedData, deliveredRecords,
    publishedInitialHasPending, publishedInitialHasNext, groupAction,
    deliveredGroupData, streamOwner
>>

TypeOK ==
    /\ unitKind \in UnitKinds
    /\ handoffPhase \in {"Pending", "Running", "Completed", "Collected", "Invalid"}
    /\ completedRecords \subseteq RecordKinds
    /\ lastAction \in {
        "None", "MarkRunning", "StoreRecords",
        "CollectShortCircuitedOk", "CollectShortCircuitedFailGroup",
        "CollectCancelledOk", "CollectCancelledFailGroup",
        "CollectFilterRecords", "CollectDropRecordsOk",
        "CollectDropRecordsFailGroup", "DropOwned", "Invalid"
       }
    /\ respData \in DataShapes
    /\ respIncrementalFlag \in BOOLEAN
    /\ pc \in {"Enter", "WrapAsync", "BodyPending", "WrapAfterBody",
               "Collect", "Done", "OuterDropped"}
    /\ innerCalled \in BOOLEAN
    /\ bodyCompleted \in BOOLEAN
    /\ bodyData \in DataShapes
    /\ bodyRecords \subseteq RecordKinds
    /\ bodyHadPendingStream \in BOOLEAN
    /\ wrapOutcome \in {"None", "RespondSync", "ShortCircuitAsync",
                        "Cancelled", "CaughtUnwind", "Normal"}
    /\ wrapModifiedData \in BOOLEAN
    /\ deliveredRecords \subseteq RecordKinds
    /\ publishedInitialHasPending \in BOOLEAN
    /\ publishedInitialHasNext \in BOOLEAN
    /\ groupAction \in {"None", "Settle", "Fail"}
    /\ deliveredGroupData \in DataShapes
    /\ streamOwner \in {"None", "Body", "Completed", "Publisher", "Dropped"}

Init ==
    /\ unitKind \in UnitKinds
    /\ handoffPhase = "Pending"
    /\ completedRecords = {}
    /\ lastAction = "None"
    /\ respData = "None"
    /\ respIncrementalFlag = FALSE
    /\ pc = "Enter"
    /\ innerCalled = FALSE
    /\ bodyCompleted = FALSE
    /\ bodyData = "None"
    /\ bodyRecords = {}
    /\ bodyHadPendingStream = FALSE
    /\ wrapOutcome = "None"
    /\ wrapModifiedData = FALSE
    /\ deliveredRecords = {}
    /\ publishedInitialHasPending = FALSE
    /\ publishedInitialHasNext = FALSE
    /\ groupAction = "None"
    /\ deliveredGroupData = "None"
    /\ streamOwner = "None"

\* ---------------------------------------------------------------------------
\* ACTION 1: `wrap_execute` returns `ExecuteAction::Respond(resp)` synchronously.
\* ---------------------------------------------------------------------------
WrapRespondSync ==
    /\ pc = "Enter"
    /\ \E d \in DataShapes :
        /\ respData' = d
        /\ respIncrementalFlag' = FALSE
        /\ wrapOutcome' = "RespondSync"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        unitKind, handoffPhase, completedRecords, lastAction, innerCalled,
        bodyCompleted, bodyData, bodyRecords, bodyHadPendingStream,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 2: `wrap_execute` returns `Continue` or `Future`.
\* ---------------------------------------------------------------------------
WrapEnterAsync ==
    /\ pc = "Enter"
    /\ pc' = "WrapAsync"
    /\ UNCHANGED <<
        unitKind, handoffPhase, completedRecords, lastAction, respData,
        respIncrementalFlag, innerCalled, bodyCompleted, bodyData, bodyRecords,
        bodyHadPendingStream, wrapOutcome, wrapModifiedData, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 3: Async `wrap_execute` returns without polling `next.run(ctx)`.
\* ---------------------------------------------------------------------------
WrapAsyncShortCircuit ==
    /\ pc = "WrapAsync"
    /\ \E called \in BOOLEAN, d \in DataShapes :
        /\ innerCalled' = called
        /\ respData' = d
        /\ respIncrementalFlag' = FALSE
        /\ wrapOutcome' = "ShortCircuitAsync"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        unitKind, handoffPhase, completedRecords, lastAction, bodyCompleted,
        bodyData, bodyRecords, bodyHadPendingStream, wrapModifiedData,
        deliveredRecords, publishedInitialHasPending, publishedInitialHasNext,
        groupAction, deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 4: Base closure first poll calls `mark_running()` (`BodyStart`) and
\* suspends at `.await`.
\* ---------------------------------------------------------------------------
BodyStartAndSuspend ==
    /\ pc = "WrapAsync"
    /\ \E hasStream \in BOOLEAN :
        LET tr == HandoffTransition(handoffPhase, "BodyStart") IN
        /\ handoffPhase' = tr.phase
        /\ lastAction' = tr.action
        /\ innerCalled' = TRUE
        /\ bodyHadPendingStream' = hasStream
        /\ streamOwner' = IF hasStream THEN "Body" ELSE "None"
        /\ pc' = "BodyPending"
    /\ UNCHANGED <<
        unitKind, completedRecords, respData, respIncrementalFlag,
        bodyCompleted, bodyData, bodyRecords, wrapOutcome, wrapModifiedData,
        deliveredRecords, publishedInitialHasPending, publishedInitialHasNext,
        groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 5: Base closure starts (`BodyStart`) and finishes synchronously
\* (`BodyFinish`) in a single poll.
\* ---------------------------------------------------------------------------
BodyStartAndFinishSync ==
    /\ pc = "WrapAsync"
    /\ \E d \in BodyDataFor(unitKind), recs \in AllBodyRecordSets :
        /\ (d # "ObjAll" => recs = {})
        /\ LET tr1 == HandoffTransition(handoffPhase, "BodyStart")
               tr2 == HandoffTransition(tr1.phase, "BodyFinish")
           IN
           /\ handoffPhase' = tr2.phase
           /\ lastAction' = tr2.action
           /\ completedRecords' = recs
           /\ innerCalled' = TRUE
           /\ bodyCompleted' = TRUE
           /\ bodyData' = d
           /\ bodyRecords' = recs
           /\ respData' = d
           /\ respIncrementalFlag' = (unitKind = "Initial" /\ recs # {})
           /\ streamOwner' = IF "SubStream" \in recs THEN "Completed" ELSE "None"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        unitKind, bodyHadPendingStream, wrapOutcome, wrapModifiedData,
        deliveredRecords, publishedInitialHasPending, publishedInitialHasNext,
        groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 6: Suspended body completes and calls `store_records(records)`
\* (`BodyFinish`).
\* ---------------------------------------------------------------------------
BodyResumeAndFinish ==
    /\ pc = "BodyPending"
    /\ \E d \in BodyDataFor(unitKind), recs \in AllBodyRecordSets :
        /\ (d # "ObjAll" => recs = {})
        /\ (bodyHadPendingStream /\ d = "ObjAll" => "SubStream" \in recs)
        /\ LET tr == HandoffTransition(handoffPhase, "BodyFinish") IN
           /\ handoffPhase' = tr.phase
           /\ lastAction' = tr.action
           /\ completedRecords' = recs
           /\ bodyCompleted' = TRUE
           /\ bodyData' = d
           /\ bodyRecords' = recs
           /\ respData' = d
           /\ respIncrementalFlag' = (unitKind = "Initial" /\ recs # {})
           /\ streamOwner' =
                IF "SubStream" \in recs THEN "Completed"
                ELSE IF bodyHadPendingStream THEN "Dropped"
                ELSE "None"
           /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        unitKind, innerCalled, bodyHadPendingStream, wrapOutcome,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 7: Async `wrap_execute` cancels/drops pending inner future or catches
\* an unwind from it (dropping `Unit` and any partial `ItemStream`), returning
\* a fallback `ExecutionResponse`.
\* ---------------------------------------------------------------------------
WrapCancelOrCatchPendingBody ==
    /\ pc = "BodyPending"
    /\ \E reason \in {"Cancelled", "CaughtUnwind"}, d \in DataShapes :
        /\ wrapOutcome' = reason
        /\ respData' = d
        /\ respIncrementalFlag' = FALSE
        /\ streamOwner' = IF bodyHadPendingStream THEN "Dropped" ELSE "None"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        unitKind, handoffPhase, completedRecords, lastAction, innerCalled,
        bodyCompleted, bodyData, bodyRecords, bodyHadPendingStream,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 8: Async `wrap_execute` returns after awaiting `next.run(ctx).await`.
\* May return response unmodified, replace it, or mutate `response.data` in
\* place (preserving `respIncrementalFlag`).
\* ---------------------------------------------------------------------------
WrapReturnAfterBody ==
    /\ pc = "WrapAfterBody"
    /\ \E d \in DataShapes, replaceWhole \in BOOLEAN :
        /\ respData' = d
        /\ respIncrementalFlag' = IF replaceWhole THEN FALSE ELSE respIncrementalFlag
        /\ wrapModifiedData' = (d # bodyData)
        /\ wrapOutcome' = "Normal"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        unitKind, handoffPhase, completedRecords, lastAction, innerCalled,
        bodyCompleted, bodyData, bodyRecords, bodyHadPendingStream,
        deliveredRecords, publishedInitialHasPending, publishedInitialHasNext,
        groupAction, deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 9: Post-`await` `collect_initial` / `collect_group` + publisher
\* handoff, driven exclusively by `HandoffTransition(handoffPhase, CollectEvent)`.
\* ---------------------------------------------------------------------------
CollectExplicit ==
    /\ pc = "Collect"
    /\ LET ev == CollectEvent(unitKind, DataKindOf(respData))
           tr == HandoffTransition(handoffPhase, ev)
           kept == IF tr.action = "CollectFilterRecords"
                   THEN FilterReachable(completedRecords, respData)
                   ELSE {}
       IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ completedRecords' = {}
       /\ deliveredRecords' = kept
       /\ streamOwner' =
            IF "SubStream" \in kept THEN "Publisher"
            ELSE IF streamOwner = "Completed" THEN "Dropped"
            ELSE streamOwner
       /\ IF unitKind = "Initial" THEN
            \* `collect_initial` clears `response.incremental = None`;
            \* `publish` sets `hasNext: true` iff `graph.has_next()` (`kept # {}`).
            /\ respIncrementalFlag' = FALSE
            /\ publishedInitialHasPending' = (kept # {})
            /\ publishedInitialHasNext' = (kept # {})
            /\ UNCHANGED <<groupAction, deliveredGroupData>>
          ELSE
            \* `collect_group` yields `Option<OrderedMap<String, Value>>`:
            \* `None` on `*FailGroup` -> `Graph::group_done` takes `Fail`,
            \* `Some(map)` otherwise -> `Graph::group_done` takes `Settle`.
            /\ IF tr.action \in {
                    "CollectShortCircuitedFailGroup",
                    "CollectCancelledFailGroup",
                    "CollectDropRecordsFailGroup"
                  } THEN
                 /\ groupAction' = "Fail"
                 /\ deliveredGroupData' = "None"
               ELSE
                 /\ groupAction' = "Settle"
                 /\ deliveredGroupData' = respData
            /\ UNCHANGED <<respIncrementalFlag, publishedInitialHasPending, publishedInitialHasNext>>
       /\ pc' = "Done"
    /\ UNCHANGED <<
        unitKind, respData, innerCalled, bodyCompleted, bodyData, bodyRecords,
        bodyHadPendingStream, wrapOutcome, wrapModifiedData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 10: Outer `run_initial` / `run_group_instrumented` future dropped
\* before `Collect` runs (`Drop for IncrementalExecuteHandoff` -> `OuterDrop`).
\* ---------------------------------------------------------------------------
OuterFutureDrop ==
    /\ pc \in {"WrapAsync", "BodyPending", "WrapAfterBody"}
    /\ LET tr == HandoffTransition(handoffPhase, "OuterDrop") IN
       /\ handoffPhase' = tr.phase
       /\ lastAction' = tr.action
       /\ completedRecords' = {}
       /\ streamOwner' =
            IF streamOwner \in {"Body", "Completed"} THEN "Dropped"
            ELSE streamOwner
       /\ pc' = "OuterDropped"
    /\ UNCHANGED <<
        unitKind, respData, respIncrementalFlag, innerCalled, bodyCompleted,
        bodyData, bodyRecords, bodyHadPendingStream, wrapOutcome,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData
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

VariantPayloadMatchesPhase ==
    /\ (completedRecords # {}) => (handoffPhase = "Completed")
    /\ (pc = "BodyPending") => (handoffPhase = "Running")
    /\ (pc \in {"Done", "OuterDropped"}) => (handoffPhase = "Collected")

NoPendingWithoutObjectData ==
    (pc = "Done" /\ unitKind = "Initial" /\ respData \notin ObjectDataShapes) =>
        ~publishedInitialHasPending

InitialHasNextMatchesPending ==
    (pc = "Done" /\ unitKind = "Initial") =>
        (publishedInitialHasNext <=> publishedInitialHasPending)

GroupSettleRequiresObjectData ==
    (pc = "Done" /\ unitKind = "Group") =>
        /\ (groupAction = "Settle") <=> (respData \in ObjectDataShapes)
        /\ (groupAction = "Settle") => (deliveredGroupData = respData)
        /\ (groupAction = "Fail") => (deliveredGroupData = "None" /\ deliveredRecords = {})

StreamDroppedWhenUnreachableOrAborted ==
    /\ (pc = "Done" /\ "SubStream" \in deliveredRecords) =>
         (streamOwner = "Publisher" /\ IsRecordReachable(respData, "SubStream"))
    /\ (pc = "Done" /\ "SubStream" \notin deliveredRecords) =>
         (streamOwner \in {"None", "Dropped"})
    /\ (pc = "OuterDropped") =>
         (streamOwner \in {"None", "Dropped"})

AllDeliveredRecordsReachable ==
    (pc = "Done") =>
        \A r \in deliveredRecords : IsRecordReachable(respData, r)

UnmodifiedBodyPreservesRecords ==
    (pc = "Done" /\ bodyCompleted /\ ~wrapModifiedData) =>
        (deliveredRecords = bodyRecords)

AbortedDeliversNoRecords ==
    (pc = "Done" /\ wrapOutcome \in {"RespondSync", "ShortCircuitAsync", "Cancelled", "CaughtUnwind"}) =>
        (deliveredRecords = {})

\* ---------------------------------------------------------------------------
\* PROBES (most-specific to least-specific; all must be REACHABLE)
\* ---------------------------------------------------------------------------

ProbeInitialPrunedSub == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "ObjPrunedSub" /\ lastAction = "CollectFilterRecords")
ProbeInitialPrunedStream == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "ObjPrunedStream" /\ "SubStream" \in bodyRecords /\ streamOwner = "Dropped")
ProbeInitialWrongType == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "ObjWrongType" /\ "SubObj" \in bodyRecords /\ "SubObj" \notin deliveredRecords)
ProbeInitialNullData == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "Null" /\ lastAction = "CollectDropRecordsOk")
ProbeInitialNoneData == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "None" /\ lastAction = "CollectDropRecordsOk")
ProbeGroupNullData == ~(pc = "Done" /\ unitKind = "Group" /\ bodyCompleted /\ respData = "Null" /\ groupAction = "Fail" /\ lastAction = "CollectDropRecordsFailGroup")
ProbeGroupNonObjectData == ~(pc = "Done" /\ unitKind = "Group" /\ wrapOutcome = "RespondSync" /\ respData = "NonObject" /\ groupAction = "Fail" /\ lastAction = "CollectShortCircuitedFailGroup")
ProbeGroupPrunedSub == ~(pc = "Done" /\ unitKind = "Group" /\ bodyCompleted /\ respData = "ObjPrunedSub" /\ lastAction = "CollectFilterRecords")
ProbeGroupPrunedStream == ~(pc = "Done" /\ unitKind = "Group" /\ bodyCompleted /\ respData = "ObjPrunedStream" /\ "SubStream" \in bodyRecords /\ streamOwner = "Dropped")
ProbeInitialCancelPending == ~(pc = "Done" /\ unitKind = "Initial" /\ wrapOutcome = "Cancelled" /\ lastAction = "CollectCancelledOk")
ProbeGroupCancelPending == ~(pc = "Done" /\ unitKind = "Group" /\ wrapOutcome = "Cancelled" /\ respData = "Null" /\ lastAction = "CollectCancelledFailGroup")
ProbeCaughtUnwind == ~(pc = "Done" /\ wrapOutcome = "CaughtUnwind" /\ lastAction \in {"CollectCancelledOk", "CollectCancelledFailGroup"})
ProbeShortCircuitSync == ~(pc = "Done" /\ wrapOutcome = "RespondSync" /\ lastAction = "CollectShortCircuitedOk")
ProbeShortCircuitAsync == ~(pc = "Done" /\ wrapOutcome = "ShortCircuitAsync" /\ lastAction = "CollectShortCircuitedOk")
ProbeOuterDropPending == ~(pc = "OuterDropped" /\ ~innerCalled /\ lastAction = "DropOwned")
ProbeOuterDropRunning == ~(pc = "OuterDropped" /\ innerCalled /\ ~bodyCompleted /\ lastAction = "DropOwned")
ProbeOuterDropCompleted == ~(pc = "OuterDropped" /\ bodyCompleted /\ lastAction = "DropOwned")

=============================================================================
