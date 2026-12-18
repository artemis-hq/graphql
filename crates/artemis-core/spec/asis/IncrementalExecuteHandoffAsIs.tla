---------------- MODULE IncrementalExecuteHandoffAsIs ----------------
\* As-is model of the `records_slot: Mutex<Vec<NewRecord>>` side-channel handoff
\* across `run_execute_chain(...).await` in:
\*   - `run_initial` (`crates/artemis-core/src/incremental/exec.rs:782-811`)
\*   - `run_initial_body` (`exec.rs:813-860`)
\*   - `run_group_instrumented` (`exec.rs:1278-1336`)
\*   - `Graph::group_done` (`crates/artemis-core/src/incremental/publisher.rs:651-700`)
\*   - `publish` (`publisher.rs:879-894`)
\*
\* State variables mirror the raw code as written:
\*   - `recordsSlot`: subset of `RecordKinds` (`exec.rs:791`, `exec.rs:1294`)
\*   - `respData`: `Option<Value>` returned by `run_execute_chain`
\*   - `respIncrementalFlag`: `response.incremental.is_some()` placeholder set by
\*     `run_initial_body` (`exec.rs:840-847`)
\*
\* Environment models every path through `run_execute_chain`
\* (`instrumentation/runners.rs:722-787`) and `NextExecute::run`
\* (`instrumentation/mod.rs:1870-1920`):
\*   - sync short-circuit (`ExecuteAction::Respond`)
\*   - async short-circuit without polling `next.run(ctx)`
\*   - polling `next.run(ctx)` into `BodyPending`, then cancelling/dropping or
\*     catching an unwind and returning a fallback `ExecutionResponse`
\*   - polling `next.run(ctx)` to completion, then returning the response
\*     unmodified, replacing it with `data: None` / `Some(Value::Null)` /
\*     `Some(non-Object)`, or mutating/pruning subtrees in `response.data`
\*   - dropping the outer future before collection.
\*
\* Ghost ownership variable `streamOwner` tracks any live `ItemStream` inside a
\* `SubStream` (`NewRecord::Stream`):
\*   "None" | "Body" | "Slot" | "Publisher" | "Dropped"
EXTENDS FiniteSets

UnitKinds == {"Initial", "Group"}

\* Representative records a unit body can discover:
\*   - "RootObj":   a deferred Fragment/Group at `root_path` (requires root `Value::Object`)
\*   - "SubObj":    a deferred Fragment/Group at `root_path/sub` (requires `data.sub` is `Value::Object`)
\*   - "SubStream": a `@stream` with a live `ItemStream` at `root_path/items` (requires `data.items` is `Value::List`)
RecordKinds == {"RootObj", "SubObj", "SubStream"}

\* Representative shapes of `ExecutionResponse.data`:
\*   - "None"            : `None` (e.g., `ExecutionResponse::from_errors(...)`)
\*   - "Null"            : `Some(Value::Null)`
\*   - "NonObject"       : `Some(Value::Int(42))` / `Value::String` / `Value::List`
\*   - "ObjAll"          : `Some(Value::Object({"sub": {}, "items": []}))`
\*   - "ObjPrunedSub"    : `Some(Value::Object({"sub": null, "items": []}))`
\*   - "ObjPrunedStream" : `Some(Value::Object({"sub": {}, "items": null}))`
\*   - "ObjWrongType"    : `Some(Value::Object({"sub": "x", "items": "x"}))`
\*   - "ObjEmpty"        : `Some(Value::Object({}))`
DataShapes == {
    "None", "Null", "NonObject",
    "ObjAll", "ObjPrunedSub", "ObjPrunedStream", "ObjWrongType", "ObjEmpty"
}

ObjectDataShapes == {
    "ObjAll", "ObjPrunedSub", "ObjPrunedStream", "ObjWrongType", "ObjEmpty"
}

\* Ground-truth reachability for GraphQL incremental delivery:
\*   - Fragment/Group targets MUST resolve to `Value::Object`
\*   - Stream targets MUST resolve to `Value::List`
IsRecordReachable(dataShape, rec) ==
    IF dataShape \notin ObjectDataShapes THEN FALSE
    ELSE IF rec = "RootObj" THEN TRUE
    ELSE IF rec = "SubObj" THEN dataShape \in {"ObjAll", "ObjPrunedStream"}
    ELSE IF rec = "SubStream" THEN dataShape \in {"ObjAll", "ObjPrunedSub"}
    ELSE FALSE

\* Valid `data` produced by the body itself (`run_initial_body` / `run_group_body`):
\*   - Initial: `Some(Value::Object(_))` (with records filtered by `unit.finish`)
\*     or `Some(Value::Null)` (root null bubble, empty records)
\*   - Group:   `Some(Value::Object(_))` or `None` (null bubble, empty records)
BodyDataFor(uk) ==
    IF uk = "Initial" THEN {"ObjAll", "Null"}
    ELSE {"ObjAll", "None"}

\* Representative non-empty / empty record subsets a body can discover
AllBodyRecordSets == {
    {},
    {"RootObj"},
    {"SubObj"},
    {"SubStream"},
    {"RootObj", "SubObj", "SubStream"}
}

VARIABLES
    \* Immutable unit kind chosen in Init
    unitKind,                  \* "Initial" | "Group"
    \* AS-IS code state (`exec.rs:791`, `exec.rs:1294`)
    recordsSlot,               \* SUBSET RecordKinds
    respData,                  \* DataShapes
    respIncrementalFlag,       \* BOOLEAN (placeholder `response.incremental` in `run_initial_body`)
    \* Execution / wrapper environment state
    pc,                        \* "Enter" | "WrapAsync" | "BodyPending" | "WrapAfterBody"
                               \* | "Collect" | "Done" | "OuterDropped"
    innerCalled,               \* BOOLEAN
    bodyCompleted,             \* BOOLEAN
    bodyData,                  \* DataShapes
    bodyRecords,               \* SUBSET RecordKinds
    bodyHadPendingStream,      \* BOOLEAN (body created a live ItemStream before suspending)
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
    streamOwner                \* "None" | "Body" | "Slot" | "Publisher" | "Dropped"

vars == <<
    unitKind, recordsSlot, respData, respIncrementalFlag, pc, innerCalled,
    bodyCompleted, bodyData, bodyRecords, bodyHadPendingStream, wrapOutcome,
    wrapModifiedData, deliveredRecords, publishedInitialHasPending,
    publishedInitialHasNext, groupAction, deliveredGroupData, streamOwner
>>

TypeOK ==
    /\ unitKind \in UnitKinds
    /\ recordsSlot \subseteq RecordKinds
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
    /\ streamOwner \in {"None", "Body", "Slot", "Publisher", "Dropped"}

Init ==
    /\ unitKind \in UnitKinds
    /\ recordsSlot = {}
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
\* ACTION 1: `wrap_execute` returns `ExecuteAction::Respond(resp)` synchronously
\* (`runners.rs:760-763`). Body never runs.
\* ---------------------------------------------------------------------------
WrapRespondSync ==
    /\ pc = "Enter"
    /\ \E d \in DataShapes :
        /\ respData' = d
        /\ respIncrementalFlag' = FALSE
        /\ wrapOutcome' = "RespondSync"
        /\ pc' = "Collect"
    /\ UNCHANGED <<
        unitKind, recordsSlot, innerCalled, bodyCompleted, bodyData,
        bodyRecords, bodyHadPendingStream, wrapModifiedData, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 2: `wrap_execute` returns `Continue` or `Future` (`runners.rs:756,764`).
\* ---------------------------------------------------------------------------
WrapEnterAsync ==
    /\ pc = "Enter"
    /\ pc' = "WrapAsync"
    /\ UNCHANGED <<
        unitKind, recordsSlot, respData, respIncrementalFlag, innerCalled,
        bodyCompleted, bodyData, bodyRecords, bodyHadPendingStream, wrapOutcome,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData, streamOwner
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
        unitKind, recordsSlot, bodyCompleted, bodyData, bodyRecords,
        bodyHadPendingStream, wrapModifiedData, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 4: Base closure starts polling and suspends at `.await` inside
\* `run_initial_body` (`exec.rs:799`) or `execute_fields_step` (`exec.rs:1315`).
\* `Unit` may already have recorded a live `ItemStream` in `unit.records`.
\* ---------------------------------------------------------------------------
BodyStartAndSuspend ==
    /\ pc = "WrapAsync"
    /\ \E hasStream \in BOOLEAN :
        /\ innerCalled' = TRUE
        /\ bodyHadPendingStream' = hasStream
        /\ streamOwner' = IF hasStream THEN "Body" ELSE "None"
        /\ pc' = "BodyPending"
    /\ UNCHANGED <<
        unitKind, recordsSlot, respData, respIncrementalFlag, bodyCompleted,
        bodyData, bodyRecords, wrapOutcome, wrapModifiedData, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 5: Base closure finishes in one poll (`exec.rs:798-804`, `1302-1323`).
\* Writes `records_slot` and sets placeholder `response.incremental` for Initial.
\* ---------------------------------------------------------------------------
BodyStartAndFinishSync ==
    /\ pc = "WrapAsync"
    /\ \E d \in BodyDataFor(unitKind), recs \in AllBodyRecordSets :
        /\ (d # "ObjAll" => recs = {})
        /\ innerCalled' = TRUE
        /\ bodyCompleted' = TRUE
        /\ bodyData' = d
        /\ bodyRecords' = recs
        /\ recordsSlot' = recs
        /\ respData' = d
        /\ respIncrementalFlag' = (unitKind = "Initial" /\ recs # {})
        /\ streamOwner' = IF "SubStream" \in recs THEN "Slot" ELSE "None"
        /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        unitKind, bodyHadPendingStream, wrapOutcome, wrapModifiedData,
        deliveredRecords, publishedInitialHasPending, publishedInitialHasNext,
        groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 6: Suspended body finishes (`exec.rs:799-804`, `1315-1323`).
\* ---------------------------------------------------------------------------
BodyResumeAndFinish ==
    /\ pc = "BodyPending"
    /\ \E d \in BodyDataFor(unitKind), recs \in AllBodyRecordSets :
        /\ (d # "ObjAll" => recs = {})
        /\ (bodyHadPendingStream /\ d = "ObjAll" => "SubStream" \in recs)
        /\ bodyCompleted' = TRUE
        /\ bodyData' = d
        /\ bodyRecords' = recs
        /\ recordsSlot' = recs
        /\ respData' = d
        /\ respIncrementalFlag' = (unitKind = "Initial" /\ recs # {})
        /\ streamOwner' =
            IF "SubStream" \in recs THEN "Slot"
            ELSE IF bodyHadPendingStream THEN "Dropped"
            ELSE "None"
        /\ pc' = "WrapAfterBody"
    /\ UNCHANGED <<
        unitKind, innerCalled, bodyHadPendingStream, wrapOutcome,
        wrapModifiedData, deliveredRecords, publishedInitialHasPending,
        publishedInitialHasNext, groupAction, deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 7: Async `wrap_execute` cancels/drops the pending inner future or
\* catches a panic unwind from it (dropping `Unit` and any partial `ItemStream`)
\* and returns a fallback `ExecutionResponse`.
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
        unitKind, recordsSlot, innerCalled, bodyCompleted, bodyData,
        bodyRecords, bodyHadPendingStream, wrapModifiedData, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 8: Async `wrap_execute` finishes after awaiting `next.run(ctx).await`.
\* May return the body's response unmodified, replace it with a fresh response
\* (`respIncrementalFlag' = FALSE`), or mutate `response.data` in place
\* (preserving `respIncrementalFlag`).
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
        unitKind, recordsSlot, innerCalled, bodyCompleted, bodyData,
        bodyRecords, bodyHadPendingStream, deliveredRecords,
        publishedInitialHasPending, publishedInitialHasNext, groupAction,
        deliveredGroupData, streamOwner
       >>

\* ---------------------------------------------------------------------------
\* ACTION 9: Post-`await` collection + publisher handoff AS-IS:
\*   - `run_initial` (`exec.rs:807-810`) + `publish` (`publisher.rs:886-893`):
\*     no re-filtering of `records_slot`, no clearing of `response.incremental`.
\*   - `run_group_instrumented` (`exec.rs:1326-1335`) + `Graph::group_done`
\*     (`publisher.rs:656-699`):
\*     no re-filtering of `records_slot`, no non-Object normalization (`Some(Null)`
\*     and `Some(NonObject)` take the `Some(data) => Settle` branch!).
\* ---------------------------------------------------------------------------
CollectAsIs ==
    /\ pc = "Collect"
    /\ IF unitKind = "Initial" THEN
         /\ deliveredRecords' = recordsSlot
         /\ recordsSlot' = {}
         /\ publishedInitialHasPending' = (recordsSlot # {})
         /\ publishedInitialHasNext' = (recordsSlot # {} \/ respIncrementalFlag)
         /\ streamOwner' =
              IF "SubStream" \in recordsSlot THEN "Publisher"
              ELSE streamOwner
         /\ UNCHANGED <<groupAction, deliveredGroupData>>
       ELSE
         \* `run_group_instrumented` + `Graph::group_done`:
         \* `None` -> Fail (drops `done.records`), `Some(_)` -> Settle (adds `done.records`!)
         /\ IF respData = "None" THEN
              /\ groupAction' = "Fail"
              /\ deliveredGroupData' = "None"
              /\ deliveredRecords' = {}
              /\ streamOwner' =
                   IF "SubStream" \in recordsSlot THEN "Dropped"
                   ELSE streamOwner
            ELSE
              /\ groupAction' = "Settle"
              /\ deliveredGroupData' = respData
              /\ deliveredRecords' = recordsSlot
              /\ streamOwner' =
                   IF "SubStream" \in recordsSlot THEN "Publisher"
                   ELSE streamOwner
         /\ recordsSlot' = {}
         /\ UNCHANGED <<publishedInitialHasPending, publishedInitialHasNext>>
    /\ pc' = "Done"
    /\ UNCHANGED <<
        unitKind, respData, respIncrementalFlag, innerCalled, bodyCompleted,
        bodyData, bodyRecords, bodyHadPendingStream, wrapOutcome,
        wrapModifiedData
       >>

\* ---------------------------------------------------------------------------
\* ACTION 10: Outer `run_initial` / `run_group_instrumented` future dropped
\* while pending inside `run_execute_chain(...).await`.
\* ---------------------------------------------------------------------------
OuterFutureDrop ==
    /\ pc \in {"WrapAsync", "BodyPending", "WrapAfterBody"}
    /\ recordsSlot' = {}
    /\ streamOwner' =
         IF streamOwner \in {"Body", "Slot"} THEN "Dropped"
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
    \/ CollectAsIs
    \/ OuterFutureDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* INVARIANTS (intended rules)
\* ---------------------------------------------------------------------------

\* Rule 1: Every delivered record must be reachable in the final `respData`
\* with the required JSON value kind (Object for defer, List for stream).
AllDeliveredRecordsReachable ==
    (pc = "Done") =>
        \A r \in deliveredRecords : IsRecordReachable(respData, r)

\* Rule 2 (Initial): A non-Object initial `data` (`None`, `Null`, `NonObject`)
\* must never announce pending incremental work.
NoPendingWithoutObjectData ==
    (pc = "Done" /\ unitKind = "Initial" /\ respData \notin ObjectDataShapes) =>
        ~publishedInitialHasPending

\* Rule 3 (Initial): `hasNext: true` on the initial payload iff pending work exists.
InitialHasNextMatchesPending ==
    (pc = "Done" /\ unitKind = "Initial") =>
        (publishedInitialHasNext <=> publishedInitialHasPending)

\* Rule 4 (Group): Settling a deferred group requires Object data; `None`,
\* `Null`, or `NonObject` must fail the group with no delivered records.
GroupSettleRequiresObjectData ==
    (pc = "Done" /\ unitKind = "Group") =>
        /\ (groupAction = "Settle") <=> (respData \in ObjectDataShapes)
        /\ (groupAction = "Settle") => (deliveredGroupData = respData)
        /\ (groupAction = "Fail") => (deliveredGroupData = "None" /\ deliveredRecords = {})

\* Rule 5: A live `ItemStream` reaches `Publisher` iff it is in `deliveredRecords`
\* AND reachable; otherwise it is dropped (never leaked or handed to publisher unreachable).
StreamDroppedWhenUnreachableOrAborted ==
    /\ (pc = "Done" /\ "SubStream" \in deliveredRecords) =>
         (streamOwner = "Publisher" /\ IsRecordReachable(respData, "SubStream"))
    /\ (pc = "Done" /\ "SubStream" \notin deliveredRecords) =>
         (streamOwner \in {"None", "Dropped"})
    /\ (pc = "OuterDropped") =>
         (streamOwner \in {"None", "Dropped"})

\* Rule 6: Unmodified body response preserves all discovered records.
UnmodifiedBodyPreservesRecords ==
    (pc = "Done" /\ bodyCompleted /\ ~wrapModifiedData) =>
        (deliveredRecords = bodyRecords)

\* Rule 7: Aborted `wrap_execute` (short-circuit, cancel, caught unwind) never
\* delivers records.
AbortedDeliversNoRecords ==
    (pc = "Done" /\ wrapOutcome \in {"RespondSync", "ShortCircuitAsync", "Cancelled", "CaughtUnwind"}) =>
        (deliveredRecords = {})

\* ---------------------------------------------------------------------------
\* PROBES (most-specific to least-specific)
\* ---------------------------------------------------------------------------

ProbeInitialPrunedSub == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "ObjPrunedSub")
ProbeInitialNullData == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "Null")
ProbeInitialNoneData == ~(pc = "Done" /\ unitKind = "Initial" /\ bodyCompleted /\ respData = "None")
ProbeGroupNullData == ~(pc = "Done" /\ unitKind = "Group" /\ bodyCompleted /\ respData = "Null")
ProbeGroupPrunedSub == ~(pc = "Done" /\ unitKind = "Group" /\ bodyCompleted /\ respData = "ObjPrunedSub")
ProbeInitialCancelPending == ~(pc = "Done" /\ unitKind = "Initial" /\ wrapOutcome = "Cancelled")
ProbeGroupCancelPending == ~(pc = "Done" /\ unitKind = "Group" /\ wrapOutcome = "Cancelled")
ProbeCaughtUnwind == ~(pc = "Done" /\ wrapOutcome = "CaughtUnwind")
ProbeShortCircuitSync == ~(pc = "Done" /\ wrapOutcome = "RespondSync")
ProbeShortCircuitAsync == ~(pc = "Done" /\ wrapOutcome = "ShortCircuitAsync")
ProbeOuterDropRunning == ~(pc = "OuterDropped" /\ innerCalled /\ ~bodyCompleted)
ProbeOuterDropCompleted == ~(pc = "OuterDropped" /\ bodyCompleted)

=============================================================================
