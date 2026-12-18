---------------------------- MODULE TimedExecute ----------------------------
\* Model of the explicit timed single-response execution and request/execute
\* hook lifecycle (`TimedExecutePhase`, `TimedExecuteEvent`, `TimedExecuteAction`,
\* `timed_execute_transition`, `ExecuteCommit`, `TimedExecuteTracker`) in
\* `crates/artemis-core/src/executor/timed.rs`, wired across all four timed
\* single-response entry points:
\*   1. `execute_timed` / `execute_inner` / `execute_instrumented` (`src/executor/mod.rs`)
\*   2. `execute_document_timed` / `execute_document_inner` / `execute_document_instrumented`
\*      (`src/executor/mod.rs`)
\*   3. `execute_incremental_timed` / `execute_incremental_inner` / `execute_incremental_instrumented`
\*      (`src/incremental/mod.rs`)
\*   4. `subscribe_timed` / `subscribe_inner` / `subscribe_instrumented`
\*      (`src/subscription.rs`)
\* and their interaction with `execute_operation_with_phases_outcome` (`src/executor/mod.rs`),
\* `NextExecute::run` (`src/instrumentation/mod.rs`), `RequestHooks`, `ExecuteHooksRange`,
\* `CancelGuard`, and `TimeoutFuture` (`src/timeout.rs`).
\*
\* `TimedExecuteTransition(p, ev)` mirrors `timed_execute_transition` (35 pairs)
\* row for row and is pinned by
\* `executor::timed::tests::timed_execute_transition_agrees_with_spec_on_every_pair`.
EXTENDS Naturals

Entries == {"Execute", "ExecuteDoc", "IncrementalSingle", "SubscribeSingle"}

\* ---------------------------------------------------------------------------
\* Pure transition table (35 pairs, pinned in `executor::timed::tests`).

TimedExecuteTransition(p, ev) ==
    CASE p = "Parsing" /\ ev = "ParseOk"
            -> [ph |-> "Preparing", act |-> "ContinueToPrepare"]
      [] p = "Parsing" /\ ev = "RequestError"
            -> [ph |-> "Done", act |-> "CommitRequestError"]
      [] p = "Parsing" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "AbortTimeout"]
      [] p = "Parsing" /\ ev \in {"PrepareOk", "ExecuteReady", "RequestEnd", "StreamHandoff"}
            -> [ph |-> "Parsing", act |-> "Invalid"]

      [] p = "Preparing" /\ ev = "PrepareOk"
            -> [ph |-> "Executing", act |-> "ContinueToExecute"]
      [] p = "Preparing" /\ ev = "RequestError"
            -> [ph |-> "Done", act |-> "CommitRequestError"]
      [] p = "Preparing" /\ ev = "StreamHandoff"
            -> [ph |-> "Done", act |-> "HandoffStream"]
      [] p = "Preparing" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "AbortTimeout"]
      [] p = "Preparing" /\ ev \in {"ParseOk", "ExecuteReady", "RequestEnd"}
            -> [ph |-> "Preparing", act |-> "Invalid"]

      [] p = "Executing" /\ ev = "ExecuteReady"
            -> [ph |-> "ExecuteCommitted", act |-> "CommitExecute"]
      [] p = "Executing" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "AbortTimeout"]
      [] p = "Executing" /\ ev \in {"ParseOk", "PrepareOk", "RequestError", "RequestEnd", "StreamHandoff"}
            -> [ph |-> "Executing", act |-> "Invalid"]

      [] p = "ExecuteCommitted" /\ ev = "RequestEnd"
            -> [ph |-> "Done", act |-> "FinishRequest"]
      [] p = "ExecuteCommitted" /\ ev = "Cancelled"
            -> [ph |-> "ExecuteCommitted", act |-> "IgnoreCancel"]
      [] p = "ExecuteCommitted" /\ ev \in {"ParseOk", "PrepareOk", "RequestError", "ExecuteReady", "StreamHandoff"}
            -> [ph |-> "ExecuteCommitted", act |-> "Invalid"]

      [] p = "Done" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "IgnoreCancel"]
      [] p = "Done" /\ ev \in {"ParseOk", "PrepareOk", "RequestError", "ExecuteReady", "RequestEnd", "StreamHandoff"}
            -> [ph |-> "Done", act |-> "Invalid"]

      [] OTHER -> [ph |-> "invalid", act |-> "Invalid"]

VARIABLES
    entry,                       \* Which timed single-response entry point
    hasReqHook,                  \* RequestHooks active
    hasExecHook,                 \* ExecuteHooksRange active
    phase,                       \* TimedExecutePhase: "Parsing" | "Preparing" | "Executing" | "ExecuteCommitted" | "Done"
    subStep,                     \* Within-phase progress: "Entry" | "InExec" | "NestedDone" | "Settling" | "Done"
    cancelPhase,                 \* CancelInner.phase: "Active" | "Disarmed" | "Cancelled"
    expired,                     \* Wall-clock Instant::now() >= budget.deadline
    reqHook,                     \* "None" | "Open" | "Ended" | "Cancelled" | "Disarmed"
    execHook,                    \* "None" | "Open" | "Ended" | "Cancelled"
    nestedExecHook,              \* "None" | "Ended" | "Cancelled" (inner `NextExecute::run` layer)
    stepKind,                    \* "None" | "ParseErr" | "PrepareErr" | "ExecRespond" | "ExecNested" | "ExecBody" | "Stream"
    outcome,                     \* "Pending" | "OkData" | "ReqError" | "Timeout" | "Stream" | "Panicked"
    sawInvalid,                  \* TRUE if any `TimedExecuteTransition` returned "Invalid"
    violationFlags               \* Record of checked guard invariants (all must stay FALSE)

vars == <<
    entry, hasReqHook, hasExecHook, phase, subStep, cancelPhase, expired,
    reqHook, execHook, nestedExecHook, stepKind, outcome, sawInvalid, violationFlags
>>

IsCancelledNow ==
    cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ expired)

FinishTimeoutFuture(nextCancelPhase) ==
    IF nextCancelPhase = "Active" THEN "Disarmed" ELSE nextCancelPhase

FlagNames == {"prepAfterCancel", "execStartAfterCancel", "execEndAfterCancel", "reqErrAfterCancel"}
NoViolations == [k \in FlagNames |-> FALSE]

TypeOK ==
    /\ entry \in Entries
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ phase \in {"Parsing", "Preparing", "Executing", "ExecuteCommitted", "Done"}
    /\ subStep \in {"Entry", "InExec", "NestedDone", "Settling", "Done"}
    /\ cancelPhase \in {"Active", "Disarmed", "Cancelled"}
    /\ expired \in BOOLEAN
    /\ reqHook \in {"None", "Open", "Ended", "Cancelled", "Disarmed"}
    /\ execHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ nestedExecHook \in {"None", "Ended", "Cancelled"}
    /\ stepKind \in {"None", "ParseErr", "PrepareErr", "ExecRespond", "ExecNested", "ExecBody", "Stream"}
    /\ outcome \in {"Pending", "OkData", "ReqError", "Timeout", "Stream", "Panicked"}
    /\ sawInvalid \in BOOLEAN
    /\ violationFlags \in [FlagNames -> BOOLEAN]

Init ==
    /\ entry \in Entries
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ phase = IF entry = "ExecuteDoc" THEN "Preparing" ELSE "Parsing"
    /\ subStep = "Entry"
    /\ cancelPhase = "Active"
    /\ expired = FALSE
    /\ reqHook = IF hasReqHook THEN "Open" ELSE "None"
    /\ execHook = "None"
    /\ nestedExecHook = "None"
    /\ stepKind = "None"
    /\ outcome = "Pending"
    /\ sawInvalid = FALSE
    /\ violationFlags = NoViolations

\* Wall clock may cross `budget.deadline` at any point before `Done`.
ClockExpires ==
    /\ phase /= "Done"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, phase, subStep, cancelPhase,
                   reqHook, execHook, nestedExecHook, stepKind, outcome, sawInvalid, violationFlags>>

\* ---------------------------------------------------------------------------
\* Stage 1: Parsing (`execute`, `execute_incremental`, `subscribe`).
\* ---------------------------------------------------------------------------

\* Pre-parse cancellation check (`tracker.abort_if_cancelled`) or post-parse cancellation.
ParseStep ==
    /\ phase = "Parsing"
    /\ subStep = "Entry"
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<stepKind, violationFlags>>
       ELSE \E res \in {"Ok", "Err", "OkThenExpired", "ErrThenExpired"} :
            IF res \in {"OkThenExpired", "ErrThenExpired"}
            THEN \* `parse_request` crossed deadline during parse -> `on_parse_result` aborts!
                 LET r == TimedExecuteTransition(phase, "Cancelled")
                 IN /\ expired' = TRUE
                    /\ phase' = r.ph
                    /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                    /\ subStep' = "Done"
                    /\ cancelPhase' = "Cancelled"
                    /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                    /\ stepKind' = IF res = "ErrThenExpired" THEN "ParseErr" ELSE "None"
                    /\ outcome' = "Timeout"
                    /\ UNCHANGED violationFlags
            ELSE IF res = "Ok"
                 THEN LET r == TimedExecuteTransition(phase, "ParseOk")
                      IN /\ phase' = r.ph
                         /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                         /\ UNCHANGED <<expired, subStep, cancelPhase, reqHook, stepKind, outcome, violationFlags>>
                 ELSE LET r == TimedExecuteTransition(phase, "RequestError")
                      IN /\ phase' = r.ph
                         /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                         /\ subStep' = "Done"
                         /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                         /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                         /\ stepKind' = "ParseErr"
                         /\ outcome' = "ReqError"
                         /\ violationFlags' = [violationFlags EXCEPT !.reqErrAfterCancel = @ \/ IsCancelledNow]
                         /\ UNCHANGED expired
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, execHook, nestedExecHook>>
    /\ (IsCancelledNow => UNCHANGED expired)

\* ---------------------------------------------------------------------------
\* Stage 2: Preparing (all 4 entries; `execute_document` starts here).
\* ---------------------------------------------------------------------------

PrepareStep ==
    /\ phase = "Preparing"
    /\ subStep = "Entry"
    /\ IF IsCancelledNow
       THEN \* Pre-prepare cancel check (`tracker.abort_if_cancelled`)!
            LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<expired, stepKind, violationFlags>>
       ELSE \E res \in {"OkSingle", "OkStream", "Err", "OkThenExpired", "ErrThenExpired"} :
            /\ (res = "OkStream" => entry \in {"IncrementalSingle", "SubscribeSingle"})
            /\ IF res \in {"OkThenExpired", "ErrThenExpired"}
               THEN \* `prepare_operation` crossed deadline -> `on_prepare_result` aborts before execute!
                    LET r == TimedExecuteTransition(phase, "Cancelled")
                    IN /\ expired' = TRUE
                       /\ phase' = r.ph
                       /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                       /\ subStep' = "Done"
                       /\ cancelPhase' = "Cancelled"
                       /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                       /\ stepKind' = IF res = "ErrThenExpired" THEN "PrepareErr" ELSE "None"
                       /\ outcome' = "Timeout"
                       /\ violationFlags' = [violationFlags EXCEPT !.prepAfterCancel = @ \/ IsCancelledNow]
               ELSE IF res = "OkSingle"
                    THEN LET r == TimedExecuteTransition(phase, "PrepareOk")
                         IN /\ phase' = r.ph
                            /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                            /\ violationFlags' = [violationFlags EXCEPT !.prepAfterCancel = @ \/ IsCancelledNow]
                            /\ UNCHANGED <<expired, subStep, cancelPhase, reqHook, stepKind, outcome>>
                    ELSE IF res = "OkStream"
                         THEN LET r == TimedExecuteTransition(phase, "StreamHandoff")
                              IN /\ phase' = r.ph
                                 /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                                 /\ subStep' = "Done"
                                 /\ reqHook' = IF hasReqHook THEN "Disarmed" ELSE "None"
                                 /\ stepKind' = "Stream"
                                 /\ outcome' = "Stream"
                                 /\ violationFlags' = [violationFlags EXCEPT !.prepAfterCancel = @ \/ IsCancelledNow]
                                 /\ UNCHANGED <<expired, cancelPhase>>
                         ELSE LET r == TimedExecuteTransition(phase, "RequestError")
                              IN /\ phase' = r.ph
                                 /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                                 /\ subStep' = "Done"
                                 /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                                 /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                                 /\ stepKind' = "PrepareErr"
                                 /\ outcome' = "ReqError"
                                 /\ violationFlags' = [violationFlags EXCEPT
                                        !.prepAfterCancel = @ \/ IsCancelledNow,
                                        !.reqErrAfterCancel = @ \/ IsCancelledNow]
                                 /\ UNCHANGED expired
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, execHook, nestedExecHook>>

\* ---------------------------------------------------------------------------
\* Stage 3: Executing (`execute_operation_with_phases_outcome` & `NextExecute::run`).
\* ---------------------------------------------------------------------------

\* Enter `execute_operation_with_phases_outcome` with execute hooks:
\* checks `cancel.is_cancelled()` BEFORE opening `ExecuteHooksRange` (`on_execute_start`).
EnterExecuteWithHooks ==
    /\ phase = "Executing"
    /\ subStep = "Entry"
    /\ hasExecHook
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<execHook, violationFlags>>
       ELSE /\ execHook' = "Open"
            /\ subStep' = "InExec"
            /\ violationFlags' = [violationFlags EXCEPT !.execStartAfterCancel = @ \/ IsCancelledNow]
            /\ UNCHANGED <<phase, cancelPhase, reqHook, outcome, sawInvalid>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, nestedExecHook, stepKind>>

\* Direct body execution (`!hasExecHook`): checks cancellation before & after selection set.
RunExecuteBodyNoHooks ==
    /\ phase = "Executing"
    /\ subStep = "Entry"
    /\ ~hasExecHook
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ outcome' = "Timeout"
               /\ UNCHANGED stepKind
       ELSE LET r == TimedExecuteTransition(phase, "ExecuteReady")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Settling"
               /\ stepKind' = "ExecBody"
               /\ UNCHANGED <<cancelPhase, reqHook, outcome>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook, nestedExecHook, violationFlags>>

\* Inner nested `NextExecute::run` layer settles via `ExecuteCommit::settle_nested_guard`.
ExecNestedSettle ==
    /\ phase = "Executing"
    /\ subStep = "InExec"
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ cancelPhase' = "Cancelled"
               /\ nestedExecHook' = "Cancelled"
               /\ execHook' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ stepKind' = "ExecNested"
               /\ subStep' = "Done"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<expired, violationFlags>>
       ELSE \E expiredDuringInnerEnd \in BOOLEAN :
            LET r == TimedExecuteTransition(phase, "ExecuteReady")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ expired' = expiredDuringInnerEnd
               /\ nestedExecHook' = "Ended"
               /\ stepKind' = "ExecNested"
               /\ subStep' = "NestedDone"
               /\ violationFlags' = [violationFlags EXCEPT !.execEndAfterCancel = @ \/ IsCancelledNow]
               /\ UNCHANGED <<cancelPhase, reqHook, execHook, outcome>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook>>

\* Outer `ExecuteHooksRange` settles after nested inner layer already committed:
\* `ExecuteCommit` is `ExecuteCommitted`, so `TimedExecuteTransition("ExecuteCommitted", "Cancelled")`
\* is `IgnoreCancel` — outer `on_execute_end` runs even if `expired = TRUE`!
ExecOuterAfterNestedCommit ==
    /\ phase = "ExecuteCommitted"
    /\ subStep = "NestedDone"
    /\ LET rIgnore == IF IsCancelledNow
                      THEN TimedExecuteTransition(phase, "Cancelled")
                      ELSE [ph |-> phase, act |-> "IgnoreCancel"]
       IN /\ phase' = rIgnore.ph
          /\ sawInvalid' = (sawInvalid \/ rIgnore.act /= "IgnoreCancel")
          /\ execHook' = "Ended"
          /\ subStep' = "Settling"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, cancelPhase, expired, reqHook,
                   nestedExecHook, stepKind, outcome, violationFlags>>

\* Single-layer `ExecuteAction::Respond`, `ExecuteAction::Future`, or body completes:
\* settles via `ExecuteCommit::settle_outer_guard` (checking cancellation FIRST for ALL three!).
ExecOuterSettle ==
    /\ phase = "Executing"
    /\ subStep = "InExec"
    /\ \E kind \in {"ExecRespond", "ExecBody"} :
        IF IsCancelledNow
        THEN LET r == TimedExecuteTransition(phase, "Cancelled")
             IN /\ phase' = r.ph
                /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                /\ cancelPhase' = "Cancelled"
                /\ execHook' = "Cancelled"
                /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                /\ stepKind' = kind
                /\ subStep' = "Done"
                /\ outcome' = "Timeout"
                /\ UNCHANGED <<expired, violationFlags>>
        ELSE \E expiredDuringEnd \in BOOLEAN :
             LET r == TimedExecuteTransition(phase, "ExecuteReady")
             IN /\ phase' = r.ph
                /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                /\ expired' = expiredDuringEnd
                /\ execHook' = "Ended"
                /\ stepKind' = kind
                /\ subStep' = "Settling"
                /\ violationFlags' = [violationFlags EXCEPT !.execEndAfterCancel = @ \/ IsCancelledNow]
                /\ UNCHANGED <<cancelPhase, reqHook, outcome>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, nestedExecHook>>

\* Panic during `on_execute_end` (after `ExecuteCommitted`, before `TimeoutFuture` returns):
\* unwinds through `RequestHooks::drop` (`on_request_cancelled`) and `TimeoutFuture` (`CancelInner -> Cancelled`).
ExecEndPanics ==
    /\ phase = "ExecuteCommitted"
    /\ subStep = "Settling"
    /\ hasExecHook
    /\ phase' = "Done"
    /\ subStep' = "Done"
    /\ cancelPhase' = "Cancelled"
    /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
    /\ outcome' = "Panicked"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook, nestedExecHook,
                   stepKind, sawInvalid, violationFlags>>

\* ---------------------------------------------------------------------------
\* Stage 4: Outer caller request settlement (`tracker.settle_execute`).
\* ---------------------------------------------------------------------------

\* Outer caller receives `ExecuteOutcome::Committed(resp)` in `ExecuteCommitted`:
\* does NOT re-check cancellation (even if `expired = TRUE`!), runs `on_request_end`
\* via `TimedExecuteTransition("ExecuteCommitted", "RequestEnd") -> ("Done", "FinishRequest")`,
\* and `TimeoutFuture` disarms `CancelGuard` (`Active -> Disarmed`).
OuterCallerFinishRequest ==
    /\ phase = "ExecuteCommitted"
    /\ subStep = "Settling"
    /\ LET rIgnore == IF IsCancelledNow
                      THEN TimedExecuteTransition(phase, "Cancelled")
                      ELSE [ph |-> phase, act |-> "IgnoreCancel"]
           rEnd == TimedExecuteTransition(rIgnore.ph, "RequestEnd")
       IN /\ phase' = rEnd.ph
          /\ sawInvalid' = (sawInvalid \/ rIgnore.act /= "IgnoreCancel" \/ rEnd.act /= "FinishRequest")
          /\ subStep' = "Done"
          /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
          /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
          /\ outcome' = "OkData"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook, nestedExecHook,
                   stepKind, violationFlags>>

Terminated ==
    /\ phase = "Done"
    /\ UNCHANGED vars

Progress ==
    \/ ParseStep
    \/ PrepareStep
    \/ EnterExecuteWithHooks
    \/ RunExecuteBodyNoHooks
    \/ ExecNestedSettle
    \/ ExecOuterAfterNestedCommit
    \/ ExecOuterSettle
    \/ OuterCallerFinishRequest

Next ==
    \/ ClockExpires
    \/ Progress
    \/ ExecEndPanics
    \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* ===========================================================================
\* Safety invariants (every one MUST hold!)
\* ===========================================================================

NoInvalidTransition == ~sawInvalid

HooksClosedWhenDone ==
    phase = "Done" => (reqHook /= "Open" /\ execHook /= "Open")

NoSplitBrainHooks ==
    outcome /= "Panicked" => ~(execHook = "Ended" /\ reqHook = "Cancelled")

NoNestedExecSplitBrain ==
    outcome /= "Panicked" => ~(nestedExecHook = "Ended" /\ execHook = "Cancelled")

NoTimeoutAfterExecEnded ==
    execHook = "Ended" => outcome /= "Timeout"

NoTimeoutAfterNestedExecEnded ==
    nestedExecHook = "Ended" => outcome /= "Timeout"

NoExecEndStartedWhileCancelled ==
    ~violationFlags.execEndAfterCancel

NoPrepareWhenAlreadyCancelled ==
    ~violationFlags.prepAfterCancel

NoExecStartWhenAlreadyCancelled ==
    ~violationFlags.execStartAfterCancel

NoRequestErrorWhenCancelled ==
    ~violationFlags.reqErrAfterCancel

TimeoutPairsWithCancelHooks ==
    (phase = "Done" /\ outcome = "Timeout") =>
        /\ (hasReqHook => reqHook = "Cancelled")
        /\ (hasExecHook => execHook \in {"None", "Cancelled"})
        /\ (nestedExecHook \in {"None", "Cancelled"})
        /\ cancelPhase = "Cancelled"

NonTimeoutPairsWithEndHooks ==
    (phase = "Done" /\ outcome \in {"OkData", "ReqError"}) =>
        /\ (hasReqHook => reqHook = "Ended")
        /\ (hasExecHook /\ execHook /= "None" => execHook = "Ended")
        /\ (nestedExecHook /= "None" => nestedExecHook = "Ended")
        /\ cancelPhase = "Disarmed"

PanicEndsCancelled ==
    outcome = "Panicked" =>
        /\ phase = "Done"
        /\ cancelPhase = "Cancelled"
        /\ (hasReqHook => reqHook = "Cancelled")

\* ===========================================================================
\* Temporal properties
\* ===========================================================================

EventuallyDone == <>(phase = "Done")

CommittedLeadsToOkOrPanic ==
    (phase = "ExecuteCommitted") ~> (phase = "Done" /\ outcome \in {"OkData", "Panicked"})

CommittedNeverReverts ==
    [][phase = "ExecuteCommitted" => phase' \in {"ExecuteCommitted", "Done"}]_vars

\* ===========================================================================
\* Reachability probes (most specific first; every one MUST be REACHABLE!)
\* ===========================================================================

ProbeCommitAfterDeadlineNested ==
    ~(phase = "Done" /\ outcome = "OkData" /\ stepKind = "ExecNested" /\ expired /\ hasReqHook /\ execHook = "Ended" /\ nestedExecHook = "Ended")

ProbeCommitAfterDeadlineRespond ==
    ~(phase = "Done" /\ outcome = "OkData" /\ stepKind = "ExecRespond" /\ expired /\ hasReqHook /\ execHook = "Ended")

ProbeCommitAfterDeadlineBody ==
    ~(phase = "Done" /\ outcome = "OkData" /\ stepKind = "ExecBody" /\ expired /\ hasReqHook /\ execHook = "Ended")

ProbeRespondCancelled ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ stepKind = "ExecRespond" /\ execHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeNestedCancelled ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ stepKind = "ExecNested" /\ nestedExecHook = "Cancelled" /\ execHook = "Cancelled" /\ reqHook = "Cancelled")

ProbePrePrepareTimeout ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ entry = "ExecuteDoc" /\ execHook = "None" /\ reqHook = "Cancelled")

ProbePreExecuteTimeout ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ hasExecHook /\ execHook = "None" /\ reqHook = "Cancelled" /\ entry = "Execute")

ProbeParseErrTimeout ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ stepKind = "ParseErr" /\ reqHook = "Cancelled")

ProbeParseErrOk ==
    ~(phase = "Done" /\ outcome = "ReqError" /\ stepKind = "ParseErr" /\ reqHook = "Ended")

ProbePrepareErrTimeout ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ stepKind = "PrepareErr" /\ reqHook = "Cancelled")

ProbePrepareErrOk ==
    ~(phase = "Done" /\ outcome = "ReqError" /\ stepKind = "PrepareErr" /\ reqHook = "Ended")

ProbeStreamHandoff ==
    ~(phase = "Done" /\ outcome = "Stream" /\ reqHook = "Disarmed" /\ cancelPhase = "Active")

ProbePanicInExecEnd ==
    ~(phase = "Done" /\ outcome = "Panicked" /\ reqHook = "Cancelled" /\ cancelPhase = "Cancelled")
=============================================================================
