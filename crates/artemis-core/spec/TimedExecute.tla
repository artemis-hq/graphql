---------------------------- MODULE TimedExecute ----------------------------
\* Model of the explicit single-response execution and request/execute hook
\* settlement lifecycle (`TimedExecutePhase`, `TimedExecuteEvent`,
\* `TimedExecuteAction`, `timed_execute_transition`, `TimedEntryBudget`,
\* `InheritedCancelKind`, `TimedEntryAction`, `timed_entry_decision`,
\* `resolve_timed_entry`, `ExecuteCommit`, `TimedExecuteTracker`) in
\* `crates/artemis-core/src/executor/timed.rs`, wired across all four
\* single-response entry points for owned timeouts (`TimeoutFuture` +
\* `CancelGuard`, including nested timed calls inheriting an active, disarmed,
\* or already-cancelled outer `Cancellation`), inherited `Cancellation` (nested
\* untimed calls carrying an outer request's `Cancellation` in `request.data`),
\* and untimed requests without `Cancellation`:
\*   1. `execute` / `execute_timed` / `start_execute_instrumented` /
\*      `execute_instrumented` (`src/executor/mod.rs`)
\*   2. `execute_document` / `execute_document_timed` / `execute_document_inner` /
\*      `start_execute_document_instrumented` / `execute_document_instrumented`
\*      (`src/executor/mod.rs`)
\*   3. `execute_incremental` / `execute_incremental_timed` /
\*      `execute_incremental_inner` / `execute_incremental_instrumented`
\*      (`src/incremental/mod.rs`)
\*   4. `subscribe` / `subscribe_timed` / `subscribe_inner` /
\*      `subscribe_instrumented` (`src/subscription.rs`)
\* and their interaction with `execute_operation_with_phases_outcome`
\* (`src/executor/mod.rs`), `NextExecute::run` (`src/instrumentation/`),
\* `start_stream_request` (`src/stream_setup.rs`), `RequestHooks`,
\* `ExecuteHooksRange`, `CancelGuard`, and `TimeoutFuture` (`src/timeout.rs`).
\*
\* `TimedExecuteTransition(p, ev)` mirrors `timed_execute_transition` (35 pairs)
\* and `TimedEntryDecision(b, inh)` mirrors `timed_entry_decision` (10 pairs)
\* row for row, pinned by `executor::timed::tests`.
EXTENDS Naturals

Entries == {"Execute", "ExecuteDoc", "IncrementalSingle", "SubscribeSingle"}
\* Owned timeout modes:
\* - "Owned": own timeout, no inherited token in `request.data`.
\* - "OwnedOverCancelled": own timeout, inherited token already cancelled.
\* - "OwnedOverInheritedEarlier": own timeout, active inherited token with an
\*   earlier (stricter) deadline -> clamps nested budget to outer deadline.
\* - "OwnedOverInheritedLater": own timeout, active inherited token with a
\*   later-or-equal (or untimed) deadline -> keeps own tighter budget.
\* - "OwnedOverDisarmed": own timeout, inherited token already disarmed by a
\*   completed outer request -> ignores stale outer deadline, keeps own budget.
CancelModes == {
    "Owned",
    "OwnedOverCancelled",
    "OwnedOverInheritedEarlier",
    "OwnedOverInheritedLater",
    "OwnedOverDisarmed",
    "InheritedActive",
    "InheritedCancelled",
    "Absent"
}
OwnedModes == {
    "Owned",
    "OwnedOverCancelled",
    "OwnedOverInheritedEarlier",
    "OwnedOverInheritedLater",
    "OwnedOverDisarmed"
}

\* ---------------------------------------------------------------------------
\* Pure timed-entry decision table (10 pairs).

TimedEntryDecision(b, inh) ==
    CASE b = "Expired" /\ inh \in {"Absent", "Disarmed", "ActiveNotEarlier", "ActiveEarlier", "Cancelled"}
            -> "AbortTimeout"
      [] b = "Live" /\ inh \in {"Absent", "Disarmed", "ActiveNotEarlier"}
            -> "UseOwnBudget"
      [] b = "Live" /\ inh = "ActiveEarlier"
            -> "ClampToInherited"
      [] b = "Live" /\ inh = "Cancelled"
            -> "AbortTimeout"
      [] OTHER -> "Invalid"

\* ---------------------------------------------------------------------------
\* Pure transition table (35 pairs).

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
    entry,                       \* Which single-response entry point
    cancelMode,                  \* One of `CancelModes`
    hasReqHook,                  \* RequestHooks active (may narrow to FALSE on `RequestAction::Skip`)
    hasExecHook,                 \* ExecuteHooksRange active
    phase,                       \* TimedExecutePhase: "Parsing" | "Preparing" | "Executing" | "ExecuteCommitted" | "Done"
    subStep,                     \* Within-phase progress: "TimedEntry" | "PreStart" | "Entry" | "InExec" | "NestedDone" | "Settling" | "Done"
    outerCancelPhase,            \* Outer request's CancelInner.phase (for nested modes): "None" | "Active" | "Disarmed" | "Cancelled"
    effectiveBudget,             \* Effective owned budget after `resolve_timed_entry`: "None" | "Own" | "ClampedToOuter"
    cancelPhase,                 \* CancelInner.phase of the active token in `request.data`: "None" | "Active" | "Disarmed" | "Cancelled"
    expired,                     \* Wall-clock Instant::now() >= effective deadline
    reqHook,                     \* "None" | "Open" | "Ended" | "Cancelled" | "Disarmed"
    execHook,                    \* "None" | "Open" | "Ended" | "Cancelled"
    nestedExecHook,              \* "None" | "Ended" | "Cancelled" (inner `NextExecute::run` layer)
    stepKind,                    \* "None" | "ReqSkip" | "ReqRespond" | "ParseErr" | "PrepareErr" | "ExecRespond" | "ExecNested" | "ExecBody" | "Stream"
    outcome,                     \* "Pending" | "OkData" | "ShortCircuit" | "ReqError" | "Timeout" | "Stream" | "Panicked"
    sawInvalid,                  \* TRUE if any `TimedExecuteTransition` or `TimedEntryDecision` returned "Invalid"
    violationFlags               \* Record of checked guard invariants (all must stay FALSE)

vars == <<
    entry, cancelMode, hasReqHook, hasExecHook, phase, subStep,
    outerCancelPhase, effectiveBudget, cancelPhase, expired,
    reqHook, execHook, nestedExecHook, stepKind, outcome, sawInvalid, violationFlags
>>

HasLiveDeadline ==
    cancelMode \in OwnedModes \cup {"InheritedActive"}

IsCancelledNow ==
    cancelMode /= "Absent" /\ (cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ expired))

FinishTimeoutFuture(mode, nextCancelPhase) ==
    IF mode \in OwnedModes /\ nextCancelPhase = "Active" THEN "Disarmed" ELSE nextCancelPhase

FlagNames == {
    "timedEntryAfterCancel",
    "reqStartAfterCancel",
    "reqRespondAfterCancel",
    "parseAfterCancel",
    "prepAfterCancel",
    "execStartAfterCancel",
    "bodyCommitAfterCancel",
    "execEndAfterCancel",
    "reqErrAfterCancel"
}
NoViolations == [k \in FlagNames |-> FALSE]

TypeOK ==
    /\ entry \in Entries
    /\ cancelMode \in CancelModes
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ phase \in {"Parsing", "Preparing", "Executing", "ExecuteCommitted", "Done"}
    /\ subStep \in {"TimedEntry", "PreStart", "Entry", "InExec", "NestedDone", "Settling", "Done"}
    /\ outerCancelPhase \in {"None", "Active", "Disarmed", "Cancelled"}
    /\ effectiveBudget \in {"None", "Own", "ClampedToOuter"}
    /\ cancelPhase \in {"None", "Active", "Disarmed", "Cancelled"}
    /\ expired \in BOOLEAN
    /\ reqHook \in {"None", "Open", "Ended", "Cancelled", "Disarmed"}
    /\ execHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ nestedExecHook \in {"None", "Ended", "Cancelled"}
    /\ stepKind \in {"None", "ReqSkip", "ReqRespond", "ParseErr", "PrepareErr", "ExecRespond", "ExecNested", "ExecBody", "Stream"}
    /\ outcome \in {"Pending", "OkData", "ShortCircuit", "ReqError", "Timeout", "Stream", "Panicked"}
    /\ sawInvalid \in BOOLEAN
    /\ violationFlags \in [FlagNames -> BOOLEAN]

Init ==
    /\ entry \in Entries
    /\ cancelMode \in CancelModes
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ phase = IF entry = "ExecuteDoc" THEN "Preparing" ELSE "Parsing"
    /\ subStep = IF cancelMode \in OwnedModes THEN "TimedEntry"
                 ELSE IF hasReqHook THEN "PreStart" ELSE "Entry"
    /\ outerCancelPhase = CASE cancelMode \in {"Absent", "Owned"} -> "None"
                            [] cancelMode \in {"InheritedCancelled", "OwnedOverCancelled"} -> "Cancelled"
                            [] cancelMode = "OwnedOverDisarmed" -> "Disarmed"
                            [] cancelMode \in {"InheritedActive", "OwnedOverInheritedEarlier", "OwnedOverInheritedLater"} -> "Active"
    /\ effectiveBudget = "None"
    /\ cancelPhase = CASE cancelMode \in {"Absent", "Owned"} -> "None"
                       [] cancelMode \in {"InheritedCancelled", "OwnedOverCancelled"} -> "Cancelled"
                       [] cancelMode = "OwnedOverDisarmed" -> "Disarmed"
                       [] cancelMode \in {"InheritedActive", "OwnedOverInheritedEarlier", "OwnedOverInheritedLater"} -> "Active"
    /\ expired = (cancelMode = "InheritedCancelled")
    /\ reqHook = "None"
    /\ execHook = "None"
    /\ nestedExecHook = "None"
    /\ stepKind = "None"
    /\ outcome = "Pending"
    /\ sawInvalid = FALSE
    /\ violationFlags = NoViolations

\* Wall clock may cross effective deadline at any point before `Done` when a live deadline exists.
ClockExpires ==
    /\ HasLiveDeadline
    /\ phase /= "Done"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, phase, subStep,
                   outerCancelPhase, effectiveBudget, cancelPhase,
                   reqHook, execHook, nestedExecHook, stepKind, outcome, sawInvalid, violationFlags>>

\* ---------------------------------------------------------------------------
\* Timed entry gate (`resolve_timed_entry` / `timed_entry_decision` in
\* `execute_timed`, `execute_document_timed`, `run_timed_stream_setup`):
\* - Expired own budget or already-cancelled inherited token -> `AbortTimeout`.
\* - Active inherited token with earlier deadline -> `ClampToInherited`
\*   (effective deadline clamped to outer deadline, fresh nested `CancelGuard`).
\* - Absent, `Disarmed`, or active non-earlier inherited token -> `UseOwnBudget`
\*   (fresh nested `CancelGuard` with own deadline).
\* In all `UseOwnBudget` / `ClampToInherited` cases, the outer token's
\* `outerCancelPhase` is untouched when the nested `CancelGuard` later disarms
\* or cancels.
\* ---------------------------------------------------------------------------

TimedEntryStep ==
    /\ subStep = "TimedEntry"
    /\ LET bKind == IF expired /\ cancelMode /= "OwnedOverInheritedEarlier"
                    THEN "Expired" ELSE "Live"
           inhKind == CASE cancelMode = "Owned" -> "Absent"
                        [] cancelMode = "OwnedOverCancelled" -> "Cancelled"
                        [] cancelMode = "OwnedOverDisarmed" -> "Disarmed"
                        [] cancelMode = "OwnedOverInheritedLater" -> "ActiveNotEarlier"
                        [] cancelMode = "OwnedOverInheritedEarlier" ->
                               IF expired THEN "Cancelled" ELSE "ActiveEarlier"
                        [] OTHER -> "Absent"
           act == TimedEntryDecision(bKind, inhKind)
       IN IF act = "AbortTimeout"
          THEN LET r == TimedExecuteTransition(phase, "Cancelled")
               IN /\ phase' = r.ph
                  /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid" \/ act = "Invalid")
                  /\ subStep' = "Done"
                  /\ outcome' = "Timeout"
                  /\ outerCancelPhase' = IF cancelMode = "OwnedOverInheritedEarlier" /\ expired
                                         THEN "Cancelled" ELSE outerCancelPhase
                  /\ cancelPhase' = IF cancelMode = "OwnedOverInheritedEarlier" /\ expired
                                    THEN "Cancelled" ELSE cancelPhase
                  /\ UNCHANGED <<effectiveBudget, violationFlags>>
          ELSE /\ effectiveBudget' = IF act = "ClampToInherited" THEN "ClampedToOuter" ELSE "Own"
               /\ cancelPhase' = "Active"
               /\ subStep' = IF hasReqHook THEN "PreStart" ELSE "Entry"
               /\ sawInvalid' = (sawInvalid \/ act = "Invalid")
               /\ violationFlags' = [violationFlags EXCEPT
                      !.timedEntryAfterCancel = @ \/ expired \/ cancelPhase = "Cancelled"]
               /\ UNCHANGED <<phase, outerCancelPhase, outcome>>
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, expired, reqHook, execHook,
                   nestedExecHook, stepKind>>

\* ---------------------------------------------------------------------------
\* Stage 0: Pre-`on_request_start` gate (`start_execute_instrumented`,
\* `start_execute_document_instrumented`, `start_stream_request`).
\* ---------------------------------------------------------------------------

RequestStartStep ==
    /\ subStep = "PreStart"
    /\ hasReqHook
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<hasReqHook, expired, reqHook, stepKind, violationFlags>>
       ELSE \E act \in {"Continue", "ContinueThenExpired", "Skip", "SkipThenExpired"} :
            /\ (act \in {"ContinueThenExpired", "SkipThenExpired"} => HasLiveDeadline /\ ~expired)
            /\ LET didExpire == act \in {"ContinueThenExpired", "SkipThenExpired"}
                   didSkip == act \in {"Skip", "SkipThenExpired"}
               IN /\ expired' = (expired \/ didExpire)
                  /\ subStep' = "Entry"
                  /\ hasReqHook' = ~didSkip
                  /\ reqHook' = IF didSkip THEN "None" ELSE "Open"
                  /\ stepKind' = IF didSkip THEN "ReqSkip" ELSE "None"
                  /\ violationFlags' = [violationFlags EXCEPT !.reqStartAfterCancel = @ \/ IsCancelledNow]
                  /\ UNCHANGED <<phase, cancelPhase, outcome, sawInvalid>>
    /\ UNCHANGED <<entry, cancelMode, hasExecHook, outerCancelPhase, effectiveBudget, execHook, nestedExecHook>>

RequestRespondStep ==
    /\ subStep = "PreStart"
    /\ hasReqHook
    /\ ~IsCancelledNow
    /\ \E crosses \in BOOLEAN :
        /\ (crosses => HasLiveDeadline /\ ~expired)
        /\ expired' = (expired \/ crosses)
        /\ stepKind' = "ReqRespond"
        /\ subStep' = "Done"
        /\ IF crosses
           THEN LET r == TimedExecuteTransition(phase, "Cancelled")
                IN /\ phase' = r.ph
                   /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                   /\ cancelPhase' = "Cancelled"
                   /\ reqHook' = "Cancelled"
                   /\ outcome' = "Timeout"
                   /\ UNCHANGED violationFlags
           ELSE /\ phase' = "Done"
                /\ cancelPhase' = FinishTimeoutFuture(cancelMode, cancelPhase)
                /\ reqHook' = "Ended"
                /\ outcome' = "ShortCircuit"
                /\ violationFlags' = [violationFlags EXCEPT !.reqRespondAfterCancel = @ \/ (HasLiveDeadline /\ expired')]
                /\ UNCHANGED sawInvalid
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget, execHook, nestedExecHook>>

\* ---------------------------------------------------------------------------
\* Stage 1: Parsing (`execute`, `execute_incremental`, `subscribe`).
\* ---------------------------------------------------------------------------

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
               /\ UNCHANGED <<expired, stepKind, violationFlags>>
       ELSE \E res \in {"Ok", "Err", "OkThenExpired", "ErrThenExpired"} :
            /\ (res \in {"OkThenExpired", "ErrThenExpired"} => HasLiveDeadline /\ ~expired)
            /\ IF res \in {"OkThenExpired", "ErrThenExpired"}
               THEN LET r == TimedExecuteTransition(phase, "Cancelled")
                    IN /\ expired' = TRUE
                       /\ phase' = r.ph
                       /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                       /\ subStep' = "Done"
                       /\ cancelPhase' = "Cancelled"
                       /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                       /\ stepKind' = IF res = "ErrThenExpired" THEN "ParseErr" ELSE stepKind
                       /\ outcome' = "Timeout"
                       /\ violationFlags' = [violationFlags EXCEPT !.parseAfterCancel = @ \/ IsCancelledNow]
               ELSE IF res = "Ok"
                    THEN LET r == TimedExecuteTransition(phase, "ParseOk")
                         IN /\ phase' = r.ph
                            /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                            /\ violationFlags' = [violationFlags EXCEPT !.parseAfterCancel = @ \/ IsCancelledNow]
                            /\ UNCHANGED <<expired, subStep, cancelPhase, reqHook, stepKind, outcome>>
                    ELSE LET r == TimedExecuteTransition(phase, "RequestError")
                         IN /\ phase' = r.ph
                            /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                            /\ subStep' = "Done"
                            /\ cancelPhase' = FinishTimeoutFuture(cancelMode, cancelPhase)
                            /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                            /\ stepKind' = "ParseErr"
                            /\ outcome' = "ReqError"
                            /\ violationFlags' = [violationFlags EXCEPT
                                   !.parseAfterCancel = @ \/ IsCancelledNow,
                                   !.reqErrAfterCancel = @ \/ IsCancelledNow]
                            /\ UNCHANGED expired
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget, execHook, nestedExecHook>>

\* ---------------------------------------------------------------------------
\* Stage 2: Preparing (all 4 entries; `execute_document` starts here).
\* ---------------------------------------------------------------------------

PrepareStep ==
    /\ phase = "Preparing"
    /\ subStep = "Entry"
    /\ IF IsCancelledNow
       THEN LET r == TimedExecuteTransition(phase, "Cancelled")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Done"
               /\ cancelPhase' = "Cancelled"
               /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
               /\ outcome' = "Timeout"
               /\ UNCHANGED <<expired, stepKind, violationFlags>>
       ELSE \E res \in {"OkSingle", "OkStream", "Err", "OkThenExpired", "ErrThenExpired"} :
            /\ (res = "OkStream" => entry \in {"IncrementalSingle", "SubscribeSingle"})
            /\ (res \in {"OkThenExpired", "ErrThenExpired"} => HasLiveDeadline /\ ~expired)
            /\ IF res \in {"OkThenExpired", "ErrThenExpired"}
               THEN LET r == TimedExecuteTransition(phase, "Cancelled")
                    IN /\ expired' = TRUE
                       /\ phase' = r.ph
                       /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                       /\ subStep' = "Done"
                       /\ cancelPhase' = "Cancelled"
                       /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                       /\ stepKind' = IF res = "ErrThenExpired" THEN "PrepareErr" ELSE stepKind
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
                                 /\ cancelPhase' = FinishTimeoutFuture(cancelMode, cancelPhase)
                                 /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                                 /\ stepKind' = "PrepareErr"
                                 /\ outcome' = "ReqError"
                                 /\ violationFlags' = [violationFlags EXCEPT
                                        !.prepAfterCancel = @ \/ IsCancelledNow,
                                        !.reqErrAfterCancel = @ \/ IsCancelledNow]
                                 /\ UNCHANGED expired
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget, execHook, nestedExecHook>>

\* ---------------------------------------------------------------------------
\* Stage 3: Executing (`execute_operation_with_phases_outcome` & `NextExecute::run`).
\* ---------------------------------------------------------------------------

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
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget,
                   expired, nestedExecHook, stepKind>>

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
               /\ UNCHANGED <<stepKind, violationFlags>>
       ELSE LET r == TimedExecuteTransition(phase, "ExecuteReady")
            IN /\ phase' = r.ph
               /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
               /\ subStep' = "Settling"
               /\ stepKind' = "ExecBody"
               /\ violationFlags' = [violationFlags EXCEPT !.bodyCommitAfterCancel = @ \/ IsCancelledNow]
               /\ UNCHANGED <<cancelPhase, reqHook, outcome>>
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget,
                   expired, execHook, nestedExecHook>>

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
            /\ (expiredDuringInnerEnd => HasLiveDeadline)
            /\ LET r == TimedExecuteTransition(phase, "ExecuteReady")
               IN /\ phase' = r.ph
                  /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                  /\ expired' = (expired \/ expiredDuringInnerEnd)
                  /\ nestedExecHook' = "Ended"
                  /\ stepKind' = "ExecNested"
                  /\ subStep' = "NestedDone"
                  /\ violationFlags' = [violationFlags EXCEPT !.execEndAfterCancel = @ \/ IsCancelledNow]
                  /\ UNCHANGED <<cancelPhase, reqHook, execHook, outcome>>
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget>>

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
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget,
                   cancelPhase, expired, reqHook, nestedExecHook, stepKind, outcome, violationFlags>>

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
             /\ (expiredDuringEnd => HasLiveDeadline)
             /\ LET r == TimedExecuteTransition(phase, "ExecuteReady")
                IN /\ phase' = r.ph
                   /\ sawInvalid' = (sawInvalid \/ r.act = "Invalid")
                   /\ expired' = (expired \/ expiredDuringEnd)
                   /\ execHook' = "Ended"
                   /\ stepKind' = kind
                   /\ subStep' = "Settling"
                   /\ violationFlags' = [violationFlags EXCEPT !.execEndAfterCancel = @ \/ IsCancelledNow]
                   /\ UNCHANGED <<cancelPhase, reqHook, outcome>>
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget, nestedExecHook>>

ExecEndPanics ==
    /\ phase = "ExecuteCommitted"
    /\ subStep = "Settling"
    /\ hasExecHook
    /\ phase' = "Done"
    /\ subStep' = "Done"
    /\ cancelPhase' = IF cancelMode \in OwnedModes THEN "Cancelled" ELSE cancelPhase
    /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
    /\ outcome' = "Panicked"
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget,
                   expired, execHook, nestedExecHook, stepKind, sawInvalid, violationFlags>>

\* ---------------------------------------------------------------------------
\* Stage 4: Outer caller request settlement (`tracker.settle_execute`).
\* ---------------------------------------------------------------------------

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
          /\ cancelPhase' = FinishTimeoutFuture(cancelMode, cancelPhase)
          /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
          /\ outcome' = "OkData"
    /\ UNCHANGED <<entry, cancelMode, hasReqHook, hasExecHook, outerCancelPhase, effectiveBudget,
                   expired, execHook, nestedExecHook, stepKind, violationFlags>>

Terminated ==
    /\ phase = "Done"
    /\ UNCHANGED vars

Progress ==
    \/ TimedEntryStep
    \/ RequestStartStep
    \/ RequestRespondStep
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

NoTimedEntryWhenAlreadyCancelled ==
    ~violationFlags.timedEntryAfterCancel

NoReqRespondWhenCancelled ==
    ~violationFlags.reqRespondAfterCancel

NoReqStartWhenAlreadyCancelled ==
    ~violationFlags.reqStartAfterCancel

NoParseWhenAlreadyCancelled ==
    ~violationFlags.parseAfterCancel

NoPrepareWhenAlreadyCancelled ==
    ~violationFlags.prepAfterCancel

NoExecStartWhenAlreadyCancelled ==
    ~violationFlags.execStartAfterCancel

NoBodyCommitWhenCancelled ==
    ~violationFlags.bodyCommitAfterCancel

NoExecEndStartedWhileCancelled ==
    ~violationFlags.execEndAfterCancel

NoRequestErrorWhenCancelled ==
    ~violationFlags.reqErrAfterCancel

NoTimeoutWhenCancelAbsent ==
    cancelMode = "Absent" => outcome /= "Timeout"

TimeoutPairsWithCancelHooks ==
    (phase = "Done" /\ outcome = "Timeout") =>
        /\ (hasReqHook => reqHook \in {"None", "Cancelled"})
        /\ (reqHook = "None" /\ hasReqHook => execHook = "None" /\ stepKind = "None")
        /\ (hasExecHook => execHook \in {"None", "Cancelled"})
        /\ (nestedExecHook \in {"None", "Cancelled"})
        /\ \/ cancelPhase = "Cancelled"
           \* Own budget had expired at entry: no nested token was ever created
           \* (outer token, if any, was left untouched).
           \/ (cancelMode \in {"Owned", "OwnedOverDisarmed", "OwnedOverInheritedLater"}
               /\ effectiveBudget = "None" /\ expired /\ reqHook = "None")

NonTimeoutPairsWithEndHooks ==
    (phase = "Done" /\ outcome \in {"OkData", "ShortCircuit", "ReqError"}) =>
        /\ (hasReqHook => reqHook = "Ended")
        /\ (hasExecHook /\ execHook /= "None" => execHook = "Ended")
        /\ (nestedExecHook /= "None" => nestedExecHook = "Ended")
        /\ (cancelMode \in OwnedModes => cancelPhase = "Disarmed")
        /\ (cancelMode = "InheritedActive" => cancelPhase = "Active")
        /\ (cancelMode = "Absent" => cancelPhase = "None")

OwnedOverCancelledTimesOut ==
    (cancelMode = "OwnedOverCancelled" /\ phase = "Done") =>
        (outcome = "Timeout" /\ reqHook = "None" /\ execHook = "None")

OwnedEntryBudgetPolicyExact ==
    /\ (cancelMode = "OwnedOverInheritedEarlier" /\ effectiveBudget /= "None")
            => effectiveBudget = "ClampedToOuter"
    /\ (cancelMode \in {"Owned", "OwnedOverInheritedLater", "OwnedOverDisarmed"} /\ effectiveBudget /= "None")
            => effectiveBudget = "Own"
    /\ (cancelMode = "OwnedOverInheritedLater") => outerCancelPhase = "Active"
    /\ (cancelMode = "OwnedOverDisarmed") => outerCancelPhase = "Disarmed"
    /\ (cancelMode = "OwnedOverInheritedEarlier" /\ effectiveBudget = "ClampedToOuter")
            => outerCancelPhase = "Active"

PanicEndsCancelled ==
    outcome = "Panicked" =>
        /\ phase = "Done"
        /\ (cancelMode \in OwnedModes => cancelPhase = "Cancelled")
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

ProbeInheritedPreStartTimeout ==
    ~(phase = "Done" /\ cancelMode = "InheritedCancelled" /\ hasReqHook /\ reqHook = "None" /\ outcome = "Timeout")

ProbeInheritedPreParseTimeout ==
    ~(phase = "Done" /\ cancelMode = "InheritedCancelled" /\ entry = "Execute" /\ ~hasReqHook /\ outcome = "Timeout")

ProbeInheritedParseErrTimeout ==
    ~(phase = "Done" /\ cancelMode = "InheritedActive" /\ entry = "Execute" /\ ~hasReqHook /\ stepKind = "ParseErr" /\ outcome = "Timeout")

ProbeInheritedPrepareErrTimeout ==
    ~(phase = "Done" /\ cancelMode = "InheritedActive" /\ entry = "Execute" /\ ~hasReqHook /\ stepKind = "PrepareErr" /\ outcome = "Timeout")

ProbeInheritedSkipAfterDeadlineTimeout ==
    ~(phase = "Done" /\ cancelMode = "InheritedActive" /\ entry = "Execute" /\ stepKind = "ReqSkip" /\ outcome = "Timeout")

ProbeInheritedOkPreservesActive ==
    ~(phase = "Done" /\ cancelMode = "InheritedActive" /\ outcome = "OkData" /\ cancelPhase = "Active")

ProbeTimedEntryBudgetExpired ==
    ~(phase = "Done" /\ cancelMode = "Owned" /\ hasReqHook /\ cancelPhase = "None" /\ outcome = "Timeout")

ProbeTimedEntryInheritedCancelled ==
    ~(phase = "Done" /\ cancelMode = "OwnedOverCancelled" /\ hasReqHook /\ ~expired /\ outcome = "Timeout")

ProbeOwnedOverEarlierClampedTimeout ==
    ~(phase = "Done" /\ cancelMode = "OwnedOverInheritedEarlier" /\ effectiveBudget = "ClampedToOuter" /\ outcome = "Timeout" /\ cancelPhase = "Cancelled")

ProbeOwnedOverEarlierClampedOk ==
    ~(phase = "Done" /\ cancelMode = "OwnedOverInheritedEarlier" /\ effectiveBudget = "ClampedToOuter" /\ outcome = "OkData" /\ cancelPhase = "Disarmed" /\ outerCancelPhase = "Active")

ProbeOwnedOverLaterOwnTimeoutPreservesOuter ==
    ~(phase = "Done" /\ cancelMode = "OwnedOverInheritedLater" /\ effectiveBudget = "Own" /\ outcome = "Timeout" /\ cancelPhase = "Cancelled" /\ outerCancelPhase = "Active")

ProbeOwnedOverDisarmedOk ==
    ~(phase = "Done" /\ cancelMode = "OwnedOverDisarmed" /\ effectiveBudget = "Own" /\ outcome = "OkData" /\ cancelPhase = "Disarmed" /\ outerCancelPhase = "Disarmed")

ProbeRequestRespondOk ==
    ~(phase = "Done" /\ outcome = "ShortCircuit" /\ stepKind = "ReqRespond" /\ reqHook = "Ended")

ProbeRequestRespondTimeout ==
    ~(phase = "Done" /\ outcome = "Timeout" /\ stepKind = "ReqRespond" /\ reqHook = "Cancelled")

ProbeAbsentOk ==
    ~(phase = "Done" /\ cancelMode = "Absent" /\ entry = "Execute" /\ outcome = "OkData" /\ cancelPhase = "None")
=============================================================================
