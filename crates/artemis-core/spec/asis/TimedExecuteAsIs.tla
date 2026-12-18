-------------------------- MODULE TimedExecuteAsIs --------------------------
\* As-is model of all four timed single-response execution entry points in
\* `crates/artemis-core` BEFORE refactoring:
\*   1. `execute_timed` / `execute_inner` / `execute_instrumented`
\*      (`src/executor/mod.rs:310-549`)
\*   2. `execute_document_timed` / `execute_document_inner` / `execute_document_instrumented`
\*      (`src/executor/mod.rs:690-944`)
\*   3. `execute_incremental_timed` / `execute_incremental_inner` / `execute_incremental_instrumented`
\*      single-response branch (`src/incremental/mod.rs:165-495`)
\*   4. `subscribe_timed` / `subscribe_inner` / `subscribe_instrumented`
\*      single-response branch (`src/subscription.rs:1428-1905`)
\* and their interaction with `execute_operation_with_phases` (`src/executor/mod.rs:1380-1561`),
\* `execute_operation_body` (`src/executor/mod.rs:1564-1665`), `CancelGuard` / `TimeoutFuture`
\* (`src/timeout.rs`), `RequestHooks`, and `ExecuteHooksRange` (`src/instrumentation/runners.rs`).
\*
\* Every guard and write is copied verbatim from the current code.
EXTENDS Naturals

Entries == {"Execute", "ExecuteDoc", "IncrementalSingle", "SubscribeSingle"}

VARIABLES
    entry,                       \* Which timed single-response entry point
    hasReqHook,                  \* RequestHooks active (`REQUEST` phase active)
    hasExecHook,                 \* ExecuteHooksRange active (`EXECUTE` phase active)
    cancelPhase,                 \* CancelInner.phase: "Active" | "Disarmed" | "Cancelled"
    expired,                     \* Wall-clock Instant::now() >= budget.deadline
    pc,                          \* Pipeline stage
    reqHook,                     \* "None" | "Open" | "Ended" | "Cancelled"
    execHook,                    \* "None" | "Open" | "Ended" | "Cancelled"
    stepKind,                    \* "None" | "ParseErr" | "PrepareErr" | "ExecRespond" | "ExecFuture" | "ExecBody" | "ExecAborted"
    outcome,                     \* "Pending" | "OkData" | "ReqError" | "Timeout"
    ranPrepareWhenCancelled,     \* TRUE if prepare_operation started when IsCancelledNow was already TRUE
    ranExecStartWhenCancelled,   \* TRUE if on_execute_start ran when IsCancelledNow was already TRUE
    execEndStartedWhileCancelled,\* TRUE if guard.finish (on_execute_end) began when IsCancelledNow was already TRUE
    reqErrWhileCancelled         \* TRUE if ParseErr/PrepareErr returned ReqError when IsCancelledNow was already TRUE

vars == <<
    entry, hasReqHook, hasExecHook, cancelPhase, expired, pc, reqHook, execHook,
    stepKind, outcome, ranPrepareWhenCancelled, ranExecStartWhenCancelled,
    execEndStartedWhileCancelled, reqErrWhileCancelled
>>

IsCancelledNow ==
    cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ expired)

\* Helper: finish the outer `TimeoutFuture::with_cancel_guard` / `with_cancel_slot`
\* when the inner future returns `Poll::Ready(...)`: calls `cancel.disarm()`
\* (`Active -> Disarmed`, `Cancelled -> Cancelled`).
FinishTimeoutFuture(nextCancelPhase) ==
    IF nextCancelPhase = "Active" THEN "Disarmed" ELSE nextCancelPhase

TypeOK ==
    /\ entry \in Entries
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ cancelPhase \in {"Active", "Disarmed", "Cancelled"}
    /\ expired \in BOOLEAN
    /\ pc \in {"Start", "AfterParseOk", "AfterPrepareOk", "InExecWrap", "AfterExecReturn", "Done"}
    /\ reqHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ execHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ stepKind \in {"None", "ParseErr", "PrepareErr", "ExecRespond", "ExecFuture", "ExecBody", "ExecAborted"}
    /\ outcome \in {"Pending", "OkData", "ReqError", "Timeout"}
    /\ ranPrepareWhenCancelled \in BOOLEAN
    /\ ranExecStartWhenCancelled \in BOOLEAN
    /\ execEndStartedWhileCancelled \in BOOLEAN
    /\ reqErrWhileCancelled \in BOOLEAN

Init ==
    /\ entry \in Entries
    /\ hasReqHook \in BOOLEAN
    /\ hasExecHook \in BOOLEAN
    /\ cancelPhase = "Active"
    /\ expired = FALSE
    /\ pc = "Start"
    /\ reqHook = IF hasReqHook THEN "Open" ELSE "None"
    /\ execHook = "None"
    /\ stepKind = "None"
    /\ outcome = "Pending"
    /\ ranPrepareWhenCancelled = FALSE
    /\ ranExecStartWhenCancelled = FALSE
    /\ execEndStartedWhileCancelled = FALSE
    /\ reqErrWhileCancelled = FALSE

\* Wall clock may cross `budget.deadline` at any point before `Done`.
ClockExpires ==
    /\ pc /= "Done"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, cancelPhase, pc, reqHook, execHook,
                   stepKind, outcome, ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

\* ---------------------------------------------------------------------------
\* Stage 1: Parse (all entries except `ExecuteDoc`).
\* ---------------------------------------------------------------------------

\* `parse_request` succeeds (`Ok`).
\* - `execute_inner:368` & `execute_instrumented:506`: check `cancel.is_cancelled()` right after parse!
\* - `execute_incremental_inner:224-235` & `execute_incremental_instrumented:369-370`: NO check!
\* - `subscribe_inner:1494-1506` & `subscribe_instrumented:1723-1725`: NO check!
ParseOk ==
    /\ pc = "Start"
    /\ entry /= "ExecuteDoc"
    /\ IF entry = "Execute" /\ IsCancelledNow
       THEN \* `executor/mod.rs:368-373` / `506-512`: abort with timeout!
            /\ cancelPhase' = "Cancelled"
            /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
            /\ pc' = "Done"
            /\ outcome' = "Timeout"
       ELSE /\ pc' = "AfterParseOk"
            /\ UNCHANGED <<cancelPhase, reqHook, outcome>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook, stepKind,
                   ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

\* `parse_request` fails (`Err(response)`).
\* - `execute_instrumented:536-548` (when `hasReqHook \/ hasExecHook`): falls through to line 538 cancel check!
\* - `execute_inner:366` (uninstrumented / ParseValidateOnly, `!hasReqHook /\ !hasExecHook`): returns directly, NO cancel check!
\* - `execute_incremental_instrumented:363-368` & `execute_incremental_inner:225`: NO cancel check!
\* - `subscribe_instrumented:1717-1722` & `subscribe_inner:1495`: NO cancel check!
ParseErr ==
    /\ pc = "Start"
    /\ entry /= "ExecuteDoc"
    /\ stepKind' = "ParseErr"
    /\ IF entry = "Execute" /\ (hasReqHook \/ hasExecHook)
       THEN IF IsCancelledNow
            THEN \* `executor/mod.rs:538-544`
                 /\ cancelPhase' = "Cancelled"
                 /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                 /\ outcome' = "Timeout"
                 /\ UNCHANGED reqErrWhileCancelled
            ELSE \* `executor/mod.rs:545-548`
                 /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                 /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                 /\ outcome' = "ReqError"
                 /\ UNCHANGED reqErrWhileCancelled
       ELSE \* `executor/mod.rs:366`, `incremental/mod.rs:225,363-368`, `subscription.rs:1495,1717-1722`
            /\ reqErrWhileCancelled' = (reqErrWhileCancelled \/ IsCancelledNow)
            /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
            /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
            /\ outcome' = "ReqError"
    /\ pc' = "Done"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook,
                   ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled>>

\* ---------------------------------------------------------------------------
\* Stage 2: Prepare (`prepare_operation` / `prepare_operation_parts`).
\* ---------------------------------------------------------------------------

CanEnterPrepare ==
    \/ (entry = "ExecuteDoc" /\ pc = "Start")
    \/ (entry /= "ExecuteDoc" /\ pc = "AfterParseOk")

\* `prepare_operation` succeeds (`Ok`).
\* Note: NONE of `ExecuteDoc` (`772`/`968`), `IncrementalSingle` (`235`/`370`),
\* or `SubscribeSingle` (`1506`/`1725`) check cancellation before entering `prepare_operation`!
PrepareOk ==
    /\ CanEnterPrepare
    /\ ranPrepareWhenCancelled' = (ranPrepareWhenCancelled \/ IsCancelledNow)
    /\ pc' = "AfterPrepareOk"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, cancelPhase, expired, reqHook, execHook,
                   stepKind, outcome, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

\* `prepare_operation` fails (`Err(response)`).
\* - `execute_instrumented:513 -> 968 -> 538` (when `hasReqHook \/ hasExecHook`): checks cancel at line 538!
\* - `execute_document_instrumented:911 -> 968 -> 933` (ONLY when `hasReqHook`): checks cancel at line 933!
\*   (Note: `start_execute_document_instrumented:617` when `!hasReqHook /\ hasExecHook` calls
\*   `execute_document_parts` directly -> NO cancel check on prepare Err!)
\* - `execute_inner:399`, `execute_document_inner:791`: NO cancel check!
\* - `execute_incremental_instrumented:424-428`, `execute_incremental_inner:235`: NO cancel check!
\* - `subscribe_instrumented:1822-1827`, `subscribe_inner:1506`: NO cancel check!
PrepareErr ==
    /\ CanEnterPrepare
    /\ ranPrepareWhenCancelled' = (ranPrepareWhenCancelled \/ IsCancelledNow)
    /\ stepKind' = "PrepareErr"
    /\ IF (entry = "Execute" /\ (hasReqHook \/ hasExecHook))
          \/ (entry = "ExecuteDoc" /\ hasReqHook)
       THEN IF IsCancelledNow
            THEN /\ cancelPhase' = "Cancelled"
                 /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                 /\ outcome' = "Timeout"
                 /\ UNCHANGED reqErrWhileCancelled
            ELSE /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                 /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                 /\ outcome' = "ReqError"
                 /\ UNCHANGED reqErrWhileCancelled
       ELSE /\ reqErrWhileCancelled' = (reqErrWhileCancelled \/ IsCancelledNow)
            /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
            /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
            /\ outcome' = "ReqError"
    /\ pc' = "Done"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook,
                   ranExecStartWhenCancelled, execEndStartedWhileCancelled>>

\* ---------------------------------------------------------------------------
\* Stage 3: Execute (`execute_operation_with_phases` / `execute_operation_body`).
\* ---------------------------------------------------------------------------

\* Enter `execute_operation_with_phases` (`executor/mod.rs:1380-1495`) when `hasExecHook = TRUE`.
\* NOTE: NO cancellation check between `prepare_operation` and `guard.enter(i)` (`on_execute_start`)!
EnterExecuteWithHooks ==
    /\ pc = "AfterPrepareOk"
    /\ hasExecHook
    /\ ranExecStartWhenCancelled' = (ranExecStartWhenCancelled \/ IsCancelledNow)
    /\ execHook' = "Open"
    /\ pc' = "InExecWrap"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, cancelPhase, expired, reqHook,
                   stepKind, outcome, ranPrepareWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

\* Enter `execute_operation_body` directly (`!hasExecHook`):
\* checks `ctx.cancellation.is_cancelled()` at `executor/mod.rs:432/463/1603/1652`.
RunExecuteBodyNoHooks ==
    /\ pc = "AfterPrepareOk"
    /\ ~hasExecHook
    /\ IF IsCancelledNow
       THEN /\ cancelPhase' = "Cancelled"
            /\ stepKind' = "ExecAborted"
       ELSE /\ stepKind' = "ExecBody"
            /\ UNCHANGED cancelPhase
    /\ pc' = "AfterExecReturn"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, reqHook, execHook,
                   outcome, ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

\* `wrap_execute` returns `ExecuteAction::Respond(mut resp)` (`executor/mod.rs:1497-1500`):
\* BUG #2: skips `cancel.is_cancelled()` check completely and calls `guard.finish(&mut resp)`!
\* Also wall-clock may expire DURING `guard.finish(&mut resp)` (`on_execute_end`).
ExecWrapRespond ==
    /\ pc = "InExecWrap"
    /\ \E expiredDuringEnd \in BOOLEAN :
        /\ (expired => expiredDuringEnd)
        /\ execEndStartedWhileCancelled' = (execEndStartedWhileCancelled \/ IsCancelledNow)
        /\ expired' = expiredDuringEnd
        /\ execHook' = "Ended"
        /\ stepKind' = "ExecRespond"
        /\ pc' = "AfterExecReturn"
        /\ UNCHANGED <<entry, hasReqHook, hasExecHook, cancelPhase, reqHook,
                       outcome, ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                       reqErrWhileCancelled>>

\* `wrap_execute` returns `ExecuteAction::Future(fut)` (`executor/mod.rs:1516-1527`)
\* or all wrappers `Continue` and `execute_operation_body` completes (`1535-1560`):
\* Checks `cancel.is_cancelled()`:
\*   - If TRUE: `cancel.trigger()`, `drop(guard)` (`on_execute_cancelled`), returns timeout.
\*   - If FALSE: calls `guard.finish(&mut resp)` (`on_execute_end`).
\*     Wall-clock can cross `budget.deadline` DURING `on_execute_end` (`expiredDuringEnd = TRUE`)!
ExecFutureOrBodyCompletes ==
    /\ pc = "InExecWrap"
    /\ IF IsCancelledNow
       THEN /\ cancelPhase' = "Cancelled"
            /\ execHook' = "Cancelled"
            /\ stepKind' = "ExecAborted"
            /\ pc' = "AfterExecReturn"
            /\ UNCHANGED <<expired, execEndStartedWhileCancelled>>
       ELSE \E expiredDuringEnd \in BOOLEAN :
            /\ expired' = expiredDuringEnd
            /\ execHook' = "Ended"
            /\ stepKind' = "ExecBody"
            /\ pc' = "AfterExecReturn"
            /\ UNCHANGED <<cancelPhase, execEndStartedWhileCancelled>>
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, reqHook, outcome,
                   ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   reqErrWhileCancelled>>

\* ---------------------------------------------------------------------------
\* Stage 4: Outer caller post-execute settlement (`executor/mod.rs:538-548`,
\* `933-943`, `incremental/mod.rs:441-454`, `subscription.rs:1839-1852`).
\* ---------------------------------------------------------------------------

\* BUG #1: Outer caller re-checks `cancel.is_cancelled()` AFTER `execute_operation_with_phases`
\* already called `guard.finish(&mut resp)` (`on_execute_end`)!
\* Note: On `ExecuteDoc` with `!hasReqHook`, `start_execute_document_instrumented:617` and
\* `execute_document_inner:809` do NOT have an outer cancel re-check; same for
\* `execute_inner:463` (already checked in body), `execute_incremental_inner:292`, `subscribe_inner:1559`.
OuterCallerSettle ==
    /\ pc = "AfterExecReturn"
    /\ IF hasReqHook \/ (entry /= "ExecuteDoc" /\ hasExecHook)
       THEN \* `execute_instrumented:538`, `execute_document_instrumented:933`,
            \* `execute_incremental_instrumented:442`, `subscribe_instrumented:1840`
            IF IsCancelledNow
            THEN /\ cancelPhase' = "Cancelled"
                 /\ reqHook' = IF hasReqHook THEN "Cancelled" ELSE "None"
                 /\ outcome' = "Timeout"
            ELSE /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                 /\ reqHook' = IF hasReqHook THEN "Ended" ELSE "None"
                 /\ outcome' = "OkData"
       ELSE \* No outer re-check (`execute_inner`, `execute_document_inner`, `execute_document_parts`
            \* direct, `execute_incremental_inner`, `subscribe_inner`).
            IF stepKind = "ExecAborted"
            THEN /\ cancelPhase' = "Cancelled"
                 /\ outcome' = "Timeout"
                 /\ UNCHANGED reqHook
            ELSE /\ cancelPhase' = FinishTimeoutFuture(cancelPhase)
                 /\ outcome' = "OkData"
                 /\ UNCHANGED reqHook
    /\ pc' = "Done"
    /\ UNCHANGED <<entry, hasReqHook, hasExecHook, expired, execHook, stepKind,
                   ranPrepareWhenCancelled, ranExecStartWhenCancelled,
                   execEndStartedWhileCancelled, reqErrWhileCancelled>>

Terminated ==
    /\ pc = "Done"
    /\ UNCHANGED vars

Next ==
    \/ ClockExpires
    \/ ParseOk
    \/ ParseErr
    \/ PrepareOk
    \/ PrepareErr
    \/ EnterExecuteWithHooks
    \/ RunExecuteBodyNoHooks
    \/ ExecWrapRespond
    \/ ExecFutureOrBodyCompletes
    \/ OuterCallerSettle
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Safety invariants (violated by the as-is code!)
\* ===========================================================================

NoSplitBrainHooks ==
    ~(execHook = "Ended" /\ reqHook = "Cancelled")

NoTimeoutAfterExecEnded ==
    execHook = "Ended" => outcome /= "Timeout"

NoExecEndStartedWhileCancelled ==
    ~execEndStartedWhileCancelled

NoPrepareWhenAlreadyCancelled ==
    ~ranPrepareWhenCancelled

NoExecStartWhenAlreadyCancelled ==
    ~ranExecStartWhenCancelled

NoRequestErrorWhenCancelled ==
    ~reqErrWhileCancelled

TimeoutPairsWithCancelHooks ==
    (pc = "Done" /\ outcome = "Timeout") =>
        /\ (hasReqHook => reqHook = "Cancelled")
        /\ (hasExecHook => execHook \in {"None", "Cancelled"})
        /\ cancelPhase = "Cancelled"

NonTimeoutPairsWithEndHooks ==
    (pc = "Done" /\ outcome \in {"OkData", "ReqError"}) =>
        /\ (hasReqHook => reqHook = "Ended")
        /\ (hasExecHook /\ execHook /= "None" => execHook = "Ended")
        /\ cancelPhase = "Disarmed"

HooksClosedWhenDone ==
    pc = "Done" => (reqHook /= "Open" /\ execHook /= "Open")

\* Probes (reachable normal scenarios)
ProbeOkData == ~(pc = "Done" /\ outcome = "OkData" /\ hasReqHook /\ hasExecHook)
ProbeRespondOk == ~(pc = "Done" /\ outcome = "OkData" /\ stepKind = "ExecRespond" /\ hasReqHook)
ProbeParseErrOk == ~(pc = "Done" /\ outcome = "ReqError" /\ stepKind = "ParseErr" /\ hasReqHook)
ProbePrepareErrOk == ~(pc = "Done" /\ outcome = "ReqError" /\ stepKind = "PrepareErr" /\ hasReqHook)
ProbeCleanTimeout == ~(pc = "Done" /\ outcome = "Timeout" /\ execHook = "Cancelled" /\ reqHook = "Cancelled")
=============================================================================
