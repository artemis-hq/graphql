---------------------- MODULE TimedIncrementalCommit ----------------------
\* Model of the explicit timed incremental execution commit & cancellation
\* state machines:
\*   - `PublishCommitPhase`, `PublishCommitEvent`, `PublishCommitAction`,
\*     `publish_commit_transition` (`crates/artemis-core/src/incremental/lifecycle.rs`)
\*   - `ExecuteCommit` / `ExecuteOutcome` (`crates/artemis-core/src/executor/timed.rs`)
\*   - `run_execute_chain` (`crates/artemis-core/src/instrumentation/runners.rs`)
\*   - `NextExecute::run` (`crates/artemis-core/src/instrumentation/next.rs`)
\*   - `UnitOutcome` / `run_initial` / `start_group_step` / `start_stream_batch`
\*     (`crates/artemis-core/src/incremental/exec.rs`)
\*   - `publish` / `PublishOutcome` (`crates/artemis-core/src/incremental/publisher.rs`)
\*   - `response_stream` (`crates/artemis-core/src/incremental/mod.rs`)
\*
\* `PublishCommitTransition(p, ev)` mirrors `publish_commit_transition` (28 pairs)
\* row for row, pinned by
\* `incremental::lifecycle::tests::publish_commit_transition_agrees_with_spec_on_every_pair`.
EXTENDS Naturals

Shapes == {"InitialComplete", "MultiOneFollowup", "MultiTwoFollowups"}

\* ---------------------------------------------------------------------------
\* Pure transition table for `publish_commit_transition` (28 pairs).
\* ---------------------------------------------------------------------------

PublishCommitTransition(p, ev) ==
    CASE p = "BeforeInitial" /\ ev = "InitialComplete"
            -> [ph |-> "TerminalCommitted", act |-> "CommitTerminal"]
      [] p = "BeforeInitial" /\ ev = "InitialWithPendingOk"
            -> [ph |-> "Streaming", act |-> "EmitHasNext"]
      [] p = "BeforeInitial" /\ ev \in {"InitialWithPendingCancelled", "Cancelled"}
            -> [ph |-> "Aborted", act |-> "AbortTimeout"]
      [] p = "BeforeInitial" /\ ev \in {"FollowupLastPayload", "FollowupMorePayloadOk", "FollowupMorePayloadCancelled"}
            -> [ph |-> "BeforeInitial", act |-> "Invalid"]

      [] p = "Streaming" /\ ev = "FollowupLastPayload"
            -> [ph |-> "TerminalCommitted", act |-> "CommitTerminal"]
      [] p = "Streaming" /\ ev = "FollowupMorePayloadOk"
            -> [ph |-> "Streaming", act |-> "EmitHasNext"]
      [] p = "Streaming" /\ ev \in {"FollowupMorePayloadCancelled", "Cancelled"}
            -> [ph |-> "Aborted", act |-> "AbortTimeout"]
      [] p = "Streaming" /\ ev \in {"InitialComplete", "InitialWithPendingOk", "InitialWithPendingCancelled"}
            -> [ph |-> "Streaming", act |-> "Invalid"]

      [] p = "TerminalCommitted" /\ ev = "Cancelled"
            -> [ph |-> "TerminalCommitted", act |-> "IgnoreCancel"]
      [] p = "TerminalCommitted" /\ ev \in {
            "InitialComplete", "InitialWithPendingOk", "InitialWithPendingCancelled",
            "FollowupLastPayload", "FollowupMorePayloadOk", "FollowupMorePayloadCancelled"
         }
            -> [ph |-> "TerminalCommitted", act |-> "Invalid"]

      [] p = "Aborted" /\ ev = "Cancelled"
            -> [ph |-> "Aborted", act |-> "IgnoreCancel"]
      [] p = "Aborted" /\ ev \in {
            "InitialComplete", "InitialWithPendingOk", "InitialWithPendingCancelled",
            "FollowupLastPayload", "FollowupMorePayloadOk", "FollowupMorePayloadCancelled"
         }
            -> [ph |-> "Aborted", act |-> "Invalid"]

      [] OTHER -> [ph |-> "invalid", act |-> "Invalid"]

\* Subset of `timed_execute_transition` used by `ExecuteCommit`.
UnitCommitTransition(p, ev) ==
    CASE p = "Executing" /\ ev = "ExecuteReady"
            -> [ph |-> "ExecuteCommitted", act |-> "CommitExecute"]
      [] p = "Executing" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "AbortTimeout"]
      [] p = "ExecuteCommitted" /\ ev = "Cancelled"
            -> [ph |-> "ExecuteCommitted", act |-> "IgnoreCancel"]
      [] p = "Done" /\ ev = "Cancelled"
            -> [ph |-> "Done", act |-> "IgnoreCancel"]
      [] OTHER -> [ph |-> "invalid", act |-> "Invalid"]

VARIABLES
    shape,
    hasExecHook,
    nestedExec,
    expired,
    cancelPhase,
    commitPhase,        \* PublishCommitPhase: "BeforeInitial" | "Streaming" | "TerminalCommitted" | "Aborted"
    unitCommit,         \* ExecuteCommit phase: "Executing" | "ExecuteCommitted" | "Done"
    step,               \* Fine-grained step in unit / publish / response_stream
    followupsLeft,      \* Remaining follow-up units: 0..2
    reqHook,            \* "Open" | "Ended" | "Cancelled"
    curExecHook,        \* "None" | "Open" | "Ended" | "Cancelled"
    curNestedExecHook,  \* "None" | "Open" | "Ended" | "Cancelled"
    streamOutcome,      \* "Running" | "GotLast" | "GotReqTimeout" | "GotIncTimeout" | "Dropped" | "Panicked"
    meta                \* Record of observation & invariant flags

vars == <<
    shape, hasExecHook, nestedExec, expired, cancelPhase, commitPhase,
    unitCommit, step, followupsLeft, reqHook, curExecHook, curNestedExecHook,
    streamOutcome, meta
>>

IsCancelledNow ==
    cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ expired)

InitMeta == [
    terminalExecEnded |-> FALSE,
    sawInvalid |-> FALSE,
    execStartAfterCancel |-> FALSE,
    execEndAfterCancel |-> FALSE,
    hasNextAfterDeadline |-> FALSE,
    lastFollowupAsync |-> FALSE,
    deadSiblingTimedOut |-> FALSE,
    nestedSkippedInner |-> FALSE,
    initialAbortedAfterExecEnd |-> FALSE
]

TypeOK ==
    /\ shape \in Shapes
    /\ hasExecHook \in BOOLEAN
    /\ nestedExec \in BOOLEAN
    /\ expired \in BOOLEAN
    /\ cancelPhase \in {"Active", "Disarmed", "Cancelled"}
    /\ commitPhase \in {"BeforeInitial", "Streaming", "TerminalCommitted", "Aborted"}
    /\ unitCommit \in {"Executing", "ExecuteCommitted", "Done"}
    /\ step \in {
        "UnitEntry", "InUnit", "NestedEntered", "NestedSettled",
        "AfterInitialUnit", "AfterFollowupUnit", "ResponseStreamSettle", "Done"
       }
    /\ followupsLeft \in 0..2
    /\ reqHook \in {"Open", "Ended", "Cancelled"}
    /\ curExecHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ curNestedExecHook \in {"None", "Open", "Ended", "Cancelled"}
    /\ streamOutcome \in {"Running", "GotLast", "GotReqTimeout", "GotIncTimeout", "Dropped", "Panicked"}
    /\ meta \in [
        terminalExecEnded: BOOLEAN,
        sawInvalid: BOOLEAN,
        execStartAfterCancel: BOOLEAN,
        execEndAfterCancel: BOOLEAN,
        hasNextAfterDeadline: BOOLEAN,
        lastFollowupAsync: BOOLEAN,
        deadSiblingTimedOut: BOOLEAN,
        nestedSkippedInner: BOOLEAN,
        initialAbortedAfterExecEnd: BOOLEAN
       ]

Init ==
    /\ shape \in Shapes
    /\ hasExecHook \in BOOLEAN
    /\ nestedExec \in (IF hasExecHook THEN BOOLEAN ELSE {FALSE})
    /\ expired = FALSE
    /\ cancelPhase = "Active"
    /\ commitPhase = "BeforeInitial"
    /\ unitCommit = "Executing"
    /\ step = "UnitEntry"
    /\ followupsLeft = CASE shape = "InitialComplete" -> 0
                         [] shape = "MultiOneFollowup" -> 1
                         [] shape = "MultiTwoFollowups" -> 2
    /\ reqHook = "Open"
    /\ curExecHook = "None"
    /\ curNestedExecHook = "None"
    /\ streamOutcome = "Running"
    /\ meta = InitMeta

\* Wall clock may expire at any point before terminal `Done`.
ClockExpires ==
    /\ step /= "Done"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, cancelPhase, commitPhase,
                   unitCommit, step, followupsLeft, reqHook, curExecHook,
                   curNestedExecHook, streamOutcome, meta>>

\* ---------------------------------------------------------------------------
\* Helper: abort `publish` via `PublishCommitTransition(commitPhase, "Cancelled")`.
\* ---------------------------------------------------------------------------
AbortPublishNow(nextExecHook, nextNestedHook, extraMeta) ==
    LET r == PublishCommitTransition(commitPhase, "Cancelled")
    IN /\ commitPhase' = r.ph
       /\ cancelPhase' = "Cancelled"
       /\ step' = "Done"
       /\ reqHook' = "Cancelled"
       /\ curExecHook' = nextExecHook
       /\ curNestedExecHook' = nextNestedHook
       /\ streamOutcome' = IF commitPhase = "BeforeInitial"
                           THEN "GotReqTimeout"
                           ELSE "GotIncTimeout"
       /\ meta' = [extraMeta EXCEPT !.sawInvalid = @ \/ (r.act /= "AbortTimeout")]

\* ---------------------------------------------------------------------------
\* Stage 1: Entering a unit (`run_initial`, `start_group_step`, `start_stream_batch`,
\* `run_execute_chain`).
\*
\* Both `publish` (for follow-ups) and `run_execute_chain` / uninstrumented
\* unit entry points check `cancel.is_cancelled()` BEFORE opening `ExecuteHooksRange`!
\* ---------------------------------------------------------------------------
UnitEnter ==
    /\ step = "UnitEntry"
    /\ IF IsCancelledNow
       THEN /\ AbortPublishNow("None", "None", meta)
            /\ unitCommit' = "Done"
       ELSE /\ curExecHook' = IF hasExecHook THEN "Open" ELSE "None"
            /\ curNestedExecHook' = "None"
            /\ unitCommit' = "Executing"
            /\ step' = "InUnit"
            /\ meta' = [meta EXCEPT !.execStartAfterCancel = @ \/ (hasExecHook /\ IsCancelledNow)]
            /\ UNCHANGED <<cancelPhase, commitPhase, reqHook, streamOutcome>>
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, followupsLeft>>

\* ---------------------------------------------------------------------------
\* Stage 2A: Uninstrumented unit settles (`op.abort_if_cancelled()`).
\* ---------------------------------------------------------------------------
UninstrumentedUnitFinish ==
    /\ step = "InUnit"
    /\ ~hasExecHook
    /\ IF IsCancelledNow
       THEN /\ AbortPublishNow("None", "None", meta)
            /\ unitCommit' = "Done"
            /\ UNCHANGED followupsLeft
       ELSE /\ unitCommit' = "ExecuteCommitted"
            /\ IF commitPhase = "BeforeInitial"
               THEN /\ step' = "AfterInitialUnit"
                    /\ UNCHANGED followupsLeft
               ELSE /\ followupsLeft' = followupsLeft - 1
                    /\ step' = "AfterFollowupUnit"
            /\ UNCHANGED <<cancelPhase, commitPhase, reqHook, curExecHook,
                           curNestedExecHook, streamOutcome, meta>>
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired>>

\* ---------------------------------------------------------------------------
\* Stage 2B: Single-layer `run_execute_chain` settles via `ExecuteCommit::settle_outer_guard`.
\* ---------------------------------------------------------------------------
SingleExecUnitFinish ==
    /\ step = "InUnit"
    /\ hasExecHook /\ ~nestedExec
    /\ IF IsCancelledNow
       THEN LET u == UnitCommitTransition(unitCommit, "Cancelled")
            IN /\ unitCommit' = u.ph
               /\ AbortPublishNow(
                    "Cancelled",
                    "None",
                    [meta EXCEPT !.sawInvalid = @ \/ (u.act /= "AbortTimeout")]
                  )
               /\ UNCHANGED <<expired, followupsLeft>>
       ELSE \E expDuringEnd \in BOOLEAN :
            LET u == UnitCommitTransition(unitCommit, "ExecuteReady")
                isTerminal == (commitPhase = "BeforeInitial" /\ followupsLeft = 0)
                              \/ (commitPhase = "Streaming" /\ followupsLeft = 1)
            IN /\ unitCommit' = u.ph
               /\ expired' = (expired \/ expDuringEnd)
               /\ curExecHook' = "Ended"
               /\ meta' = [meta EXCEPT
                    !.sawInvalid = @ \/ (u.act /= "CommitExecute"),
                    !.execEndAfterCancel = @ \/ IsCancelledNow,
                    !.terminalExecEnded = @ \/ isTerminal
                  ]
               /\ IF commitPhase = "BeforeInitial"
                  THEN /\ step' = "AfterInitialUnit"
                       /\ UNCHANGED followupsLeft
                  ELSE /\ followupsLeft' = followupsLeft - 1
                       /\ step' = "AfterFollowupUnit"
               /\ UNCHANGED <<cancelPhase, commitPhase, reqHook, curNestedExecHook, streamOutcome>>
    /\ UNCHANGED <<shape, hasExecHook, nestedExec>>

\* ---------------------------------------------------------------------------
\* Stage 2C: Nested `NextExecute::run`:
\*   1. `commit.abort_if_cancelled(cancellation)` BEFORE opening inner `ExecuteHooksRange`
\*      (and, within one chain, before each layer after an `ExecuteAction::Continue`).
\*   2. Inner `commit.settle_nested_guard`.
\*   3. Outer `commit.settle_outer_guard`.
\* ---------------------------------------------------------------------------
NestedEnterInner ==
    /\ step = "InUnit"
    /\ hasExecHook /\ nestedExec
    /\ IF IsCancelledNow
       THEN \* `NextExecute::run` skips inner `on_execute_start`, transitions `ExecuteCommit`
            \* `Executing -> Done`, then outer `settle_outer_guard` cancels outer guard!
            LET u == UnitCommitTransition(unitCommit, "Cancelled")
            IN /\ unitCommit' = u.ph
               /\ AbortPublishNow(
                    "Cancelled",
                    "None",
                    [meta EXCEPT
                        !.sawInvalid = @ \/ (u.act /= "AbortTimeout"),
                        !.nestedSkippedInner = TRUE
                    ]
                  )
       ELSE /\ curNestedExecHook' = "Open"
            /\ step' = "NestedEntered"
            /\ meta' = [meta EXCEPT !.execStartAfterCancel = @ \/ IsCancelledNow]
            /\ UNCHANGED <<cancelPhase, commitPhase, unitCommit, reqHook, curExecHook, streamOutcome>>
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, followupsLeft>>

NestedInnerSettle ==
    /\ step = "NestedEntered"
    /\ IF IsCancelledNow
       THEN LET u == UnitCommitTransition(unitCommit, "Cancelled")
            IN /\ unitCommit' = u.ph
               /\ curNestedExecHook' = "Cancelled"
               /\ step' = "NestedSettled"
               /\ meta' = [meta EXCEPT !.sawInvalid = @ \/ (u.act /= "AbortTimeout")]
               /\ UNCHANGED expired
       ELSE \E expDuringInnerEnd \in BOOLEAN :
            LET u == UnitCommitTransition(unitCommit, "ExecuteReady")
            IN /\ unitCommit' = u.ph
               /\ expired' = (expired \/ expDuringInnerEnd)
               /\ curNestedExecHook' = "Ended"
               /\ step' = "NestedSettled"
               /\ meta' = [meta EXCEPT
                    !.sawInvalid = @ \/ (u.act /= "CommitExecute"),
                    !.execEndAfterCancel = @ \/ IsCancelledNow
                  ]
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, cancelPhase, commitPhase,
                   followupsLeft, reqHook, curExecHook, streamOutcome>>

NestedOuterSettle ==
    /\ step = "NestedSettled"
    /\ IF unitCommit = "Done"
       THEN \* Inner aborted -> outer `settle_outer_guard` cancels outer guard too!
            LET u == UnitCommitTransition(unitCommit, "Cancelled")
            IN /\ unitCommit' = u.ph
               /\ AbortPublishNow(
                    "Cancelled",
                    curNestedExecHook,
                    [meta EXCEPT !.sawInvalid = @ \/ (u.act /= "IgnoreCancel")]
                  )
               /\ UNCHANGED <<expired, followupsLeft>>
       ELSE \* Inner committed -> outer `settle_outer_guard` ignores cancel and runs outer `on_execute_end`!
            \E expDuringOuterEnd \in BOOLEAN :
            LET uIgnore == IF IsCancelledNow
                           THEN UnitCommitTransition(unitCommit, "Cancelled")
                           ELSE [ph |-> unitCommit, act |-> "IgnoreCancel"]
                isTerminal == (commitPhase = "BeforeInitial" /\ followupsLeft = 0)
                              \/ (commitPhase = "Streaming" /\ followupsLeft = 1)
            IN /\ unitCommit' = uIgnore.ph
               /\ expired' = (expired \/ expDuringOuterEnd)
               /\ curExecHook' = "Ended"
               /\ meta' = [meta EXCEPT
                    !.sawInvalid = @ \/ (uIgnore.act /= "IgnoreCancel"),
                    !.terminalExecEnded = @ \/ isTerminal
                  ]
               /\ IF commitPhase = "BeforeInitial"
                  THEN /\ step' = "AfterInitialUnit"
                       /\ UNCHANGED followupsLeft
                  ELSE /\ followupsLeft' = followupsLeft - 1
                       /\ step' = "AfterFollowupUnit"
               /\ UNCHANGED <<cancelPhase, commitPhase, reqHook, curNestedExecHook, streamOutcome>>
    /\ UNCHANGED <<shape, hasExecHook, nestedExec>>

\* Panic inside `on_execute_end` (after `ExecuteCommitted`): unwinds through
\* `OwnedRequestHooks::drop` (`on_request_cancelled`) and `IncrementalStream`
\* (`CancelPhase::Cancelled`).
ExecEndPanics ==
    /\ step \in {"NestedSettled", "AfterInitialUnit", "AfterFollowupUnit"}
    /\ hasExecHook
    /\ unitCommit = "ExecuteCommitted"
    /\ step' = "Done"
    /\ cancelPhase' = "Cancelled"
    /\ reqHook' = "Cancelled"
    /\ curExecHook' = IF curExecHook = "Open" THEN "Cancelled" ELSE curExecHook
    /\ streamOutcome' = "Panicked"
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, commitPhase,
                   unitCommit, followupsLeft, curNestedExecHook, meta>>

\* The publisher future is dropped while suspended: the client dropped the
\* stream, or `IncrementalStream` saw its budget expire (`abort_timed_out`,
\* `StreamTimeout.tla`). Only an unfinished unit (its body, a wrapper before or
\* after `next.run`) and `out.emit_with` suspend, or the stream was never polled.
\* Open hooks are cancelled by `Drop`; `publish` takes no transition. An outer
\* wrapper still awaiting after its inner layer committed is cancelled here, so
\* this is the one non-panic way the two layers can disagree.
PublisherDropped ==
    /\ step \in {"UnitEntry", "InUnit", "NestedEntered", "NestedSettled"}
    /\ step' = "Done"
    /\ cancelPhase' = "Cancelled"
    /\ reqHook' = "Cancelled"
    /\ curExecHook' = IF curExecHook = "Open" THEN "Cancelled" ELSE curExecHook
    /\ curNestedExecHook' = IF curNestedExecHook = "Open" THEN "Cancelled" ELSE curNestedExecHook
    /\ streamOutcome' = "Dropped"
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, commitPhase,
                   unitCommit, followupsLeft, meta>>

\* ---------------------------------------------------------------------------
\* Stage 3: `publish` decides emit vs commit vs abort via `PublishCommitTransition`.
\* ---------------------------------------------------------------------------

PublishAfterInitial ==
    /\ step = "AfterInitialUnit"
    /\ IF followupsLeft = 0
       THEN \* `InitialComplete`: commit terminal immediately (ignore post-exec-end expiry!).
            LET r == PublishCommitTransition(commitPhase, "InitialComplete")
            IN /\ commitPhase' = r.ph
               /\ step' = "ResponseStreamSettle"
               /\ meta' = [meta EXCEPT !.sawInvalid = @ \/ (r.act /= "CommitTerminal")]
               /\ UNCHANGED <<cancelPhase, reqHook, streamOutcome>>
       ELSE \* `InitialWithPending`: check cancellation BEFORE `out.emit_with`!
            LET ev == IF IsCancelledNow THEN "InitialWithPendingCancelled" ELSE "InitialWithPendingOk"
                r  == PublishCommitTransition(commitPhase, ev)
            IN IF r.act = "EmitHasNext"
               THEN /\ commitPhase' = r.ph
                    /\ step' = "UnitEntry"
                    /\ meta' = [meta EXCEPT
                         !.sawInvalid = @ \/ (r.ph /= "Streaming"),
                         !.hasNextAfterDeadline = @ \/ IsCancelledNow
                       ]
                    /\ UNCHANGED <<cancelPhase, reqHook, streamOutcome>>
               ELSE /\ commitPhase' = r.ph
                    /\ cancelPhase' = "Cancelled"
                    /\ step' = "Done"
                    /\ reqHook' = "Cancelled"
                    /\ streamOutcome' = "GotReqTimeout"
                    /\ meta' = [meta EXCEPT
                         !.sawInvalid = @ \/ (r.act /= "AbortTimeout"),
                         !.initialAbortedAfterExecEnd = @ \/ (curExecHook = "Ended")
                       ]
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, unitCommit,
                   followupsLeft, curExecHook, curNestedExecHook>>

PublishAfterFollowup ==
    /\ step = "AfterFollowupUnit"
    \* `deadSibling`: a unit whose record this one cancelled hit the deadline in the
    \* same pass (`PassEnd::TimedOut`) or was still queued.
    /\ \E fromNextCompletions \in BOOLEAN,
          deadSibling \in (IF IsCancelledNow THEN BOOLEAN ELSE {FALSE}) :
        IF followupsLeft = 0
        THEN \* The pass's committed units are handled first, then `end_cancelled` checks
             \* `!graph.has_next()` -> `FollowupLastPayload` commits terminal cleanly!
             LET r == PublishCommitTransition(commitPhase, "FollowupLastPayload")
             IN /\ commitPhase' = r.ph
                /\ step' = "ResponseStreamSettle"
                /\ meta' = [meta EXCEPT
                     !.sawInvalid = @ \/ (r.act /= "CommitTerminal"),
                     !.lastFollowupAsync = fromNextCompletions,
                     !.deadSiblingTimedOut = deadSibling
                   ]
                /\ UNCHANGED <<cancelPhase, reqHook, streamOutcome>>
        ELSE \* `graph.has_next() == TRUE`: check cancellation BEFORE `out.emit_with(Payload)`!
             LET ev == IF IsCancelledNow THEN "FollowupMorePayloadCancelled" ELSE "FollowupMorePayloadOk"
                 r  == PublishCommitTransition(commitPhase, ev)
             IN IF r.act = "EmitHasNext"
                THEN /\ commitPhase' = r.ph
                     /\ step' = "UnitEntry"
                     /\ meta' = [meta EXCEPT
                          !.sawInvalid = @ \/ (r.ph /= "Streaming"),
                          !.hasNextAfterDeadline = @ \/ IsCancelledNow
                        ]
                     /\ UNCHANGED <<cancelPhase, reqHook, streamOutcome>>
                ELSE /\ commitPhase' = r.ph
                     /\ cancelPhase' = "Cancelled"
                     /\ step' = "Done"
                     /\ reqHook' = "Cancelled"
                     /\ streamOutcome' = "GotIncTimeout"
                     /\ meta' = [meta EXCEPT !.sawInvalid = @ \/ (r.act /= "AbortTimeout")]
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, expired, unitCommit,
                   followupsLeft, curExecHook, curNestedExecHook>>

\* ---------------------------------------------------------------------------
\* Stage 4: `response_stream` receives `PublishOutcome::Committed(final_payload)`:
\* runs `owned_hooks.finish` (`on_request_end`) and `out.finish_with` WITHOUT
\* re-checking cancellation, and `IncrementalStream` disarms `CancelGuard`.
\* ---------------------------------------------------------------------------
ResponseStreamFinish ==
    /\ step = "ResponseStreamSettle"
    /\ \E expDuringReqEnd \in BOOLEAN :
        LET rIgnore == IF IsCancelledNow
                       THEN PublishCommitTransition(commitPhase, "Cancelled")
                       ELSE [ph |-> commitPhase, act |-> "IgnoreCancel"]
        IN /\ expired' = (expired \/ expDuringReqEnd)
           /\ commitPhase' = rIgnore.ph
           /\ cancelPhase' = "Disarmed"
           /\ step' = "Done"
           /\ reqHook' = "Ended"
           /\ streamOutcome' = "GotLast"
           /\ meta' = [meta EXCEPT !.sawInvalid = @ \/ (rIgnore.act /= "IgnoreCancel")]
    /\ UNCHANGED <<shape, hasExecHook, nestedExec, unitCommit, followupsLeft,
                   curExecHook, curNestedExecHook>>

Terminated ==
    /\ step = "Done"
    /\ UNCHANGED vars

Progress ==
    \/ UnitEnter
    \/ UninstrumentedUnitFinish
    \/ SingleExecUnitFinish
    \/ NestedEnterInner
    \/ NestedInnerSettle
    \/ NestedOuterSettle
    \/ PublishAfterInitial
    \/ PublishAfterFollowup
    \/ ResponseStreamFinish

Next ==
    \/ ClockExpires
    \/ Progress
    \/ ExecEndPanics
    \/ PublisherDropped
    \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* ===========================================================================
\* Safety invariants (every one MUST hold!)
\* ===========================================================================

NoInvalidTransition ==
    ~meta.sawInvalid

HooksClosedWhenDone ==
    step = "Done" => (reqHook /= "Open" /\ curExecHook /= "Open" /\ curNestedExecHook /= "Open")

NoTerminalSplitBrain ==
    streamOutcome /= "Panicked" => ~(meta.terminalExecEnded /\ reqHook = "Cancelled")

NoNestedExecSplitBrain ==
    streamOutcome \notin {"Panicked", "Dropped"} => ~(curNestedExecHook = "Ended" /\ curExecHook = "Cancelled")

NoTimeoutAfterTerminalExecEnd ==
    meta.terminalExecEnded => streamOutcome \notin {"GotReqTimeout", "GotIncTimeout"}

NoExecStartWhenAlreadyCancelled ==
    ~meta.execStartAfterCancel

NoExecEndStartedWhileCancelled ==
    ~meta.execEndAfterCancel

NoPostDeadlineHasNextPayload ==
    ~meta.hasNextAfterDeadline

TimeoutPairsWithCancelHooks ==
    (step = "Done" /\ streamOutcome \in {"GotReqTimeout", "GotIncTimeout"}) =>
        /\ commitPhase = "Aborted"
        /\ reqHook = "Cancelled"
        /\ cancelPhase = "Cancelled"
        /\ ~meta.terminalExecEnded

CompletedPairsWithEndHooks ==
    (step = "Done" /\ streamOutcome = "GotLast") =>
        /\ commitPhase = "TerminalCommitted"
        /\ reqHook = "Ended"
        /\ cancelPhase = "Disarmed"
        /\ (hasExecHook => curExecHook = "Ended")
        /\ (nestedExec => curNestedExecHook = "Ended")

DroppedPairsWithCancelHooks ==
    streamOutcome = "Dropped" =>
        /\ step = "Done"
        /\ commitPhase \in {"BeforeInitial", "Streaming"}
        /\ cancelPhase = "Cancelled"
        /\ reqHook = "Cancelled"
        /\ ~meta.terminalExecEnded

PanicEndsCancelled ==
    streamOutcome = "Panicked" =>
        /\ step = "Done"
        /\ cancelPhase = "Cancelled"
        /\ reqHook = "Cancelled"

\* ===========================================================================
\* Temporal properties
\* ===========================================================================

EventuallyDone == <>(step = "Done")

TerminalCommittedLeadsToOkOrPanic ==
    (commitPhase = "TerminalCommitted") ~> (step = "Done" /\ streamOutcome \in {"GotLast", "Panicked"})

TerminalCommittedNeverReverts ==
    [][commitPhase = "TerminalCommitted" => commitPhase' = "TerminalCommitted"]_vars

\* ===========================================================================
\* Reachability probes (most specific first; every one MUST be REACHABLE!)
\* ===========================================================================

ProbeInitialCompleteCommitAfterDeadlineNested ==
    ~(step = "Done" /\ shape = "InitialComplete" /\ streamOutcome = "GotLast"
      /\ expired /\ nestedExec /\ curNestedExecHook = "Ended" /\ curExecHook = "Ended" /\ reqHook = "Ended")

ProbeInitialCompleteCommitAfterDeadlineSingle ==
    ~(step = "Done" /\ shape = "InitialComplete" /\ streamOutcome = "GotLast"
      /\ expired /\ hasExecHook /\ ~nestedExec /\ curExecHook = "Ended" /\ reqHook = "Ended")

ProbeInitialCompleteNestedSkipInnerStart ==
    ~(step = "Done" /\ shape = "InitialComplete" /\ streamOutcome = "GotReqTimeout"
      /\ meta.nestedSkippedInner /\ curExecHook = "Cancelled" /\ curNestedExecHook = "None")

ProbeInitialCompleteNestedTimeout ==
    ~(step = "Done" /\ shape = "InitialComplete" /\ streamOutcome = "GotReqTimeout"
      /\ curNestedExecHook = "Cancelled" /\ curExecHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeInitialCompleteBodyTimeout ==
    ~(step = "Done" /\ shape = "InitialComplete" /\ streamOutcome = "GotReqTimeout"
      /\ hasExecHook /\ ~nestedExec /\ curExecHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeInitialWithPendingAbortedAfterExecEnd ==
    ~(step = "Done" /\ shape = "MultiOneFollowup" /\ streamOutcome = "GotReqTimeout"
      /\ meta.initialAbortedAfterExecEnd /\ reqHook = "Cancelled")

ProbeInitialWithPendingAbortedBeforeExecEnd ==
    ~(step = "Done" /\ shape = "MultiOneFollowup" /\ streamOutcome = "GotReqTimeout"
      /\ hasExecHook /\ curExecHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeLastFollowupCommitAfterDeadlineAsync ==
    ~(step = "Done" /\ shape = "MultiOneFollowup" /\ streamOutcome = "GotLast"
      /\ expired /\ hasExecHook /\ meta.lastFollowupAsync /\ curExecHook = "Ended" /\ reqHook = "Ended")

ProbeLastFollowupCommitAfterDeadlineSync ==
    ~(step = "Done" /\ shape = "MultiOneFollowup" /\ streamOutcome = "GotLast"
      /\ expired /\ hasExecHook /\ ~meta.lastFollowupAsync /\ curExecHook = "Ended" /\ reqHook = "Ended")

ProbeLastFollowupTimeout ==
    ~(step = "Done" /\ shape = "MultiOneFollowup" /\ streamOutcome = "GotIncTimeout"
      /\ hasExecHook /\ curExecHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeIntermediateFollowupAbortedBeforeEmit ==
    ~(step = "Done" /\ shape = "MultiTwoFollowups" /\ streamOutcome = "GotIncTimeout"
      /\ followupsLeft = 1 /\ reqHook = "Cancelled")

ProbeMultiTwoCompleteOk ==
    ~(step = "Done" /\ shape = "MultiTwoFollowups" /\ streamOutcome = "GotLast" /\ reqHook = "Ended")

ProbeLastFollowupCommitDespiteDeadSiblingTimeout ==
    ~(step = "Done" /\ streamOutcome = "GotLast" /\ meta.deadSiblingTimedOut /\ reqHook = "Ended")

ProbeDroppedWhileOuterWrapperPending ==
    ~(step = "Done" /\ streamOutcome = "Dropped"
      /\ curNestedExecHook = "Ended" /\ curExecHook = "Cancelled" /\ reqHook = "Cancelled")

ProbeDroppedBetweenPayloads ==
    ~(step = "Done" /\ streamOutcome = "Dropped" /\ commitPhase = "Streaming"
      /\ curExecHook = "Ended" /\ reqHook = "Cancelled")

ProbePanicInExecEnd ==
    ~(step = "Done" /\ streamOutcome = "Panicked" /\ reqHook = "Cancelled" /\ cancelPhase = "Cancelled")
=============================================================================
