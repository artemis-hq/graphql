-------------------------- MODULE StreamTimeout ---------------------------
\* Model of the explicit `IncrementalStream` + `StreamTimeout` + `response_stream`
\* lifecycle (`crates/artemis-core/src/incremental/lifecycle.rs`,
\* `src/incremental/publisher.rs`, `src/incremental/mod.rs`) and the
\* `CancelSlot` / `CancelHandoff` setup lifecycle (`execute_incremental_timed`,
\* `subscribe_timed` in `src/incremental/mod.rs` and `src/subscription.rs`).
\*
\* `StreamTransition(p, ev)` mirrors `stream_transition` (24 pairs) in
\* `src/incremental/lifecycle.rs` row for row and is pinned by
\* `incremental::lifecycle::tests::stream_table_is_pinned`.
EXTENDS Naturals

Modes == {"Setup", "StreamInitialComplete", "StreamMultiPayload"}

PT(p, e) ==
    CASE p = "Initial" /\ e = "InitialWithPending" -> "Outstanding"
      [] p = "Outstanding" /\ e = "Payload" -> "Outstanding"
      [] p = "Initial" /\ e = "InitialComplete" -> "Completed"
      [] p = "Outstanding" /\ e = "LastPayload" -> "Completed"
      [] p \in {"Initial", "Outstanding"} /\ e = "Cancel" -> "Cancelled"
      [] p \in {"Initial", "Outstanding"} /\ e = "Panic" -> "Failed"
      [] p \in {"Completed", "Cancelled", "Failed"} /\ e \in {"Cancel", "Panic"} -> p
      [] OTHER -> "invalid"

StreamTransition(p, ev) ==
    CASE p = "BeforeInitial" /\ ev \in {"PreTimeout", "PublisherPendingTimeout", "PublisherFinishedCancelled"}
            -> [ph |-> "Done", act |-> "AbortRequestTimeout"]
      [] p = "Streaming" /\ ev \in {"PreTimeout", "PublisherPendingTimeout", "PublisherFinishedCancelled"}
            -> [ph |-> "Done", act |-> "AbortIncrementalTimeout"]
      [] p \in {"BeforeInitial", "Streaming"} /\ ev = "PublisherPendingPayload"
            -> [ph |-> "Streaming", act |-> "YieldPayload"]
      [] p = "BeforeInitial" /\ ev = "PublisherPendingNoPayload"
            -> [ph |-> "BeforeInitial", act |-> "ArmSleepAndPend"]
      [] p = "Streaming" /\ ev = "PublisherPendingNoPayload"
            -> [ph |-> "Streaming", act |-> "ArmSleepAndPend"]
      [] p \in {"BeforeInitial", "Streaming"} /\ ev = "PublisherFinishedWithPayload"
            -> [ph |-> "Done", act |-> "DisarmAndYieldFinal"]
      [] p \in {"BeforeInitial", "Streaming"} /\ ev = "PublisherPanic"
            -> [ph |-> "Done", act |-> "RecordPanicAndDrop"]
      [] p \in {"BeforeInitial", "Streaming"} /\ ev = "Drop"
            -> [ph |-> "Done", act |-> "CancelOnDrop"]
      [] p = "Done" /\ ev = "Drop"
            -> [ph |-> "Done", act |-> "Noop"]
      [] p = "Done" /\ ev \in {"PreTimeout", "PublisherPendingPayload", "PublisherPendingNoPayload",
                              "PublisherPendingTimeout", "PublisherFinishedWithPayload",
                              "PublisherFinishedCancelled", "PublisherPanic"}
            -> [ph |-> "Done", act |-> "ReturnNone"]
      [] OTHER -> [ph |-> "invalid", act |-> "invalid"]

VARIABLES
    mode,
    \* --- Cancellation & clock ---
    cancelPhase,        \* "Active" | "Disarmed" | "Cancelled"
    expired,            \* wall-clock Instant::now() >= budget.deadline
    timerFired,         \* custom Timer sleep ready (may fire while ~expired under paused time)
    slotPresent,        \* CancelSlot still holds Some(CancelGuard) (not yet taken by handoff)
    \* --- Setup phase (`execute_incremental_timed` / `subscribe_timed`) ---
    setupState,         \* "Running" | "OkIncremental" | "OkFallback" | "TimedOut" | "Dropped"
    setupDropSawCancel, \* "None" | "True" | "False"
    \* --- Stream phase (`IncrementalStream` + `StreamTimeout` + `response_stream`) ---
    streamPhase,        \* StreamPhase: "BeforeInitial" | "Streaming" | "Done"
    phase,              \* Shared.phase (PublisherPhase)
    payload,            \* Shared.payload: "None" | "HasNext" | "Last"
    sleepArmed,         \* StreamTimeout.sleep.is_some()
    pubPc,              \* "Init" | "AfterInit" | "Loop" | "Done" | "Dead"
    hookOutcome,        \* "Open" | "Ended" | "Cancelled"
    streamOutcome,      \* "Ready" | "Pending" | "GotHasNext" | "GotLast" | "GotReqTimeout" | "GotIncTimeout" | "EndedNone" | "Panicked" | "Dropped"
    sawLast,            \* consumer received the real terminal payload
    emittedTimeout      \* consumer received request_timeout_response or incremental_timeout_response

vars == <<
    mode, cancelPhase, expired, timerFired, slotPresent,
    setupState, setupDropSawCancel,
    streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
    streamOutcome, sawLast, emittedTimeout
>>

TypeOK ==
    /\ mode \in Modes
    /\ cancelPhase \in {"Active", "Disarmed", "Cancelled"}
    /\ expired \in BOOLEAN
    /\ timerFired \in BOOLEAN
    /\ slotPresent \in BOOLEAN
    /\ setupState \in {"Running", "OkIncremental", "OkFallback", "TimedOut", "Dropped"}
    /\ setupDropSawCancel \in {"None", "True", "False"}
    /\ streamPhase \in {"BeforeInitial", "Streaming", "Done"}
    /\ phase \in {"Initial", "Outstanding", "Completed", "Cancelled", "Failed", "invalid"}
    /\ payload \in {"None", "HasNext", "Last"}
    /\ sleepArmed \in BOOLEAN
    /\ pubPc \in {"Init", "AfterInit", "Loop", "Done", "Dead"}
    /\ hookOutcome \in {"Open", "Ended", "Cancelled"}
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext", "GotLast", "GotReqTimeout", "GotIncTimeout", "EndedNone", "Panicked", "Dropped"}
    /\ sawLast \in BOOLEAN
    /\ emittedTimeout \in BOOLEAN

Init ==
    /\ mode \in Modes
    /\ cancelPhase = "Active"
    /\ expired = FALSE
    /\ timerFired = FALSE
    /\ slotPresent = TRUE
    /\ setupState = "Running"
    /\ setupDropSawCancel = "None"
    /\ streamPhase = "BeforeInitial"
    /\ phase = "Initial"
    /\ payload = "None"
    /\ sleepArmed = FALSE
    /\ pubPc = "Init"
    /\ hookOutcome = "Open"
    /\ streamOutcome = "Ready"
    /\ sawLast = FALSE
    /\ emittedTimeout = FALSE

\* ===========================================================================
\* Mode 1: Setup (`execute_incremental_timed` / `subscribe_timed` + `CancelSlot`)
\* ===========================================================================

SetupClockExpires ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, timerFired, slotPresent, setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

SetupTimerFires ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~timerFired
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, expired, slotPresent, setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* `TimeoutFuture::with_cancel_slot` times out: cancels `CancelSlot` FIRST
\* (`Active -> Cancelled`), THEN drops `setup` (resolvers & `RequestHooks` observe `True`).
SetupTimesOut ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ (expired \/ timerFired)
    /\ cancelPhase' = "Cancelled"
    /\ slotPresent' = FALSE
    /\ setupDropSawCancel' = "True"
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "TimedOut"
    /\ UNCHANGED <<mode, expired, timerFired,
                   streamPhase, phase, payload, sleepArmed, pubPc,
                   streamOutcome, sawLast, emittedTimeout>>

\* Outer future dropped while `TimeoutFuture::with_cancel_slot` is pending:
\* `cancel` field drops BEFORE `inner` (`setup`), so `setup` sees `is_cancelled() == true`!
SetupDropped ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ cancelPhase' = "Cancelled"
    /\ slotPresent' = FALSE
    /\ setupDropSawCancel' = "True"
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "Dropped"
    /\ UNCHANGED <<mode, expired, timerFired,
                   streamPhase, phase, payload, sleepArmed, pubPc,
                   streamOutcome, sawLast, emittedTimeout>>

\* Non-incremental fallback or subscription completes normally: `CancelSlot::disarm()`
\* moves `Active -> Disarmed` (even if wall-clock crossed deadline during `on_request_end`).
SetupFallbackOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ \E expiredDuringHook \in BOOLEAN :
        /\ expired' = expiredDuringHook
        /\ hookOutcome' = "Ended"
        /\ cancelPhase' = "Disarmed"
        /\ slotPresent' = FALSE
        /\ setupState' = "OkFallback"
        /\ UNCHANGED <<mode, timerFired, setupDropSawCancel,
                       streamPhase, phase, payload, sleepArmed, pubPc,
                       streamOutcome, sawLast, emittedTimeout>>

\* Incremental branch claims `CancelGuard` via `CancelHandoff::take()`;
\* `TimeoutFuture` then calls `CancelSlot::disarm()`, which sees `None` and
\* leaves `CancelInner` `Active` under `StreamTimeout`'s ownership!
SetupIncrementalOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ slotPresent' = FALSE
    /\ setupState' = "OkIncremental"
    /\ UNCHANGED <<mode, cancelPhase, expired, timerFired, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* ===========================================================================
\* Modes 2 & 3: `IncrementalStream` + `StreamTimeout` + `response_stream`
\* ===========================================================================

StreamClockExpires ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, timerFired, slotPresent, setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

StreamTimerFires ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ sleepArmed /\ ~timerFired
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, expired, slotPresent, setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* Helper: `IncrementalStream::abort_timed_out` driven by `StreamTransition`.
AbortWithAction(r) ==
    /\ streamPhase' = r.ph
    /\ cancelPhase' = "Cancelled"
    /\ sleepArmed' = FALSE
    /\ phase' = PT(phase, "Cancel")
    /\ payload' = "None"
    /\ pubPc' = "Dead"
    /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
    /\ emittedTimeout' = TRUE
    /\ streamOutcome' = IF r.act = "AbortIncrementalTimeout" THEN "GotIncTimeout" ELSE "GotReqTimeout"

PollPreAbort ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done"
    /\ (expired \/ timerFired)
    /\ LET r == StreamTransition(streamPhase, "PreTimeout")
       IN AbortWithAction(r)
    /\ UNCHANGED <<mode, expired, timerFired, slotPresent, setupState, setupDropSawCancel, sawLast>>

PollPending ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~expired /\ ~timerFired
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ pubPc \in {"Init", "AfterInit", "Loop"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingNoPayload")
       IN /\ streamPhase' = r.ph
          /\ sleepArmed' = TRUE
          /\ pubPc' = IF pubPc = "AfterInit" THEN "Loop" ELSE pubPc
          /\ streamOutcome' = "Pending"
    /\ UNCHANGED <<mode, cancelPhase, expired, timerFired, slotPresent, setupState, setupDropSawCancel,
                   phase, payload, hookOutcome, sawLast, emittedTimeout>>

PollEmitInitialHasNext ==
    /\ mode = "StreamMultiPayload"
    /\ streamPhase = "BeforeInitial" /\ ~expired /\ ~timerFired
    /\ pubPc = "Init"
    /\ streamOutcome \in {"Ready", "Pending"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingPayload")
       IN /\ streamPhase' = r.ph
          /\ phase' = PT(phase, "InitialWithPending")
          /\ payload' = "None"
          /\ pubPc' = "AfterInit"
          /\ streamOutcome' = "GotHasNext"
    /\ UNCHANGED <<mode, cancelPhase, expired, timerFired, slotPresent, setupState, setupDropSawCancel,
                   sleepArmed, hookOutcome, sawLast, emittedTimeout>>

\* ST-1 fixed: `owned_hooks.finish(None)` and `out.finish_with(final_payload)`
\* completed before `publisher` returned `Poll::Ready(())`, so `shared.payload`
\* is `Some(final_payload)`. `IncrementalStream::poll_next` takes `PublisherFinishedWithPayload`
\* -> `DisarmAndYieldFinal`, disarming `CancelGuard` (`Active -> Disarmed`) and
\* yielding `final_payload` even if wall-clock crossed `budget.deadline` during `on_request_end`!
PollFinishPublisher ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~expired /\ ~timerFired
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET ev == IF mode = "StreamInitialComplete" THEN "InitialComplete" ELSE "LastPayload"
           r  == StreamTransition(streamPhase, "PublisherFinishedWithPayload")
       IN \E expiredDuringEnd \in BOOLEAN :
            /\ expired' = expiredDuringEnd
            /\ streamPhase' = r.ph
            /\ cancelPhase' = "Disarmed"
            /\ sleepArmed' = FALSE
            /\ phase' = PT(phase, ev)
            /\ payload' = "None"
            /\ pubPc' = "Done"
            /\ hookOutcome' = "Ended"
            /\ sawLast' = TRUE
            /\ streamOutcome' = "GotLast"
            /\ UNCHANGED <<mode, timerFired, slotPresent, setupState, setupDropSawCancel, emittedTimeout>>

\* Cooperative cancel check in `response_stream` before `on_request_end`:
\* calls `cancel.trigger()`, drops `owned_hooks` (`on_request_cancelled`),
\* returns `Poll::Ready(())` with `shared.payload = None` -> `PublisherFinishedCancelled`.
PollCooperativeAbortBeforeEnd ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~expired /\ ~timerFired
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET r == StreamTransition(streamPhase, "PublisherFinishedCancelled")
       IN /\ expired' = TRUE
          /\ AbortWithAction(r)
    /\ UNCHANGED <<mode, timerFired, slotPresent, setupState, setupDropSawCancel, sawLast>>

\* Resolver or `on_request_end` panics while polling publisher: `IncrementalStream`
\* moved `Active` out to `Done`; reverse drop drops `timeout` FIRST (`Cancelled`),
\* `StreamPanicGuard` moves `shared.phase` via `Panic -> Failed`, then drops `publisher`.
PollPublisherPanics ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~expired /\ ~timerFired
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPanic")
       IN /\ streamPhase' = r.ph
          /\ cancelPhase' = "Cancelled"
          /\ sleepArmed' = FALSE
          /\ phase' = PT(phase, "Panic")
          /\ payload' = "None"
          /\ pubPc' = "Dead"
          /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
          /\ streamOutcome' = "Panicked"
    /\ UNCHANGED <<mode, expired, timerFired, slotPresent, setupState, setupDropSawCancel,
                   sawLast, emittedTimeout>>

PollAfterTerminal ==
    /\ mode /= "Setup"
    /\ streamPhase = "Done"
    /\ streamOutcome \in {"GotLast", "GotReqTimeout", "GotIncTimeout", "Panicked"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingNoPayload")
       IN /\ streamPhase' = r.ph
          /\ streamOutcome' = "EndedNone"
    /\ UNCHANGED <<mode, cancelPhase, expired, timerFired, slotPresent, setupState, setupDropSawCancel,
                   phase, payload, sleepArmed, pubPc, hookOutcome, sawLast, emittedTimeout>>

ConsumerDrop ==
    /\ mode /= "Setup"
    /\ streamOutcome /= "Dropped"
    /\ LET r == StreamTransition(streamPhase, "Drop")
       IN /\ streamPhase' = r.ph
          /\ IF r.act = "CancelOnDrop"
             THEN /\ cancelPhase' = "Cancelled"
                  /\ sleepArmed' = FALSE
                  /\ phase' = PT(phase, "Cancel")
                  /\ payload' = "None"
                  /\ pubPc' = "Dead"
                  /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
             ELSE UNCHANGED <<cancelPhase, sleepArmed, phase, payload, pubPc, hookOutcome>>
          /\ streamOutcome' = "Dropped"
    /\ UNCHANGED <<mode, expired, timerFired, slotPresent, setupState, setupDropSawCancel,
                   sawLast, emittedTimeout>>

Terminated ==
    /\ \/ (mode = "Setup" /\ setupState /= "Running")
       \/ (mode /= "Setup" /\ streamOutcome \in {"EndedNone", "Dropped"})
    /\ UNCHANGED vars

Next ==
    \/ SetupClockExpires \/ SetupTimerFires \/ SetupTimesOut \/ SetupDropped
    \/ SetupFallbackOk \/ SetupIncrementalOk
    \/ StreamClockExpires \/ StreamTimerFires \/ PollPreAbort \/ PollPending
    \/ PollEmitInitialHasNext \/ PollFinishPublisher \/ PollCooperativeAbortBeforeEnd
    \/ PollPublisherPanics \/ PollAfterTerminal \/ ConsumerDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Safety invariants (every one must HOLD!)
\* ===========================================================================

NoInvalidTransition ==
    /\ phase /= "invalid"
    /\ streamPhase \in {"BeforeInitial", "Streaming", "Done"}

NoTimeoutAfterHookEnded ==
    hookOutcome = "Ended" => ~emittedTimeout

CompletedMatchesPayloadAndHook ==
    phase = "Completed" => (hookOutcome = "Ended" /\ sawLast /\ ~emittedTimeout /\ cancelPhase = "Disarmed")

TimeoutPairsWithCancelHook ==
    emittedTimeout => (hookOutcome = "Cancelled" /\ phase = "Cancelled" /\ cancelPhase = "Cancelled")

PanicEndsFailedAndCancelled ==
    streamOutcome = "Panicked" => (phase = "Failed" /\ cancelPhase = "Cancelled" /\ streamPhase = "Done")

\* ST-2 accepted contract: timeout before initial payload -> `RequestTimeout`,
\* timeout after initial payload -> `IncrementalTimeout` (`hasNext: false`).
TimeoutWireMatchesPhase ==
    /\ (streamOutcome = "GotReqTimeout" => ~sawLast /\ phase = "Cancelled")
    /\ (streamOutcome = "GotIncTimeout" => ~sawLast /\ phase = "Cancelled")

SetupTeardownSeesCancelled ==
    mode = "Setup" => setupDropSawCancel /= "False"

SetupOkNeverCancels ==
    /\ (mode = "Setup" /\ setupState = "OkFallback") => (cancelPhase = "Disarmed" /\ ~slotPresent)
    /\ (mode = "Setup" /\ setupState = "OkIncremental") => (cancelPhase = "Active" /\ ~slotPresent)

\* Probes (every one must be REACHABLE!)
ProbeSetupIncremental == ~(mode = "Setup" /\ setupState = "OkIncremental")
ProbeSetupFallbackAfterDeadline == ~(mode = "Setup" /\ setupState = "OkFallback" /\ expired)
ProbeSetupTimeoutPausedTime == ~(mode = "Setup" /\ setupState = "TimedOut" /\ ~expired /\ timerFired)
ProbeSetupDropped == ~(mode = "Setup" /\ setupState = "Dropped")
ProbeStreamInitialCompleteAfterDeadline == ~(mode = "StreamInitialComplete" /\ sawLast /\ expired)
ProbeStreamMultiCompleteAfterDeadline == ~(mode = "StreamMultiPayload" /\ sawLast /\ expired)
ProbeStreamPreInitialTimeout == ~(streamOutcome = "GotReqTimeout")
ProbeStreamMidStreamTimeout == ~(streamOutcome = "GotIncTimeout")
ProbeStreamPanic == ~(streamOutcome = "Panicked")
ProbeStreamDropMidStream == ~(mode = "StreamMultiPayload" /\ streamOutcome = "Dropped" /\ phase = "Cancelled" /\ pubPc = "Dead")
=============================================================================
