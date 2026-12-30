-------------------------- MODULE StreamTimeout ---------------------------
\* Model of the explicit `IncrementalStream` + `StreamCancellation` (`Owned`
\* `StreamTimeout`, `Inherited` `Cancellation`, or `Absent`) + `response_stream`
\* lifecycle (`crates/artemis-core/src/incremental/lifecycle.rs`,
\* `src/incremental/publisher.rs`, `src/incremental/mod.rs`) and the
\* `CancelSlot` / `CancelHandoff` setup lifecycle (`execute_incremental_timed`,
\* `subscribe_timed` in `src/incremental/mod.rs` and `src/subscription.rs`).
\*
\* `StreamTransition(p, ev)` mirrors `stream_transition` (24 pairs) in
\* `src/incremental/lifecycle.rs` row for row, pinned by
\* `incremental::lifecycle::tests::stream_transition_agrees_with_spec_on_every_pair`.
EXTENDS Naturals

Modes == {"Setup", "StreamInitialComplete", "StreamMultiPayload"}
CancelModes == {"Owned", "InheritedActive", "InheritedCancelled", "InheritedDisarmed", "Absent"}
InheritedModes == {"InheritedActive", "InheritedCancelled", "InheritedDisarmed"}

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
    cancelMode,         \* "Owned" | "InheritedActive" | "InheritedCancelled" | "InheritedDisarmed" | "Absent"
    \* --- Cancellation & clock ---
    cancelPhase,        \* "None" | "Active" | "Disarmed" | "Cancelled"
    outerDisarmed,      \* TRUE if the outer request disarmed an inherited token
    outerCancelled,     \* TRUE if the outer request explicitly cancelled an inherited token
    expired,            \* wall-clock Instant::now() >= deadline
    timerFired,         \* custom Timer sleep or CancelledFuture waiter ready
    slotPresent,        \* CancelSlot still holds Some(CancelGuard) (not yet taken by handoff)
    \* --- Setup phase (`execute_incremental_timed` / `subscribe_timed`) ---
    setupState,         \* "Running" | "OkIncremental" | "OkFallback" | "TimedOut" | "Dropped"
    setupDropSawCancel, \* "None" | "True" | "False"
    \* --- Stream phase (`IncrementalStream` + `StreamCancellation` + `response_stream`) ---
    streamPhase,        \* StreamPhase: "BeforeInitial" | "Streaming" | "Done"
    phase,              \* Shared.phase (PublisherPhase)
    payload,            \* Shared.payload: "None" | "HasNext" | "Last"
    sleepArmed,         \* Owned sleep or Inherited CancelledFuture armed
    pubPc,              \* "Init" | "AfterInit" | "Loop" | "Done" | "Dead"
    hookOutcome,        \* "Open" | "Ended" | "Cancelled"
    streamOutcome,      \* "Ready" | "Pending" | "GotHasNext" | "GotLast" | "GotReqTimeout" | "GotIncTimeout" | "EndedNone" | "Panicked" | "Dropped"
    sawLast,            \* consumer received the real terminal payload
    emittedTimeout      \* consumer received request_timeout_response or incremental_timeout_response

vars == <<
    mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
    setupState, setupDropSawCancel,
    streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
    streamOutcome, sawLast, emittedTimeout
>>

HasLiveDeadline ==
    cancelMode = "Owned" \/ (cancelMode = "InheritedActive" /\ cancelPhase = "Active")

IsTimedOutNow ==
    CASE cancelMode = "Owned" -> (expired \/ timerFired)
      [] cancelMode \in InheritedModes ->
            (cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ (expired \/ timerFired)))
      [] OTHER -> FALSE

TypeOK ==
    /\ mode \in Modes
    /\ cancelMode \in CancelModes
    /\ cancelPhase \in {"None", "Active", "Disarmed", "Cancelled"}
    /\ outerDisarmed \in BOOLEAN
    /\ outerCancelled \in BOOLEAN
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
    /\ cancelMode \in (IF mode = "Setup" THEN {"Owned"} ELSE CancelModes)
    /\ cancelPhase = CASE cancelMode = "Owned" -> "Active"
                       [] cancelMode = "InheritedActive" -> "Active"
                       [] cancelMode = "InheritedCancelled" -> "Cancelled"
                       [] cancelMode = "InheritedDisarmed" -> "Disarmed"
                       [] cancelMode = "Absent" -> "None"
    /\ outerDisarmed = (cancelMode = "InheritedDisarmed")
    /\ outerCancelled = (cancelMode = "InheritedCancelled")
    /\ expired = (cancelMode \in {"InheritedCancelled", "InheritedDisarmed"})
    /\ timerFired = FALSE
    /\ slotPresent = (mode = "Setup")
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
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

SetupTimerFires ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~timerFired
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

SetupTimesOut ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ (expired \/ timerFired)
    /\ cancelPhase' = "Cancelled"
    /\ slotPresent' = FALSE
    /\ setupDropSawCancel' = "True"
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "TimedOut"
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, expired, timerFired,
                   streamPhase, phase, payload, sleepArmed, pubPc,
                   streamOutcome, sawLast, emittedTimeout>>

SetupDropped ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ cancelPhase' = "Cancelled"
    /\ slotPresent' = FALSE
    /\ setupDropSawCancel' = "True"
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "Dropped"
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, expired, timerFired,
                   streamPhase, phase, payload, sleepArmed, pubPc,
                   streamOutcome, sawLast, emittedTimeout>>

SetupFallbackOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ \E expiredDuringHook \in BOOLEAN :
        /\ expired' = expiredDuringHook
        /\ hookOutcome' = "Ended"
        /\ cancelPhase' = "Disarmed"
        /\ slotPresent' = FALSE
        /\ setupState' = "OkFallback"
        /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, timerFired, setupDropSawCancel,
                       streamPhase, phase, payload, sleepArmed, pubPc,
                       streamOutcome, sawLast, emittedTimeout>>

SetupIncrementalOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ slotPresent' = FALSE
    /\ setupState' = "OkIncremental"
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, timerFired, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* ===========================================================================
\* Modes 2 & 3: `IncrementalStream` + `StreamCancellation` + `response_stream`
\* ===========================================================================

\* Wall clock is independent of `cancelPhase`: it also passes the old deadline
\* of an inherited token the outer request already disarmed or cancelled.
StreamClockExpires ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ cancelMode \in {"Owned", "InheritedActive"} /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

StreamTimerFires ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ HasLiveDeadline /\ sleepArmed /\ ~timerFired
    /\ (cancelMode = "Owned" \/ expired)
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* Outer request drops/cancels an active inherited `Cancellation` (waking any
\* armed `CancelledFuture` waiter immediately, even under paused virtual time).
OuterCancels ==
    /\ mode /= "Setup"
    /\ cancelMode = "InheritedActive"
    /\ streamPhase /= "Done"
    /\ cancelPhase = "Active"
    /\ cancelPhase' = "Cancelled"
    /\ outerCancelled' = TRUE
    /\ timerFired' = IF sleepArmed THEN TRUE ELSE timerFired
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, expired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* Outer request completes cleanly and disarms its `CancelGuard` while a
\* nested stream inheriting it is still running: the inherited token stays
\* non-cancelled even if its old deadline later passes. `cancel_transition` does
\* not consult the clock, so a disarm also wins after the deadline as long as
\* nothing latched `Cancelled` first (outer commit running past its deadline),
\* even if the nested waiter's sleep already fired but was not yet polled.
OuterDisarms ==
    /\ mode /= "Setup"
    /\ cancelMode = "InheritedActive"
    /\ streamPhase /= "Done"
    /\ cancelPhase = "Active"
    /\ cancelPhase' = "Disarmed"
    /\ outerDisarmed' = TRUE
    /\ UNCHANGED <<mode, cancelMode, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   streamPhase, phase, payload, sleepArmed, pubPc, hookOutcome,
                   streamOutcome, sawLast, emittedTimeout>>

\* Helper: `IncrementalStream::abort_timed_out` driven by `StreamTransition`.
\* Both `Owned` and `Inherited` latch `cancelPhase -> Cancelled`, transition
\* `Shared.phase` via `Cancel -> Cancelled`, drop `publisher` (`req_cancel`),
\* and yield `request_timeout_response()` or `incremental_timeout_response()`.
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
    /\ IsTimedOutNow
    /\ LET r == StreamTransition(streamPhase, "PreTimeout")
       IN AbortWithAction(r)
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel, sawLast>>

PollPending ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~IsTimedOutNow
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ pubPc \in {"Init", "AfterInit", "Loop"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingNoPayload")
       IN /\ streamPhase' = r.ph
          /\ sleepArmed' = IF cancelMode /= "Absent" THEN TRUE ELSE FALSE
          /\ pubPc' = IF pubPc = "AfterInit" THEN "Loop" ELSE pubPc
          /\ streamOutcome' = "Pending"
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   phase, payload, hookOutcome, sawLast, emittedTimeout>>

PollEmitInitialHasNext ==
    /\ mode = "StreamMultiPayload"
    /\ streamPhase = "BeforeInitial" /\ ~IsTimedOutNow
    /\ pubPc = "Init"
    /\ streamOutcome \in {"Ready", "Pending"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingPayload")
       IN /\ streamPhase' = r.ph
          /\ phase' = PT(phase, "InitialWithPending")
          /\ payload' = "None"
          /\ pubPc' = "AfterInit"
          /\ streamOutcome' = "GotHasNext"
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   sleepArmed, hookOutcome, sawLast, emittedTimeout>>

\* `owned_hooks.finish(outcome, None)` and `out.finish_with(final_payload)`
\* completed before `publisher` returned `Poll::Ready(())`, so `shared.payload`
\* is `Some(final_payload)`. `IncrementalStream::poll_next` takes
\* `PublisherFinishedWithPayload` -> `DisarmAndYieldFinal`:
\* - `Owned`: disarms `CancelGuard` (`Active -> Disarmed`).
\* - `Inherited*`: preserves outer `cancelPhase` unchanged (never disarms!).
PollFinishPublisher ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~IsTimedOutNow
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET ev == IF mode = "StreamInitialComplete" THEN "InitialComplete" ELSE "LastPayload"
           r  == StreamTransition(streamPhase, "PublisherFinishedWithPayload")
       IN \E expiredDuringEnd \in (IF HasLiveDeadline THEN BOOLEAN ELSE {FALSE}) :
            /\ expired' = (expired \/ expiredDuringEnd)
            /\ streamPhase' = r.ph
            /\ cancelPhase' = IF cancelMode = "Owned" THEN "Disarmed" ELSE cancelPhase
            /\ sleepArmed' = FALSE
            /\ phase' = PT(phase, ev)
            /\ payload' = "None"
            /\ pubPc' = "Done"
            /\ hookOutcome' = "Ended"
            /\ sawLast' = TRUE
            /\ streamOutcome' = "GotLast"
            /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, timerFired, slotPresent,
                           setupState, setupDropSawCancel, emittedTimeout>>

\* Cooperative cancel check in `publish` / `response_stream` before
\* `on_request_end`: triggers `cancel`, drops `owned_hooks`
\* (`on_request_cancelled`), returns `Poll::Ready(())` with `shared.payload = None`
\* -> `StreamEvent::PublisherFinishedCancelled` (handled identically for BOTH
\* `Owned` and `Inherited` `StreamCancellation`!).
PollCooperativeAbortBeforeEnd ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~IsTimedOutNow
    /\ HasLiveDeadline
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET r == StreamTransition(streamPhase, "PublisherFinishedCancelled")
       IN /\ expired' = TRUE
          /\ AbortWithAction(r)
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, timerFired, slotPresent,
                   setupState, setupDropSawCancel, sawLast>>

\* Resolver or `on_request_end` panics while polling publisher:
\* `Owned` drops `CancelGuard` (`Cancelled`); `Inherited` drops waiter without
\* mutating the outer token; `StreamPanicGuard` moves `shared.phase -> Failed`.
PollPublisherPanics ==
    /\ mode /= "Setup"
    /\ streamPhase /= "Done" /\ ~IsTimedOutNow
    /\ streamOutcome \in {"Ready", "Pending", "GotHasNext"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPanic")
       IN /\ streamPhase' = r.ph
          /\ cancelPhase' = IF cancelMode = "Owned" THEN "Cancelled" ELSE cancelPhase
          /\ sleepArmed' = FALSE
          /\ phase' = PT(phase, "Panic")
          /\ payload' = "None"
          /\ pubPc' = "Dead"
          /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
          /\ streamOutcome' = "Panicked"
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel, sawLast, emittedTimeout>>

PollAfterTerminal ==
    /\ mode /= "Setup"
    /\ streamPhase = "Done"
    /\ streamOutcome \in {"GotLast", "GotReqTimeout", "GotIncTimeout", "Panicked"}
    /\ LET r == StreamTransition(streamPhase, "PublisherPendingNoPayload")
       IN /\ streamPhase' = r.ph
          /\ streamOutcome' = "EndedNone"
    /\ UNCHANGED <<mode, cancelMode, cancelPhase, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel,
                   phase, payload, sleepArmed, pubPc, hookOutcome, sawLast, emittedTimeout>>

ConsumerDrop ==
    /\ mode /= "Setup"
    /\ streamOutcome /= "Dropped"
    /\ LET r == StreamTransition(streamPhase, "Drop")
       IN /\ streamPhase' = r.ph
          /\ IF r.act = "CancelOnDrop"
             THEN /\ cancelPhase' = IF cancelMode = "Owned" THEN "Cancelled" ELSE cancelPhase
                  /\ sleepArmed' = FALSE
                  /\ phase' = PT(phase, "Cancel")
                  /\ payload' = "None"
                  /\ pubPc' = "Dead"
                  /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
             ELSE UNCHANGED <<cancelPhase, sleepArmed, phase, payload, pubPc, hookOutcome>>
          /\ streamOutcome' = "Dropped"
    /\ UNCHANGED <<mode, cancelMode, outerDisarmed, outerCancelled, expired, timerFired, slotPresent,
                   setupState, setupDropSawCancel, sawLast, emittedTimeout>>

Terminated ==
    /\ \/ (mode = "Setup" /\ setupState /= "Running")
       \/ (mode /= "Setup" /\ streamOutcome \in {"EndedNone", "Dropped"})
    /\ UNCHANGED vars

Next ==
    \/ SetupClockExpires \/ SetupTimerFires \/ SetupTimesOut \/ SetupDropped
    \/ SetupFallbackOk \/ SetupIncrementalOk
    \/ StreamClockExpires \/ StreamTimerFires \/ OuterCancels \/ OuterDisarms
    \/ PollPreAbort \/ PollPending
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
    phase = "Completed" =>
        /\ hookOutcome = "Ended"
        /\ sawLast
        /\ ~emittedTimeout
        /\ (cancelMode = "Owned" => cancelPhase = "Disarmed")

TimeoutPairsWithCancelHook ==
    emittedTimeout => (hookOutcome = "Cancelled" /\ phase = "Cancelled" /\ cancelPhase = "Cancelled")

StreamDoneMeansPublisherTerminal ==
    (mode /= "Setup" /\ streamPhase = "Done") => phase \in {"Completed", "Cancelled", "Failed"}

CancelHookMatchesTerminalReason ==
    (mode /= "Setup" /\ hookOutcome = "Cancelled") =>
        (emittedTimeout \/ phase = "Failed" \/ streamOutcome = "Dropped")

InheritedNeverDisarmsOuter ==
    (mode /= "Setup" /\ cancelMode = "InheritedActive" /\ ~outerDisarmed) => cancelPhase /= "Disarmed"

InheritedNormalOrDropNeverCancelsOuter ==
    (mode /= "Setup" /\ cancelMode = "InheritedActive" /\ ~outerCancelled /\ ~expired /\ ~emittedTimeout
        /\ streamOutcome \in {"GotLast", "Dropped", "Panicked"}) => cancelPhase /= "Cancelled"

NoTimeoutWhenDisarmedOrAbsent ==
    (mode /= "Setup" /\ (outerDisarmed \/ cancelMode = "Absent")) => ~emittedTimeout

PanicEndsFailedAndCancelled ==
    streamOutcome = "Panicked" =>
        /\ phase = "Failed"
        /\ streamPhase = "Done"
        /\ (cancelMode = "Owned" => cancelPhase = "Cancelled")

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
ProbeStreamInitialCompleteAfterDeadline == ~(mode = "StreamInitialComplete" /\ cancelMode = "Owned" /\ sawLast /\ expired)
ProbeStreamMultiCompleteAfterDeadline == ~(mode = "StreamMultiPayload" /\ cancelMode = "Owned" /\ sawLast /\ expired)
ProbeStreamPreInitialTimeout == ~(cancelMode = "Owned" /\ streamOutcome = "GotReqTimeout")
ProbeStreamMidStreamTimeout == ~(cancelMode = "Owned" /\ streamOutcome = "GotIncTimeout")
ProbeStreamPanic == ~(cancelMode = "Owned" /\ streamOutcome = "Panicked")
ProbeStreamDropMidStream == ~(mode = "StreamMultiPayload" /\ cancelMode = "Owned" /\ streamOutcome = "Dropped" /\ phase = "Cancelled" /\ pubPc = "Dead")
ProbeInheritedParkedOuterCancel == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedActive" /\ outerCancelled /\ ~expired /\ streamOutcome = "GotIncTimeout" /\ phase = "Cancelled")
ProbeInheritedPreInitialTimeout == ~(cancelMode = "InheritedActive" /\ streamOutcome = "GotReqTimeout" /\ phase = "Cancelled")
ProbeInheritedMidStreamTimeout == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedActive" /\ expired /\ ~outerCancelled /\ streamOutcome = "GotIncTimeout" /\ phase = "Cancelled")
ProbeInheritedAlreadyCancelled == ~(cancelMode = "InheritedCancelled" /\ streamOutcome = "GotReqTimeout" /\ phase = "Cancelled")
ProbeInheritedCompletePreservesActive == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedActive" /\ sawLast /\ cancelPhase = "Active")
ProbeInheritedDropPreservesActive == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedActive" /\ streamOutcome = "Dropped" /\ phase = "Cancelled" /\ cancelPhase = "Active")
ProbeInheritedDisarmedCompletesPastDeadline == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedDisarmed" /\ sawLast /\ expired)
ProbeInheritedDisarmedWhileParkedCompletes == ~(mode = "StreamMultiPayload" /\ cancelMode = "InheritedActive" /\ outerDisarmed /\ timerFired /\ sawLast)
ProbeAbsentCompletes == ~(mode = "StreamMultiPayload" /\ cancelMode = "Absent" /\ sawLast)
=============================================================================
