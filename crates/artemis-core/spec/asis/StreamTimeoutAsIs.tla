------------------------ MODULE StreamTimeoutAsIs -------------------------
\* As-is model of `IncrementalStream` + `StreamTimeout` + `response_stream`
\* (`crates/artemis-core/src/incremental/publisher.rs:1084-1238`,
\* `crates/artemis-core/src/incremental/mod.rs:166-221, 599-663`) and
\* `execute_incremental_timed` / `subscribe_timed` setup handoff
\* (`crates/artemis-core/src/incremental/mod.rs:166-221`,
\* `crates/artemis-core/src/subscription.rs:1429-1485`).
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

VARIABLES
    mode,
    \* --- Cancellation & clock ---
    cancelled,          \* CancelInner.cancelled
    expired,            \* wall-clock Instant::now() >= budget.deadline
    timerFired,         \* custom Timer sleep ready (may fire while ~expired under paused time)
    guardArmed,         \* CancelGuard.armed
    \* --- Setup phase (`execute_incremental_timed` / `subscribe_timed`) ---
    setupState,         \* "Running" | "OkIncremental" | "OkFallback" | "TimedOut" | "Dropped"
    setupDropSawCancel, \* "None" | "True" | "False" (what setup Drop / RequestHooks saw)
    \* --- Stream phase (`IncrementalStream` + `StreamTimeout` + `response_stream`) ---
    phase,              \* Shared.phase (`PublisherPhase`)
    payload,            \* Shared.payload: "None" | "HasNext" | "Last"
    publisherPresent,   \* IncrementalStream.publisher.is_some()
    timeoutPresent,     \* IncrementalStream.timeout.is_some()
    emittedAny,         \* StreamTimeout.emitted_any (publisher.rs:1089)
    sleepArmed,         \* StreamTimeout.sleep.is_some() (publisher.rs:1087)
    pubPc,              \* "Init" | "AfterInit" | "Loop" | "Done" | "Dead"
    hookOutcome,        \* "Open" | "Ended" | "Cancelled"
    streamState,        \* "Ready" | "Pending" | "GotHasNext" | "GotLast" | "GotReqTimeout" | "GotIncTimeout" | "EndedNone" | "Dropped"
    sawLast,            \* consumer received the real terminal payload (not timeout error)
    emittedTimeout      \* consumer received request_timeout_response or incremental_timeout_response

vars == <<
    mode, cancelled, expired, timerFired, guardArmed,
    setupState, setupDropSawCancel,
    phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
    pubPc, hookOutcome, streamState, sawLast, emittedTimeout
>>

IsCancelled == cancelled \/ expired

TypeOK ==
    /\ mode \in Modes
    /\ cancelled \in BOOLEAN
    /\ expired \in BOOLEAN
    /\ timerFired \in BOOLEAN
    /\ guardArmed \in BOOLEAN
    /\ setupState \in {"Running", "OkIncremental", "OkFallback", "TimedOut", "Dropped"}
    /\ setupDropSawCancel \in {"None", "True", "False"}
    /\ phase \in {"Initial", "Outstanding", "Completed", "Cancelled", "Failed", "invalid"}
    /\ payload \in {"None", "HasNext", "Last"}
    /\ publisherPresent \in BOOLEAN
    /\ timeoutPresent \in BOOLEAN
    /\ emittedAny \in BOOLEAN
    /\ sleepArmed \in BOOLEAN
    /\ pubPc \in {"Init", "AfterInit", "Loop", "Done", "Dead"}
    /\ hookOutcome \in {"Open", "Ended", "Cancelled"}
    /\ streamState \in {"Ready", "Pending", "GotHasNext", "GotLast", "GotReqTimeout", "GotIncTimeout", "EndedNone", "Dropped"}
    /\ sawLast \in BOOLEAN
    /\ emittedTimeout \in BOOLEAN

Init ==
    /\ mode \in Modes
    /\ cancelled = FALSE
    /\ expired = FALSE
    /\ timerFired = FALSE
    /\ guardArmed = TRUE
    /\ setupState = "Running"
    /\ setupDropSawCancel = "None"
    /\ phase = "Initial"
    /\ payload = "None"
    /\ publisherPresent = TRUE
    /\ timeoutPresent = TRUE
    /\ emittedAny = FALSE
    /\ sleepArmed = FALSE
    /\ pubPc = "Init"
    /\ hookOutcome = "Open"
    /\ streamState = "Ready"
    /\ sawLast = FALSE
    /\ emittedTimeout = FALSE

\* ===========================================================================
\* Mode 1: Setup (`execute_incremental_timed` / `subscribe_timed`)
\* ===========================================================================

SetupClockExpires ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelled, timerFired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, streamState, sawLast, emittedTimeout>>

SetupTimerFires ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~timerFired
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelled, expired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, streamState, sawLast, emittedTimeout>>

\* `TimeoutFuture::new(setup, ...)` times out (`incremental/mod.rs:189, 213-218`,
\* `subscription.rs:1455, 1477-1482`): `TimeoutFuture::abort()` has `cancel: None`,
\* so `setup` (and its `RequestHooks` / resolvers) drops BEFORE `cancel_slot.cancel()`!
SetupTimesOut ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ (expired \/ timerFired)
    /\ setupDropSawCancel' = IF IsCancelled THEN "True" ELSE "False"
    /\ cancelled' = TRUE
    /\ guardArmed' = FALSE
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "TimedOut"
    /\ UNCHANGED <<mode, expired, timerFired,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, streamState, sawLast, emittedTimeout>>

\* Outer future dropped while `TimeoutFuture::new(setup, ...)` is pending:
\* Rust drops `TimeoutFuture` (holding `setup`) BEFORE `cancel_slot`!
SetupDropped ==
    /\ mode = "Setup" /\ setupState = "Running"
    /\ setupDropSawCancel' = IF IsCancelled THEN "True" ELSE "False"
    /\ cancelled' = TRUE
    /\ guardArmed' = FALSE
    /\ hookOutcome' = "Cancelled"
    /\ setupState' = "Dropped"
    /\ UNCHANGED <<mode, expired, timerFired,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, streamState, sawLast, emittedTimeout>>

\* Setup finishes non-incremental fallback normally (`on_request_end` ran),
\* wall-clock may cross deadline during `on_request_end` (`incremental/mod.rs:191-202`,
\* `subscription.rs:1457-1466`): `if guard.is_cancelled() { guard.cancel() }` cancels!
SetupFallbackOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ \E expiredDuringHook \in BOOLEAN :
        /\ expired' = expiredDuringHook
        /\ hookOutcome' = "Ended"
        /\ cancelled' = expiredDuringHook
        /\ guardArmed' = FALSE
        /\ setupState' = "OkFallback"
        /\ UNCHANGED <<mode, timerFired, setupDropSawCancel,
                       phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                       pubPc, streamState, sawLast, emittedTimeout>>

\* Setup hands off `CancelGuard` to `IncrementalStream` (`cancel_slot.take()`).
SetupIncrementalOk ==
    /\ mode = "Setup" /\ setupState = "Running" /\ ~expired /\ ~timerFired
    /\ setupState' = "OkIncremental"
    /\ UNCHANGED <<mode, cancelled, expired, timerFired, guardArmed, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, streamState, sawLast, emittedTimeout>>

\* ===========================================================================
\* Modes 2 & 3: `IncrementalStream` + `StreamTimeout` + `response_stream`
\* ===========================================================================

StreamClockExpires ==
    /\ mode /= "Setup"
    /\ publisherPresent /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelled, timerFired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, streamState, sawLast, emittedTimeout>>

StreamTimerFires ==
    /\ mode /= "Setup"
    /\ publisherPresent /\ sleepArmed /\ ~timerFired
    /\ timerFired' = TRUE
    /\ UNCHANGED <<mode, cancelled, expired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, streamState, sawLast, emittedTimeout>>

\* Helper: `IncrementalStream::abort_timed_out` (`publisher.rs:1113-1134`).
AbortTimedOut ==
    /\ cancelled' = TRUE
    /\ guardArmed' = FALSE
    /\ timeoutPresent' = FALSE
    /\ sleepArmed' = FALSE
    /\ phase' = IF PT(phase, "Cancel") = "invalid" THEN phase ELSE PT(phase, "Cancel")
    /\ payload' = "None"
    /\ publisherPresent' = FALSE
    /\ pubPc' = "Dead"
    /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
    /\ emittedTimeout' = TRUE
    /\ streamState' = IF emittedAny THEN "GotIncTimeout" ELSE "GotReqTimeout"

\* `IncrementalStream::poll_next` pre-check sees expired or sleep ready (`publisher.rs:1148-1155`).
PollPreAbort ==
    /\ mode /= "Setup"
    /\ publisherPresent
    /\ timeoutPresent
    /\ (expired \/ timerFired)
    /\ AbortTimedOut
    /\ UNCHANGED <<mode, expired, timerFired, setupState, setupDropSawCancel, emittedAny, sawLast>>

\* `IncrementalStream::poll_next` polls publisher -> `Poll::Pending`, no payload, arms sleep (`publisher.rs:1184-1203`).
PollPending ==
    /\ mode /= "Setup"
    /\ publisherPresent /\ ~expired /\ ~timerFired
    /\ streamState \in {"Ready", "Pending", "GotHasNext"}
    /\ pubPc \in {"Init", "AfterInit", "Loop"}
    /\ sleepArmed' = TRUE
    /\ pubPc' = IF pubPc = "AfterInit" THEN "Loop" ELSE pubPc
    /\ streamState' = "Pending"
    /\ UNCHANGED <<mode, cancelled, expired, timerFired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny,
                   hookOutcome, sawLast, emittedTimeout>>

\* `publish` emits initial payload with `hasNext: true` (`publisher.rs:892, 1178-1183`).
PollEmitInitialHasNext ==
    /\ mode = "StreamMultiPayload"
    /\ publisherPresent /\ ~expired /\ ~timerFired
    /\ pubPc = "Init"
    /\ streamState \in {"Ready", "Pending"}
    /\ phase' = PT(phase, "InitialWithPending")
    /\ payload' = "None"
    /\ emittedAny' = TRUE
    /\ pubPc' = "AfterInit"
    /\ streamState' = "GotHasNext"
    /\ UNCHANGED <<mode, cancelled, expired, timerFired, guardArmed, setupState, setupDropSawCancel,
                   publisherPresent, timeoutPresent, sleepArmed, hookOutcome, sawLast, emittedTimeout>>

\* `response_stream` finishes `publish` (`incremental/mod.rs:647-661`),
\* checks `cancel.is_cancelled()` (FALSE), runs `owned_hooks.finish(None)`
\* (`on_request_end` -> `hookOutcome = "Ended"`), during which wall-clock
\* `expired` MAY flip to TRUE (`expiredDuringEnd`), then calls
\* `out.finish_with(final_payload)` (`phase = Completed`, `payload = Last`),
\* returning `Poll::Ready(())` to `IncrementalStream::poll_next` (`publisher.rs:1163-1176`)!
\* As-is line 1167 checks `t.cancel.is_cancelled()` -> if `expiredDuringEnd`,
\* calls `abort_timed_out()`, DISCARDING `shared.payload` and returning a timeout error!
PollFinishPublisher ==
    /\ mode /= "Setup"
    /\ publisherPresent /\ ~expired /\ ~timerFired
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamState \in {"Ready", "Pending", "GotHasNext"}
    /\ LET ev == IF mode = "StreamInitialComplete" THEN "InitialComplete" ELSE "LastPayload"
           phCompleted == PT(phase, ev)
       IN \E expiredDuringEnd \in BOOLEAN :
            IF expiredDuringEnd
            THEN \* ST-1: `owned_hooks.finish(None)` ALREADY ran, `finish_with` set `Completed` + payload,
                 \* then `publisher.rs:1167` sees `t.cancel.is_cancelled() == TRUE` and calls `abort_timed_out()`!
                 /\ expired' = TRUE
                 /\ cancelled' = TRUE
                 /\ guardArmed' = FALSE
                 /\ timeoutPresent' = FALSE
                 /\ sleepArmed' = FALSE
                 /\ phase' = PT(phCompleted, "Cancel")  \* stays "Completed"!
                 /\ payload' = "None"                   \* DISCARDED!
                 /\ publisherPresent' = FALSE
                 /\ pubPc' = "Dead"
                 /\ hookOutcome' = "Ended"              \* on_request_end ALREADY ran!
                 /\ emittedTimeout' = TRUE
                 /\ streamState' = IF emittedAny THEN "GotIncTimeout" ELSE "GotReqTimeout"
                 /\ UNCHANGED <<mode, timerFired, setupState, setupDropSawCancel, emittedAny, sawLast>>
            ELSE /\ expired' = FALSE
                 /\ guardArmed' = FALSE
                 /\ timeoutPresent' = FALSE
                 /\ sleepArmed' = FALSE
                 /\ phase' = phCompleted
                 /\ payload' = "None"
                 /\ publisherPresent' = FALSE
                 /\ pubPc' = "Done"
                 /\ hookOutcome' = "Ended"
                 /\ sawLast' = TRUE
                 /\ streamState' = "GotLast"
                 /\ UNCHANGED <<mode, cancelled, timerFired, setupState, setupDropSawCancel,
                                emittedAny, emittedTimeout>>

\* `response_stream` sees `cancel.is_cancelled() == TRUE` at `incremental/mod.rs:647-652`
\* (e.g., deadline passed during sync final work inside `publish` before line 648):
\* calls `cancel.trigger()`, drops `owned_hooks` (`on_request_cancelled`), returns `Poll::Ready(())`
\* without `finish_with`, and `IncrementalStream::poll_next` calls `abort_timed_out()`.
PollCooperativeAbortBeforeEnd ==
    /\ mode /= "Setup"
    /\ publisherPresent /\ ~expired /\ ~timerFired
    /\ ((mode = "StreamInitialComplete" /\ pubPc = "Init")
        \/ (mode = "StreamMultiPayload" /\ pubPc \in {"AfterInit", "Loop"}))
    /\ streamState \in {"Ready", "Pending", "GotHasNext"}
    /\ expired' = TRUE
    /\ AbortTimedOut
    /\ UNCHANGED <<mode, timerFired, setupState, setupDropSawCancel, emittedAny, sawLast>>

\* Consumer polls again after terminal payload / timeout -> `None` (fused).
PollAfterTerminal ==
    /\ mode /= "Setup"
    /\ ~publisherPresent
    /\ streamState \in {"GotLast", "GotReqTimeout", "GotIncTimeout"}
    /\ streamState' = "EndedNone"
    /\ UNCHANGED <<mode, cancelled, expired, timerFired, guardArmed, setupState, setupDropSawCancel,
                   phase, payload, publisherPresent, timeoutPresent, emittedAny, sleepArmed,
                   pubPc, hookOutcome, sawLast, emittedTimeout>>

\* Consumer drops stream at any point (`IncrementalStream::drop`, publisher.rs:1209-1237).
ConsumerDrop ==
    /\ mode /= "Setup"
    /\ streamState /= "Dropped"
    /\ IF timeoutPresent
       THEN /\ cancelled' = TRUE
            /\ guardArmed' = FALSE
            /\ timeoutPresent' = FALSE
            /\ sleepArmed' = FALSE
       ELSE UNCHANGED <<cancelled, guardArmed, timeoutPresent, sleepArmed>>
    /\ phase' = IF PT(phase, "Cancel") = "invalid" THEN phase ELSE PT(phase, "Cancel")
    /\ payload' = "None"
    /\ publisherPresent' = FALSE
    /\ pubPc' = "Dead"
    /\ hookOutcome' = IF hookOutcome = "Open" THEN "Cancelled" ELSE hookOutcome
    /\ streamState' = "Dropped"
    /\ UNCHANGED <<mode, expired, timerFired, setupState, setupDropSawCancel,
                   emittedAny, sawLast, emittedTimeout>>

Terminated ==
    /\ \/ (mode = "Setup" /\ setupState /= "Running")
       \/ (mode /= "Setup" /\ streamState \in {"EndedNone", "Dropped"})
    /\ UNCHANGED vars

Next ==
    \/ SetupClockExpires \/ SetupTimerFires \/ SetupTimesOut \/ SetupDropped
    \/ SetupFallbackOk \/ SetupIncrementalOk
    \/ StreamClockExpires \/ StreamTimerFires \/ PollPreAbort \/ PollPending
    \/ PollEmitInitialHasNext \/ PollFinishPublisher \/ PollCooperativeAbortBeforeEnd
    \/ PollAfterTerminal \/ ConsumerDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Intended invariants (violations confirm ST-1 and ST-3; ST-2 is accepted wire format)
\* ===========================================================================

NoInvalidTransition == phase /= "invalid"

\* ST-1a: Once `on_request_end` has fired, the stream must NEVER emit a timeout error.
NoTimeoutAfterHookEnded ==
    hookOutcome = "Ended" => ~emittedTimeout

\* ST-1b: Once `phase = Completed` (`finish_with` ran), the consumer must have
\* received the real final payload (`sawLast`), never a timeout error, and `cancelled` is FALSE.
CompletedMatchesPayloadAndHook ==
    phase = "Completed" => (hookOutcome = "Ended" /\ sawLast /\ ~emittedTimeout /\ ~cancelled)

\* ST-1c: Emitting a timeout response must pair with `on_request_cancelled` and `phase = Cancelled`.
TimeoutPairsWithCancelHook ==
    emittedTimeout => (hookOutcome = "Cancelled" /\ phase = "Cancelled" /\ cancelled)

\* ST-2 (accepted contract): Timeout before initial payload yields `RequestTimeout`,
\* timeout after initial payload yields `IncrementalTimeout` (`hasNext: false`).
TimeoutWireMatchesEmittedAny ==
    /\ (streamState = "GotReqTimeout" => ~emittedAny)
    /\ (streamState = "GotIncTimeout" => emittedAny)

\* ST-3a: Setup teardown (timeout or drop) must set `is_cancelled() == true`
\* BEFORE dropping `setup` (resolvers and `RequestHooks::drop`).
SetupTeardownSeesCancelled ==
    mode = "Setup" => setupDropSawCancel /= "False"

\* ST-3b: Normal fallback completion in setup (`on_request_end` ran) must NOT trigger cancellation.
SetupOkNeverCancels ==
    (mode = "Setup" /\ setupState = "OkFallback") => ~cancelled

\* Probes
ProbeSetupIncremental == ~(mode = "Setup" /\ setupState = "OkIncremental")
ProbeSetupTimeout == ~(mode = "Setup" /\ setupState = "TimedOut")
ProbeStreamInitialComplete == ~(mode = "StreamInitialComplete" /\ sawLast /\ streamState = "EndedNone")
ProbeStreamMultiComplete == ~(mode = "StreamMultiPayload" /\ sawLast /\ streamState = "EndedNone")
ProbeStreamPreInitialTimeout == ~(streamState = "GotReqTimeout")
ProbeStreamMidStreamTimeout == ~(streamState = "GotIncTimeout")
=============================================================================
