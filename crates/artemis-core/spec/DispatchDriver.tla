-------------------------- MODULE DispatchDriver ---------------------------
\* Model of the explicit DispatchDriver + ChainedDispatch + JoinAll state
\* machines in crates/artemis-core/src/dispatch.rs (including cooperative
\* Cancellation across executor, incremental::drive, and subscription.rs:2260,
\* plus caught-panic unwinding).
\*
\* `Transition(p, ev)` is the exact 28-pair transition table of
\* `driver_transition`, pinned by
\* `dispatch::tests::driver_transition_agrees_with_spec_on_every_pair`.
\* `WaveTransition(p, ev)` is the exact 21-pair transition table of
\* `wave_transition`, pinned by
\* `dispatch::tests::wave_transition_agrees_with_spec_on_every_pair`.
\*
\* Accepted design note (CD-1):
\* When `cancelled = TRUE` (wall-clock deadline elapsed), both `DispatchDriver`
\* and `ChainedDispatch` suppress starting any new primary or chained wave and
\* return `Poll::Pending`. Every production `Cancellation` is owned by an outer
\* `TimeoutFuture` or `StreamTimeout` (`spec/Timeout.tla`,
\* `spec/StreamTimeout.tla`), which immediately observes `budget.is_expired()`
\* on `Poll::Pending` and drops the future cleanly without aborting an
\* in-flight batch into a live `LoadFuture` (which would panic on
\* `Outcome::Aborted`). `OuterTimeoutAborts` models this handoff.
\*
\* Rerun: see crates/artemis-core/spec/README.md.
EXTENDS Naturals, FiniteSets

CONSTANTS
    Resolvers,      \* e.g. {1, 2} (also checked at {1, 2, 3})
    MaxLoopSteps,   \* model-only bound on iterations inside a single poll()
    MaxEmptyWaves   \* model-only bound on empty-wave (0-key) stalling responses

VARIABLES
    \* ---- Explicit DispatchDriver state (src/dispatch.rs) ----
    phase,          \* DriverPhase: "PollingInner" | "Dispatching" | "PollingAfterEmptyWave" | "Done"
    action,         \* DriverAction inside poll(), or "Idle" between polls
    loopSteps,      \* model-only bound counter within a single poll() call

    \* ---- Explicit ChainedDispatch state (src/dispatch.rs) ----
    cdStorage,      \* ChainedStorage: "none" | "Primary" | "Chained" | "Done"
    wavePhase,      \* WavePhase: "Polling" | "AfterEmptyWave" | "Done"
    waveAction,     \* WaveAction inside poll_chained(), or "Idle"
    primarySt,      \* "none" | "pending" | "ready_pos" | "ready_zero"
    chainedSt,      \* "none" | "pending" | "pending_and_empty" | "ready_pos" | "ready_zero" | "mixed_empty_pos"
    progressedInPoll, \* TRUE if an earlier pass in this poll_chained() had PassProgressed
    waveTotalPos,   \* TRUE if ChainedDispatch::total > 0 for the current ChainedDispatch

    \* ---- Explicit JoinAll state (src/dispatch.rs) ----
    slotState,      \* [r \in Resolvers -> "Pending" | "Ready"]
    remaining,      \* JoinAllState::Polling::remaining (0 iff JoinAllState::Done)

    \* ---- Hostile runtime / resolver / dispatcher / cancellation environment ----
    resPhase,       \* [r \in Resolvers -> "init" | "wait_key" | "wait_io" | "io_ready" | "done"]
    polledThisWave, \* [r \in Resolvers -> BOOLEAN]
    keyState,       \* [r \in Resolvers -> "none" | "queued" | "inflight" | "chained_queued" | "chained_inflight" | "resolved"]
    phantomPending, \* remaining stalling empty waves where has_pending() = TRUE but dispatch() = 0
    cancelled,      \* Cancellation::is_cancelled() (passed by executor, publisher, subscription.rs:2260)
    panicked,       \* TRUE after a caught unwind during poll()
    woken,          \* whether runtime task waker is currently scheduled
    bad             \* safety violation tags: SUBSET {"invalid", "coalesce", "cancel_wave", "spurious_yield"}

vars == <<phase, action, loopSteps, cdStorage, wavePhase, waveAction,
          primarySt, chainedSt, progressedInPoll, waveTotalPos, slotState, remaining,
          resPhase, polledThisWave, keyState, phantomPending, cancelled,
          panicked, woken, bad>>

\* ---- Explicit transition table 1: src/dispatch.rs::driver_transition (28 pairs) ----
Transition(p, ev) ==
    CASE (p \in {"PollingInner", "PollingAfterEmptyWave"} /\ ev = "PollEntered") ->
            [ok |-> TRUE, next |-> "PollingInner", act |-> "PollInner"]
      [] (p = "Dispatching" /\ ev = "PollEntered") ->
            [ok |-> TRUE, next |-> "Dispatching", act |-> "PollDispatch"]
      [] (p = "Dispatching" /\ ev = "DispatchPending") ->
            [ok |-> TRUE, next |-> "Dispatching", act |-> "ReturnPending"]
      [] (p = "Dispatching" /\ ev = "DispatchReadyNonEmpty") ->
            [ok |-> TRUE, next |-> "PollingInner", act |-> "PollInner"]
      [] (p = "Dispatching" /\ ev = "DispatchReadyEmpty") ->
            [ok |-> TRUE, next |-> "PollingAfterEmptyWave", act |-> "PollInner"]
      [] (p \in {"PollingInner", "PollingAfterEmptyWave"} /\ ev = "InnerReady") ->
            [ok |-> TRUE, next |-> "Done", act |-> "ReturnReady"]
      [] (p = "PollingInner" /\ ev = "InnerPendingWithQueuedKeys") ->
            [ok |-> TRUE, next |-> "Dispatching", act |-> "StartDispatch"]
      [] (p = "PollingAfterEmptyWave" /\ ev = "InnerPendingWithQueuedKeys") ->
            [ok |-> TRUE, next |-> "PollingInner", act |-> "YieldAndWake"]
      [] (p \in {"PollingInner", "PollingAfterEmptyWave"} /\ ev = "InnerPendingIdle") ->
            [ok |-> TRUE, next |-> "PollingInner", act |-> "ReturnPending"]
      [] OTHER ->
            [ok |-> FALSE, next |-> p, act |-> "Idle"]

\* ---- Explicit transition table 2: src/dispatch.rs::wave_transition (21 pairs) ----
WaveTransition(p, ev) ==
    CASE (p \in {"Polling", "AfterEmptyWave"} /\ ev \in {"PollEntered", "PassProgressed"}) ->
            [ok |-> TRUE, next |-> "Polling", act |-> "PollPass"]
      [] (p \in {"Polling", "AfterEmptyWave"} /\ ev = "PassAllDone") ->
            [ok |-> TRUE, next |-> "Done", act |-> "ReturnReady"]
      [] (p \in {"Polling", "AfterEmptyWave"} /\ ev = "PassEmptyOnly") ->
            [ok |-> TRUE, next |-> "AfterEmptyWave", act |-> "CheckPending"]
      [] (p \in {"Polling", "AfterEmptyWave"} /\ ev = "PassQuiet") ->
            [ok |-> TRUE, next |-> p, act |-> "CheckPending"]
      [] (p = "Polling" /\ ev = "PendingKeys") ->
            [ok |-> TRUE, next |-> "Polling", act |-> "SpawnChained"]
      [] (p = "AfterEmptyWave" /\ ev = "PendingKeys") ->
            [ok |-> TRUE, next |-> "Polling", act |-> "YieldAndWake"]
      [] (p \in {"Polling", "AfterEmptyWave"} /\ ev = "NoPendingKeys") ->
            [ok |-> TRUE, next |-> "Polling", act |-> "ReturnPending"]
      [] OTHER ->
            [ok |-> FALSE, next |-> p, act |-> "Idle"]

HasQueuedKeys ==
    (\E r \in Resolvers : keyState[r] \in {"queued", "chained_queued"}) \/ (phantomPending > 0)

Init ==
    /\ phase = "PollingInner"
    /\ action = "Idle"
    /\ loopSteps = 0
    /\ cdStorage = "none"
    /\ wavePhase = "Polling"
    /\ waveAction = "Idle"
    /\ primarySt = "none"
    /\ chainedSt = "none"
    /\ progressedInPoll = FALSE
    /\ waveTotalPos = FALSE
    /\ slotState = [r \in Resolvers |-> "Pending"]
    /\ remaining = Cardinality(Resolvers)
    /\ resPhase = [r \in Resolvers |-> "init"]
    /\ polledThisWave = [r \in Resolvers |-> FALSE]
    /\ keyState = [r \in Resolvers |-> "none"]
    /\ phantomPending \in 0..MaxEmptyWaves
    /\ cancelled = FALSE
    /\ panicked = FALSE
    /\ woken = TRUE
    /\ bad = {}

\* Runtime invokes DispatchDriver::poll(cx)
EnterPoll ==
    /\ action = "Idle"
    /\ phase # "Done"
    /\ woken
    /\ ~cancelled  \* Outer TimeoutFuture/StreamTimeout aborts before polling if already expired
    /\ LET tr == Transition(phase, "PollEntered") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid"}
       /\ phase' = tr.next
       /\ action' = tr.act
       /\ IF tr.act = "PollDispatch"
          THEN LET wt == WaveTransition("Polling", "PollEntered") IN
               /\ wavePhase' = wt.next
               /\ waveAction' = wt.act
               /\ progressedInPoll' = FALSE
          ELSE UNCHANGED <<wavePhase, waveAction, progressedInPoll>>
    /\ loopSteps' = 0
    /\ woken' = FALSE
    /\ UNCHANGED <<cdStorage, primarySt, chainedSt, waveTotalPos, slotState, remaining,
                   resPhase, polledThisWave, keyState, phantomPending,
                   cancelled, panicked>>

\* DriverAction::PollInner (drives JoinAll::poll)
StepPollInner ==
    /\ action = "PollInner"
    /\ loopSteps < MaxLoopSteps
    /\ remaining > 0
    /\ \E nextPhase \in [Resolvers -> {"wait_key", "wait_io", "done"}] :
        /\ \A r \in Resolvers :
            CASE resPhase[r] = "init"     -> nextPhase[r] \in {"wait_key", "wait_io", "done"}
              [] resPhase[r] = "io_ready" -> nextPhase[r] \in {"wait_key", "done"}
              [] resPhase[r] = "wait_key" -> nextPhase[r] = IF keyState[r] = "resolved" THEN "done" ELSE "wait_key"
              [] resPhase[r] = "wait_io"  -> nextPhase[r] = "wait_io"
              [] resPhase[r] = "done"     -> nextPhase[r] = "done"
        /\ LET newKeys    == [r \in Resolvers |->
                               IF nextPhase[r] = "wait_key" /\ resPhase[r] # "wait_key"
                               THEN "queued" ELSE keyState[r]]
               newSlots   == [r \in Resolvers |->
                               IF slotState[r] = "Pending" /\ nextPhase[r] = "done"
                               THEN "Ready" ELSE slotState[r]]
               newRem     == Cardinality({r \in Resolvers : newSlots[r] = "Pending"})
               pendingNow == (\E r \in Resolvers : newKeys[r] = "queued") \/ (phantomPending > 0)
               ev         == IF newRem = 0 THEN "InnerReady"
                             ELSE IF (~cancelled /\ pendingNow) THEN "InnerPendingWithQueuedKeys"
                             ELSE "InnerPendingIdle"
               tr         == Transition(phase, ev)
           IN
           /\ phase' = tr.next
           /\ resPhase' = nextPhase
           /\ polledThisWave' = [r \in Resolvers |-> TRUE]
           /\ keyState' = newKeys
           /\ slotState' = newSlots
           /\ remaining' = newRem
           /\ IF newRem = 0
              THEN /\ action' = "Idle"
                   /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid"}
                   /\ UNCHANGED <<loopSteps, cdStorage, wavePhase, waveAction,
                                  primarySt, chainedSt, progressedInPoll, waveTotalPos,
                                  phantomPending, cancelled, panicked, woken>>
              ELSE CASE tr.act = "YieldAndWake" ->
                        /\ woken' = TRUE
                        /\ action' = "Idle"
                        /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid"}
                        /\ UNCHANGED <<loopSteps, cdStorage, wavePhase, waveAction,
                                       primarySt, chainedSt, progressedInPoll, waveTotalPos,
                                       phantomPending, cancelled, panicked>>
                     [] tr.act = "ReturnPending" ->
                        /\ action' = "Idle"
                        /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid"}
                        /\ UNCHANGED <<loopSteps, cdStorage, wavePhase, waveAction,
                                       primarySt, chainedSt, progressedInPoll, waveTotalPos,
                                       phantomPending, cancelled, panicked, woken>>
                     [] tr.act = "StartDispatch" ->
                        /\ bad' = (IF tr.ok THEN bad ELSE bad \union {"invalid"})
                                  \union (IF \E r \in Resolvers : ~polledThisWave'[r] THEN {"coalesce"} ELSE {})
                                  \union (IF cancelled THEN {"cancel_wave"} ELSE {})
                        /\ action' = "StartDispatch"
                        /\ loopSteps' = loopSteps + 1
                        /\ UNCHANGED <<cdStorage, wavePhase, waveAction,
                                       primarySt, chainedSt, progressedInPoll, waveTotalPos,
                                       phantomPending, cancelled, panicked, woken>>
                     [] OTHER ->
                        /\ action' = "Idle"
                        /\ bad' = bad \union {"invalid"}
                        /\ UNCHANGED <<loopSteps, cdStorage, wavePhase, waveAction,
                                       primarySt, chainedSt, progressedInPoll, waveTotalPos,
                                       phantomPending, cancelled, panicked, woken>>

\* DriverAction::StartDispatch: builds ChainedStorage::Primary and enters PollDispatch
StepStartDispatch ==
    /\ action = "StartDispatch"
    /\ LET wt == WaveTransition("Polling", "PollEntered") IN
       /\ action' = "PollDispatch"
       /\ cdStorage' = "Primary"
       /\ wavePhase' = wt.next
       /\ waveAction' = wt.act
       /\ progressedInPoll' = FALSE
       /\ waveTotalPos' = FALSE
       /\ bad' = (IF wt.ok THEN bad ELSE bad \union {"invalid"})
                 \union (IF cancelled THEN {"cancel_wave"} ELSE {})
    /\ IF \E r \in Resolvers : keyState[r] = "queued"
       THEN \/ \* Primary wave runs async and awaits a chained follow-up load!
               /\ primarySt' = "pending"
               /\ keyState' = [r \in Resolvers |->
                                IF keyState[r] = "queued" THEN "chained_queued" ELSE keyState[r]]
               /\ UNCHANGED phantomPending
            \/ \* Primary wave runs async (no chained load)
               /\ primarySt' = "pending"
               /\ keyState' = [r \in Resolvers |->
                                IF keyState[r] = "queued" THEN "inflight" ELSE keyState[r]]
               /\ UNCHANGED phantomPending
            \/ \* Primary wave completes synchronously
               /\ primarySt' = "ready_pos"
               /\ keyState' = [r \in Resolvers |->
                                IF keyState[r] = "queued" THEN "resolved" ELSE keyState[r]]
               /\ UNCHANGED phantomPending
            \/ (/\ phantomPending > 0
                /\ primarySt' = "ready_zero"
                /\ phantomPending' = phantomPending - 1
                /\ UNCHANGED keyState)
       ELSE /\ primarySt' = "ready_zero"
            /\ phantomPending' = IF phantomPending > 0 THEN phantomPending - 1 ELSE 0
            /\ UNCHANGED keyState
    /\ chainedSt' = "none"
    /\ UNCHANGED <<phase, loopSteps, slotState, remaining, resPhase,
                   polledThisWave, cancelled, panicked, woken>>

\* ---- ChainedDispatch::poll_chained steps driven by WaveTransition ----

\* WaveAction::PollPass: poll primary + any active chained waves once.
StepWavePollPass ==
    /\ action = "PollDispatch"
    /\ waveAction = "PollPass"
    /\ cdStorage \in {"Primary", "Chained"}
    /\ LET pDone == primarySt \in {"none", "ready_pos", "ready_zero"}
           cDone == chainedSt \in {"none", "ready_pos", "ready_zero", "mixed_empty_pos"}
           anyPend == ~pDone \/ ~cDone
           anyProg == (primarySt = "ready_pos") \/ (chainedSt \in {"ready_pos", "mixed_empty_pos"})
           sawEmpty == (primarySt = "ready_zero") \/ (chainedSt \in {"ready_zero", "mixed_empty_pos", "pending_and_empty"})
           anyTotalPos == waveTotalPos \/ anyProg
       IN
       IF ~anyPend
       THEN \* All active waves finished -> WaveEvent::PassAllDone -> DriverTransition!
            LET wt == WaveTransition(wavePhase, "PassAllDone")
                dev == IF anyTotalPos THEN "DispatchReadyNonEmpty" ELSE "DispatchReadyEmpty"
                dt == Transition(phase, dev)
            IN
            /\ bad' = bad \union (IF wt.ok /\ dt.ok THEN {} ELSE {"invalid"})
            /\ phase' = dt.next
            /\ action' = dt.act
            /\ cdStorage' = "none"
            /\ wavePhase' = wt.next
            /\ waveAction' = "Idle"
            /\ primarySt' = "none"
            /\ chainedSt' = "none"
            /\ progressedInPoll' = FALSE
            /\ waveTotalPos' = FALSE
            /\ UNCHANGED <<loopSteps, slotState, remaining, resPhase,
                           polledThisWave, keyState, phantomPending,
                           cancelled, panicked, woken>>
       ELSE \* At least one wave remains pending.
            LET wev == IF anyProg THEN "PassProgressed"
                       ELSE IF sawEmpty THEN "PassEmptyOnly"
                       ELSE "PassQuiet"
                wt  == WaveTransition(wavePhase, wev)
                newPrim == IF pDone THEN "none" ELSE primarySt
                newCh   == IF cDone THEN "none"
                           ELSE IF chainedSt = "pending_and_empty" THEN "pending"
                           ELSE chainedSt
                \* Preserve structural invariant: Chained always has active chained waves.
                newStor == IF newCh = "none" THEN "Primary" ELSE "Chained"
            IN
            /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
            /\ wavePhase' = wt.next
            /\ waveAction' = wt.act
            /\ cdStorage' = newStor
            /\ primarySt' = newPrim
            /\ chainedSt' = newCh
            /\ progressedInPoll' = (progressedInPoll \/ anyProg)
            /\ waveTotalPos' = anyTotalPos
            /\ UNCHANGED <<phase, action, loopSteps, slotState, remaining,
                           resPhase, polledThisWave, keyState, phantomPending,
                           cancelled, panicked, woken>>

\* WaveAction::CheckPending: inspect `!cancelled && dispatcher.has_pending()`.
StepWaveCheckPending ==
    /\ action = "PollDispatch"
    /\ waveAction = "CheckPending"
    /\ LET hasPend == ~cancelled /\ HasQueuedKeys
           wev == IF hasPend THEN "PendingKeys" ELSE "NoPendingKeys"
           wt  == WaveTransition(wavePhase, wev)
       IN
       /\ CASE wt.act = "SpawnChained" ->
                /\ bad' = (IF wt.ok THEN bad ELSE bad \union {"invalid"})
                          \union (IF cancelled THEN {"cancel_wave"} ELSE {})
                /\ wavePhase' = wt.next
                /\ waveAction' = "SpawnChained"
                /\ UNCHANGED <<phase, action, woken>>
            [] wt.act = "YieldAndWake" ->
                \* YieldAndWake MUST only happen when wavePhase was AfterEmptyWave
                \* (i.e. latest pass was PassEmptyOnly, NEVER stale from PassProgressed!).
                LET dt == Transition(phase, "DispatchPending") IN
                /\ bad' = (IF wt.ok /\ dt.ok THEN bad ELSE bad \union {"invalid"})
                          \union (IF wavePhase # "AfterEmptyWave" THEN {"spurious_yield"} ELSE {})
                /\ phase' = dt.next
                /\ action' = "Idle"
                /\ wavePhase' = wt.next
                /\ waveAction' = "Idle"
                /\ woken' = TRUE
            [] wt.act = "ReturnPending" ->
                LET dt == Transition(phase, "DispatchPending") IN
                /\ bad' = IF wt.ok /\ dt.ok THEN bad ELSE bad \union {"invalid"}
                /\ phase' = dt.next
                /\ action' = "Idle"
                /\ wavePhase' = wt.next
                /\ waveAction' = "Idle"
                /\ UNCHANGED woken
            [] OTHER ->
                /\ bad' = bad \union {"invalid"}
                /\ UNCHANGED <<phase, action, wavePhase, waveAction, woken>>
    /\ UNCHANGED <<loopSteps, cdStorage, primarySt, chainedSt, progressedInPoll,
                   waveTotalPos, slotState, remaining, resPhase, polledThisWave,
                   keyState, phantomPending, cancelled, panicked>>

\* WaveAction::SpawnChained: push chained follow-up wave into ChainedStorage::Chained.
StepWaveSpawnChained ==
    /\ action = "PollDispatch"
    /\ waveAction = "SpawnChained"
    /\ loopSteps < MaxLoopSteps
    /\ cdStorage' = "Chained"
    /\ waveAction' = "PollPass"
    /\ loopSteps' = loopSteps + 1
    /\ bad' = bad \union (IF cancelled THEN {"cancel_wave"} ELSE {})
    /\ IF \E r \in Resolvers : keyState[r] = "chained_queued"
       THEN \/ \* Chained wave completes async
               /\ chainedSt' = "pending"
               /\ keyState' = [r \in Resolvers |->
                                IF keyState[r] = "chained_queued" THEN "chained_inflight" ELSE keyState[r]]
               /\ UNCHANGED <<primarySt, phantomPending>>
            \/ \* Chained wave completes synchronously and resolves primary!
               /\ chainedSt' = "ready_pos"
               /\ primarySt' = IF primarySt = "pending" THEN "ready_pos" ELSE primarySt
               /\ keyState' = [r \in Resolvers |->
                                IF keyState[r] = "chained_queued" THEN "resolved" ELSE keyState[r]]
               /\ UNCHANGED phantomPending
            \/ \* Mixed pass: one empty wave (Ready(0)) AND one progressing wave (Ready(1))
               \* while primary stays pending and queues one more chained key!
               (/\ phantomPending > 0
                /\ chainedSt' = "mixed_empty_pos"
                /\ phantomPending' = phantomPending - 1
                /\ UNCHANGED <<primarySt, keyState>>)
            \/ (/\ phantomPending > 0
                /\ chainedSt' = "ready_zero"
                /\ phantomPending' = phantomPending - 1
                /\ UNCHANGED <<primarySt, keyState>>)
       ELSE /\ chainedSt' = IF chainedSt = "pending" THEN "pending_and_empty" ELSE "ready_zero"
            /\ phantomPending' = IF phantomPending > 0 THEN phantomPending - 1 ELSE 0
            /\ UNCHANGED <<primarySt, keyState>>
    /\ UNCHANGED <<phase, action, wavePhase, progressedInPoll, waveTotalPos,
                   slotState, remaining, resPhase, polledThisWave, cancelled,
                   panicked, woken>>

\* ---- Hostile environment events ----

\* Async primary or chained wave completes and wakes the task.
AsyncWaveCompletes ==
    /\ action = "Idle"
    /\ phase = "Dispatching"
    /\ ~cancelled
    /\ (primarySt = "pending" \/ chainedSt = "pending")
    /\ IF chainedSt = "pending"
       THEN /\ chainedSt' = "ready_pos"
            /\ primarySt' = IF primarySt = "pending" THEN "ready_pos" ELSE primarySt
            /\ keyState' = [r \in Resolvers |->
                             IF keyState[r] = "chained_inflight" THEN "resolved" ELSE keyState[r]]
            /\ woken' = TRUE
       ELSE /\ primarySt = "pending"
            /\ \E r \in Resolvers : keyState[r] = "inflight"
            /\ primarySt' = "ready_pos"
            /\ keyState' = [r \in Resolvers |->
                             IF keyState[r] = "inflight" THEN "resolved" ELSE keyState[r]]
            /\ woken' = TRUE
            /\ UNCHANGED chainedSt
    /\ UNCHANGED <<phase, action, loopSteps, cdStorage, wavePhase, waveAction,
                   progressedInPoll, waveTotalPos, slotState, remaining, resPhase,
                   polledThisWave, phantomPending, cancelled, panicked, bad>>

\* Sibling external I/O completes and wakes the task.
ExternalIoCompletes(r) ==
    /\ action = "Idle"
    /\ phase # "Done"
    /\ ~cancelled
    /\ resPhase[r] = "wait_io"
    /\ resPhase' = [resPhase EXCEPT ![r] = "io_ready"]
    /\ polledThisWave' = [polledThisWave EXCEPT ![r] = FALSE]
    /\ woken' = TRUE
    /\ UNCHANGED <<phase, action, loopSteps, cdStorage, wavePhase, waveAction,
                   primarySt, chainedSt, progressedInPoll, waveTotalPos, slotState,
                   remaining, keyState, phantomPending, cancelled, panicked, bad>>

\* Spurious runtime wakeup.
SpuriousWakeup ==
    /\ action = "Idle"
    /\ phase # "Done"
    /\ ~cancelled
    /\ ~woken
    /\ woken' = TRUE
    /\ UNCHANGED <<phase, action, loopSteps, cdStorage, wavePhase, waveAction,
                   primarySt, chainedSt, progressedInPoll, waveTotalPos, slotState,
                   remaining, resPhase, polledThisWave, keyState, phantomPending,
                   cancelled, panicked, bad>>

\* Wall-clock timeout fires (between polls, or right before a check):
\* sets `cancelled = TRUE`. Note: `StartDispatch` and `SpawnChained` are the
\* immediate synchronous actions taken right after checking `!cancelled` on the
\* preceding line, so cancellation cannot interleave between the check and the
\* immediate push without an observable suspension.
CancelFires ==
    /\ ~cancelled
    /\ phase # "Done"
    /\ (action = "Idle"
        \/ action = "PollInner"
        \/ (action = "PollDispatch" /\ waveAction \in {"PollPass", "CheckPending"}))
    /\ cancelled' = TRUE
    /\ UNCHANGED <<phase, action, loopSteps, cdStorage, wavePhase, waveAction,
                   primarySt, chainedSt, progressedInPoll, waveTotalPos, slotState,
                   remaining, resPhase, polledThisWave, keyState, phantomPending,
                   panicked, woken, bad>>

\* Outer TimeoutFuture / StreamTimeout sees `budget.is_expired()` when driver is
\* Idle (returned Poll::Pending or before next poll) and drops DispatchDriver.
OuterTimeoutAborts ==
    /\ cancelled
    /\ action = "Idle"
    /\ phase # "Done"
    /\ phase' = "Done"
    /\ cdStorage' = "none"
    /\ wavePhase' = "Done"
    /\ waveAction' = "Idle"
    /\ primarySt' = "none"
    /\ chainedSt' = "none"
    /\ remaining' = 0
    /\ slotState' = [r \in Resolvers |-> "Ready"]
    /\ UNCHANGED <<action, loopSteps, progressedInPoll, waveTotalPos, resPhase,
                   polledThisWave, keyState, phantomPending, cancelled,
                   panicked, woken, bad>>

\* Caught panic inside DispatchDriver::poll / ChainedDispatch::poll_chained:
\* Because storage is moved out (`mem::replace(..., Done)`) before polling,
\* unwind immediately leaves BOTH DispatchDriver and ChainedDispatch in Done
\* with all sibling futures dropped (CD-5).
CaughtPanicUnwinds ==
    /\ action \in {"PollInner", "PollDispatch"}
    /\ ~panicked
    /\ panicked' = TRUE
    /\ phase' = "Done"
    /\ action' = "Idle"
    /\ cdStorage' = "none"
    /\ wavePhase' = "Done"
    /\ waveAction' = "Idle"
    /\ primarySt' = "none"
    /\ chainedSt' = "none"
    /\ remaining' = 0
    /\ slotState' = [r \in Resolvers |-> "Ready"]
    /\ UNCHANGED <<loopSteps, progressedInPoll, waveTotalPos, resPhase,
                   polledThisWave, keyState, phantomPending, cancelled, woken, bad>>

Terminated ==
    /\ phase = "Done"
    /\ action = "Idle"
    /\ UNCHANGED vars

Next ==
    \/ EnterPoll
    \/ StepPollInner
    \/ StepStartDispatch
    \/ StepWavePollPass
    \/ StepWaveCheckPending
    \/ StepWaveSpawnChained
    \/ AsyncWaveCompletes
    \/ \E r \in Resolvers : ExternalIoCompletes(r)
    \/ SpuriousWakeup
    \/ CancelFires
    \/ OuterTimeoutAborts
    \/ CaughtPanicUnwinds
    \/ Terminated

Fairness ==
    /\ WF_vars(EnterPoll)
    /\ WF_vars(StepPollInner)
    /\ WF_vars(StepStartDispatch)
    /\ WF_vars(StepWavePollPass)
    /\ WF_vars(StepWaveCheckPending)
    /\ WF_vars(StepWaveSpawnChained)
    /\ WF_vars(OuterTimeoutAborts)
    /\ SF_vars(AsyncWaveCompletes)
    /\ \A r \in Resolvers : SF_vars(ExternalIoCompletes(r))

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
    /\ phase \in {"PollingInner", "Dispatching", "PollingAfterEmptyWave", "Done"}
    /\ action \in {"Idle", "PollDispatch", "PollInner", "StartDispatch"}
    /\ cdStorage \in {"none", "Primary", "Chained", "Done"}
    /\ wavePhase \in {"Polling", "AfterEmptyWave", "Done"}
    /\ waveAction \in {"Idle", "PollPass", "CheckPending", "SpawnChained"}
    /\ cancelled \in BOOLEAN
    /\ panicked \in BOOLEAN

NoInvalidTransition == "invalid" \notin bad
FrontierCoalesced == "coalesce" \notin bad
NoWaveStartedWhenCancelled == "cancel_wave" \notin bad
NoSpuriousYieldAfterProgress == "spurious_yield" \notin bad

RemainingMatchesPending ==
    remaining = Cardinality({r \in Resolvers : slotState[r] = "Pending"})

\* Structural invariant of DriverStorage + ChainedStorage:
\* - Done implies no live dispatch or pending JoinAll slots
\* - Non-Dispatching implies cdStorage = "none"
\* - ChainedStorage::Chained always owns a live chained wave
\* - Idle never leaks PollingAfterEmptyWave
StoragePhaseConsistent ==
    /\ (phase = "Done") => (remaining = 0 /\ cdStorage = "none" /\ primarySt = "none" /\ chainedSt = "none")
    /\ (phase # "Dispatching") => (cdStorage = "none" /\ primarySt = "none" /\ chainedSt = "none")
    /\ (cdStorage = "Chained" /\ waveAction # "SpawnChained") => (chainedSt # "none")
    /\ (action = "Idle") => (phase # "PollingAfterEmptyWave")

\* CD-5: Caught panic always leaves Done with all storage disposed.
PanicLeavesDoneAndDisposed ==
    panicked => (phase = "Done" /\ action = "Idle" /\ cdStorage = "none" /\ remaining = 0)

\* Whenever DispatchDriver returns Poll::Pending (action = "Idle") while not Done,
\* either cancellation fired (outer TimeoutFuture will abort immediately) OR
\* at least one wakeup source is armed so the task cannot hang forever.
NeverParkedWithoutWakeup ==
    (action = "Idle" /\ phase # "Done") =>
        (cancelled
         \/ woken
         \/ (phase = "Dispatching" /\ (primarySt = "pending" \/ chainedSt = "pending"))
         \/ (\E r \in Resolvers : resPhase[r] = "wait_io"))

\* Liveness: every execution eventually reaches Done (normal completion,
\* timeout abort, or caught unwind).
EventuallyDone == <>(phase = "Done")

----------------------------------------------------------------------------
\* Reachability probes (most specific first; every probe MUST be violated)
ProbeMixedChainedProgress == ~(cdStorage = "Chained" /\ chainedSt = "mixed_empty_pos")
ProbeChainedWave          == cdStorage # "Chained"
ProbeCancelledAbort       == ~(cancelled /\ phase = "Done")
ProbeCaughtPanic          == ~panicked
ProbeIoReadyDuringAsync   == ~(\E r \in Resolvers : resPhase[r] = "io_ready" /\ phase = "Dispatching" /\ primarySt = "pending")
ProbeEmptyWavePhase       == phase # "PollingAfterEmptyWave"
ProbeBothIoAndKey         == ~(\E r1, r2 \in Resolvers : resPhase[r1] = "wait_io" /\ resPhase[r2] = "wait_key")
ProbeDispatching          == phase # "Dispatching"
ProbeDone                 == ~(phase = "Done" /\ ~cancelled /\ ~panicked)
=============================================================================
