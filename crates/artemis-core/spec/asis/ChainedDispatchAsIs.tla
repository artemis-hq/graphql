------------------------- MODULE ChainedDispatchAsIs -------------------------
\* As-is TLA+ model of ChainedDispatch, DispatchDriver cancellation, and call
\* sites in crates/artemis-core BEFORE the explicit-state refactor:
\*   - crates/artemis-core/src/dispatch.rs (ChainedDispatch:348-442,
\*     DispatchDriver::poll:444-551)
\*   - crates/artemis-core/src/incremental/publisher.rs (top-of-loop resume
\*     dispatch at :906-915)
\*   - crates/artemis-core/src/subscription.rs (create_source_event_stream at
\*     :2259-2262)
\*
\* Kept as evidence of confirmed bugs:
\*   - CD-2 (`NoWaveStartedWhenCancelled`): publisher.rs:906-915 calls
\*     ChainedDispatch::run(d, cancellation) without checking cancelled first,
\*     starting a primary wave after cancellation while suppressing chained
\*     follow-ups inside poll_chained.
\*   - CD-3 (`NoWaveStartedWhenCancelled`): subscription.rs:2260 constructs
\*     DispatchDriver::new(fut, Arc::clone(dispatcher)) without
\*     .with_cancellation(...), starting waves during timed-out setup.
\*   - CD-4 (`NoSpuriousYieldAfterProgress`): dispatch.rs:382 declares
\*     `let mut saw_empty_wave = false;` outside `loop`, so an empty wave
\*     (Ready(0)) in Pass 1 alongside a progressing wave (Ready(n > 0)) latches
\*     saw_empty_wave across Pass 2 and spuriously yields instead of spawning
\*     newly queued chained keys.
\*   - CD-5 (`PanicLeavesDoneAndDisposed`): dispatch.rs:387-419 / 465 / 495
\*     keep `self.done = false` and leave sibling waves / inner live inside
\*     ChainedDispatch and DispatchDriver if a wave panics and the unwind is
\*     caught.
EXTENDS Naturals

CONSTANTS MaxSteps

VARIABLES
    site,               \* "executor" | "publisher_resume" | "subscription_setup"
    driverPhase,        \* "PollingInner" | "ResumeCheck" | "Dispatching" | "Done"
    cdDone,             \* ChainedDispatch::done (dispatch.rs:352)
    primaryAlive,       \* ChainedDispatch::primary.is_some() (dispatch.rs:349)
    chainedAlive,       \* ChainedDispatch::chained.len() (dispatch.rs:350), 0..2
    sawEmptyWave,       \* local `saw_empty_wave` outside `loop` (dispatch.rs:382)
    inLoop,             \* inside ChainedDispatch::poll_chained `loop` (dispatch.rs:383)
    progressedInPoll,   \* TRUE if an earlier pass in this poll had any_progressed = TRUE
    hasPending,         \* dispatcher.has_pending()
    cancelled,          \* Cancellation::is_cancelled()
    panicked,           \* TRUE after a caught panic inside poll_chained
    waveWhileCancelled, \* witness: wave started while cancelled = TRUE
    spuriousYield,      \* witness: yielded on stale sawEmptyWave after progress
    steps               \* model-only bound

vars == <<site, driverPhase, cdDone, primaryAlive, chainedAlive, sawEmptyWave,
          inLoop, progressedInPoll, hasPending, cancelled, panicked,
          waveWhileCancelled, spuriousYield, steps>>

\* Does this call site pass Cancellation to DispatchDriver?
\* executor/mod.rs:281,455,1643 and publisher.rs:852 pass it;
\* subscription.rs:2260 omits `.with_cancellation(...)` (CD-3)!
DriverSeesCancellation == site = "executor"

Init ==
    /\ site \in {"executor", "publisher_resume", "subscription_setup"}
    /\ driverPhase = IF site = "publisher_resume" THEN "ResumeCheck" ELSE "PollingInner"
    /\ cdDone = FALSE
    /\ primaryAlive = FALSE
    /\ chainedAlive = 0
    /\ sawEmptyWave = FALSE
    /\ inLoop = FALSE
    /\ progressedInPoll = FALSE
    /\ hasPending = TRUE
    /\ cancelled \in BOOLEAN
    /\ panicked = FALSE
    /\ waveWhileCancelled = FALSE
    /\ spuriousYield = FALSE
    /\ steps = 0

\* Cancellation can fire at any point while not Done (wall-clock deadline passes).
CancelFires ==
    /\ ~cancelled
    /\ driverPhase # "Done"
    /\ ~inLoop
    /\ steps < MaxSteps
    /\ cancelled' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, chainedAlive,
                   sawEmptyWave, inLoop, progressedInPoll, hasPending,
                   panicked, waveWhileCancelled, spuriousYield>>

\* DispatchDriver::poll PollingInner -> InnerPendingWithQueuedKeys (dispatch.rs:510-536)
\* Note: subscription.rs:2260 has `cancellation: None` (CD-3).
DriverStartPrimary ==
    /\ driverPhase = "PollingInner"
    /\ ~inLoop
    /\ hasPending
    /\ steps < MaxSteps
    /\ ~(DriverSeesCancellation /\ cancelled)
    /\ driverPhase' = "Dispatching"
    /\ cdDone' = FALSE
    /\ primaryAlive' = TRUE
    /\ chainedAlive' = 0
    /\ sawEmptyWave' = FALSE
    /\ inLoop' = TRUE
    /\ progressedInPoll' = FALSE
    /\ hasPending' = FALSE
    /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, cancelled, panicked, spuriousYield>>

\* DispatchDriver::poll PollingInner with cancellation suppressing dispatch (dispatch.rs:510-518)
\* Returns Poll::Pending so outer TimeoutFuture aborts and drops the driver.
DriverSuppressedByCancel ==
    /\ driverPhase = "PollingInner"
    /\ ~inLoop
    /\ hasPending
    /\ DriverSeesCancellation /\ cancelled
    /\ steps < MaxSteps
    /\ driverPhase' = "Done"
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, cdDone, primaryAlive, chainedAlive, sawEmptyWave,
                   inLoop, progressedInPoll, hasPending, cancelled, panicked,
                   waveWhileCancelled, spuriousYield>>

\* publisher.rs:906-915 top-of-loop resume check:
\*   if !graph.resume.is_empty() && !running.is_empty() && d.has_pending() {
\*       ChainedDispatch::run(d, cancellation).await;
\*   }
\* Missing `!cancelled` check (CD-2)! Starts primary wave even when cancelled!
PublisherResumeStartPrimary ==
    /\ site = "publisher_resume"
    /\ driverPhase = "ResumeCheck"
    /\ ~inLoop
    /\ hasPending
    /\ steps < MaxSteps
    /\ driverPhase' = "Dispatching"
    /\ cdDone' = FALSE
    /\ primaryAlive' = TRUE
    /\ chainedAlive' = 0
    /\ sawEmptyWave' = FALSE
    /\ inLoop' = TRUE
    /\ progressedInPoll' = FALSE
    /\ hasPending' = FALSE
    /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, cancelled, panicked, spuriousYield>>

\* Enter a fresh ChainedDispatch::poll_chained call when Dispatching (dispatch.rs:375-383)
EnterChainedPoll ==
    /\ driverPhase = "Dispatching"
    /\ ~inLoop
    /\ ~cdDone
    /\ ~panicked
    /\ steps < MaxSteps
    /\ sawEmptyWave' = FALSE
    /\ inLoop' = TRUE
    /\ progressedInPoll' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, chainedAlive,
                   hasPending, cancelled, panicked, waveWhileCancelled, spuriousYield>>

\* One pass of ChainedDispatch::poll_chained:
\* Case 1: All remaining waves finish -> !any_pending -> self.done = true (dispatch.rs:421-424).
PassAllDone ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ (primaryAlive \/ chainedAlive > 0)
    /\ steps < MaxSteps
    /\ primaryAlive' = FALSE
    /\ chainedAlive' = 0
    /\ cdDone' = TRUE
    /\ driverPhase' = "Done"
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, sawEmptyWave, progressedInPoll, hasPending, cancelled,
                   panicked, waveWhileCancelled, spuriousYield>>

\* Case 2: Pass has BOTH an empty wave (Ready(0)) AND a progressing wave (Ready(n > 0))
\* while primary remains pending (dispatch.rs:402-427).
\* Sets `saw_empty_wave = true` AND `any_progressed = true`, then `continue;`!
\* Because `saw_empty_wave` is declared outside `loop`, it stays TRUE into Pass 2!
PassMixedEmptyAndProgress ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ primaryAlive
    /\ chainedAlive = 2
    /\ steps < MaxSteps
    /\ chainedAlive' = 0
    /\ sawEmptyWave' = TRUE
    /\ progressedInPoll' = TRUE
    /\ hasPending' = TRUE  \* Pass 2 wakes primary which queues new chained keys
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, inLoop,
                   cancelled, panicked, waveWhileCancelled, spuriousYield>>

\* Case 3: Pass has a single empty wave (Ready(0)) with no progress while primary stays pending
\* (dispatch.rs:402-439): sets sawEmptyWave = TRUE; if pending keys exist, yields with wake_by_ref.
PassEmptyOnly ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ primaryAlive
    /\ chainedAlive >= 1
    /\ steps < MaxSteps
    /\ chainedAlive' = chainedAlive - 1
    /\ sawEmptyWave' = TRUE
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, progressedInPoll,
                   hasPending, cancelled, panicked, waveWhileCancelled, spuriousYield>>

\* Case 4: Pass is quiet (all active waves returned Pending), and dispatcher.has_pending() = TRUE
\* (dispatch.rs:429-439).
\*   - executor & publisher_resume pass `cancellation` to poll_chained;
\*     subscription_setup passes `None` (CD-3)!
PassQuietWithPending ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ (primaryAlive \/ chainedAlive > 0)
    /\ hasPending
    /\ steps < MaxSteps
    /\ LET cdSeesCancel == (site \in {"executor", "publisher_resume"}) /\ cancelled IN
       IF cdSeesCancel
       THEN \* Suppressed by cancellation: returns Poll::Pending (outer TimeoutFuture aborts).
            /\ inLoop' = FALSE
            /\ driverPhase' = "Done"
            /\ UNCHANGED <<chainedAlive, hasPending, waveWhileCancelled, spuriousYield>>
       ELSE IF sawEmptyWave
            THEN \* dispatch.rs:431-434: yields with wake_by_ref!
                 \* If progressedInPoll = TRUE, this sawEmptyWave was STALE from Pass 1 (CD-4)!
                 /\ inLoop' = FALSE
                 /\ spuriousYield' = (spuriousYield \/ progressedInPoll)
                 /\ UNCHANGED <<driverPhase, chainedAlive, hasPending, waveWhileCancelled>>
            ELSE \* dispatch.rs:435-436: spawns chained wave (up to bound 2) and continues!
                 /\ chainedAlive < 2
                 /\ chainedAlive' = chainedAlive + 1
                 /\ hasPending' \in BOOLEAN  \* may still have more keys or be drained
                 /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
                 /\ UNCHANGED <<driverPhase, inLoop, spuriousYield>>
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, cdDone, primaryAlive, sawEmptyWave, progressedInPoll,
                   cancelled, panicked>>

\* Case 5: Pass is quiet and no pending keys -> returns Poll::Pending (awaits async I/O).
PassQuietIdle ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ (primaryAlive \/ chainedAlive > 0)
    /\ ~hasPending
    /\ steps < MaxSteps
    /\ inLoop' = FALSE
    /\ hasPending' \in BOOLEAN  \* async wave may enqueue chained keys before next poll
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, chainedAlive,
                   sawEmptyWave, progressedInPoll, cancelled, panicked,
                   waveWhileCancelled, spuriousYield>>

\* Case 6: A wave panics during poll_chained and the caller catches the unwind (dispatch.rs:388/404).
\* As-is bug (CD-5): `self.done` stays FALSE and live futures remain in `primary`/`chained`!
PassWavePanics ==
    /\ driverPhase = "Dispatching"
    /\ inLoop
    /\ (primaryAlive \/ chainedAlive > 0)
    /\ ~panicked
    /\ steps < MaxSteps
    /\ panicked' = TRUE
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<site, driverPhase, cdDone, primaryAlive, chainedAlive,
                   sawEmptyWave, progressedInPoll, hasPending, cancelled,
                   waveWhileCancelled, spuriousYield>>

Terminated ==
    /\ (driverPhase = "Done" \/ panicked \/ steps = MaxSteps)
    /\ UNCHANGED vars

Next ==
    \/ CancelFires
    \/ DriverStartPrimary
    \/ DriverSuppressedByCancel
    \/ PublisherResumeStartPrimary
    \/ EnterChainedPoll
    \/ PassAllDone
    \/ PassMixedEmptyAndProgress
    \/ PassEmptyOnly
    \/ PassQuietWithPending
    \/ PassQuietIdle
    \/ PassWavePanics
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

TypeOK ==
    /\ site \in {"executor", "publisher_resume", "subscription_setup"}
    /\ driverPhase \in {"PollingInner", "ResumeCheck", "Dispatching", "Done"}
    /\ cdDone \in BOOLEAN
    /\ primaryAlive \in BOOLEAN
    /\ chainedAlive \in 0..2
    /\ sawEmptyWave \in BOOLEAN
    /\ inLoop \in BOOLEAN
    /\ progressedInPoll \in BOOLEAN
    /\ hasPending \in BOOLEAN
    /\ cancelled \in BOOLEAN
    /\ panicked \in BOOLEAN
    /\ waveWhileCancelled \in BOOLEAN
    /\ spuriousYield \in BOOLEAN
    /\ steps \in 0..MaxSteps

\* CD-2: publisher.rs:906-915 must not start a wave once cancelled.
NoPublisherWaveWhenCancelled ==
    ~(site = "publisher_resume" /\ waveWhileCancelled)

\* CD-3: subscription.rs:2260 must not start a wave once cancelled.
NoSubSetupWaveWhenCancelled ==
    ~(site = "subscription_setup" /\ waveWhileCancelled)

\* CD-4: A stale saw_empty_wave from a progressing pass must not cause a spurious yield.
NoSpuriousYieldAfterProgress == ~spuriousYield

\* CD-5: After a caught panic in poll_chained, ChainedDispatch must be Done and hold no live waves.
PanicLeavesDoneAndDisposed ==
    panicked => (cdDone /\ ~primaryAlive /\ chainedAlive = 0)

\* Reachability probes (most specific first)
ProbeMixedPassProgress == ~progressedInPoll
ProbePublisherResume == site # "publisher_resume"
ProbeSubscriptionSetup == site # "subscription_setup"
ProbeExecutorDone == ~(site = "executor" /\ driverPhase = "Done" /\ cdDone)
=============================================================================
