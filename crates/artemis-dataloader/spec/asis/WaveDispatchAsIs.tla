-------------------------- MODULE WaveDispatchAsIs --------------------------
\* As-is TLA+ model of the chained / re-entrant wave loops in
\* crates/artemis-dataloader BEFORE the explicit-state refactor:
\*   - DataLoader::dispatch (crates/artemis-dataloader/src/loader.rs:921-988)
\*   - DispatchAllFuture::poll (crates/artemis-dataloader/src/registry.rs:348-386)
\*   - ActiveDispatches (crates/artemis-dataloader/src/join.rs:11-125)
\*
\* Kept as evidence of confirmed bugs:
\*   - WD-1 (`NoSpuriousYieldAfterProgress`): loader.rs:931 and registry.rs:353
\*     declare `let mut saw_empty_wave = false;` outside `loop`, latching it
\*     across `any_progressed` passes so newly queued keys on Pass 2 spuriously
\*     yield via `wake_by_ref()` instead of dispatching immediately.
\*   - WD-2 (`PanicLeavesCompletedAndDisposed` and `ActiveNeverEmpty`):
\*     ActiveDispatches::poll_pass (join.rs:71-117) leaves `ActiveDispatches`
\*     in `Inline`/`Spilled` with 0 live futures until the caller invokes
\*     `finish()`, and on a caught panic inside `poll_pass` leaves `Active`
\*     with sibling wave futures still alive instead of transitioning to
\*     `Completed` and dropping them during unwind.
EXTENDS Naturals

CONSTANTS MaxSteps

VARIABLES
    mode,               \* "loader_dispatch" | "registry_dispatch_all"
    storageState,       \* "Active" | "Completed" (ActiveDispatches / first+nested)
    liveWaves,          \* 0..3 (active wave futures)
    sawEmptyWave,       \* local `saw_empty_wave` outside `loop` (loader.rs:931, registry.rs:353)
    inLoop,             \* inside poll loop
    progressedInPoll,   \* TRUE if an earlier pass in this poll had any_progressed = TRUE
    hasPending,         \* has_pending()
    panicked,           \* TRUE after caught panic during poll_pass
    spuriousYield,      \* witness for WD-1
    emptyWhileActive,   \* witness for ActiveDispatches empty-but-not-Completed (WD-2)
    steps               \* model-only bound

vars == <<mode, storageState, liveWaves, sawEmptyWave, inLoop, progressedInPoll,
          hasPending, panicked, spuriousYield, emptyWhileActive, steps>>

Init ==
    /\ mode \in {"loader_dispatch", "registry_dispatch_all"}
    /\ storageState = "Active"
    /\ liveWaves = 1
    /\ sawEmptyWave = FALSE
    /\ inLoop = TRUE
    /\ progressedInPoll = FALSE
    /\ hasPending = FALSE
    /\ panicked = FALSE
    /\ spuriousYield = FALSE
    /\ emptyWhileActive = FALSE
    /\ steps = 0

\* Enter a fresh Future::poll call.
EnterPoll ==
    /\ storageState = "Active"
    /\ ~inLoop
    /\ ~panicked
    /\ steps < MaxSteps
    /\ sawEmptyWave' = FALSE
    /\ inLoop' = TRUE
    /\ progressedInPoll' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, liveWaves, hasPending, panicked,
                   spuriousYield, emptyWhileActive>>

\* All waves complete in poll_pass (join.rs:71-117, registry.rs:355-358).
\* In registry_dispatch_all, ActiveDispatches::poll_pass leaves storageState = "Active"
\* with liveWaves = 0 until finish() runs (intermediate empty-but-Active state!).
PassAllDone ==
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves > 0
    /\ steps < MaxSteps
    /\ liveWaves' = 0
    /\ emptyWhileActive' = (emptyWhileActive \/ (mode = "registry_dispatch_all"))
    /\ storageState' = "Completed"
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, sawEmptyWave, progressedInPoll, hasPending,
                   panicked, spuriousYield>>

\* Pass 1 sees BOTH an empty wave (Ready(0)) AND a progressing wave (Ready(n > 0))
\* while 1 wave remains pending (loader.rs:936-975, registry.rs:355-364).
\* Latches sawEmptyWave = TRUE and continues to Pass 2!
PassMixedEmptyAndProgress ==
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves = 3
    /\ steps < MaxSteps
    /\ liveWaves' = 1
    /\ sawEmptyWave' = TRUE
    /\ progressedInPoll' = TRUE
    /\ hasPending' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, inLoop, panicked, spuriousYield,
                   emptyWhileActive>>

\* Pass sees an empty wave (Ready(0)) without non-empty progress.
PassEmptyOnly ==
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves >= 2
    /\ steps < MaxSteps
    /\ liveWaves' = liveWaves - 1
    /\ sawEmptyWave' = TRUE
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, progressedInPoll, hasPending,
                   panicked, spuriousYield, emptyWhileActive>>

\* Quiet pass (all remaining waves returned Pending) with hasPending = TRUE.
PassQuietWithPending ==
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves > 0
    /\ hasPending
    /\ steps < MaxSteps
    /\ IF sawEmptyWave
       THEN \* loader.rs:977-980, registry.rs:378-381: yields with wake_by_ref!
            \* Stale if progressedInPoll = TRUE (WD-1)!
            /\ inLoop' = FALSE
            /\ spuriousYield' = (spuriousYield \/ progressedInPoll)
            /\ UNCHANGED <<liveWaves, hasPending>>
       ELSE \* Spawns chained / nested wave (up to bound 3) and continues.
            /\ liveWaves < 3
            /\ liveWaves' = liveWaves + 1
            /\ hasPending' \in BOOLEAN
            /\ UNCHANGED <<inLoop, spuriousYield>>
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, sawEmptyWave, progressedInPoll,
                   panicked, emptyWhileActive>>

\* Quiet pass with no pending keys -> returns Poll::Pending.
PassQuietIdle ==
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves > 0
    /\ ~hasPending
    /\ steps < MaxSteps
    /\ inLoop' = FALSE
    /\ hasPending' \in BOOLEAN
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, liveWaves, sawEmptyWave, progressedInPoll,
                   panicked, spuriousYield, emptyWhileActive>>

\* Caught panic inside ActiveDispatches::poll_pass (join.rs:79/96).
\* As-is bug (WD-2): storageState stays "Active" and liveWaves stays > 0!
PassWavePanics ==
    /\ mode = "registry_dispatch_all"
    /\ storageState = "Active"
    /\ inLoop
    /\ liveWaves > 0
    /\ ~panicked
    /\ steps < MaxSteps
    /\ panicked' = TRUE
    /\ inLoop' = FALSE
    /\ steps' = steps + 1
    /\ UNCHANGED <<mode, storageState, liveWaves, sawEmptyWave, progressedInPoll,
                   hasPending, spuriousYield, emptyWhileActive>>

Terminated ==
    /\ (storageState = "Completed" \/ panicked \/ steps = MaxSteps)
    /\ UNCHANGED vars

Next ==
    \/ EnterPoll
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
    /\ mode \in {"loader_dispatch", "registry_dispatch_all"}
    /\ storageState \in {"Active", "Completed"}
    /\ liveWaves \in 0..3
    /\ sawEmptyWave \in BOOLEAN
    /\ inLoop \in BOOLEAN
    /\ progressedInPoll \in BOOLEAN
    /\ hasPending \in BOOLEAN
    /\ panicked \in BOOLEAN
    /\ spuriousYield \in BOOLEAN
    /\ emptyWhileActive \in BOOLEAN
    /\ steps \in 0..MaxSteps

\* WD-1: A stale saw_empty_wave from a progressing pass must not cause a spurious yield.
NoSpuriousYieldAfterProgress == ~spuriousYield

\* WD-2a: ActiveDispatches must never sit in Active with 0 live futures.
ActiveNeverEmpty == ~emptyWhileActive

\* WD-2b: A caught panic during poll_pass must leave ActiveDispatches Completed with 0 live waves.
PanicLeavesCompletedAndDisposed ==
    panicked => (storageState = "Completed" /\ liveWaves = 0)

\* Reachability probes (most specific first)
ProbeMixedPassProgress == ~progressedInPoll
ProbePanicked == ~panicked
ProbeLoaderCompleted == ~(mode = "loader_dispatch" /\ storageState = "Completed")
ProbeRegistryCompleted == ~(mode = "registry_dispatch_all" /\ storageState = "Completed")
=============================================================================
