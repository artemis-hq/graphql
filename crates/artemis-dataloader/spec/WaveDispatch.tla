--------------------------- MODULE WaveDispatch ----------------------------
\* Model of the explicit wave-driver state machine shared by
\* `DataLoader::dispatch` (`LoaderWaves` in `src/loader.rs`) and
\* `LoaderRegistry::dispatch_all` (`DispatchAllFuture` + `ActiveDispatches` in
\* `src/registry.rs`, `src/join.rs`), governed by `wave_transition` in
\* `crates/artemis-dataloader/src/lifecycle.rs`.
\*
\* `WaveTransition(p, ev)` below is the exact 21-pair transition table of
\* `wave_transition`, pinned across every `(WavePhase, WaveEvent)` pair by
\* `lifecycle::tests::wave_transition_agrees_with_spec_on_every_pair`.
\*
\* Models:
\*   - Both `DataLoader::dispatch` (`Primary | Chained | Done`) and
\*     `LoaderRegistry::dispatch_all` (`Inline | Spilled | Done`, spilling
\*     past `INLINE_JOIN_CAP`)
\*   - Re-entrant / chained wave spawning (`SpawnChained`)
\*   - Mixed empty (`Ready(0)`) + progressing (`Ready(n > 0)`) pass resetting
\*     `AfterEmptyWave -> Polling` so newly queued keys dispatch immediately
\*     without a spurious `wake_by_ref()` yield (WD-1)
\*   - Pure empty wave (`Ready(0)`) with persistent `has_pending()` yielding
\*     with `wake_by_ref()` (`YieldAndWake`) to prevent tight-loop spinning
\*   - Atomic completion & caught-panic unwinding (`ActiveDispatches::poll_pass`
\*     and `LoaderWaves` move-out-before-poll, WD-2)
\*   - Liveness (`EventuallyDone`) when no panic unwinds
\*
\* Rerun: see crates/artemis-dataloader/spec/README.md.
EXTENDS Naturals

CONSTANTS
    MaxWaves,       \* e.g. 3 (also checked at 4)
    MaxEmptyStalls, \* model-only bound on consecutive empty-wave stalls
    MaxChainedKeys, \* model-only bound on total chained/re-entrant keys queued
    MaxLoopSteps    \* model-only bound on iterations in a single poll()

VARIABLES
    mode,           \* "loader_dispatch" | "registry_dispatch_all"
    storageKind,    \* "Primary" | "Chained" | "Inline" | "Spilled" | "Done"
    liveWaves,      \* 0..MaxWaves
    wavePhase,      \* WavePhase: "Polling" | "AfterEmptyWave" | "Done"
    waveAction,     \* WaveAction: "Idle" | "PollPass" | "CheckPending" | "SpawnChained"
    pendingKeys,    \* 0..2 (currently queued chained/re-entrant keys)
    chainedBudget,  \* 0..MaxChainedKeys (finite acyclic depth bound)
    stallsLeft,     \* 0..MaxEmptyStalls (phantom empty waves returning Ready(0))
    loopSteps,      \* 0..MaxLoopSteps
    woken,          \* runtime task waker armed
    panicked,       \* caught panic inside poll_pass
    sawMixedPass,   \* probe witness: saw mixed empty+progress pass
    sawSpill,       \* probe witness: ActiveDispatches spilled Inline -> Spilled
    bad             \* SUBSET {"invalid", "spurious_yield"}

vars == <<mode, storageKind, liveWaves, wavePhase, waveAction, pendingKeys,
          chainedBudget, stallsLeft, loopSteps, woken, panicked,
          sawMixedPass, sawSpill, bad>>

\* ---- The explicit transition table (src/lifecycle.rs::wave_transition, 21 pairs) ----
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

HasPending == pendingKeys > 0 \/ stallsLeft > 0

Init ==
    /\ mode \in {"loader_dispatch", "registry_dispatch_all"}
    /\ storageKind = IF mode = "loader_dispatch" THEN "Primary" ELSE "Inline"
    /\ liveWaves = 1
    /\ wavePhase = "Polling"
    /\ waveAction = "Idle"
    /\ pendingKeys \in 0..1
    /\ chainedBudget = MaxChainedKeys
    /\ stallsLeft \in 0..MaxEmptyStalls
    /\ loopSteps = 0
    /\ woken = TRUE
    /\ panicked = FALSE
    /\ sawMixedPass = FALSE
    /\ sawSpill = FALSE
    /\ bad = {}

\* Runtime calls Future::poll(cx)
EnterPoll ==
    /\ waveAction = "Idle"
    /\ storageKind # "Done"
    /\ woken
    /\ LET wt == WaveTransition("Polling", "PollEntered") IN
       /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
       /\ wavePhase' = wt.next
       /\ waveAction' = wt.act
    /\ loopSteps' = 0
    /\ woken' = FALSE
    /\ UNCHANGED <<mode, storageKind, liveWaves, pendingKeys, chainedBudget,
                   stallsLeft, panicked, sawMixedPass, sawSpill>>

\* WaveAction::PollPass: Case 1 — all active waves finish -> PassAllDone -> Done atomically!
PassAllDone ==
    /\ waveAction = "PollPass"
    /\ storageKind # "Done"
    /\ liveWaves > 0
    /\ pendingKeys = 0
    /\ LET wt == WaveTransition(wavePhase, "PassAllDone") IN
       /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
       /\ wavePhase' = wt.next
       /\ waveAction' = "Idle"
       /\ storageKind' = "Done"
       /\ liveWaves' = 0
    /\ UNCHANGED <<mode, pendingKeys, chainedBudget, stallsLeft, loopSteps,
                   woken, panicked, sawMixedPass, sawSpill>>

\* WaveAction::PollPass: Case 2 — progressing pass (at least one Ready(n > 0) wave,
\* possibly ALSO an empty Ready(0) wave in the same pass!), while >=1 wave stays pending.
\* Resets AfterEmptyWave -> Polling via WaveEvent::PassProgressed (WD-1)!
PassProgressed ==
    /\ waveAction = "PollPass"
    /\ storageKind # "Done"
    /\ liveWaves >= 2
    /\ loopSteps < MaxLoopSteps
    /\ LET wt == WaveTransition(wavePhase, "PassProgressed")
           canQueue == chainedBudget > 0 /\ pendingKeys < 2
       IN
       /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
       /\ wavePhase' = wt.next
       /\ waveAction' = wt.act
       /\ loopSteps' = loopSteps + 1
       /\ \/ \* Pure progress (1 wave finished with Ready(n > 0))
             /\ liveWaves' = liveWaves - 1
             /\ storageKind' = IF mode = "loader_dispatch" /\ liveWaves - 1 = 1
                               THEN "Primary" ELSE storageKind
             /\ pendingKeys' = IF canQueue THEN pendingKeys + 1 ELSE pendingKeys
             /\ chainedBudget' = IF canQueue THEN chainedBudget - 1 ELSE chainedBudget
             /\ UNCHANGED sawMixedPass
          \/ \* Mixed pass: 1 empty wave Ready(0) + 1 progressing wave Ready(n > 0) (WD-1!)
             /\ liveWaves >= 3
             /\ liveWaves' = liveWaves - 2
             /\ storageKind' = IF mode = "loader_dispatch" /\ liveWaves - 2 = 1
                               THEN "Primary" ELSE storageKind
             /\ pendingKeys' = IF canQueue THEN pendingKeys + 1 ELSE pendingKeys
             /\ chainedBudget' = IF canQueue THEN chainedBudget - 1 ELSE chainedBudget
             /\ sawMixedPass' = TRUE
    /\ UNCHANGED <<mode, stallsLeft, woken, panicked, sawSpill>>

\* WaveAction::PollPass: Case 3 — empty-only pass (1 wave finished Ready(0), no progress).
PassEmptyOnly ==
    /\ waveAction = "PollPass"
    /\ storageKind # "Done"
    /\ liveWaves >= 2
    /\ LET wt == WaveTransition(wavePhase, "PassEmptyOnly") IN
       /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
       /\ wavePhase' = wt.next
       /\ waveAction' = wt.act
       /\ liveWaves' = liveWaves - 1
       /\ storageKind' = IF mode = "loader_dispatch" /\ liveWaves - 1 = 1
                         THEN "Primary" ELSE storageKind
    /\ UNCHANGED <<mode, pendingKeys, chainedBudget, stallsLeft, loopSteps,
                   woken, panicked, sawMixedPass, sawSpill>>

\* WaveAction::PollPass: Case 4 — quiet pass (every active wave returned Poll::Pending).
PassQuiet ==
    /\ waveAction = "PollPass"
    /\ storageKind # "Done"
    /\ liveWaves >= 1
    /\ LET wt == WaveTransition(wavePhase, "PassQuiet") IN
       /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
       /\ wavePhase' = wt.next
       /\ waveAction' = wt.act
    /\ UNCHANGED <<mode, storageKind, liveWaves, pendingKeys, chainedBudget,
                   stallsLeft, loopSteps, woken, panicked, sawMixedPass, sawSpill>>

\* WaveAction::CheckPending: inspect has_pending().
StepCheckPending ==
    /\ waveAction = "CheckPending"
    /\ LET ev == IF HasPending THEN "PendingKeys" ELSE "NoPendingKeys"
           wt == WaveTransition(wavePhase, ev)
       IN
       CASE wt.act = "SpawnChained" ->
              IF liveWaves < MaxWaves /\ loopSteps < MaxLoopSteps
              THEN /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
                   /\ wavePhase' = wt.next
                   /\ waveAction' = "SpawnChained"
                   /\ UNCHANGED woken
              ELSE \* Model-only bound reached: yield cleanly with wakeup.
                   /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
                   /\ wavePhase' = "Polling"
                   /\ waveAction' = "Idle"
                   /\ woken' = TRUE
         [] wt.act = "YieldAndWake" ->
              /\ bad' = (IF wt.ok THEN bad ELSE bad \union {"invalid"})
                        \union (IF wavePhase # "AfterEmptyWave" THEN {"spurious_yield"} ELSE {})
              /\ wavePhase' = wt.next
              /\ waveAction' = "Idle"
              /\ woken' = TRUE
         [] wt.act = "ReturnPending" ->
              /\ bad' = IF wt.ok THEN bad ELSE bad \union {"invalid"}
              /\ wavePhase' = wt.next
              /\ waveAction' = "Idle"
              /\ UNCHANGED woken
         [] OTHER ->
              /\ bad' = bad \union {"invalid"}
              /\ UNCHANGED <<wavePhase, waveAction, woken>>
    /\ UNCHANGED <<mode, storageKind, liveWaves, pendingKeys, chainedBudget,
                   stallsLeft, loopSteps, panicked, sawMixedPass, sawSpill>>

\* WaveAction::SpawnChained: push newly pending wave(s) and continue to PollPass.
StepSpawnChained ==
    /\ waveAction = "SpawnChained"
    /\ liveWaves < MaxWaves
    /\ loopSteps < MaxLoopSteps
    /\ loopSteps' = loopSteps + 1
    /\ IF pendingKeys > 0
       THEN /\ liveWaves' = liveWaves + 1
            /\ pendingKeys' = pendingKeys - 1
            /\ waveAction' = "PollPass"
            /\ storageKind' =
                IF mode = "loader_dispatch" THEN "Chained"
                ELSE IF liveWaves + 1 >= MaxWaves THEN "Spilled"
                ELSE storageKind
            /\ sawSpill' = (sawSpill \/ (mode = "registry_dispatch_all" /\ liveWaves + 1 >= MaxWaves))
            /\ UNCHANGED stallsLeft
       ELSE \* Stalling empty wave (concurrent caller drained keys)
            /\ stallsLeft > 0
            /\ liveWaves' = liveWaves + 1
            /\ stallsLeft' = stallsLeft - 1
            /\ waveAction' = "PollPass"
            /\ storageKind' =
                IF mode = "loader_dispatch" THEN "Chained"
                ELSE IF liveWaves + 1 >= MaxWaves THEN "Spilled"
                ELSE storageKind
            /\ sawSpill' = (sawSpill \/ (mode = "registry_dispatch_all" /\ liveWaves + 1 >= MaxWaves))
            /\ UNCHANGED pendingKeys
    /\ UNCHANGED <<mode, wavePhase, chainedBudget, woken, panicked, sawMixedPass, bad>>

\* Hostile environment: async I/O inside an active wave resolves and wakes the task.
AsyncWaveWakes ==
    /\ waveAction = "Idle"
    /\ storageKind # "Done"
    /\ ~woken
    /\ woken' = TRUE
    /\ UNCHANGED <<mode, storageKind, liveWaves, wavePhase, waveAction,
                   pendingKeys, chainedBudget, stallsLeft, loopSteps, panicked,
                   sawMixedPass, sawSpill, bad>>

\* Caught panic inside poll_pass (WD-2): atomic move-out leaves storage Done
\* and drops all sibling waves immediately during unwind!
CaughtPanicUnwinds ==
    /\ waveAction = "PollPass"
    /\ storageKind # "Done"
    /\ ~panicked
    /\ panicked' = TRUE
    /\ storageKind' = "Done"
    /\ liveWaves' = 0
    /\ wavePhase' = "Done"
    /\ waveAction' = "Idle"
    /\ UNCHANGED <<mode, pendingKeys, chainedBudget, stallsLeft, loopSteps,
                   woken, sawMixedPass, sawSpill, bad>>

Terminated ==
    /\ storageKind = "Done"
    /\ waveAction = "Idle"
    /\ UNCHANGED vars

Next ==
    \/ EnterPoll
    \/ PassAllDone
    \/ PassProgressed
    \/ PassEmptyOnly
    \/ PassQuiet
    \/ StepCheckPending
    \/ StepSpawnChained
    \/ AsyncWaveWakes
    \/ CaughtPanicUnwinds
    \/ Terminated

Fairness ==
    /\ WF_vars(EnterPoll)
    /\ SF_vars(PassAllDone)
    /\ WF_vars(PassQuiet)
    /\ WF_vars(StepCheckPending)
    /\ WF_vars(StepSpawnChained)
    /\ SF_vars(AsyncWaveWakes)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
    /\ mode \in {"loader_dispatch", "registry_dispatch_all"}
    /\ storageKind \in {"Primary", "Chained", "Inline", "Spilled", "Done"}
    /\ liveWaves \in 0..MaxWaves
    /\ wavePhase \in {"Polling", "AfterEmptyWave", "Done"}
    /\ waveAction \in {"Idle", "PollPass", "CheckPending", "SpawnChained"}
    /\ panicked \in BOOLEAN

NoInvalidTransition == "invalid" \notin bad
NoSpuriousYieldAfterProgress == "spurious_yield" \notin bad

\* WD-2a: Active storage (Primary/Chained/Inline/Spilled) is NEVER empty;
\* Done ALWAYS holds 0 live waves.
ActiveNeverEmpty ==
    /\ (storageKind # "Done") => (liveWaves >= 1)
    /\ (storageKind = "Done") => (liveWaves = 0)
    /\ (storageKind = "Primary") => (liveWaves = 1)
    /\ (storageKind = "Chained") => (liveWaves >= 2)

\* WD-2b: Caught panic leaves Done with 0 live waves.
PanicLeavesCompletedAndDisposed ==
    panicked => (storageKind = "Done" /\ liveWaves = 0 /\ waveAction = "Idle")

\* Whenever poll() returns Poll::Pending (Idle while not Done), either woken is
\* already armed (YieldAndWake) OR >=1 active wave has registered its waker.
NeverParkedWithoutWakeup ==
    (waveAction = "Idle" /\ storageKind # "Done") => (woken \/ liveWaves >= 1)

\* Liveness: every wave dispatch eventually completes (normally or via unwind).
EventuallyDone == <>(storageKind = "Done")

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; every probe MUST be violated)
ProbeMixedPassProgress == ~sawMixedPass
ProbeAfterEmptyWave    == wavePhase # "AfterEmptyWave"
ProbeRegistrySpilled   == ~sawSpill
ProbeCaughtPanic       == ~panicked
ProbeLoaderChained     == ~(mode = "loader_dispatch" /\ storageKind = "Chained")
ProbeLoaderDone        == ~(mode = "loader_dispatch" /\ storageKind = "Done" /\ ~panicked)
ProbeRegistryDone      == ~(mode = "registry_dispatch_all" /\ storageKind = "Done" /\ ~panicked)
=============================================================================
