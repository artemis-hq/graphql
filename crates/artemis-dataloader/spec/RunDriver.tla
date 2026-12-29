--------------------------- MODULE RunDriver ----------------------------
\* Model of the explicit standalone `run_with_dispatch` future driver shared by
\* `DataLoader::run_with_dispatch` and `LoaderRegistry::run_with_dispatch`,
\* implemented in `crates/artemis-dataloader/src/join.rs` (`RunStorage`,
\* `poll_run_with_dispatch`) and governed by `run_driver_transition` in
\* `crates/artemis-dataloader/src/lifecycle.rs`.
\*
\* `RunDriverTransition(p, ev)` below is the exact 104-pair transition table
\* of `run_driver_transition` across every `(RunDriverPhase, RunDriverEvent)`
\* pair (32 reachable transitions, 72 rejected pairs).
\*
\* Models:
\*   - Storage/phase lockstep across `RunStorage::{Idle, Dispatching, Done}` and
\*     all 8 `RunDriverPhase` variants (zero table bypasses, zero desync)
\*   - Hostile concurrent drainer racing `StartWaves` (`collect_pending() == None`),
\*     `SpawnWaves` (`spawn_pending_into() == false`), and `dispatch_once_boxed()`
\*     before `PollWaves` (producing empty `Ready(0)` waves)
\*   - Chunked partial-publish wakes inside `PollWaves` (chunk 0 publishes & wakes
\*     inner `fut`, while chunk 1 remains `Poll::Pending`)
\*   - Multi-stage inner future + re-entrant chained wave queuing during `PollWaves`
\*   - Mixed empty + progressing wave pass (`WavesProgressed` resetting
\*     `DispatchingFutPolled -> DispatchingFresh` so `fut` advances immediately)
\*   - Anti-spin `YieldAndWake` from both `IdleAfterEmptyWave` and
\*     `DispatchingAfterEmptyWave` (via both `PollFut` and `CheckPending`)
\*   - Atomic move-out-before-poll unwind safety across `PollFut`, `PollWaves`,
\*     `StartWaves`, `SpawnWaves`, and `CheckPending`
\*   - Liveness (`EventuallyDone`) under fair scheduling
\*
\* Rerun: see crates/artemis-dataloader/spec/README.md.
EXTENDS Naturals

CONSTANTS
    MaxWaves,       \* max concurrent waves in ActiveDispatches (e.g. 3)
    MaxEmptyStalls, \* model-only bound on phantom empty waves / concurrent drains
    MaxFutStages,   \* model-only bound on sequential wave stages inner `fut` needs
    MaxChainedKeys, \* model-only bound on re-entrant keys queued by active waves
    MaxLoopSteps    \* model-only bound on loop iterations within one poll()

VARIABLES
    storageKind,    \* RunStorage: "Idle" | "Dispatching" | "Done"
    phase,          \* RunDriverPhase (8 variants)
    action,         \* RunDriverAction (7 loop actions) | "BetweenPolls"
    liveWaves,      \* 0..MaxWaves
    waveTotalPos,   \* BOOLEAN: ActiveDispatches accumulated total > 0
    futStagesLeft,  \* 0..MaxFutStages
    futWaiting,     \* "None" | "PendingKey" | "ActiveWave" | "ExternalDrain"
    pendingKeys,    \* 0..2
    chainedBudget,  \* 0..MaxChainedKeys
    extDrained,     \* 0..2 (batches drained by another task; will settle & wake)
    stallsLeft,     \* 0..MaxEmptyStalls
    loopSteps,      \* 0..MaxLoopSteps
    woken,          \* BOOLEAN: executor task has been woken (will be re-polled)
    futArmed,       \* BOOLEAN: `fut` was polled with this poll()'s waker
    wavesArmed,     \* BOOLEAN: every live wave was polled with this poll()'s waker
    panicked,       \* BOOLEAN: caught unwind inside poll_run_with_dispatch
    sawEvent,       \* witness for scenario probes (single compact enum/set)
    bad             \* SUBSET {"invalid_transition"}

vars == <<storageKind, phase, action, liveWaves, waveTotalPos,
          futStagesLeft, futWaiting, pendingKeys, chainedBudget, extDrained,
          stallsLeft, loopSteps, woken, futArmed, wavesArmed, panicked, sawEvent, bad>>

\* ---- `RunStorage::phase` (src/join.rs) ----
StoragePhase(sk) ==
    CASE sk = "Idle"        -> "Idle"
      [] sk = "Dispatching" -> "DispatchingFresh"
      [] sk = "Done"        -> "Done"

\* ---- `RunStorage::matches_phase` (src/join.rs) ----
StorageMatches(sk, p) ==
    CASE sk = "Idle"        -> p \in {"Idle", "IdleAfterEmptyWave", "StartingWaves"}
      [] sk = "Dispatching" -> p \in {"DispatchingFresh", "DispatchingFutPolled",
                                      "DispatchingAfterEmptyWave", "SpawningWaves"}
      [] sk = "Done"        -> p = "Done"

\* ---- Exact `run_driver_transition` (src/lifecycle.rs, 104 pairs) ----
RunDriverTransition(p, ev) ==
    CASE p = "Idle" ->
            (CASE ev = "PollEntered"        -> [ok |-> TRUE,  next |-> "Idle",                 act |-> "PollFut"]
               [] ev = "FutReady"           -> [ok |-> TRUE,  next |-> "Done",                 act |-> "ReturnReady"]
               [] ev = "FutPendingWithKeys" -> [ok |-> TRUE,  next |-> "StartingWaves",        act |-> "StartWaves"]
               [] ev = "FutPendingIdle"     -> [ok |-> TRUE,  next |-> "Idle",                 act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                      act |-> "BetweenPolls"])
      [] p = "IdleAfterEmptyWave" ->
            (CASE ev = "FutReady"           -> [ok |-> TRUE,  next |-> "Done",                 act |-> "ReturnReady"]
               [] ev = "FutPendingWithKeys" -> [ok |-> TRUE,  next |-> "Idle",                 act |-> "YieldAndWake"]
               [] ev = "FutPendingIdle"     -> [ok |-> TRUE,  next |-> "Idle",                 act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                      act |-> "BetweenPolls"])
      [] p = "StartingWaves" ->
            (CASE ev = "WavesCollected"     -> [ok |-> TRUE,  next |-> "DispatchingFutPolled", act |-> "PollWaves"]
               [] ev = "WavesDrained"       -> [ok |-> TRUE,  next |-> "Idle",                 act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                      act |-> "BetweenPolls"])
      [] p = "DispatchingFresh" ->
            (CASE ev \in {"PollEntered", "WavesProgressed"} ->
                                               [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "PollWaves"]
               [] ev = "FutReady"           -> [ok |-> TRUE,  next |-> "Done",                      act |-> "ReturnReady"]
               [] ev = "FutPendingWithKeys" -> [ok |-> TRUE,  next |-> "SpawningWaves",             act |-> "SpawnWaves"]
               [] ev = "FutPendingIdle"     -> [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "ReturnPending"]
               [] ev = "WavesAllDoneNonEmpty" ->
                                               [ok |-> TRUE,  next |-> "Idle",                      act |-> "PollFut"]
               [] ev = "WavesAllDoneEmpty"  -> [ok |-> TRUE,  next |-> "IdleAfterEmptyWave",        act |-> "PollFut"]
               [] ev = "WavesPendingQuiet"  -> [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "PollFut"]
               [] ev = "WavesPendingEmptyOnly" ->
                                               [ok |-> TRUE,  next |-> "DispatchingAfterEmptyWave", act |-> "PollFut"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                           act |-> "BetweenPolls"])
      [] p = "DispatchingFutPolled" ->
            (CASE ev = "WavesProgressed"    -> [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "PollWaves"]
               [] ev = "WavesAllDoneNonEmpty" ->
                                               [ok |-> TRUE,  next |-> "Idle",                      act |-> "PollFut"]
               [] ev = "WavesAllDoneEmpty"  -> [ok |-> TRUE,  next |-> "IdleAfterEmptyWave",        act |-> "PollFut"]
               [] ev = "WavesPendingQuiet"  -> [ok |-> TRUE,  next |-> "DispatchingFutPolled",      act |-> "CheckPending"]
               [] ev = "WavesPendingEmptyOnly" ->
                                               [ok |-> TRUE,  next |-> "DispatchingAfterEmptyWave", act |-> "CheckPending"]
               [] ev = "PendingKeys"        -> [ok |-> TRUE,  next |-> "SpawningWaves",             act |-> "SpawnWaves"]
               [] ev = "NoPendingKeys"      -> [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                           act |-> "BetweenPolls"])
      [] p = "DispatchingAfterEmptyWave" ->
            (CASE ev = "FutReady"           -> [ok |-> TRUE,  next |-> "Done",                      act |-> "ReturnReady"]
               [] ev \in {"FutPendingWithKeys", "PendingKeys"} ->
                                               [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "YieldAndWake"]
               [] ev \in {"FutPendingIdle", "NoPendingKeys"} ->
                                               [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                           act |-> "BetweenPolls"])
      [] p = "SpawningWaves" ->
            (CASE ev = "WavesCollected"     -> [ok |-> TRUE,  next |-> "DispatchingFutPolled",      act |-> "PollWaves"]
               [] ev = "WavesDrained"       -> [ok |-> TRUE,  next |-> "DispatchingFresh",          act |-> "ReturnPending"]
               [] OTHER                     -> [ok |-> FALSE, next |-> p,                           act |-> "BetweenPolls"])
      [] OTHER ->
            [ok |-> FALSE, next |-> p, act |-> "BetweenPolls"]

HasPending == pendingKeys > 0 \/ stallsLeft > 0

Init ==
    /\ storageKind = "Idle"
    /\ phase = "Idle"
    /\ action = "BetweenPolls"
    /\ liveWaves = 0
    /\ waveTotalPos = FALSE
    /\ futStagesLeft \in 1..MaxFutStages
    /\ futWaiting = "None"
    /\ pendingKeys = 0
    /\ chainedBudget = MaxChainedKeys
    /\ extDrained = 0
    /\ stallsLeft \in 0..MaxEmptyStalls
    /\ loopSteps = 0
    /\ woken = TRUE
    /\ futArmed = FALSE
    /\ wavesArmed = FALSE
    /\ panicked = FALSE
    /\ sawEvent = "none"
    /\ bad = {}

\* ---- poll_run_with_dispatch entry ----
EnterPoll ==
    /\ action = "BetweenPolls"
    /\ storageKind # "Done"
    /\ woken
    /\ LET tr == RunDriverTransition(StoragePhase(storageKind), "PollEntered") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ loopSteps' = 0
    /\ woken' = FALSE
    \* The waker may differ from the previous poll(): nothing is armed yet.
    /\ futArmed' = FALSE
    /\ wavesArmed' = FALSE
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, futStagesLeft, futWaiting,
                   pendingKeys, chainedBudget, extDrained, stallsLeft, panicked, sawEvent>>

\* ---- RunDriverAction::PollFut ----
StepPollFut_Ready ==
    /\ action = "PollFut"
    /\ storageKind # "Done"
    /\ futStagesLeft = 0
    /\ futWaiting = "None"
    /\ LET tr == RunDriverTransition(phase, "FutReady") IN
       /\ bad' = IF tr.ok /\ tr.next = "Done" /\ tr.act = "ReturnReady"
                 THEN bad ELSE bad \union {"invalid_transition"}
       /\ storageKind' = "Done"
       /\ phase' = "Done"
       /\ action' = "BetweenPolls"
       /\ liveWaves' = 0
       /\ waveTotalPos' = FALSE
    /\ UNCHANGED <<futStagesLeft, futWaiting, pendingKeys, chainedBudget, extDrained,
                   stallsLeft, loopSteps, woken, panicked, sawEvent, futArmed, wavesArmed>>

StepPollFut_Pending ==
    /\ action = "PollFut"
    /\ storageKind # "Done"
    /\ ~(futStagesLeft = 0 /\ futWaiting = "None")
    /\ \/ \* Case A: fut queues a new key for its next stage and parks on it
          /\ futStagesLeft > 0
          /\ futWaiting = "None"
          /\ pendingKeys < 2
          /\ pendingKeys' = pendingKeys + 1
          /\ futStagesLeft' = futStagesLeft - 1
          /\ futWaiting' = "PendingKey"
          /\ LET tr == RunDriverTransition(phase, "FutPendingWithKeys") IN
             IF tr.act = "SpawnWaves" /\ (liveWaves >= MaxWaves \/ loopSteps >= MaxLoopSteps)
             THEN \* Model-only bound reached: yield cleanly with wakeup
                  /\ phase' = StoragePhase(storageKind)
                  /\ action' = "BetweenPolls"
                  /\ woken' = TRUE
                  /\ UNCHANGED bad
             ELSE /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
                  /\ phase' = tr.next
                  /\ action' = tr.act
                  /\ UNCHANGED woken
       \/ \* Case B: fut is already waiting (PendingKey / ActiveWave / ExternalDrain)
          /\ futWaiting # "None"
          /\ UNCHANGED <<pendingKeys, futStagesLeft, futWaiting>>
          /\ LET ev == IF HasPending THEN "FutPendingWithKeys" ELSE "FutPendingIdle"
                 tr == RunDriverTransition(phase, ev)
             IN
             IF tr.act = "SpawnWaves" /\ (liveWaves >= MaxWaves \/ loopSteps >= MaxLoopSteps)
             THEN /\ phase' = StoragePhase(storageKind)
                  /\ action' = "BetweenPolls"
                  /\ woken' = TRUE
                  /\ UNCHANGED bad
             ELSE /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
                  /\ phase' = tr.next
                  /\ action' = tr.act
                  /\ UNCHANGED woken
    /\ futArmed' = TRUE
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, chainedBudget, extDrained,
                   stallsLeft, loopSteps, panicked, sawEvent, wavesArmed>>

\* ---- RunDriverAction::StartWaves (flows through run_driver_transition!) ----
StepStartWaves_Collected ==
    /\ action = "StartWaves"
    /\ storageKind = "Idle"
    /\ HasPending
    /\ liveWaves = 0
    /\ \/ \* Collect real pending key into a new active wave
          /\ pendingKeys > 0
          /\ pendingKeys' = pendingKeys - 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ActiveWave" ELSE futWaiting
          /\ UNCHANGED <<extDrained, stallsLeft>>
       \/ \* Race: collect_pending created dispatch_once_boxed(), then another task
          \* drained the key before PollWaves polls it -> wave returns Ready(0)
          /\ pendingKeys > 0
          /\ extDrained < 2
          /\ pendingKeys' = pendingKeys - 1
          /\ extDrained' = extDrained + 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ExternalDrain" ELSE futWaiting
          /\ UNCHANGED stallsLeft
       \/ \* Collect phantom empty wave
          /\ pendingKeys = 0
          /\ stallsLeft > 0
          /\ stallsLeft' = stallsLeft - 1
          /\ UNCHANGED <<pendingKeys, extDrained, futWaiting>>
    /\ storageKind' = "Dispatching"
    /\ liveWaves' = 1
    /\ waveTotalPos' = FALSE
    /\ LET tr == RunDriverTransition(phase, "WavesCollected") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ wavesArmed' = FALSE
    /\ UNCHANGED <<futStagesLeft, chainedBudget, loopSteps, woken, panicked, sawEvent, futArmed>>

StepStartWaves_Drained ==
    /\ action = "StartWaves"
    /\ storageKind = "Idle"
    /\ HasPending
    \* Hostile race: concurrent task drained pending keys between has_pending() and collect_pending().
    /\ \/ /\ pendingKeys > 0
          /\ extDrained < 2
          /\ pendingKeys' = 0
          /\ extDrained' = extDrained + 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ExternalDrain" ELSE futWaiting
          /\ UNCHANGED stallsLeft
       \/ /\ pendingKeys = 0
          /\ stallsLeft > 0
          /\ stallsLeft' = stallsLeft - 1
          /\ UNCHANGED <<pendingKeys, extDrained, futWaiting>>
    /\ LET tr == RunDriverTransition(phase, "WavesDrained") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ sawEvent' = "start_drained"
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, futStagesLeft, chainedBudget,
                   loopSteps, woken, panicked, futArmed, wavesArmed>>

\* ---- RunDriverAction::SpawnWaves (flows through run_driver_transition!) ----
StepSpawnWaves_Collected ==
    /\ action = "SpawnWaves"
    /\ storageKind = "Dispatching"
    /\ HasPending
    /\ liveWaves < MaxWaves
    /\ loopSteps < MaxLoopSteps
    /\ loopSteps' = loopSteps + 1
    /\ \/ /\ pendingKeys > 0
          /\ pendingKeys' = pendingKeys - 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ActiveWave" ELSE futWaiting
          /\ UNCHANGED <<extDrained, stallsLeft>>
       \/ \* Race: spawn_pending_into created dispatch_once_boxed(), then another task
          \* drained the key before PollWaves polls it -> wave returns Ready(0)
          /\ pendingKeys > 0
          /\ extDrained < 2
          /\ pendingKeys' = pendingKeys - 1
          /\ extDrained' = extDrained + 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ExternalDrain" ELSE futWaiting
          /\ UNCHANGED stallsLeft
       \/ /\ pendingKeys = 0
          /\ stallsLeft > 0
          /\ stallsLeft' = stallsLeft - 1
          /\ UNCHANGED <<pendingKeys, extDrained, futWaiting>>
    /\ liveWaves' = liveWaves + 1
    /\ LET tr == RunDriverTransition(phase, "WavesCollected") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ wavesArmed' = FALSE
    /\ UNCHANGED <<storageKind, waveTotalPos, futStagesLeft, chainedBudget,
                   woken, panicked, sawEvent, futArmed>>

StepSpawnWaves_Drained ==
    /\ action = "SpawnWaves"
    /\ storageKind = "Dispatching"
    /\ HasPending
    \* Hostile race: concurrent task drained pending keys between has_pending() and spawn_pending_into().
    /\ \/ /\ pendingKeys > 0
          /\ extDrained < 2
          /\ pendingKeys' = 0
          /\ extDrained' = extDrained + 1
          /\ futWaiting' = IF futWaiting = "PendingKey" THEN "ExternalDrain" ELSE futWaiting
          /\ UNCHANGED stallsLeft
       \/ /\ pendingKeys = 0
          /\ stallsLeft > 0
          /\ stallsLeft' = stallsLeft - 1
          /\ UNCHANGED <<pendingKeys, extDrained, futWaiting>>
    /\ LET tr == RunDriverTransition(phase, "WavesDrained") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ sawEvent' = "spawn_drained"
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, futStagesLeft, chainedBudget,
                   loopSteps, woken, panicked, futArmed, wavesArmed>>

\* ---- RunDriverAction::PollWaves ----
StepPollWaves_AllDoneNonEmpty ==
    /\ action = "PollWaves"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 1
    /\ LET tr == RunDriverTransition(phase, "WavesAllDoneNonEmpty") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ storageKind' = "Idle"
       /\ liveWaves' = 0
       /\ waveTotalPos' = FALSE
       /\ phase' = tr.next
       /\ action' = tr.act
       /\ futWaiting' = IF futWaiting = "ActiveWave" THEN "None" ELSE futWaiting
    /\ wavesArmed' = TRUE
    /\ UNCHANGED <<futStagesLeft, pendingKeys, chainedBudget, extDrained, stallsLeft,
                   loopSteps, woken, panicked, sawEvent, futArmed>>

StepPollWaves_AllDoneEmpty ==
    /\ action = "PollWaves"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 1
    /\ ~waveTotalPos
    /\ futWaiting # "ActiveWave"
    /\ LET tr == RunDriverTransition(phase, "WavesAllDoneEmpty") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ storageKind' = "Idle"
       /\ liveWaves' = 0
       /\ waveTotalPos' = FALSE
       /\ phase' = tr.next
       /\ action' = tr.act
    /\ wavesArmed' = TRUE
    /\ UNCHANGED <<futStagesLeft, futWaiting, pendingKeys, chainedBudget, extDrained,
                   stallsLeft, loopSteps, woken, panicked, sawEvent, futArmed>>

StepPollWaves_Progressed ==
    /\ action = "PollWaves"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 2
    /\ loopSteps < MaxLoopSteps
    /\ LET tr == RunDriverTransition(phase, "WavesProgressed") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ liveWaves' = liveWaves - 1
       /\ waveTotalPos' = TRUE
       /\ phase' = tr.next
       /\ action' = tr.act
       /\ loopSteps' = loopSteps + 1
       /\ \/ \* The finished wave owned fut's key
             /\ futWaiting' = IF futWaiting = "ActiveWave" THEN "None" ELSE futWaiting
             /\ sawEvent' = "waves_progressed"
          \/ \* A sibling finished first; fut's own wave is still pending
             /\ futWaiting = "ActiveWave"
             /\ UNCHANGED futWaiting
             /\ sawEvent' = "sibling_progressed"
    /\ wavesArmed' = TRUE
    /\ UNCHANGED <<storageKind, futStagesLeft, pendingKeys, chainedBudget, extDrained,
                   stallsLeft, woken, panicked, futArmed>>

StepPollWaves_PendingEmptyOnly ==
    /\ action = "PollWaves"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 2
    /\ LET tr == RunDriverTransition(phase, "WavesPendingEmptyOnly") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ liveWaves' = liveWaves - 1
       /\ phase' = tr.next
       /\ action' = tr.act
       \* The still-pending siblings have the same side effects as in a quiet pass
       /\ \/ UNCHANGED <<futWaiting, pendingKeys, chainedBudget, woken, sawEvent>>
          \/ /\ chainedBudget > 0
             /\ pendingKeys = 0
             /\ pendingKeys' = 1
             /\ chainedBudget' = chainedBudget - 1
             /\ UNCHANGED <<futWaiting, woken, sawEvent>>
          \/ /\ futWaiting = "ActiveWave"
             /\ futWaiting' = "None"
             /\ woken' = TRUE
             /\ sawEvent' = "chunk_partial_with_empty"
             /\ UNCHANGED <<pendingKeys, chainedBudget>>
    /\ wavesArmed' = TRUE
    /\ UNCHANGED <<storageKind, waveTotalPos, futStagesLeft, extDrained, stallsLeft,
                   loopSteps, panicked, futArmed>>

StepPollWaves_PendingQuiet ==
    /\ action = "PollWaves"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 1
    /\ LET tr == RunDriverTransition(phase, "WavesPendingQuiet") IN
       /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
       /\ phase' = tr.next
       /\ action' = tr.act
       /\ \/ \* Quiet: nothing published, wave stays pending
             UNCHANGED <<futWaiting, pendingKeys, chainedBudget, woken, sawEvent>>
          \/ \* Re-entrant chained load inside active wave queues a downstream key
             /\ chainedBudget > 0
             /\ pendingKeys = 0
             /\ liveWaves < MaxWaves
             /\ pendingKeys' = 1
             /\ chainedBudget' = chainedBudget - 1
             /\ UNCHANGED <<futWaiting, woken, sawEvent>>
          \/ \* Chunked partial publish: chunk 0 resolves & wakes task, chunk 1 stays pending
             /\ futWaiting = "ActiveWave"
             /\ futWaiting' = "None"
             /\ woken' = TRUE
             /\ sawEvent' = "chunk_partial"
             /\ UNCHANGED <<pendingKeys, chainedBudget>>
    /\ wavesArmed' = TRUE
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, futStagesLeft, extDrained,
                   stallsLeft, loopSteps, panicked, futArmed>>

\* ---- RunDriverAction::CheckPending ----
StepCheckPending ==
    /\ action = "CheckPending"
    /\ LET ev == IF HasPending THEN "PendingKeys" ELSE "NoPendingKeys"
           tr == RunDriverTransition(phase, ev)
       IN
       IF tr.act = "SpawnWaves" /\ (liveWaves >= MaxWaves \/ loopSteps >= MaxLoopSteps)
       THEN \* Model-only bound reached: yield cleanly with wakeup
            /\ phase' = StoragePhase(storageKind)
            /\ action' = "BetweenPolls"
            /\ woken' = TRUE
            /\ UNCHANGED bad
       ELSE /\ bad' = IF tr.ok THEN bad ELSE bad \union {"invalid_transition"}
            /\ phase' = tr.next
            /\ action' = tr.act
            /\ UNCHANGED woken
    /\ UNCHANGED <<storageKind, liveWaves, waveTotalPos, futStagesLeft, futWaiting,
                   pendingKeys, chainedBudget, extDrained, stallsLeft, loopSteps,
                   panicked, sawEvent, futArmed, wavesArmed>>

\* ---- RunDriverAction::YieldAndWake ----
StepYieldAndWake ==
    /\ action = "YieldAndWake"
    /\ action' = "BetweenPolls"
    /\ woken' = TRUE
    /\ sawEvent' = "yield_and_wake"
    /\ UNCHANGED <<storageKind, phase, liveWaves, waveTotalPos, futStagesLeft,
                   futWaiting, pendingKeys, chainedBudget, extDrained, stallsLeft,
                   loopSteps, panicked, bad, futArmed, wavesArmed>>

\* ---- RunDriverAction::ReturnPending ----
StepReturnPending ==
    /\ action = "ReturnPending"
    /\ action' = "BetweenPolls"
    /\ UNCHANGED <<storageKind, phase, liveWaves, waveTotalPos, futStagesLeft,
                   futWaiting, pendingKeys, chainedBudget, extDrained, stallsLeft,
                   loopSteps, woken, panicked, sawEvent, bad, futArmed, wavesArmed>>

\* ---- Hostile environment actions ----
AsyncActiveWaveWakes ==
    /\ action = "BetweenPolls"
    /\ storageKind = "Dispatching"
    /\ liveWaves >= 1
    /\ ~woken
    /\ woken' = TRUE
    /\ UNCHANGED <<storageKind, phase, action, liveWaves, waveTotalPos, futStagesLeft,
                   futWaiting, pendingKeys, chainedBudget, extDrained, stallsLeft,
                   loopSteps, panicked, sawEvent, bad, futArmed, wavesArmed>>

ExternalDrainerSettles ==
    /\ extDrained > 0
    /\ extDrained' = extDrained - 1
    /\ futWaiting' = IF futWaiting = "ExternalDrain" /\ extDrained = 1
                     THEN "None" ELSE futWaiting
    /\ woken' = TRUE
    /\ UNCHANGED <<storageKind, phase, action, liveWaves, waveTotalPos, futStagesLeft,
                   pendingKeys, chainedBudget, stallsLeft, loopSteps, panicked,
                   sawEvent, bad, futArmed, wavesArmed>>

\* Caught panic inside PollFut, PollWaves, StartWaves, SpawnWaves, or CheckPending:
\* move-out-before-poll leaves storage_slot = Done and drops all active waves.
CaughtPanicUnwinds ==
    /\ action \in {"PollFut", "PollWaves", "StartWaves", "SpawnWaves", "CheckPending"}
    /\ storageKind # "Done"
    /\ ~panicked
    /\ panicked' = TRUE
    /\ storageKind' = "Done"
    /\ phase' = "Done"
    /\ action' = "BetweenPolls"
    /\ liveWaves' = 0
    /\ waveTotalPos' = FALSE
    /\ UNCHANGED <<futStagesLeft, futWaiting, pendingKeys, chainedBudget, extDrained,
                   stallsLeft, loopSteps, woken, sawEvent, bad, futArmed, wavesArmed>>

Terminated ==
    /\ storageKind = "Done"
    /\ action = "BetweenPolls"
    /\ UNCHANGED vars

Next ==
    \/ EnterPoll
    \/ StepPollFut_Ready
    \/ StepPollFut_Pending
    \/ StepStartWaves_Collected
    \/ StepStartWaves_Drained
    \/ StepSpawnWaves_Collected
    \/ StepSpawnWaves_Drained
    \/ StepPollWaves_AllDoneNonEmpty
    \/ StepPollWaves_AllDoneEmpty
    \/ StepPollWaves_Progressed
    \/ StepPollWaves_PendingEmptyOnly
    \/ StepPollWaves_PendingQuiet
    \/ StepCheckPending
    \/ StepYieldAndWake
    \/ StepReturnPending
    \/ AsyncActiveWaveWakes
    \/ ExternalDrainerSettles
    \/ CaughtPanicUnwinds
    \/ Terminated

Fairness ==
    /\ WF_vars(EnterPoll)
    /\ WF_vars(StepPollFut_Ready)
    /\ WF_vars(StepPollFut_Pending)
    /\ WF_vars(StepStartWaves_Collected)
    /\ WF_vars(StepSpawnWaves_Collected)
    \* Waves finish eventually, but nothing promises they finish non-empty.
    /\ SF_vars(StepPollWaves_AllDoneNonEmpty \/ StepPollWaves_AllDoneEmpty)
    /\ WF_vars(StepPollWaves_PendingQuiet)
    /\ WF_vars(StepCheckPending)
    /\ WF_vars(StepYieldAndWake)
    /\ WF_vars(StepReturnPending)
    /\ SF_vars(AsyncActiveWaveWakes)
    /\ SF_vars(ExternalDrainerSettles)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
    /\ storageKind \in {"Idle", "Dispatching", "Done"}
    /\ phase \in {"Idle", "IdleAfterEmptyWave", "StartingWaves",
                  "DispatchingFresh", "DispatchingFutPolled",
                  "DispatchingAfterEmptyWave", "SpawningWaves", "Done"}
    /\ action \in {"BetweenPolls", "PollFut", "PollWaves", "StartWaves",
                   "SpawnWaves", "CheckPending", "YieldAndWake", "ReturnPending"}
    /\ liveWaves \in 0..MaxWaves
    /\ {woken, futArmed, wavesArmed, panicked} \subseteq BOOLEAN

NoInvalidTransition == "invalid_transition" \notin bad

\* Every step keeps RunStorage aligned with RunDriverPhase, and every
\* between-poll boundary normalizes phase to RunStorage::phase().
StorageMatchesPhase ==
    /\ StorageMatches(storageKind, phase)
    /\ (action \in {"BetweenPolls", "YieldAndWake", "ReturnPending"}) =>
         (phase = StoragePhase(storageKind))

StorageWavesConsistent ==
    /\ (storageKind = "Dispatching") <=> (liveWaves >= 1)
    /\ (storageKind # "Dispatching") => (liveWaves = 0)

PanicLeavesCompletedAndDisposed ==
    panicked => (storageKind = "Done" /\ phase = "Done" /\ liveWaves = 0 /\ action = "BetweenPolls")

\* Whenever poll() returned Poll::Pending and the task has not been woken since:
\*   - `fut` and every live wave hold the waker of the latest poll();
\*   - no real key is left queued (its owner would sleep with nobody dispatching it);
\*   - whatever `fut` waits on still exists, and `fut` is not already runnable.
NeverParkedWithoutWakeup ==
    (action = "BetweenPolls" /\ storageKind # "Done" /\ ~woken) =>
        /\ futArmed
        /\ (liveWaves >= 1) => wavesArmed
        /\ pendingKeys = 0
        /\ \/ futWaiting = "ActiveWave" /\ liveWaves >= 1
           \/ futWaiting = "ExternalDrain" /\ extDrained >= 1

\* Liveness: every run_with_dispatch call eventually finishes (normally or via unwind).
EventuallyDone == <>(storageKind = "Done")

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; every probe MUST be violated)
ProbeStartWavesDrained        == sawEvent # "start_drained"
ProbeSpawnWavesDrained        == sawEvent # "spawn_drained"
ProbeChunkPartialPublish      == sawEvent # "chunk_partial"
ProbeChunkPartialWithEmpty    == sawEvent # "chunk_partial_with_empty"
ProbeSiblingProgressed        == sawEvent # "sibling_progressed"
ProbeWavesProgressed          == sawEvent # "waves_progressed"
ProbeYieldAndWake             == sawEvent # "yield_and_wake"
ProbeIdleAfterEmptyWave       == phase # "IdleAfterEmptyWave"
ProbeStartingWaves            == phase # "StartingWaves"
ProbeSpawningWaves            == phase # "SpawningWaves"
ProbeDispatchingAfterEmptyFut == ~(phase = "DispatchingAfterEmptyWave" /\ action = "PollFut")
ProbeDispatchingAfterEmptyChk == ~(phase = "DispatchingAfterEmptyWave" /\ action = "CheckPending")
ProbeDispatchingFutPolled     == phase # "DispatchingFutPolled"
ProbeDispatchingFresh         == phase # "DispatchingFresh"
ProbeCaughtPanic              == ~panicked
ProbeCompletedNormally        == ~(storageKind = "Done" /\ ~panicked)
=============================================================================
