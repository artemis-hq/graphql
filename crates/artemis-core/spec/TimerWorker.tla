---------------------------- MODULE TimerWorker ----------------------------
\* Model of the worker thread behind the built-in `std` timer
\* (`StdTimer` in `src/timeout.rs`): who starts it, what happens when it
\* cannot be started, and whether a user waker can take it down.
\* `Timeout.tla` covers one `StdSleep` in detail and assumes this worker is
\* alive; this model checks that assumption.
\*
\* `WorkerTransition(p, ev)` (6 pairs) mirrors `worker_transition` row by row.
\*
\* `StdTimer::arm` checks the worker phase, spawns, and inserts the entry in
\* one critical section on `StdTimer::inner`, so `Arm` is one step here.
\* Popping expired entries is a second critical section; each `wake()` runs
\* outside the lock, so it is its own step.
\*
\* `Plant` re-introduces a fixed bug (each has a `TimerWorkerPlant*.cfg`):
\*   "uncaughtWake"    - `wake()` runs without `catch_unwind`
\*   "ignoredSpawnErr" - a failed spawn is discarded and never retried
EXTENDS Naturals, FiniteSets

CONSTANTS Sleeps, Plant

VARIABLES
    phase,    \* StdTimerInner::worker: "Stopped" | "Running"
    thread,   \* the OS thread itself: "none" | "alive" | "dead"
    sleep,    \* per StdSleep: "idle" | "armed" (in entries) | "popped" (in the
              \* worker's expired batch) | "woken" | "failed" (poll panicked
              \* loudly) | "dropped"
    expired,  \* per StdSleep: its deadline has passed
    hostile   \* per StdSleep: its waker panics in `wake()`

vars == <<phase, thread, sleep, expired, hostile>>

Phases == {"Stopped", "Running"}
Events == {"Arm", "SpawnOk", "SpawnErr"}

WorkerTransition(p, ev) ==
    CASE p = "Stopped" /\ ev = "Arm"      -> [ph |-> "Stopped", act |-> "Spawn"]
      [] p = "Stopped" /\ ev = "SpawnOk"  -> [ph |-> "Running", act |-> "Insert"]
      [] p = "Stopped" /\ ev = "SpawnErr" -> [ph |-> "Stopped", act |-> "Fail"]
      [] p = "Running" /\ ev \in Events   -> [ph |-> "Running", act |-> "Insert"]

Init ==
    /\ phase = "Stopped"
    /\ thread = "none"
    /\ sleep = [s \in Sleeps |-> "idle"]
    /\ expired = [s \in Sleeps |-> FALSE]
    /\ hostile \in [Sleeps -> BOOLEAN]

Popped == {s \in Sleeps : sleep[s] = "popped"}
Due    == {s \in Sleeps : sleep[s] = "armed" /\ expired[s]}

\* First poll of a StdSleep while a worker is recorded as running.
ArmRunning(s) ==
    /\ sleep[s] = "idle"
    /\ WorkerTransition(phase, "Arm").act = "Insert"
    /\ sleep' = [sleep EXCEPT ![s] = "armed"]
    /\ UNCHANGED <<phase, thread, expired, hostile>>

\* First poll with no worker: spawn it (the environment picks the result).
\* A failed poll panics after the lock is released and inserts nothing.
ArmSpawn(s, ev) ==
    /\ sleep[s] = "idle"
    /\ WorkerTransition(phase, "Arm").act = "Spawn"
    /\ LET r == WorkerTransition("Stopped", ev)
           ignored == ev = "SpawnErr" /\ Plant = "ignoredSpawnErr"
       IN /\ phase' = IF ignored THEN "Running" ELSE r.ph
          /\ sleep' = [sleep EXCEPT ![s] =
                          IF r.act = "Insert" \/ ignored THEN "armed" ELSE "failed"]
    /\ thread' = IF ev = "SpawnOk" THEN "alive" ELSE thread
    /\ UNCHANGED <<expired, hostile>>

\* The caller caught the panic and polls the same StdSleep again.
Repoll(s) ==
    /\ sleep[s] = "failed"
    /\ sleep' = [sleep EXCEPT ![s] = "idle"]
    /\ UNCHANGED <<phase, thread, expired, hostile>>

Expire(s) ==
    /\ sleep[s] = "armed" /\ ~expired[s]
    /\ expired' = [expired EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<phase, thread, sleep, hostile>>

\* `StdTimer::run`: pop every due entry under the lock.
Pop ==
    /\ thread = "alive" /\ Popped = {} /\ Due # {}
    /\ sleep' = [s \in Sleeps |-> IF s \in Due THEN "popped" ELSE sleep[s]]
    /\ UNCHANGED <<phase, thread, expired, hostile>>

\* `StdTimerSlot::fire`: wake one popped sleep, outside the lock.
Wake(s) ==
    /\ thread = "alive" /\ sleep[s] = "popped"
    /\ sleep' = [sleep EXCEPT ![s] = "woken"]
    /\ thread' = IF hostile[s] /\ Plant = "uncaughtWake" THEN "dead" ELSE thread
    /\ UNCHANGED <<phase, expired, hostile>>

Drop(s) ==
    /\ sleep[s] # "dropped"
    /\ sleep' = [sleep EXCEPT ![s] = "dropped"]
    /\ UNCHANGED <<phase, thread, expired, hostile>>

\* A finished state is allowed to stutter.
Done == (\A s \in Sleeps : sleep[s] = "dropped") /\ UNCHANGED vars

Next ==
    \/ Pop \/ Done
    \/ \E s \in Sleeps :
        \/ ArmRunning(s) \/ ArmSpawn(s, "SpawnOk") \/ ArmSpawn(s, "SpawnErr")
        \/ Repoll(s) \/ Expire(s) \/ Wake(s) \/ Drop(s)

\* Time passes and a live worker keeps running. Nothing guarantees that a
\* spawn succeeds, or that anybody polls or drops a sleep.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Pop)
    /\ \A s \in Sleeps : WF_vars(Expire(s)) /\ WF_vars(Wake(s))

---------------------------------------------------------------------------
TypeOK ==
    /\ phase \in Phases
    /\ thread \in {"none", "alive", "dead"}
    /\ sleep \in [Sleeps -> {"idle", "armed", "popped", "woken", "failed", "dropped"}]
    /\ expired \in [Sleeps -> BOOLEAN]
    /\ hostile \in [Sleeps -> BOOLEAN]

\* The recorded phase never lies about the thread.
PhaseMatchesThread == (phase = "Running") <=> (thread = "alive")

\* A sleep that returned `Pending` always has a live worker to wake it.
PendingHasWorker ==
    \A s \in Sleeps : sleep[s] \in {"armed", "popped"} => thread = "alive"

\* Every armed sleep is woken, unless its owner drops it.
ArmedIsWoken ==
    \A s \in Sleeps : (sleep[s] = "armed") ~> (sleep[s] \in {"woken", "dropped"})

\* Probes (each must be reported violated: proves reachability).
ProbeSpawnedAfterFailure ==
    ~(\E s, t \in Sleeps : s # t /\ sleep[s] = "failed" /\ sleep[t] = "armed")
ProbeWokenAfterHostile ==
    ~(\E s, t \in Sleeps : s # t /\ sleep[s] = "woken" /\ hostile[s]
                            /\ sleep[t] = "woken" /\ ~hostile[t])
ProbeBatchOfTwo == Cardinality(Popped) < 2
ProbeFailed     == \A s \in Sleeps : sleep[s] # "failed"
=============================================================================
