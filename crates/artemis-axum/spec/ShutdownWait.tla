---------------------------- MODULE ShutdownWait ----------------------------
\* `StreamShutdown` (`src/shutdown.rs`: `None`, `ArmedUnregistered`,
\* `ArmedRegistered`, `Draining`, `AlreadyTriggered`) and its
\* `poll_triggered` / `register_waiter` / `reregister_waiter` / `release_wait`
\* / `release_all` protocol against `Shutdown::trigger` (CAS out of `Running`,
\* then `trigger_notify.notify_waiters()`) and tokio 1.x `Notify`.
\*
\* Models BOTH slow paths distinctly as written in `src/shutdown.rs`:
\* - `register_waiter` (`ArmedUnregistered -> ArmedRegistered`): allocates
\*   `OwnedNotified` (capturing `calls`), polls/re-arms, performs `SeqCst`
\*   double-check (`poll_and_rearm`), THEN stores `last_waker` and transitions
\*   to `ArmedRegistered`.
\* - `reregister_waiter` (`ArmedRegistered` on waker change): polls/re-arms
\*   existing `OwnedNotified` with the new waker, stores `last_waker` (whose
\*   drop of the old waker may itself call `Shutdown::trigger`, tested by
\*   `trigger_during_poll_waker_transition_returns_ready`), THEN performs the
\*   `SeqCst` double-check.
\*
\* The runtime may poll spuriously or with a new waker at any time.
\*
\* `PRegRearm` / `PReregRearm` mirror the code's re-arm loop but are never
\* enabled here: only `trigger` notifies `trigger_notify`, so a ready
\* `Notified` always finds `triggered`. The unit tests reach the loop with an
\* injected `notify_one` permit.
EXTENDS Naturals

CONSTANTS MaxSwitch   \* times the runtime polls with a new waker

VARIABLES
    triggered,     \* ShutdownInner.state is out of `Running`
    calls,         \* Notify's notify_waiters call counter
    trig,          \* trigger(): "idle" | "stored" | "done"
    ss,            \* StreamShutdown: "uninit" | "armedUnreg" | "armedReg" | "draining" | "already" | "none"
    guardHeld,     \* StreamGuard currently held by StreamShutdown
    nf,            \* OwnedNotified: "none" | "init" | "waiting" | "done"
    snap,          \* the counter it captured
    nfWaker,       \* the waker registered in Notify ("A" | "B" | "none")
    lastWaker,     \* RegisteredShutdown.last_waker ("A" | "B" | "none")
    cur,           \* the task's current waker ("A" | "B")
    switches,      \* waker switch count (0..MaxSwitch)
    pc,            \* poll PC
    woken,         \* the task was woken by Notify
    ready,         \* poll_triggered returned TRUE
    wakerDropTrig  \* helper flag: old waker Drop triggered shutdown inside reregister_waiter

vars == <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
          lastWaker, cur, switches, pc, woken, ready, wakerDropTrig>>

TypeOK ==
    /\ triggered \in BOOLEAN
    /\ calls \in 0..1
    /\ trig \in {"idle", "stored", "done"}
    /\ ss \in {"uninit", "armedUnreg", "armedReg", "draining", "already", "none"}
    /\ guardHeld \in BOOLEAN
    /\ nf \in {"none", "init", "waiting", "done"}
    /\ snap \in 0..1
    /\ nfWaker \in {"A", "B", "none"}
    /\ lastWaker \in {"A", "B", "none"}
    /\ cur \in {"A", "B"}
    /\ switches \in 0..MaxSwitch
    /\ pc \in {"idle", "start", "regCreate", "regPollN", "regReadyN", "regRearm",
               "regDouble", "regStore", "reregPollN", "reregReadyN", "reregRearm",
               "reregLast", "reregDouble"}
    /\ woken \in BOOLEAN
    /\ ready \in BOOLEAN
    /\ wakerDropTrig \in BOOLEAN

Init ==
    /\ triggered = FALSE /\ calls = 0 /\ trig = "idle"
    /\ ss = "uninit" /\ guardHeld = FALSE
    /\ nf = "none" /\ snap = 0 /\ nfWaker = "none" /\ lastWaker = "none"
    /\ cur = "A" /\ switches = 0
    /\ pc = "idle" /\ woken = FALSE /\ ready = FALSE /\ wakerDropTrig = FALSE

\* StreamShutdown::from_shutdown(Some(&shutdown)) (`src/shutdown.rs`)
OpenStream ==
    /\ ss = "uninit"
    /\ IF ~triggered THEN
           /\ ss' = "armedUnreg"
           /\ guardHeld' = TRUE
       ELSE
           /\ ss' = "already"
           /\ guardHeld' = FALSE
    /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

\* Shutdown::trigger: atomic CAS out of `Running`, then `notify_waiters()`.
Store ==
    /\ trig = "idle"
    /\ triggered' = TRUE /\ trig' = "stored"
    /\ UNCHANGED <<calls, ss, guardHeld, nf, snap, nfWaker,
                   lastWaker, cur, switches, pc, woken, ready, wakerDropTrig>>

NotifyWaiters ==
    /\ trig = "stored"
    /\ calls' = calls + 1 /\ trig' = "done"
    /\ IF nf = "waiting"
       THEN /\ nf' = "done"
            /\ woken' = (woken \/ nfWaker = cur)
       ELSE UNCHANGED <<nf, woken>>
    /\ UNCHANGED <<triggered, ss, guardHeld, snap, nfWaker,
                   lastWaker, cur, switches, pc, ready, wakerDropTrig>>

Ret(r) == /\ pc' = "idle" /\ ready' = r
Go(p) == /\ pc' = p /\ UNCHANGED ready

\* Notified::poll(cx) helper
PollN(readyPc, nextPc) ==
    \/ /\ nf = "init" /\ calls /= snap
       /\ nf' = "done" /\ pc' = readyPc /\ UNCHANGED nfWaker
    \/ /\ nf \in {"init", "waiting"} /\ ~(nf = "init" /\ calls /= snap)
       /\ nf' = "waiting" /\ nfWaker' = cur /\ pc' = nextPc
    \/ /\ nf = "done" /\ pc' = readyPc /\ UNCHANGED <<nf, nfWaker>>

\* ---------------------------------------------------------------------------
\* StreamShutdown::poll_triggered (`src/shutdown.rs`)
\* ---------------------------------------------------------------------------
PStart ==
    /\ pc = "start"
    /\ CASE ss = "already" ->
            /\ Ret(TRUE)
            /\ UNCHANGED <<nf, snap, nfWaker, lastWaker>>
         [] ss \in {"none", "draining"} ->
            /\ Ret(FALSE)
            /\ UNCHANGED <<nf, snap, nfWaker, lastWaker>>
         [] ss = "armedUnreg" ->
            /\ IF triggered THEN Ret(TRUE) ELSE Go("regCreate")
            /\ UNCHANGED <<nf, snap, nfWaker, lastWaker>>
         [] ss = "armedReg" ->
            /\ IF triggered THEN Ret(TRUE)
               ELSE IF lastWaker = cur THEN Ret(FALSE)
               ELSE Go("reregPollN")
            /\ UNCHANGED <<nf, snap, nfWaker, lastWaker>>
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, cur, switches, woken, wakerDropTrig>>

\* register_waiter (`src/shutdown.rs`) + poll_and_rearm
PRegCreate ==
    /\ pc = "regCreate"
    /\ nf' = "init" /\ snap' = calls /\ pc' = "regPollN"
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nfWaker,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

PRegPollN ==
    /\ pc = "regPollN"
    /\ PollN("regReadyN", "regDouble")
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, snap,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

PRegReadyN ==
    /\ pc = "regReadyN"
    /\ IF triggered THEN
           /\ Ret(TRUE)
           \* poll_and_rearm returns Err(()), dropping the local Box<OwnedNotified>
           /\ nf' = "none" /\ nfWaker' = "none" /\ UNCHANGED snap
       ELSE
           /\ nf' = "init" /\ snap' = calls /\ pc' = "regRearm"
           /\ UNCHANGED <<nfWaker, ready>>
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld,
                   lastWaker, cur, switches, woken, wakerDropTrig>>

PRegRearm ==
    /\ pc = "regRearm"
    /\ PollN("regReadyN", "regDouble")
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, snap,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

PRegDouble ==
    /\ pc = "regDouble"
    /\ IF triggered THEN
           /\ Ret(TRUE)
           /\ nf' = "none" /\ nfWaker' = "none"
       ELSE
           /\ Go("regStore")
           /\ UNCHANGED <<nf, nfWaker>>
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, snap,
                   lastWaker, cur, switches, woken, wakerDropTrig>>

PRegStore ==
    /\ pc = "regStore"
    /\ ss' = "armedReg"
    /\ lastWaker' = cur
    /\ Ret(FALSE)
    /\ UNCHANGED <<triggered, calls, trig, guardHeld, nf, snap, nfWaker,
                   cur, switches, woken, wakerDropTrig>>

\* reregister_waiter (`src/shutdown.rs`)
PReregPollN ==
    /\ pc = "reregPollN"
    /\ PollN("reregReadyN", "reregLast")
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, snap,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

PReregReadyN ==
    /\ pc = "reregReadyN"
    /\ IF triggered THEN
           /\ Ret(TRUE)
           /\ UNCHANGED <<nf, snap>>
       ELSE
           /\ nf' = "init" /\ snap' = calls /\ pc' = "reregRearm"
           /\ UNCHANGED ready
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nfWaker,
                   lastWaker, cur, switches, woken, wakerDropTrig>>

PReregRearm ==
    /\ pc = "reregRearm"
    /\ PollN("reregReadyN", "reregLast")
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, snap,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

\* `reg.last_waker.clone_from(cx.waker())` — dropping old waker may itself call trigger()
PReregLastNormal ==
    /\ pc = "reregLast"
    /\ lastWaker' = cur
    /\ Go("reregDouble")
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
                   cur, switches, woken, wakerDropTrig>>

PReregLastWakerDropTriggers ==
    /\ pc = "reregLast"
    /\ trig = "idle"
    /\ lastWaker' = cur
    /\ triggered' = TRUE /\ trig' = "stored"
    /\ wakerDropTrig' = TRUE
    /\ Go("reregDouble")
    /\ UNCHANGED <<calls, ss, guardHeld, nf, snap, nfWaker,
                   cur, switches, woken>>

PReregDouble ==
    /\ pc = "reregDouble"
    /\ Ret(triggered)
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
                   lastWaker, cur, switches, woken, wakerDropTrig>>

Poll ==
    \/ PStart
    \/ PRegCreate \/ PRegPollN \/ PRegReadyN \/ PRegRearm \/ PRegDouble \/ PRegStore
    \/ PReregPollN \/ PReregReadyN \/ PReregRearm
    \/ PReregLastNormal \/ PReregLastWakerDropTriggers \/ PReregDouble

\* release_wait() after observing ready (`src/shutdown.rs`)
ReleaseWait ==
    /\ pc = "idle" /\ ready
    /\ ss \in {"armedUnreg", "armedReg", "already"}
    /\ ss' = IF ss \in {"armedUnreg", "armedReg"} THEN "draining" ELSE "none"
    /\ nf' = "none" /\ nfWaker' = "none" /\ lastWaker' = "none"
    /\ UNCHANGED <<triggered, calls, trig, guardHeld, snap, cur, switches,
                   pc, woken, ready, wakerDropTrig>>

\* release_all() / Drop after draining (`src/shutdown.rs`)
ReleaseAll ==
    /\ pc = "idle" /\ ss = "draining"
    /\ ss' = "none" /\ guardHeld' = FALSE
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker,
                   lastWaker, cur, switches, pc, woken, ready, wakerDropTrig>>

\* The runtime polls the woken task.
Run ==
    /\ pc = "idle" /\ ss \in {"armedUnreg", "armedReg", "already"} /\ ~ready /\ woken
    /\ woken' = FALSE /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
                   lastWaker, cur, switches, ready, wakerDropTrig>>

\* A spurious poll, or one with a new waker (the old one goes stale).
Spurious ==
    /\ pc = "idle" /\ ss \in {"armedUnreg", "armedReg"} /\ ~ready
    /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
                   lastWaker, cur, switches, woken, ready, wakerDropTrig>>

Switch ==
    /\ pc = "idle" /\ ss \in {"armedUnreg", "armedReg"} /\ ~ready /\ switches < MaxSwitch
    /\ cur' = (IF cur = "A" THEN "B" ELSE "A")
    /\ switches' = switches + 1
    /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, ss, guardHeld, nf, snap, nfWaker,
                   lastWaker, woken, ready, wakerDropTrig>>

Done == ss = "none" /\ trig = "done" /\ UNCHANGED vars

Next ==
    \/ OpenStream
    \/ Store
    \/ NotifyWaiters
    \/ Poll
    \/ ReleaseWait
    \/ ReleaseAll
    \/ Run
    \/ Spurious
    \/ Switch
    \/ Done

Spec == Init /\ [][Next]_vars
        /\ WF_vars(NotifyWaiters)
        /\ WF_vars(Poll)
        /\ WF_vars(Run)
        /\ WF_vars(ReleaseWait)
        /\ WF_vars(ReleaseAll)

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------
\* Ready only after a trigger.
ReadyOnlyAfterTrigger == ready => triggered

\* When parked in ArmedRegistered, `last_waker` never leads `notified`.
RegisteredWakerConsistent ==
    (pc = "idle" /\ ~ready /\ ss = "armedReg")
        => (nf /= "none" /\ nfWaker = lastWaker)

\* Once in Draining or None, no Notify waiter remains registered.
DrainingReleasesWaiter ==
    (ss \in {"draining", "none"}) => (nf = "none")

\* StreamGuard is held iff StreamShutdown is in an armed or draining variant.
GuardMatchesVariant ==
    guardHeld <=> (ss \in {"armedUnreg", "armedReg", "draining"})

\* ---------------------------------------------------------------------------
\* Temporal property
\* ---------------------------------------------------------------------------
\* No lost wake-up: once triggered, an opened stream notices shutdown
\* without relying on spurious polls or waker switches.
Noticed == (triggered /\ ss /= "uninit") ~> ready

\* ---------------------------------------------------------------------------
\* Reachability probes (every probe must be REACHABLE)
\* ---------------------------------------------------------------------------
ProbeFastPath == ~(ready /\ ss = "armedUnreg" /\ nf = "none")
ProbeViaNotify == ~(ready /\ ss = "armedReg" /\ nf = "done")
ProbeRaceInWindow == ~(trig = "done" /\ nf = "init" /\ calls /= snap)
ProbeParkedRegistered == ~(pc = "idle" /\ ~ready /\ ss = "armedReg" /\ nf = "waiting" /\ lastWaker = cur)
ProbeReRegistered == ~(switches > 0 /\ pc = "idle" /\ ~ready /\ ss = "armedReg" /\ nf = "waiting" /\ nfWaker = cur)
ProbeWakerDropTriggersInRereg == ~(pc = "idle" /\ ready /\ wakerDropTrig)
ProbeReleaseWaitToDraining == ~(ss = "draining" /\ guardHeld /\ nf = "none")
ProbeAlreadyTriggered == ~(ss = "already" /\ ready /\ ~guardHeld)
=============================================================================
