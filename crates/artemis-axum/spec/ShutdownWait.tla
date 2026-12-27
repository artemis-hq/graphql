---------------------------- MODULE ShutdownWait ----------------------------
\* `StreamShutdown::poll_triggered` (src/shutdown.rs; until PR #208 the
\* `ShutdownWait` future, whose name the module keeps): what a WebSocket
\* connection, an SSE body and a multipart body poll, before parking, to
\* notice `Shutdown::trigger`. It is an
\* atomic fast path (until B11 an `AtomicBool`; since, the phase tag of
\* the drain tracker's packed `DrainState` word, whose compare-and-swap out
\* of `Running` is `trigger`'s store) plus a lazily created, boxed
\* `tokio::sync::futures::OwnedNotified`, re-polled only when the task's
\* waker changed (`last_waker.will_wake`). The race to check is the
\* classic one: `trigger` (store, then `notify_waiters`) running between
\* the poll's load of the flag and its registration with `Notify`.
\*
\* `Notify` is modelled after tokio 1.x `notify.rs`: `notify_waiters`
\* increments a call counter and wakes every registered waiter under the
\* waiter lock; a `Notified` captures the counter when it is created and
\* completes on its first poll if the counter moved since, else registers
\* its waker (a later poll replaces the waker). A woken waker wakes the
\* task only if it is the task's current waker: the runtime (hyper for an
\* SSE body) may poll with a new waker, and the old one is then stale.
\*
\* One poll is one step per line of `poll_triggered` (P3 is
\* `register_waiter`'s; a waker change goes through `reregister_waiter`,
\* which stores `last_waker`, a local of the task, before the double check
\* rather than after), so `trigger`'s
\* two steps interleave with every point of it. The task is polled when
\* woken, and also spuriously or with a new waker at any time.
EXTENDS Naturals

CONSTANTS MaxSwitch   \* times the runtime polls with a new waker

VARIABLES
    triggered,  \* ShutdownInner.state is out of `Running`
    calls,      \* Notify's notify_waiters call counter
    trig,       \* trigger(): "idle" | "stored" | "done"
    nf,         \* our OwnedNotified: "none" | "init" | "waiting" | "done"
    snap,       \* the counter it captured
    nfWaker,    \* the waker it registered ("A" | "B" | "none")
    lastWaker,  \* RegisteredShutdown.last_waker
    cur,        \* the task's current waker
    switches,
    pc,         \* the poll: "idle" (not polling) or the next line
    woken,      \* the task was woken (will be polled)
    ready       \* poll returned Ready

vars == <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, pc, woken, ready>>

Init ==
    /\ triggered = FALSE /\ calls = 0 /\ trig = "idle"
    /\ nf = "none" /\ snap = 0 /\ nfWaker = "none" /\ lastWaker = "none"
    /\ cur = "A" /\ switches = 0
    /\ pc = "start" /\ woken = FALSE /\ ready = FALSE

\* Shutdown::trigger: `triggered.store(true)`, then `notify_waiters()`.
Store ==
    /\ trig = "idle"
    /\ triggered' = TRUE /\ trig' = "stored"
    /\ UNCHANGED <<calls, nf, snap, nfWaker, lastWaker, cur, switches, pc, woken, ready>>
NotifyWaiters ==
    /\ trig = "stored"
    /\ calls' = calls + 1 /\ trig' = "done"
    /\ IF nf = "waiting"
       THEN /\ nf' = "done"
            /\ woken' = (woken \/ nfWaker = cur)
       ELSE UNCHANGED <<nf, woken>>
    /\ UNCHANGED <<triggered, snap, nfWaker, lastWaker, cur, switches, pc, ready>>

Ret(r) == /\ pc' = "idle" /\ ready' = r
Go(p) == /\ pc' = p /\ UNCHANGED ready

\* StreamShutdown::poll_triggered, line by line.
P1 == \* fast path: `triggered.load`
    /\ pc = "start"
    /\ IF triggered THEN Ret(TRUE) ELSE Go("fast")
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, woken>>
P2 == \* registered on this waker already: Pending
    /\ pc = "fast"
    /\ IF nf /= "none" /\ lastWaker = cur THEN Ret(FALSE) ELSE Go("create")
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, woken>>
P3 == \* `get_or_insert_with(notified_owned)`
    /\ pc = "create"
    /\ IF nf = "none" THEN nf' = "init" /\ snap' = calls ELSE UNCHANGED <<nf, snap>>
    /\ pc' = "pollN"
    /\ UNCHANGED <<triggered, calls, trig, nfWaker, lastWaker, cur, switches, woken, ready>>
\* Notified::poll with the current waker.
PollN(next) ==
    \/ /\ nf = "init" /\ calls /= snap
       /\ nf' = "done" /\ pc' = "readyN" /\ UNCHANGED nfWaker
    \/ /\ nf \in {"init", "waiting"} /\ ~(nf = "init" /\ calls /= snap)
       /\ nf' = "waiting" /\ nfWaker' = cur /\ pc' = next
    \/ /\ nf = "done" /\ pc' = "readyN" /\ UNCHANGED <<nf, nfWaker>>
P4 ==
    /\ pc = "pollN"
    /\ PollN("double")
    /\ UNCHANGED <<triggered, calls, trig, snap, lastWaker, cur, switches, woken, ready>>
P5 == \* Notified was ready: trigger, or a spurious wake (re-arm and poll)
    /\ pc = "readyN"
    /\ IF triggered THEN /\ Ret(TRUE) /\ UNCHANGED <<nf, snap>>
       ELSE /\ nf' = "init" /\ snap' = calls /\ pc' = "rearm" /\ UNCHANGED ready
    /\ UNCHANGED <<triggered, calls, trig, nfWaker, lastWaker, cur, switches, woken>>
P5b ==
    /\ pc = "rearm"
    /\ PollN("double")
    /\ UNCHANGED <<triggered, calls, trig, snap, lastWaker, cur, switches, woken, ready>>
P6 == \* double check after registering
    /\ pc = "double"
    /\ IF triggered THEN Ret(TRUE) ELSE Go("last")
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, woken>>
P7 ==
    /\ pc = "last"
    /\ lastWaker' = cur /\ Ret(FALSE)
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, cur, switches, woken>>

Poll == P1 \/ P2 \/ P3 \/ P4 \/ P5 \/ P5b \/ P6 \/ P7

\* The runtime polls the woken task.
Run ==
    /\ pc = "idle" /\ ~ready /\ woken
    /\ woken' = FALSE /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, ready>>
\* A spurious poll, or one with a new waker (the old one goes stale).
Spurious ==
    /\ pc = "idle" /\ ~ready
    /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, cur, switches, woken, ready>>
Switch ==
    /\ pc = "idle" /\ ~ready /\ switches < MaxSwitch
    /\ cur' = (IF cur = "A" THEN "B" ELSE "A")
    /\ switches' = switches + 1
    /\ pc' = "start"
    /\ UNCHANGED <<triggered, calls, trig, nf, snap, nfWaker, lastWaker, woken, ready>>
Done == ready /\ UNCHANGED vars

Next == Store \/ NotifyWaiters \/ Poll \/ Run \/ Spurious \/ Switch \/ Done

Spec == Init /\ [][Next]_vars
        /\ WF_vars(NotifyWaiters) /\ WF_vars(Poll) /\ WF_vars(Run)

\* Ready only after a trigger.
ReadyOnlyAfterTrigger == ready => triggered
\* No lost wake-up: once triggered, the waiting connection notices,
\* without relying on spurious polls (Spurious and Switch are not fair).
Noticed == triggered ~> ready

ProbeFastPath == ~(ready /\ nf = "none")
ProbeViaNotify == ~(ready /\ nf = "done")
ProbeRaceInWindow == ~(trig = "done" /\ nf = "init" /\ calls /= snap)
ProbeParkedRegistered == ~(pc = "idle" /\ ~ready /\ nf = "waiting" /\ lastWaker = cur)
\* After the runtime changed the waker, the parked future is registered with
\* the new one. (Parked with a stale registration is unreachable: a new waker
\* only ever arrives with a poll, and that poll re-registers.)
ProbeReRegistered == ~(switches > 0 /\ pc = "idle" /\ ~ready /\ nf = "waiting" /\ nfWaker = cur)
=============================================================================
