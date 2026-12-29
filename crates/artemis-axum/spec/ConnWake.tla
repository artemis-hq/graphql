------------------------------ MODULE ConnWake ------------------------------
\* Model of `ConnWake` (`TaskSlot`, `TaskSlotEvent`, `TaskSlotEffect`,
\* `task_slot_transition`, `set_task`, `wake_task`, `close_task`, `push_ready`,
\* `drain_ready`, `clear_ready`) in `crates/artemis-axum/src/ws/connection.rs`.
\*
\* `WsOpTable.tla` covers the operation slot table, per-slot `OpWaker` queuing,
\* and ABA stale-waker handling. This model covers the lock-drop discipline of
\* `ConnWake::task` and `ConnWake::ready_ops`:
\*   - Every `TaskSlot` transition runs synchronously under `taskLock` via
\*     `task_slot_transition`, returning a `TaskSlotEffect` (`None`,
\*     `DropWaker(w)`, or `Wake(w)`).
\*   - The caller releases `taskLock` BEFORE executing `TaskSlotEffect`, so
\*     user `Waker::wake` and `Waker::drop` code may synchronously re-enter
\*     `ConnWake` (`wake_by_ref`, `OpWaker::wake_by_ref` -> `push_ready`,
\*     `set_task`, `close_task`) without self-deadlocking or nesting locks.
\*     `Registered` holds an `Arc<Waker>`, so `Wake(w)` takes a handle under
\*     the lock without running user `Waker::clone` code.
\*   - `has_ready` is updated only while holding `ready_ops` (`readyLock`), so
\*     `hasReady <=> (readyOps # {})` holds whenever `readyLock = "none"`.
\*
\* `Plant = "wakeLocked"` re-introduces the original `wake_task` bug (calling
\* `waker.wake_by_ref()` while holding `taskLock`: `ConnWakePlantWakeLocked.cfg`).
\* `Plant = "dropLocked"` re-introduces the original `set_task` bug (dropping
\* the displaced waker while holding `taskLock`: `ConnWakePlantDropLocked.cfg`).
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxWakers, MaxCalls, MaxDepth, Plant

Threads == {"conn", "waker"}
Wakers == 1..MaxWakers
Slots == {1, 2}

VARIABLES
    taskLock,   \* "none" | t \in Threads
    taskSlot,   \* [tag : {"unregistered", "registered", "closed"}, w : 0..MaxWakers]
    readyLock,  \* "none" | t \in Threads
    readyOps,   \* SUBSET Slots
    hasReady,   \* BOOLEAN
    readable,   \* BOOLEAN
    stack,      \* [Threads -> Seq([pc, arg, fx])]
    calls       \* model bound on top-level calls

vars == <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable, stack, calls>>

SlotUnreg      == [tag |-> "unregistered", w |-> 0]
SlotReg(w)     == [tag |-> "registered", w |-> w]
SlotClosed     == [tag |-> "closed", w |-> 0]

FxNone         == [tag |-> "none", w |-> 0]
FxDrop(w)      == [tag |-> "drop", w |-> w]
FxWake(w)      == [tag |-> "wake", w |-> w]

Frame(pc, arg, fx) == [pc |-> pc, arg |-> arg, fx |-> fx]
Active(t)          == stack[t] # <<>>
Top(t)             == stack[t][Len(stack[t])]
SetTop(t, fr)      == [stack EXCEPT ![t][Len(stack[t])] = fr]
Pop(t)             == [stack EXCEPT ![t] = SubSeq(stack[t], 1, Len(stack[t]) - 1)]

-----------------------------------------------------------------------------
\* Pure transition table mirroring `task_slot_transition` in `ws/connection.rs`
\* (pinned across all 9 pairs by `task_slot_transition_table_matches_model`).
TaskSlotTransition(slot, evTag, evW) ==
    CASE slot.tag = "unregistered" /\ evTag = "set"   -> [next |-> SlotReg(evW), fx |-> FxNone]
      [] slot.tag = "unregistered" /\ evTag = "wake"  -> [next |-> SlotUnreg,    fx |-> FxNone]
      [] slot.tag = "unregistered" /\ evTag = "close" -> [next |-> SlotClosed,   fx |-> FxNone]
      [] slot.tag = "registered"   /\ evTag = "set"   -> [next |-> SlotReg(evW), fx |-> FxDrop(slot.w)]
      [] slot.tag = "registered"   /\ evTag = "wake"  -> [next |-> slot,         fx |-> FxWake(slot.w)]
      [] slot.tag = "registered"   /\ evTag = "close" -> [next |-> SlotClosed,   fx |-> FxDrop(slot.w)]
      [] slot.tag = "closed"       /\ evTag = "set"   -> [next |-> SlotClosed,   fx |-> FxDrop(evW)]
      [] slot.tag = "closed"       /\ evTag = "wake"  -> [next |-> SlotClosed,   fx |-> FxNone]
      [] slot.tag = "closed"       /\ evTag = "close" -> [next |-> SlotClosed,   fx |-> FxNone]

Init ==
    /\ taskLock = "none"
    /\ taskSlot = SlotUnreg
    /\ readyLock = "none"
    /\ readyOps = {}
    /\ hasReady = FALSE
    /\ readable = TRUE
    /\ stack = [t \in Threads |-> <<>>]
    /\ calls = 0

-----------------------------------------------------------------------------
\* Top-level calls from `Connection` ("conn") and external wakers ("waker").

CallSetTask(w) ==
    /\ ~Active("conn") /\ calls < MaxCalls
    /\ stack' = [stack EXCEPT !["conn"] = <<Frame("task_set", w, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable>>

CallCloseTask ==
    /\ ~Active("conn") /\ calls < MaxCalls
    /\ stack' = [stack EXCEPT !["conn"] = <<Frame("task_close", 0, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable>>

CallDrainReady ==
    /\ ~Active("conn") /\ calls < MaxCalls
    /\ stack' = [stack EXCEPT !["conn"] = <<Frame("drain_check", 0, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable>>

CallClearReady ==
    /\ ~Active("conn") /\ calls < MaxCalls
    /\ stack' = [stack EXCEPT !["conn"] = <<Frame("clear_lock", 0, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable>>

CallReadWake ==
    /\ ~Active("waker") /\ calls < MaxCalls
    /\ readable' = TRUE
    /\ stack' = [stack EXCEPT !["waker"] = <<Frame("task_wake", 0, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady>>

CallOpWake(s) ==
    /\ ~Active("waker") /\ calls < MaxCalls
    /\ stack' = [stack EXCEPT !["waker"] = <<Frame("push_lock", s, FxNone)>>]
    /\ calls' = calls + 1
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable>>

-----------------------------------------------------------------------------
\* Steps inside `ConnWake::apply_task_event`.

EventTagOf(pc) ==
    CASE pc = "task_set"   -> "set"
      [] pc = "task_wake"  -> "wake"
      [] pc = "task_close" -> "close"

\* Acquire `taskLock`, run pure `TaskSlotTransition`, and either release before
\* executing the effect (fixed) or run the effect under lock (planted bugs).
TaskLock(t) ==
    /\ Active(t) /\ Top(t).pc \in {"task_set", "task_wake", "task_close"}
    /\ taskLock = "none"
    /\ LET evTag == EventTagOf(Top(t).pc)
           res   == TaskSlotTransition(taskSlot, evTag, Top(t).arg)
           fx    == res.fx
           keepLocked ==
               \/ (Plant = "wakeLocked" /\ fx.tag = "wake")
               \/ (Plant = "dropLocked" /\ fx.tag = "drop" /\ evTag = "set")
       IN /\ taskLock' = t
          /\ taskSlot' = res.next
          /\ stack' = SetTop(t, Frame(IF keepLocked THEN "fx_locked" ELSE "task_unlock", 0, fx))
    /\ UNCHANGED <<readyLock, readyOps, hasReady, readable, calls>>

\* Release `taskLock` before executing any `TaskSlotEffect`.
TaskUnlock(t) ==
    /\ Active(t) /\ Top(t).pc = "task_unlock"
    /\ taskLock = t
    /\ taskLock' = "none"
    /\ LET fx == Top(t).fx
       IN stack' = IF fx.tag = "none"
                   THEN Pop(t)
                   ELSE SetTop(t, Frame("fx_unlocked", 0, fx))
    /\ UNCHANGED <<taskSlot, readyLock, readyOps, hasReady, readable, calls>>

\* Execute `TaskSlotEffect` (`Wake(w)` or `DropWaker(w)`). User code may return
\* cleanly or synchronously re-enter `ConnWake` (bounded by `MaxDepth`).
RunFxFinish(t) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"}
    /\ IF Top(t).pc = "fx_locked" THEN taskLock' = "none" ELSE UNCHANGED taskLock
    /\ stack' = Pop(t)
    /\ UNCHANGED <<taskSlot, readyLock, readyOps, hasReady, readable, calls>>

ReenterFrame(t, newFr) ==
    LET cur == Top(t)
        after == IF cur.pc = "fx_locked"
                 THEN Frame("fx_locked_done", 0, FxNone)
                 ELSE Frame("fx_unlocked_done", 0, FxNone)
    IN stack' = [stack EXCEPT ![t] = Append([stack[t] EXCEPT ![Len(stack[t])] = after], newFr)]

RunFxReenterReadWake(t) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"}
    /\ Len(stack[t]) < MaxDepth
    /\ readable' = TRUE
    /\ ReenterFrame(t, Frame("task_wake", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, calls>>

RunFxReenterOpWake(t, s) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"}
    /\ Len(stack[t]) < MaxDepth
    /\ ReenterFrame(t, Frame("push_lock", s, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable, calls>>

RunFxReenterSetTask(t, w) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"}
    /\ Len(stack[t]) < MaxDepth
    /\ ReenterFrame(t, Frame("task_set", w, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable, calls>>

RunFxReenterCloseTask(t) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"}
    /\ Len(stack[t]) < MaxDepth
    /\ ReenterFrame(t, Frame("task_close", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable, calls>>

RunFxReturn(t) ==
    /\ Active(t) /\ Top(t).pc \in {"fx_unlocked_done", "fx_locked_done"}
    /\ IF Top(t).pc = "fx_locked_done" THEN taskLock' = "none" ELSE UNCHANGED taskLock
    /\ stack' = Pop(t)
    /\ UNCHANGED <<taskSlot, readyLock, readyOps, hasReady, readable, calls>>

-----------------------------------------------------------------------------
\* Steps inside `push_ready`, `drain_ready`, and `clear_ready`.
\* `has_ready` is mutated ONLY while holding `readyLock`.

PushLock(t) ==
    /\ Active(t) /\ Top(t).pc = "push_lock"
    /\ readyLock = "none"
    /\ readyLock' = t
    /\ readyOps' = readyOps \cup {Top(t).arg}
    /\ hasReady' = TRUE
    /\ stack' = SetTop(t, Frame("push_unlock", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readable, calls>>

PushUnlock(t) ==
    /\ Active(t) /\ Top(t).pc = "push_unlock"
    /\ readyLock = t
    /\ readyLock' = "none"
    /\ stack' = SetTop(t, Frame("task_wake", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readyOps, hasReady, readable, calls>>

DrainCheck(t) ==
    /\ Active(t) /\ Top(t).pc = "drain_check"
    /\ IF hasReady
       THEN stack' = SetTop(t, Frame("drain_lock", 0, FxNone))
       ELSE stack' = Pop(t)
    /\ UNCHANGED <<taskLock, taskSlot, readyLock, readyOps, hasReady, readable, calls>>

DrainLock(t) ==
    /\ Active(t) /\ Top(t).pc = "drain_lock"
    /\ readyLock = "none"
    /\ readyLock' = t
    /\ readyOps' = {}
    /\ hasReady' = FALSE
    /\ stack' = SetTop(t, Frame("ready_unlock", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readable, calls>>

ClearLock(t) ==
    /\ Active(t) /\ Top(t).pc = "clear_lock"
    /\ readyLock = "none"
    /\ readyLock' = t
    /\ readyOps' = {}
    /\ hasReady' = FALSE
    /\ stack' = SetTop(t, Frame("ready_unlock", 0, FxNone))
    /\ UNCHANGED <<taskLock, taskSlot, readable, calls>>

ReadyUnlock(t) ==
    /\ Active(t) /\ Top(t).pc = "ready_unlock"
    /\ readyLock = t
    /\ readyLock' = "none"
    /\ stack' = Pop(t)
    /\ UNCHANGED <<taskLock, taskSlot, readyOps, hasReady, readable, calls>>

-----------------------------------------------------------------------------
Step(t) ==
    \/ TaskLock(t) \/ TaskUnlock(t)
    \/ RunFxFinish(t) \/ RunFxReenterReadWake(t)
    \/ (\E s \in Slots : RunFxReenterOpWake(t, s))
    \/ (\E w \in Wakers : RunFxReenterSetTask(t, w))
    \/ RunFxReenterCloseTask(t) \/ RunFxReturn(t)
    \/ PushLock(t) \/ PushUnlock(t)
    \/ DrainCheck(t) \/ DrainLock(t)
    \/ ClearLock(t) \/ ReadyUnlock(t)

\* A quiet state is allowed to stutter (not a deadlock).
Done == (\A t \in Threads : ~Active(t)) /\ UNCHANGED vars

Next ==
    \/ (\E w \in Wakers : CallSetTask(w))
    \/ CallCloseTask
    \/ CallDrainReady
    \/ CallClearReady
    \/ CallReadWake
    \/ (\E s \in Slots : CallOpWake(s))
    \/ (\E t \in Threads : Step(t))
    \/ Done

Spec == Init /\ [][Next]_vars /\ \A t \in Threads : SF_vars(Step(t))

-----------------------------------------------------------------------------
\* Invariants & properties

TypeOK ==
    /\ taskLock \in Threads \cup {"none"}
    /\ taskSlot.tag \in {"unregistered", "registered", "closed"}
    /\ taskSlot.w \in 0..MaxWakers
    /\ (taskSlot.tag = "registered") = (taskSlot.w # 0)
    /\ readyLock \in Threads \cup {"none"}
    /\ readyOps \subseteq Slots
    /\ hasReady \in BOOLEAN
    /\ readable \in BOOLEAN
    /\ calls \in 0..MaxCalls

\* No thread waits for a lock it already holds.
NoSelfDeadlock ==
    \A t \in Threads :
        /\ ~(taskLock = t /\ Active(t) /\ Top(t).pc \in {"task_set", "task_wake", "task_close"})
        /\ ~(readyLock = t /\ Active(t) /\ Top(t).pc \in {"push_lock", "drain_lock", "clear_lock"})

\* User Waker::wake never executes while holding any ConnWake lock.
NoWakeUnderLock ==
    \A t \in Threads :
        (Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"} /\ Top(t).fx.tag = "wake")
            => (taskLock # t /\ readyLock # t)

\* User Waker::drop never executes while holding any ConnWake lock.
NoDropUnderLock ==
    \A t \in Threads :
        (Active(t) /\ Top(t).pc \in {"fx_unlocked", "fx_locked"} /\ Top(t).fx.tag = "drop")
            => (taskLock # t /\ readyLock # t)

\* No thread ever holds both `taskLock` and `readyLock` at the same time.
NoLockNesting ==
    \A t \in Threads : ~(taskLock = t /\ readyLock = t)

\* Whenever `ready_ops` is unlocked, `has_ready` matches `!ready_ops.is_empty()`.
ReadyFlagMatchesQueue ==
    (readyLock = "none") => (hasReady = (readyOps # {}))

\* `TaskSlot::Closed` is terminal.
ClosedIsTerminal ==
    [][taskSlot.tag = "closed" => taskSlot'.tag = "closed"]_vars

\* Every call returns (liveness).
CallsReturn == \A t \in Threads : Active(t) ~> ~Active(t)

\* Reachability probes (each must be reported violated).
ProbeChainOfReentry      == \A t \in Threads : Len(stack[t]) < 3
ProbeNestedReentry       == \A t \in Threads : Len(stack[t]) < 2
ProbeContended           == ~(taskLock = "conn" /\ Active("waker") /\ Top("waker").pc = "task_wake")
ProbeLateSetInClosed     == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "task_set" /\ taskSlot.tag = "closed")
ProbeClosedReleasedWaker == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "fx_unlocked" /\ Top(t).fx.tag = "drop" /\ taskSlot.tag = "closed")
ProbeDisplacedWaker      == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "fx_unlocked" /\ Top(t).fx.tag = "drop" /\ taskSlot.tag = "registered")
ProbeWakeRan             == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "fx_unlocked" /\ Top(t).fx.tag = "wake")
ProbePushAndDrain        == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "drain_lock" /\ readyOps # {})
ProbeClearReady          == ~(\E t \in Threads : Active(t) /\ Top(t).pc = "clear_lock" /\ readyOps # {})
=============================================================================
