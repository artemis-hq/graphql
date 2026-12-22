----------------------------- MODULE WakerDrop -----------------------------
\* Model of what happens to a `Waker` that leaves a batch's waiter list
\* (`BatchInner` in `src/slot.rs`). `BatchWaiters.tla` covers which entry is
\* registered when; this model covers the drop of the displaced waker, which
\* is user code: it may be the last reference to a task, and dropping that
\* task drops the futures it owns. When one of them waits on the same batch,
\* its `Drop` calls `Batch::unregister` and locks `Batch::state` again.
\*
\* Every future starts registered. `owns[f]` is the future owned by the task
\* behind f's registered waker (0 = none). Ownership is acyclic, so chains of
\* nested drops are covered. A thread's call stack is a sequence of frames;
\* the lock is not re-entrant.
\*
\* `Plant = "dropLocked"` re-introduces the fixed bug: the displaced waker is
\* dropped before the guard (`WakerDropPlantDropLocked.cfg`).
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS N, Plant

Futures == 1..N
Threads == {"task", "publisher"}

VARIABLES
    lock,   \* holder of Batch::state: "none" | a thread
    reg,    \* futures with an entry in BatchInner::waiters
    owns,   \* per future: future owned by its registered waker's task, or 0
    held,   \* futures still held by the caller's own code (not by a waker)
    stack,  \* per thread: Seq([pc, f, out]); `out` = futures owned by the
            \* wakers this frame displaced and must drop
    calls   \* model bound on top-level calls

vars == <<lock, reg, owns, held, stack, calls>>

Owned == {owns[f] : f \in Futures} \ {0}

Init ==
    /\ lock = "none"
    /\ reg = Futures
    /\ owns \in {o \in [Futures -> 0..N] :
                    /\ \A f \in Futures : o[f] = 0 \/ o[f] > f
                    /\ \A f, g \in Futures : (f # g /\ o[f] # 0) => o[f] # o[g]}
    /\ held = Futures \ {owns[f] : f \in Futures}
    /\ stack = [t \in Threads |-> <<>>]
    /\ calls = 0

Frame(pc, f)  == [pc |-> pc, f |-> f, out |-> {}]
Top(t)        == stack[t][Len(stack[t])]
Active(t)     == stack[t] # <<>>
SetTop(t, fr) == [stack EXCEPT ![t][Len(stack[t])] = fr]

\* The caller drops a future, or polls it again with a new waker that owns
\* nothing (`Waiter::park` replacing the stored waker).
Call(f, op) ==
    /\ ~Active("task") /\ f \in held /\ calls < N
    /\ stack' = [stack EXCEPT !["task"] = <<Frame(op, f)>>]
    /\ held' = IF op = "drop" THEN held \ {f} ELSE held
    /\ calls' = calls + 1
    /\ UNCHANGED <<lock, reg, owns>>

\* The dispatch publishes: `take_all`, then wake (and so drop) every waker.
Publish ==
    /\ ~Active("publisher") /\ reg # {}
    /\ stack' = [stack EXCEPT !["publisher"] = <<Frame("take", 0)>>]
    /\ UNCHANGED <<lock, reg, owns, held, calls>>

\* Lock and update the list. The displaced wakers move into the frame.
Locked(t) ==
    /\ Active(t) /\ Top(t).pc \in {"drop", "repoll", "take"}
    /\ lock = "none"
    /\ lock' = t
    /\ LET fr == Top(t)
           out == IF fr.pc = "take" THEN reg ELSE {fr.f} \cap reg
       IN /\ stack' = SetTop(t, [pc |-> IF Plant = "dropLocked" /\ fr.pc # "take"
                                          THEN "dropLocked" ELSE "unlock",
                                 f |-> fr.f,
                                 out |-> {owns[g] : g \in out} \ {0}])
          /\ owns' = [g \in Futures |-> IF g \in out THEN 0 ELSE owns[g]]
          /\ reg' = IF fr.pc = "repoll" THEN reg \cup {fr.f} ELSE reg \ out
    /\ UNCHANGED <<held, calls>>

Unlock(t) ==
    /\ Active(t) /\ Top(t).pc = "unlock"
    /\ lock' = "none"
    /\ stack' = SetTop(t, [Top(t) EXCEPT !.pc = "release"])
    /\ UNCHANGED <<reg, owns, held, calls>>

\* Drop a displaced waker: its task drops the future it owns, a nested call.
DropWaker(t) ==
    /\ Active(t) /\ Top(t).pc \in {"release", "dropLocked"} /\ Top(t).out # {}
    /\ \E g \in Top(t).out :
        stack' = [stack EXCEPT ![t] =
            Append([stack[t] EXCEPT ![Len(stack[t])].out = Top(t).out \ {g}],
                   Frame("drop", g))]
    /\ UNCHANGED <<lock, reg, owns, held, calls>>

Return(t) ==
    /\ Active(t) /\ Top(t).pc \in {"release", "dropLocked"} /\ Top(t).out = {}
    /\ lock' = IF Top(t).pc = "dropLocked" THEN "none" ELSE lock
    /\ stack' = [stack EXCEPT ![t] = SubSeq(stack[t], 1, Len(stack[t]) - 1)]
    /\ UNCHANGED <<reg, owns, held, calls>>

Step(t) == Locked(t) \/ Unlock(t) \/ DropWaker(t) \/ Return(t)

\* A finished state is allowed to stutter.
Done == (\A t \in Threads : ~Active(t)) /\ UNCHANGED vars

Next ==
    \/ Publish \/ Done
    \/ \E f \in Futures, op \in {"drop", "repoll"} : Call(f, op)
    \/ \E t \in Threads : Step(t)

Spec == Init /\ [][Next]_vars /\ \A t \in Threads : SF_vars(Step(t))

---------------------------------------------------------------------------
TypeOK ==
    /\ lock \in Threads \cup {"none"}
    /\ reg \subseteq Futures
    /\ held \subseteq Futures

\* No thread waits for the lock it already holds.
NoSelfDeadlock ==
    \A t \in Threads : ~(lock = t /\ Active(t) /\ Top(t).pc \in {"drop", "repoll", "take"})

\* User code (a waker's drop) never runs inside the critical section.
NoWakerDropUnderLock ==
    \A t \in Threads : (lock = t) => (Active(t) /\ Top(t).pc = "unlock")

\* Every drop, poll and publish returns.
CallsReturn == \A t \in Threads : Active(t) ~> ~Active(t)

\* Probes (each must be reported violated: proves reachability).
ProbeChainOfDrops == \A t \in Threads : Len(stack[t]) < 3
ProbeNestedDrop   == \A t \in Threads : Len(stack[t]) < 2
ProbeContended    ==
    ~(lock = "publisher" /\ Active("task") /\ Top("task").pc = "drop")
ProbeAllGone      == ~(reg = {} /\ held = {} /\ \A t \in Threads : ~Active(t))
=============================================================================
