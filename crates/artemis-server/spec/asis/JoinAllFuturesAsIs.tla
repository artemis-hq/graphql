------------------------ MODULE JoinAllFuturesAsIs -------------------------
\* As-is TLA+ model of the two multi-future join combinators in
\* crates/artemis-server BEFORE the explicit-state refactor:
\*   - `JoinAllSum` (`crates/artemis-server/src/context.rs:282-310`), spawned by
\*     `RequestScope::dispatch` (`context.rs:322-359`) when >= 2 loaders are pending
\*   - `JoinAll` (`crates/artemis-server/src/entity.rs:150-200`), spawned by
\*     `EntityAsyncFn`, `EntityTryAsyncFn`, and `BorrowingEntityAsyncFn`
\*     (`entity.rs:88-95, 136-146, 275-282`) when >= 2 representations are resolved
\*
\* Kept as evidence of confirmed bugs:
\*   1. `JoinAllSumNoDoubleCompletion` (`context.rs:290-309`):
\*      No explicit `Running | Completed` state; after returning `Poll::Ready(total)`,
\*      all entries in `self.futs` are `None`, so re-polling sees `pending == false`
\*      and silently returns `Poll::Ready(self.total)` a second time.
\*   2. `JoinAllSumPanicDropsSiblings` & `NoRepollPanickedChild` (`context.rs:293-303`):
\*      Polls `fut.as_mut().poll(cx)` in place without moving `self.futs` out first.
\*      A caught panic leaves sibling `DispatchFuture`/`DispatchGuard`s alive instead
\*      of dropping them immediately during unwind, and a subsequent poll re-polls
\*      the panicked child future.
\*   3. `JoinAllSumNoTotalOverflow` (`context.rs:297`):
\*      Uses unchecked `this.total += n` instead of `saturating_add`.
\*   4. `JoinAllPanicDropsSiblings`, `NoRepollPanickedChild`, `CompletedFreesStorage`
\*      (`entity.rs:150-200`):
\*      Polls `Slot::Pending(fut)` in place without moving `self.slots` out first.
\*      A caught panic leaves sibling pending futures and already-resolved values
\*      alive instead of dropping them during unwind, and a subsequent poll re-polls
\*      the panicked future. On normal completion, replaces slots with `Slot::Taken`
\*      in place rather than transitioning to `Completed` and freeing the `Vec`.
EXTENDS Naturals

CONSTANTS MaxPolls

Slots == {1, 2}
Kinds == {"JoinAllSum", "JoinAll"}
SlotStates == {"Pending", "None", "Ready", "Taken"}
ChildStatuses == {"Waiting", "Ready", "Panicking", "Panicked", "Dropped"}
Totals == {"0", "1", "MAX", "OVERFLOW"}

VARIABLES
    kind,               \* "JoinAllSum" | "JoinAll"
    slotState,          \* [Slots -> SlotStates] (`futs[i]` or `slots[i]`)
    childStatus,        \* [Slots -> ChildStatuses] (environment future state)
    total,              \* Totals (`JoinAllSum.total`, context.rs:284)
    pollIdx,            \* 0 = idle, 1..2 = inside loop at slot, 3 = post-loop
    sawPending,         \* local `pending: bool` inside poll (context.rs:292, entity.rs:176)
    storageAllocated,   \* whether `self.futs` / `self.slots` Vec is still allocated
    completions,        \* number of times poll returned Poll::Ready
    trapped,            \* whether poll panicked on post-completion trap (entity.rs:195)
    caughtPanic,        \* whether a child panic unwound out of poll and was caught
    repolledPanicked,   \* whether a child that already panicked was polled again
    droppedOuter,       \* whether caller dropped the outer future
    preReadyStart,      \* probe witness: EntityTryAsyncFn started with a Slot::Ready
    polls               \* model-only bound on total poll() invocations

vars == <<kind, slotState, childStatus, total, pollIdx, sawPending,
          storageAllocated, completions, trapped, caughtPanic,
          repolledPanicked, droppedOuter, preReadyStart, polls>>

AddUnchecked(cur, inc) ==
    CASE cur = "OVERFLOW" -> "OVERFLOW"
      [] cur = "0" -> inc
      [] cur = "1" /\ inc = "1" -> "1"
      [] cur = "1" /\ inc = "MAX" -> "OVERFLOW"
      [] cur = "MAX" /\ inc \in {"1", "MAX"} -> "OVERFLOW"
      [] OTHER -> cur

TypeOK ==
    /\ kind \in Kinds
    /\ slotState \in [Slots -> SlotStates]
    /\ childStatus \in [Slots -> ChildStatuses]
    /\ total \in Totals
    /\ pollIdx \in 0..3
    /\ sawPending \in BOOLEAN
    /\ storageAllocated \in BOOLEAN
    /\ completions \in 0..MaxPolls
    /\ trapped \in BOOLEAN
    /\ caughtPanic \in BOOLEAN
    /\ repolledPanicked \in BOOLEAN
    /\ droppedOuter \in BOOLEAN
    /\ preReadyStart \in BOOLEAN
    /\ polls \in 0..MaxPolls

Init ==
    /\ kind \in Kinds
    /\ IF kind = "JoinAllSum"
       THEN /\ slotState = [i \in Slots |-> "Pending"]
            /\ childStatus \in [Slots -> {"Waiting", "Ready", "Panicking"}]
            /\ preReadyStart = FALSE
       ELSE \* EntityAsyncFn / BorrowingEntityAsyncFn start all Pending;
            \* EntityTryAsyncFn (entity.rs:138-141) may start with Slot::Ready(Err(_)).
            /\ slotState \in [Slots -> {"Pending", "Ready"}]
            /\ childStatus \in [Slots -> {"Waiting", "Ready", "Panicking", "Dropped"}]
            /\ \A i \in Slots :
                   IF slotState[i] = "Pending"
                   THEN childStatus[i] \in {"Waiting", "Ready", "Panicking"}
                   ELSE childStatus[i] = "Dropped"
            /\ preReadyStart = (\E i \in Slots : slotState[i] = "Ready")
    /\ total = "0"
    /\ pollIdx = 0
    /\ sawPending = FALSE
    /\ storageAllocated = TRUE
    /\ completions = 0
    /\ trapped = FALSE
    /\ caughtPanic = FALSE
    /\ repolledPanicked = FALSE
    /\ droppedOuter = FALSE
    /\ polls = 0

\* Hostile environment: a waiting child future becomes Ready (or will panic) between polls.
ChildBecomesReady(i) ==
    /\ pollIdx = 0
    /\ ~droppedOuter
    /\ childStatus[i] = "Waiting"
    /\ childStatus' = [childStatus EXCEPT ![i] = "Ready"]
    /\ UNCHANGED <<kind, slotState, total, pollIdx, sawPending,
                   storageAllocated, completions, trapped, caughtPanic,
                   repolledPanicked, droppedOuter, preReadyStart, polls>>

\* Caller invokes Future::poll (context.rs:290, entity.rs:173).
\* Neither future has a top-level Completed guard!
EnterPoll ==
    /\ pollIdx = 0
    /\ ~droppedOuter
    /\ ~trapped
    /\ polls < MaxPolls
    /\ pollIdx' = 1
    /\ sawPending' = FALSE
    /\ polls' = polls + 1
    /\ UNCHANGED <<kind, slotState, childStatus, total, storageAllocated,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, preReadyStart>>

\* Inside poll loop: slot i is NOT Pending -> skip (context.rs:294, entity.rs:178).
PollSlotSkip(i) ==
    /\ pollIdx = i
    /\ slotState[i] /= "Pending"
    /\ pollIdx' = i + 1
    /\ UNCHANGED <<kind, slotState, childStatus, total, sawPending,
                   storageAllocated, completions, trapped, caughtPanic,
                   repolledPanicked, droppedOuter, preReadyStart, polls>>

\* Inside poll loop: slot i is Pending and child returns Poll::Pending
\* (context.rs:300, entity.rs:182).
PollSlotPending(i) ==
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] = "Waiting"
    /\ sawPending' = TRUE
    /\ pollIdx' = i + 1
    /\ UNCHANGED <<kind, slotState, childStatus, total, storageAllocated,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, preReadyStart, polls>>

\* Inside poll loop: slot i is Pending and child returns Poll::Ready
\* (context.rs:296-299, entity.rs:180-181).
PollSlotReady(i) ==
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] = "Ready"
    /\ childStatus' = [childStatus EXCEPT ![i] = "Dropped"]
    /\ pollIdx' = i + 1
    /\ IF kind = "JoinAllSum"
       THEN /\ slotState' = [slotState EXCEPT ![i] = "None"]
            /\ \E inc \in {"1", "MAX"} : total' = AddUnchecked(total, inc)
       ELSE /\ slotState' = [slotState EXCEPT ![i] = "Ready"]
            /\ UNCHANGED total
    /\ UNCHANGED <<kind, sawPending, storageAllocated, completions, trapped,
                   caughtPanic, repolledPanicked, droppedOuter, preReadyStart, polls>>

\* Inside poll loop: slot i is Pending and child PANICS during poll(cx)
\* (context.rs:295, entity.rs:179).
\* As-is bug: self.futs / self.slots was polled IN PLACE! Unwind leaves ALL slots
\* (including the panicked future and live siblings / Ready values) intact in self!
PollSlotPanics(i) ==
    /\ pollIdx = i
    /\ slotState[i] = "Pending"
    /\ childStatus[i] \in {"Panicking", "Panicked"}
    /\ repolledPanicked' = (repolledPanicked \/ childStatus[i] = "Panicked")
    /\ childStatus' = [childStatus EXCEPT ![i] = "Panicked"]
    /\ caughtPanic' = TRUE
    /\ pollIdx' = 0
    /\ sawPending' = FALSE
    /\ UNCHANGED <<kind, slotState, total, storageAllocated, completions,
                   trapped, droppedOuter, preReadyStart, polls>>

\* Post-loop: at least one slot was Pending -> return Poll::Pending
\* (context.rs:304-305, entity.rs:186-188).
FinishPollPending ==
    /\ pollIdx = 3
    /\ sawPending
    /\ pollIdx' = 0
    /\ sawPending' = FALSE
    /\ UNCHANGED <<kind, slotState, childStatus, total, storageAllocated,
                   completions, trapped, caughtPanic, repolledPanicked,
                   droppedOuter, preReadyStart, polls>>

\* Post-loop: no slot was Pending -> return Poll::Ready (or trap on Slot::Taken).
\* - JoinAllSum (context.rs:306-307): returns Poll::Ready(self.total) EVERY time,
\*   retaining self.futs Vec!
\* - JoinAll (entity.rs:189-198): if all Ready, replaces with Slot::Taken (retaining
\*   self.slots Vec!) and returns Poll::Ready; if any Taken, panics (trapped = TRUE).
FinishPollReady ==
    /\ pollIdx = 3
    /\ ~sawPending
    /\ pollIdx' = 0
    /\ sawPending' = FALSE
    /\ IF kind = "JoinAllSum"
       THEN /\ completions' = completions + 1
            /\ UNCHANGED <<slotState, trapped>>
       ELSE IF \A i \in Slots : slotState[i] = "Ready"
            THEN /\ slotState' = [i \in Slots |-> "Taken"]
                 /\ completions' = completions + 1
                 /\ UNCHANGED trapped
            ELSE \* entity.rs:194-196: unreachable!("JoinAll polled after completion")
                 /\ trapped' = TRUE
                 /\ UNCHANGED <<slotState, completions>>
    /\ UNCHANGED <<kind, childStatus, total, storageAllocated, caughtPanic,
                   repolledPanicked, droppedOuter, preReadyStart, polls>>

\* Caller drops the outer future between polls (drops all live slots and Vec).
DropOuter ==
    /\ pollIdx = 0
    /\ ~droppedOuter
    /\ droppedOuter' = TRUE
    /\ storageAllocated' = FALSE
    /\ slotState' = [i \in Slots |-> IF kind = "JoinAllSum" THEN "None" ELSE "Taken"]
    /\ childStatus' = [i \in Slots |-> "Dropped"]
    /\ UNCHANGED <<kind, total, pollIdx, sawPending, completions, trapped,
                   caughtPanic, repolledPanicked, preReadyStart, polls>>

Terminated ==
    /\ droppedOuter
    /\ UNCHANGED vars

Next ==
    \/ \E i \in Slots : ChildBecomesReady(i)
    \/ EnterPoll
    \/ \E i \in Slots :
           PollSlotSkip(i) \/ PollSlotPending(i) \/ PollSlotReady(i) \/ PollSlotPanics(i)
    \/ FinishPollPending
    \/ FinishPollReady
    \/ DropOuter
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Intended safety invariants (violated by the as-is code):

\* Bug 1: JoinAllSum must never return Poll::Ready more than once.
JoinAllSumNoDoubleCompletion ==
    kind = "JoinAllSum" => completions <= 1

\* Bug 2a: A caught panic inside JoinAllSum::poll must drop all child futures immediately.
JoinAllSumPanicDropsSiblings ==
    (kind = "JoinAllSum" /\ caughtPanic /\ pollIdx = 0) =>
        (\A i \in Slots : childStatus[i] = "Dropped")

\* Bug 3: JoinAllSum total accumulation must not overflow.
JoinAllSumNoTotalOverflow ==
    kind = "JoinAllSum" => total /= "OVERFLOW"

\* Bug 4a: A caught panic inside JoinAll::poll must drop all sibling futures and ready values immediately.
JoinAllPanicDropsSiblings ==
    (kind = "JoinAll" /\ caughtPanic /\ pollIdx = 0) =>
        (\A i \in Slots : childStatus[i] = "Dropped" /\ slotState[i] /= "Ready")

\* Bug 2b / 4b: Re-polling after a caught panic must never re-poll the panicked child future.
NoRepollPanickedChild ==
    ~repolledPanicked

\* Bug 1 / 4c: Once completed (or panicked), the outer future must not retain its Vec storage.
CompletedFreesStorage ==
    ((completions >= 1 \/ caughtPanic) /\ pollIdx = 0) => ~storageAllocated

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; ALL must be REACHABLE):
ProbeJoinAllPreReadyStart == ~(kind = "JoinAll" /\ preReadyStart /\ completions >= 1)
ProbeJoinAllRepollTrapped == ~(kind = "JoinAll" /\ trapped)
ProbeJoinAllSumCompleted == ~(kind = "JoinAllSum" /\ completions >= 1 /\ ~caughtPanic)
ProbeJoinAllCompleted == ~(kind = "JoinAll" /\ completions >= 1 /\ ~caughtPanic)
ProbeOuterDroppedMidFlight == ~(droppedOuter /\ completions = 0 /\ ~caughtPanic)
=============================================================================
