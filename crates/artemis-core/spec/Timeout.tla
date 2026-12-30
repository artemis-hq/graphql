----------------------------- MODULE Timeout ------------------------------
\* Model of the explicit cancellation, timeout, and std-timer state machines in
\* `crates/artemis-core/src/timeout.rs`:
\*   1. `CancelInner` + `CancelGuard` + `CancelledFuture` (`cancel_transition`)
\*   2. `TimeoutFuture` (`timeout_transition`, including `CancelSlot` handoff)
\*   3. `StdSleep` + `StdTimerSlot` + `StdTimerState` (`sleep_transition`)
\*
\* `CancelTransition(p, ev)` (6 pairs), `TimeoutTransition(p, ev)` (18 pairs),
\* and `SleepTransition(p, ev)` (12 pairs) mirror the Rust `const fn` tables in
\* `src/timeout.rs` row for row, except the 3 `InnerPanic` pairs: an unwind has
\* no Rust event, `poll` parks `Done` and local drop order cancels first.
EXTENDS Naturals

Modes == {"Cancel", "TimeoutFuture", "StdSleep"}
MaxWakerOps == 2

\* ---------------------------------------------------------------------------
\* Pure transition tables.

CancelTransition(p, ev) ==
    CASE p = "Active"    /\ ev = "Cancel" -> [ph |-> "Cancelled", act |-> "WakeWaiters"]
      [] p = "Active"    /\ ev = "Disarm" -> [ph |-> "Disarmed",  act |-> "DropWaiters"]
      [] p = "Disarmed"  /\ ev \in {"Cancel", "Disarm"} -> [ph |-> "Disarmed",  act |-> "Noop"]
      [] p = "Cancelled" /\ ev \in {"Cancel", "Disarm"} -> [ph |-> "Cancelled", act |-> "Noop"]
      [] OTHER -> [ph |-> "invalid", act |-> "invalid"]

TimeoutTransition(p, ev) ==
    CASE p \in {"RunningUnarmed", "RunningArmed"} /\ ev \in {"BudgetExpired", "InnerPendingSleepReady"}
            -> [ph |-> "Done", act |-> "AbortTimeout"]
      [] p \in {"RunningUnarmed", "RunningArmed"} /\ ev = "InnerReady"
            -> [ph |-> "Done", act |-> "DisarmAndReturnOk"]
      [] p = "RunningUnarmed" /\ ev = "InnerPending"
            -> [ph |-> "RunningArmed", act |-> "ArmSleepAndPend"]
      [] p = "RunningArmed" /\ ev = "InnerPending"
            -> [ph |-> "RunningArmed", act |-> "StayPending"]
      [] p \in {"RunningUnarmed", "RunningArmed"} /\ ev \in {"InnerPanic", "Drop"}
            -> [ph |-> "Done", act |-> "CancelOnUnwindOrDrop"]
      [] p = "Done" /\ ev = "Drop"
            -> [ph |-> "Done", act |-> "Noop"]
      [] p = "Done" /\ ev \in {"BudgetExpired", "InnerReady", "InnerPending", "InnerPendingSleepReady", "InnerPanic"}
            -> [ph |-> "Done", act |-> "PanicPolledAfterDone"]
      [] OTHER -> [ph |-> "invalid", act |-> "invalid"]

SleepTransition(p, ev) ==
    CASE p = "Unregistered" /\ ev = "PollPending" -> [ph |-> "Armed", act |-> "RegisterAndPend"]
      [] p = "Unregistered" /\ ev \in {"PollExpired", "PollFired"} -> [ph |-> "Done", act |-> "CompleteNoRemove"]
      [] p \in {"Unregistered", "Done"} /\ ev = "Drop" -> [ph |-> "Done", act |-> "Noop"]
      [] p = "Armed" /\ ev = "PollPending" -> [ph |-> "Armed", act |-> "UpdateWakerAndPend"]
      [] p = "Armed" /\ ev = "PollExpired" -> [ph |-> "Done", act |-> "RemoveAndComplete"]
      [] p = "Armed" /\ ev = "PollFired"   -> [ph |-> "Done", act |-> "CompleteNoRemove"]
      [] p = "Armed" /\ ev = "Drop"        -> [ph |-> "Done", act |-> "RemoveOnDrop"]
      [] p = "Done"  /\ ev \in {"PollPending", "PollExpired", "PollFired"} -> [ph |-> "Done", act |-> "CompleteNoRemove"]
      [] OTHER -> [ph |-> "invalid", act |-> "invalid"]

VARIABLES
    mode,
    \* --- CancelInner / CancelGuard / CancelledFuture ---
    cancelPhase,            \* "Active" | "Disarmed" | "Cancelled"
    hasDeadline,            \* CancelInner.deadline.is_some()
    expired,                \* wall-clock Instant::now() >= deadline
    waiters,                \* live slots in CancelInner::waiters (WaiterSlab)
    cfHasSlot,              \* CancelledFuture.waiter_slot.is_some()
    cfHasSleep,             \* CancelledFuture.sleep.is_some() (lazy StdSleep for deadline)
    cfState,                \* "Init" | "Parked" | "Ready" | "Dropped"
    cfWoken,                \* woken by CancelInner::cancel() OR its own StdSleep
    cfOps,                  \* model-only bound on re-polls with a distinct waker
    sawCancelled,           \* is_cancelled() has returned TRUE
    isCancelledDroppedBack, \* TRUE if is_cancelled() returned TRUE then later FALSE
    \* --- TimeoutFuture ---
    tfPhase,                \* "RunningUnarmed" | "RunningArmed" | "Done"
    tfTimerFired,           \* custom Timer sleep ready (may fire while ~expired under paused time)
    tfOutcome,              \* "Pending" | "Ok" | "TimedOut" | "Panicked" | "Dropped"
    innerAlive,             \* inner future still owned
    innerTriggeredCancel,   \* inner cooperatively called cancel.trigger()
    innerDropSawCancelled,  \* "None" | "True" | "False"
    \* --- StdSleep / StdTimerSlot / StdTimerState ---
    sleepPhase,             \* "Unregistered" | "Armed" | "Done"
    slotFired,              \* StdTimerSlot.fired (set ONLY by std_timer_loop after popping!)
    inEntries,              \* (deadline, id) present in STD_TIMER.entries
    slotWaker,              \* StdTimerSlot.waker.is_some()
    sleepOutcome            \* "Alive" | "Ready" | "Dropped"

vars == <<
    mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
    cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
    tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
    innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome
>>

\* Observable `CancelInner::is_cancelled()` value (before latching side-effect).
IsCancelledNow ==
    cancelPhase = "Cancelled" \/ (cancelPhase = "Active" /\ hasDeadline /\ expired)

TypeOK ==
    /\ mode \in Modes
    /\ cancelPhase \in {"Active", "Disarmed", "Cancelled"}
    /\ hasDeadline \in BOOLEAN
    /\ expired \in BOOLEAN
    /\ waiters \in 0..2
    /\ cfHasSlot \in BOOLEAN
    /\ cfHasSleep \in BOOLEAN
    /\ cfState \in {"Init", "Parked", "Ready", "Dropped"}
    /\ cfWoken \in BOOLEAN
    /\ cfOps \in 0..MaxWakerOps
    /\ sawCancelled \in BOOLEAN
    /\ isCancelledDroppedBack \in BOOLEAN
    /\ tfPhase \in {"RunningUnarmed", "RunningArmed", "Done"}
    /\ tfTimerFired \in BOOLEAN
    /\ tfOutcome \in {"Pending", "Ok", "TimedOut", "Panicked", "Dropped"}
    /\ innerAlive \in BOOLEAN
    /\ innerTriggeredCancel \in BOOLEAN
    /\ innerDropSawCancelled \in {"None", "True", "False"}
    /\ sleepPhase \in {"Unregistered", "Armed", "Done"}
    /\ slotFired \in BOOLEAN
    /\ inEntries \in BOOLEAN
    /\ slotWaker \in BOOLEAN
    /\ sleepOutcome \in {"Alive", "Ready", "Dropped"}

Init ==
    /\ mode \in Modes
    /\ hasDeadline \in BOOLEAN
    /\ (mode /= "Cancel" => hasDeadline = TRUE)
    /\ cancelPhase = "Active"
    /\ expired = FALSE
    /\ waiters = 0
    /\ cfHasSlot = FALSE
    /\ cfHasSleep = FALSE
    /\ cfState = "Init"
    /\ cfWoken = FALSE
    /\ cfOps = 0
    /\ sawCancelled = FALSE
    /\ isCancelledDroppedBack = FALSE
    /\ tfPhase = "RunningUnarmed"
    /\ tfTimerFired = FALSE
    /\ tfOutcome = "Pending"
    /\ innerAlive = TRUE
    /\ innerTriggeredCancel = FALSE
    /\ innerDropSawCancelled = "None"
    /\ sleepPhase = "Unregistered"
    /\ slotFired = FALSE
    /\ inEntries = FALSE
    /\ slotWaker = FALSE
    /\ sleepOutcome = "Alive"

\* ===========================================================================
\* Mode 1: CancelInner / CancelGuard / CancelledFuture
\* ===========================================================================

\* Wall clock reaches deadline. If `CancelledFuture` armed its lazy `StdSleep`,
\* `StdSleep` fires and wakes `CancelledFuture`!
CancelClockExpires ==
    /\ mode = "Cancel"
    /\ hasDeadline /\ ~expired
    /\ expired' = TRUE
    /\ cfWoken' = (cfWoken \/ (cfState = "Parked" /\ cfHasSleep))
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* Caller invokes `Cancellation::is_cancelled()`: when `Active /\ hasDeadline /\ expired`,
\* atomically transitions `Active -> Cancelled` via `CancelTransition`, waking waiters!
CancelObserve ==
    /\ mode = "Cancel"
    /\ IF cancelPhase = "Active" /\ hasDeadline /\ expired
       THEN LET r == CancelTransition(cancelPhase, "Cancel")
            IN /\ cancelPhase' = r.ph
               /\ waiters' = 0
               /\ cfHasSlot' = FALSE
               /\ cfWoken' = (cfWoken \/ cfState = "Parked")
               /\ sawCancelled' = TRUE
               /\ UNCHANGED isCancelledDroppedBack
       ELSE IF cancelPhase = "Cancelled"
            THEN /\ ~sawCancelled
                 /\ sawCancelled' = TRUE
                 /\ UNCHANGED <<cancelPhase, waiters, cfHasSlot, cfWoken, isCancelledDroppedBack>>
            ELSE /\ sawCancelled /\ ~isCancelledDroppedBack
                 /\ isCancelledDroppedBack' = TRUE
                 /\ UNCHANGED <<cancelPhase, waiters, cfHasSlot, cfWoken, sawCancelled>>
    /\ UNCHANGED <<mode, hasDeadline, expired, cfHasSleep, cfState, cfOps,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `CancelGuard::cancel()` or `CancelGuard::drop()` while armed.
GuardCancel ==
    /\ mode = "Cancel"
    /\ cancelPhase = "Active"
    /\ LET r == CancelTransition(cancelPhase, "Cancel")
       IN /\ cancelPhase' = r.ph
          /\ waiters' = 0
          /\ cfHasSlot' = FALSE
          /\ cfWoken' = (cfWoken \/ (r.act = "WakeWaiters" /\ cfState = "Parked"))
    /\ UNCHANGED <<mode, hasDeadline, expired, cfHasSleep, cfState, cfOps,
                   sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `CancelGuard::disarm()` on normal completion: transitions `Active -> Disarmed`,
\* drains waiters without waking (`DropWaiters`).
GuardDisarm ==
    /\ mode = "Cancel"
    /\ cancelPhase = "Active"
    /\ LET r == CancelTransition(cancelPhase, "Disarm")
       IN /\ cancelPhase' = r.ph
          /\ waiters' = 0
          /\ cfHasSlot' = FALSE
    /\ UNCHANGED <<mode, hasDeadline, expired, cfHasSleep, cfState, cfWoken, cfOps,
                   sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `CancelledFuture::poll` first poll.
CfPollFirst ==
    /\ mode = "Cancel"
    /\ cfState = "Init"
    /\ IF cancelPhase = "Cancelled"
       THEN /\ cfState' = "Ready"
            /\ UNCHANGED <<cancelPhase, waiters, cfHasSlot, cfHasSleep, cfWoken>>
       ELSE IF cancelPhase = "Disarmed"
            THEN /\ cfState' = "Parked"
                 /\ UNCHANGED <<cancelPhase, waiters, cfHasSlot, cfHasSleep, cfWoken>>
            ELSE IF hasDeadline /\ expired
                 THEN LET r == CancelTransition(cancelPhase, "Cancel")
                      IN /\ cancelPhase' = r.ph
                         /\ waiters' = 0
                         /\ cfHasSlot' = FALSE
                         /\ cfHasSleep' = FALSE
                         /\ cfState' = "Ready"
                         /\ cfWoken' = FALSE
                 ELSE /\ cfState' = "Parked"
                      /\ waiters' = waiters + 1
                      /\ cfHasSlot' = TRUE
                      /\ cfHasSleep' = hasDeadline
                      /\ UNCHANGED <<cancelPhase, cfWoken>>
    /\ UNCHANGED <<mode, hasDeadline, expired, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* Woken `CancelledFuture` is re-polled (woken either by `CancelInner::cancel()`
\* or by its own lazy `StdSleep` expiring).
CfPollWoken ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ cfWoken
    /\ IF cancelPhase = "Cancelled"
       THEN /\ cfState' = "Ready"
            /\ cfHasSleep' = FALSE
            /\ cfHasSlot' = FALSE
            /\ UNCHANGED <<cancelPhase, waiters>>
       ELSE IF cancelPhase = "Disarmed"
            THEN /\ cfHasSleep' = FALSE
                 /\ cfHasSlot' = FALSE
                 /\ UNCHANGED <<cancelPhase, waiters, cfState>>
            ELSE \* Active /\ expired -> StdSleep fired -> latches Active -> Cancelled
                 LET r == CancelTransition(cancelPhase, "Cancel")
                 IN /\ cancelPhase' = r.ph
                    /\ waiters' = 0
                    /\ cfHasSlot' = FALSE
                    /\ cfHasSleep' = FALSE
                    /\ cfState' = "Ready"
    /\ cfWoken' = FALSE
    /\ UNCHANGED <<mode, hasDeadline, expired, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* Re-poll with a distinct waker while still active and not expired: reuses the
\* existing slot in `WaiterSlab` (no growth in `waiters`!).
CfRepollNewWaker ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ cancelPhase = "Active" /\ ~(hasDeadline /\ expired)
    /\ cfOps < MaxWakerOps
    /\ cfOps' = cfOps + 1
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `CancelledFuture::drop`: unregisters its slot from `WaiterSlab` and drops `StdSleep`.
CfDrop ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ waiters' = IF cfHasSlot THEN waiters - 1 ELSE waiters
    /\ cfHasSlot' = FALSE
    /\ cfHasSleep' = FALSE
    /\ cfWoken' = FALSE
    /\ cfState' = "Dropped"
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, cfOps,
                   sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* ===========================================================================
\* Mode 2: TimeoutFuture
\* ===========================================================================

TfClockExpires ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

TfTimerFires ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase = "RunningArmed" /\ ~tfTimerFired
    /\ tfTimerFired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

TfPollPending ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase = "RunningUnarmed"
    /\ ~expired /\ ~tfTimerFired
    /\ LET r == TimeoutTransition(tfPhase, "InnerPending")
       IN tfPhase' = r.ph
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `TimeoutFuture` aborts on `BudgetExpired`: cancels guard FIRST, then drops `inner`.
TfPollAbort ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ (expired \/ tfTimerFired)
    /\ LET rt == TimeoutTransition(tfPhase, "BudgetExpired")
           rc == CancelTransition(cancelPhase, "Cancel")
       IN /\ tfPhase' = rt.ph
          /\ cancelPhase' = rc.ph
          /\ innerDropSawCancelled' = "True"
          /\ innerAlive' = FALSE
          /\ tfOutcome' = "TimedOut"
    /\ UNCHANGED <<mode, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerTriggeredCancel,
                   sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `TimeoutFuture` inner finishes `Poll::Ready(output)` normally: always calls
\* `cancel.disarm()` (`Active -> Disarmed`), even if wall-clock crossed deadline!
TfPollInnerReadyNormal ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ ~expired /\ ~tfTimerFired
    /\ \E expiredDuringPoll \in BOOLEAN :
        LET rt == TimeoutTransition(tfPhase, "InnerReady")
            rc == CancelTransition(cancelPhase, "Disarm")
        IN /\ expired' = expiredDuringPoll
           /\ tfPhase' = rt.ph
           /\ cancelPhase' = rc.ph
           /\ innerAlive' = FALSE
           /\ tfOutcome' = "Ok"
           /\ UNCHANGED <<mode, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                          cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                          tfTimerFired, innerTriggeredCancel, innerDropSawCancelled,
                          sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `TimeoutFuture` inner cooperatively aborted (called `cancel.trigger()` -> `Cancelled`),
\* then returned `Poll::Ready(request_timeout_response())`: `cancel.disarm()` on
\* `Cancelled` is a no-op (`Cancelled -> Cancelled`).
TfPollInnerReadyCooperativeTimeout ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ ~expired /\ ~tfTimerFired
    /\ LET rc1 == CancelTransition(cancelPhase, "Cancel")
           rc2 == CancelTransition(rc1.ph, "Disarm")
           rt  == TimeoutTransition(tfPhase, "InnerReady")
       IN /\ expired' = TRUE
          /\ innerTriggeredCancel' = TRUE
          /\ cancelPhase' = rc2.ph
          /\ tfPhase' = rt.ph
          /\ innerAlive' = FALSE
          /\ tfOutcome' = "Ok"
    /\ UNCHANGED <<mode, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerDropSawCancelled,
                   sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `TimeoutFuture` inner panics (caller catches unwind): `self.state` was already
\* moved to `Done`, `cancel` drops FIRST (reverse local drop order) triggering
\* `Cancel`, then `inner` drops observing `is_cancelled() == true`!
TfPollInnerPanicsCaught ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ ~expired /\ ~tfTimerFired
    /\ LET rt == TimeoutTransition(tfPhase, "InnerPanic")
           rc == CancelTransition(cancelPhase, "Cancel")
       IN /\ tfPhase' = rt.ph
          /\ cancelPhase' = rc.ph
          /\ innerDropSawCancelled' = "True"
          /\ innerAlive' = FALSE
          /\ tfOutcome' = "Panicked"
    /\ UNCHANGED <<mode, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerTriggeredCancel,
                   sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `TimeoutFuture::drop` while `Running`: `cancel` field is declared BEFORE `inner`,
\* so `cancel` drops FIRST (`Active -> Cancelled`) before `inner` drops!
TfDropRunning ==
    /\ mode = "TimeoutFuture"
    /\ tfPhase /= "Done"
    /\ LET rt == TimeoutTransition(tfPhase, "Drop")
           rc == CancelTransition(cancelPhase, "Cancel")
       IN /\ tfPhase' = rt.ph
          /\ cancelPhase' = rc.ph
          /\ innerDropSawCancelled' = "True"
          /\ innerAlive' = FALSE
          /\ tfOutcome' = "Dropped"
    /\ UNCHANGED <<mode, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerTriggeredCancel,
                   sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* ===========================================================================
\* Mode 3: StdSleep / StdTimerSlot / StdTimerState
\* ===========================================================================

SleepClockExpires ==
    /\ mode = "StdSleep"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, slotFired, inEntries, slotWaker, sleepOutcome>>

\* `StdSleep::poll` when `slotFired` is TRUE (timer thread already popped from `entries`).
StdSleepPollFired ==
    /\ mode = "StdSleep"
    /\ sleepOutcome = "Alive"
    /\ slotFired
    /\ LET r == SleepTransition(sleepPhase, "PollFired")
       IN /\ sleepPhase' = r.ph
          /\ slotWaker' = FALSE
          /\ sleepOutcome' = "Ready"
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, slotFired, inEntries>>

\* `StdSleep::poll` when `!slotFired /\ expired`: `RemoveAndComplete` if `Armed`,
\* `CompleteNoRemove` if `Unregistered` (does NOT set `slotFired`!).
StdSleepPollExpired ==
    /\ mode = "StdSleep"
    /\ sleepOutcome = "Alive"
    /\ ~slotFired /\ expired
    /\ LET r == SleepTransition(sleepPhase, "PollExpired")
       IN /\ sleepPhase' = r.ph
          /\ inEntries' = IF r.act = "RemoveAndComplete" THEN FALSE ELSE inEntries
          /\ slotWaker' = FALSE
          /\ sleepOutcome' = "Ready"
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, slotFired>>

\* `StdSleep::poll` when `Unregistered /\ ~slotFired /\ ~expired`:
\* checks `now >= deadline` under `entries` lock before inserting; if expired,
\* skips insertion, clears waker, transitions directly to `Done`!
StdSleepPollRegister ==
    /\ mode = "StdSleep"
    /\ sleepOutcome = "Alive"
    /\ sleepPhase = "Unregistered" /\ ~slotFired /\ ~expired
    /\ \E expiredUnderLock \in BOOLEAN :
        IF expiredUnderLock
        THEN LET r == SleepTransition("Unregistered", "PollExpired")
             IN /\ expired' = TRUE
                /\ sleepPhase' = r.ph
                /\ inEntries' = FALSE
                /\ slotWaker' = FALSE
                /\ sleepOutcome' = "Ready"
        ELSE LET r == SleepTransition("Unregistered", "PollPending")
             IN /\ expired' = FALSE
                /\ sleepPhase' = r.ph
                /\ inEntries' = TRUE
                /\ slotWaker' = TRUE
                /\ sleepOutcome' = "Alive"
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, slotFired>>

\* `std_timer_loop` pops expired entry, sets `slotFired`, clears & wakes `slotWaker`.
StdTimerThreadFire ==
    /\ mode = "StdSleep"
    /\ inEntries /\ expired
    /\ inEntries' = FALSE
    /\ slotFired' = TRUE
    /\ slotWaker' = FALSE
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, sleepPhase, sleepOutcome>>

\* `StdSleep::drop`: `SleepTransition(sleepPhase, "Drop")` removes entry if `Armed /\ ~slotFired`.
StdSleepDrop ==
    /\ mode = "StdSleep"
    /\ sleepOutcome /= "Dropped"
    /\ LET r == SleepTransition(sleepPhase, "Drop")
       IN /\ sleepPhase' = r.ph
          /\ inEntries' = IF r.act = "RemoveOnDrop" /\ ~slotFired THEN FALSE ELSE inEntries
          /\ slotWaker' = IF r.act = "RemoveOnDrop" THEN FALSE ELSE slotWaker
          /\ sleepOutcome' = "Dropped"
    /\ UNCHANGED <<mode, cancelPhase, hasDeadline, expired, waiters, cfHasSlot, cfHasSleep,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfPhase, tfTimerFired, tfOutcome, innerAlive, innerTriggeredCancel,
                   innerDropSawCancelled, slotFired>>

\* ===========================================================================
\* Next & Spec
\* ===========================================================================

Terminated ==
    /\ \/ (mode = "Cancel" /\ cancelPhase /= "Active" /\ cfState \in {"Ready", "Dropped"})
       \/ (mode = "Cancel" /\ cancelPhase = "Disarmed" /\ cfState = "Parked" /\ ~cfWoken)
       \/ (mode = "TimeoutFuture" /\ tfPhase = "Done")
       \/ (mode = "StdSleep" /\ sleepOutcome = "Dropped")
    /\ UNCHANGED vars

Next ==
    \/ CancelClockExpires \/ CancelObserve \/ GuardCancel \/ GuardDisarm
    \/ CfPollFirst \/ CfPollWoken \/ CfRepollNewWaker \/ CfDrop
    \/ TfClockExpires \/ TfTimerFires \/ TfPollPending \/ TfPollAbort
    \/ TfPollInnerReadyNormal \/ TfPollInnerReadyCooperativeTimeout
    \/ TfPollInnerPanicsCaught \/ TfDropRunning
    \/ SleepClockExpires \/ StdSleepPollFired \/ StdSleepPollExpired
    \/ StdSleepPollRegister \/ StdTimerThreadFire \/ StdSleepDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Safety invariants (every one must HOLD!)
\* ===========================================================================

IsCancelledMonotonic == ~isCancelledDroppedBack

DisarmedNotCancelled ==
    (mode = "Cancel" /\ cancelPhase = "Disarmed") => ~IsCancelledNow

NoLostDeadlineWakeup ==
    (mode = "Cancel" /\ cfState = "Parked" /\ IsCancelledNow) => cfWoken

WaitersBoundedByLive ==
    mode = "Cancel" =>
        /\ waiters <= (IF cfState = "Parked" /\ cancelPhase = "Active" THEN 1 ELSE 0)
        /\ (cancelPhase /= "Active" => waiters = 0)

PanicLeavesDoneAndDisposed ==
    (mode = "TimeoutFuture" /\ tfOutcome = "Panicked")
        => (tfPhase = "Done" /\ ~innerAlive /\ cancelPhase = "Cancelled")

NoCancelOnNormalOk ==
    (mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ ~innerTriggeredCancel)
        => (cancelPhase = "Disarmed" /\ ~IsCancelledNow)

CooperativeTimeoutPreservesCancelled ==
    (mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ innerTriggeredCancel)
        => cancelPhase = "Cancelled"

DropCancelsBeforeInnerDrop ==
    mode = "TimeoutFuture" => innerDropSawCancelled /= "False"

DroppedSleepHasNoEntry ==
    (mode = "StdSleep" /\ sleepOutcome = "Dropped") => (~inEntries /\ ~slotWaker /\ sleepPhase = "Done")

ReadySleepHasNoEntry ==
    (mode = "StdSleep" /\ sleepOutcome = "Ready") => (~inEntries /\ ~slotWaker /\ sleepPhase = "Done")

\* Probes (every one must be REACHABLE; most specific first!)
ProbeCancelDeadlineWakeup == ~(mode = "Cancel" /\ cfState = "Ready" /\ expired /\ hasDeadline)
ProbeCancelTrigger == ~(mode = "Cancel" /\ cfState = "Ready" /\ cancelPhase = "Cancelled" /\ ~expired)
ProbeCancelDisarmedAfterDeadline == ~(mode = "Cancel" /\ cancelPhase = "Disarmed" /\ expired)
ProbeCancelDropUnregisters == ~(mode = "Cancel" /\ cfState = "Dropped" /\ waiters = 0)
ProbeTfTimedOut == ~(mode = "TimeoutFuture" /\ tfOutcome = "TimedOut")
ProbeTfNormalOkAfterDeadline == ~(mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ ~innerTriggeredCancel /\ expired)
ProbeTfCooperativeTimeout == ~(mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ innerTriggeredCancel)
ProbeTfPanicDisposed == ~(mode = "TimeoutFuture" /\ tfOutcome = "Panicked")
ProbeTfDropCancelsFirst == ~(mode = "TimeoutFuture" /\ tfOutcome = "Dropped" /\ innerDropSawCancelled = "True")
ProbeStdSleepFired == ~(mode = "StdSleep" /\ sleepOutcome = "Ready" /\ slotFired)
ProbeStdSleepPolledExpired == ~(mode = "StdSleep" /\ sleepOutcome = "Ready" /\ ~slotFired /\ expired)
ProbeStdSleepDroppedArmed == ~(mode = "StdSleep" /\ sleepOutcome = "Dropped" /\ ~slotFired /\ ~inEntries)
=============================================================================
