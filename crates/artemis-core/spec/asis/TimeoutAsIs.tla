--------------------------- MODULE TimeoutAsIs ----------------------------
\* As-is model of `crates/artemis-core/src/timeout.rs`:
\*   1. `CancelInner` + `CancelGuard` + `CancelledFuture` (`timeout.rs:326-515`)
\*   2. `TimeoutFuture` (`timeout.rs:614-740`)
\*   3. `StdSleep` + `StdTimerSlot` + `StdTimerState` (`timeout.rs:154-320`)
\*
\* Each sub-machine is selected by `mode` in `Init` so the state space stays
\* small while checking every guard and write exactly as written today.
EXTENDS Naturals

Modes == {"Cancel", "TimeoutFuture", "StdSleep"}
MaxWakerOps == 2

VARIABLES
    mode,
    \* --- CancelInner / CancelGuard / CancelledFuture (timeout.rs:326-515) ---
    cancelled,              \* CancelInner.cancelled (`AtomicBool`, line 327)
    hasDeadline,            \* CancelInner.deadline.is_some() (line 328)
    expired,                \* wall-clock Instant::now() >= deadline
    waiters,                \* CancelInner.waiters.len() (line 329)
    guardState,             \* "Armed" | "Disarmed" | "Cancelled" (CancelGuard.armed, line 476)
    cfState,                \* "Init" | "Parked" | "Ready" | "Dropped"
    cfWoken,                \* whether CancelInner::cancel() woke the parked CancelledFuture
    cfOps,                  \* model-only bound (0..MaxWakerOps) on drop/repoll cycles
    sawCancelled,           \* whether is_cancelled() has ever returned TRUE
    isCancelledDroppedBack, \* TRUE if is_cancelled() was TRUE then later FALSE
    \* --- TimeoutFuture (timeout.rs:614-740) ---
    tfState,                \* "Running" | "Done" (TimeoutState, line 618)
    tfSleepArmed,           \* TimeoutState::Running.sleep.is_some() (line 621)
    tfTimerFired,           \* custom Timer sleep ready (may fire while ~expired under paused time)
    tfOutcome,              \* "Pending" | "Ok" | "TimedOut" | "Panicked" | "Dropped"
    innerAlive,             \* TimeoutState::Running.inner still owned (not dropped)
    innerTriggeredCancel,   \* inner cooperatively called cancel.trigger()
    innerDropSawCancelled,  \* "None" | "True" | "False" (what inner::drop observed for is_cancelled())
    \* --- StdSleep / StdTimerSlot / StdTimerState (timeout.rs:154-320) ---
    sleepRegistered,        \* StdSleep.registered (line 240)
    slotFired,              \* StdTimerSlot.fired (line 155)
    inEntries,              \* (deadline, id) present in STD_TIMER.entries (line 160)
    slotWaker,              \* StdTimerSlot.waker.is_some() (line 156)
    sleepState              \* "Alive" | "Ready" | "Dropped"

vars == <<
    mode, cancelled, hasDeadline, expired, waiters, guardState,
    cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
    tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
    innerTriggeredCancel, innerDropSawCancelled,
    sleepRegistered, slotFired, inEntries, slotWaker, sleepState
>>

\* `CancelInner::is_cancelled` (timeout.rs:349-351).
IsCancelled == cancelled \/ (hasDeadline /\ expired)

TypeOK ==
    /\ mode \in Modes
    /\ cancelled \in BOOLEAN
    /\ hasDeadline \in BOOLEAN
    /\ expired \in BOOLEAN
    /\ waiters \in 0..4
    /\ guardState \in {"Armed", "Disarmed", "Cancelled"}
    /\ cfState \in {"Init", "Parked", "Ready", "Dropped"}
    /\ cfWoken \in BOOLEAN
    /\ cfOps \in 0..MaxWakerOps
    /\ sawCancelled \in BOOLEAN
    /\ isCancelledDroppedBack \in BOOLEAN
    /\ tfState \in {"Running", "Done"}
    /\ tfSleepArmed \in BOOLEAN
    /\ tfTimerFired \in BOOLEAN
    /\ tfOutcome \in {"Pending", "Ok", "TimedOut", "Panicked", "Dropped"}
    /\ innerAlive \in BOOLEAN
    /\ innerTriggeredCancel \in BOOLEAN
    /\ innerDropSawCancelled \in {"None", "True", "False"}
    /\ sleepRegistered \in BOOLEAN
    /\ slotFired \in BOOLEAN
    /\ inEntries \in BOOLEAN
    /\ slotWaker \in BOOLEAN
    /\ sleepState \in {"Alive", "Ready", "Dropped"}

Init ==
    /\ mode \in Modes
    /\ hasDeadline \in BOOLEAN
    /\ (mode /= "Cancel" => hasDeadline = TRUE)
    /\ cancelled = FALSE
    /\ expired = FALSE
    /\ waiters = 0
    /\ guardState = "Armed"
    /\ cfState = "Init"
    /\ cfWoken = FALSE
    /\ cfOps = 0
    /\ sawCancelled = FALSE
    /\ isCancelledDroppedBack = FALSE
    /\ tfState = "Running"
    /\ tfSleepArmed = FALSE
    /\ tfTimerFired = FALSE
    /\ tfOutcome = "Pending"
    /\ innerAlive = TRUE
    /\ innerTriggeredCancel = FALSE
    /\ innerDropSawCancelled = "None"
    /\ sleepRegistered = FALSE
    /\ slotFired = FALSE
    /\ inEntries = FALSE
    /\ slotWaker = FALSE
    /\ sleepState = "Alive"

\* ===========================================================================
\* Mode 1: CancelInner / CancelGuard / CancelledFuture (timeout.rs:326-515)
\* ===========================================================================

\* Wall clock reaches deadline (any time when hasDeadline).
CancelClockExpires ==
    /\ mode = "Cancel"
    /\ hasDeadline /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* Caller inspects `Cancellation::is_cancelled()` (timeout.rs:392-394).
CancelObserve ==
    /\ mode = "Cancel"
    /\ IF IsCancelled
       THEN /\ ~sawCancelled
            /\ sawCancelled' = TRUE
            /\ UNCHANGED isCancelledDroppedBack
       ELSE /\ sawCancelled /\ ~isCancelledDroppedBack
            /\ isCancelledDroppedBack' = TRUE
            /\ UNCHANGED sawCancelled
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `CancelGuard::cancel()` or `CancelGuard::drop()` when armed (timeout.rs:498-514).
\* Drains `waiters` and wakes every parked `CancelledFuture`.
GuardCancel ==
    /\ mode = "Cancel"
    /\ guardState = "Armed"
    /\ guardState' = "Cancelled"
    /\ cancelled' = TRUE
    /\ waiters' = 0
    /\ cfWoken' = (cfWoken \/ cfState = "Parked")
    /\ UNCHANGED <<mode, hasDeadline, expired, cfState, cfOps,
                   sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `CancelGuard::disarm()` (timeout.rs:504-506): only clears `armed = false`,
\* leaving `CancelInner.deadline` and `CancelInner.waiters` untouched.
GuardDisarm ==
    /\ mode = "Cancel"
    /\ guardState = "Armed"
    /\ guardState' = "Disarmed"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `CancelledFuture::poll` (timeout.rs:445-469).
\* When `IsCancelled`: returns `Poll::Ready(())` (note: does NOT remove its old waker).
\* Otherwise: pushes a cloned `Waker` (if new waker / not matching `will_wake`)
\* into `CancelInner.waiters` and returns `Poll::Pending` with no timer.
CfPollFirst ==
    /\ mode = "Cancel"
    /\ cfState = "Init"
    /\ IF IsCancelled
       THEN /\ cfState' = "Ready"
            /\ UNCHANGED waiters
       ELSE /\ cfState' = "Parked"
            /\ waiters' = waiters + 1
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, guardState,
                   cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* Woken `CancelledFuture` is re-polled (timeout.rs:445-469).
CfPollWoken ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ cfWoken
    /\ cfState' = "Ready"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `CancelledFuture` migrated to a different task/waker and re-polled while
\* not cancelled (timeout.rs:460-462): `!will_wake` pushes a SECOND waker!
CfRepollNewWaker ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ ~IsCancelled
    /\ cfOps < MaxWakerOps
    /\ waiters' = waiters + 1
    /\ cfOps' = cfOps + 1
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, guardState,
                   cfState, cfWoken, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `CancelledFuture` dropped (e.g. losing branch of `select!`): NO `Drop` impl,
\* so `waiters` is NEVER decremented!
CfDrop ==
    /\ mode = "Cancel"
    /\ cfState = "Parked"
    /\ cfState' = "Dropped"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* ===========================================================================
\* Mode 2: TimeoutFuture (timeout.rs:614-740)
\* ===========================================================================

TfClockExpires ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* Custom timer fires (e.g., TokioTimer under `tokio::time::pause()`, while ~expired).
TfTimerFires ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ tfSleepArmed /\ ~tfTimerFired
    /\ tfTimerFired' = TRUE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `TimeoutFuture::poll` sees `inner` return `Poll::Pending`, arms lazy sleep
\* (timeout.rs:712-732).
TfPollPending ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ ~expired /\ ~tfTimerFired /\ ~tfSleepArmed
    /\ tfSleepArmed' = TRUE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `TimeoutFuture::poll` sees `budget.is_expired()` or `sleep` ready -> `abort()`
\* (timeout.rs:664-676, 693-700): cancels guard FIRST, then sets `Done` (drops `inner`).
TfPollAbort ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ (expired \/ tfTimerFired)
    /\ cancelled' = TRUE
    /\ guardState' = "Cancelled"
    /\ innerDropSawCancelled' = "True"
    /\ innerAlive' = FALSE
    /\ tfState' = "Done"
    /\ tfSleepArmed' = FALSE
    /\ tfOutcome' = "TimedOut"
    /\ UNCHANGED <<mode, hasDeadline, expired, waiters,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerTriggeredCancel,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `TimeoutFuture::poll`: `inner` returns `Poll::Ready(output)` normally
\* (timeout.rs:701-711). During `inner.poll`, wall-clock may cross `deadline`!
\* As-is checks `if guard.is_cancelled() { guard.cancel() } else { guard.disarm() }`
\* AND STILL returns `Poll::Ready(Ok(output))`!
TfPollInnerReadyNormal ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ ~expired /\ ~tfTimerFired
    /\ \E expiredDuringPoll \in BOOLEAN :
        /\ expired' = expiredDuringPoll
        /\ IF expiredDuringPoll
           THEN /\ cancelled' = TRUE
                /\ guardState' = "Cancelled"
           ELSE /\ cancelled' = FALSE
                /\ guardState' = "Disarmed"
        /\ tfState' = "Done"
        /\ tfSleepArmed' = FALSE
        /\ innerAlive' = FALSE
        /\ tfOutcome' = "Ok"
        /\ UNCHANGED <<mode, hasDeadline, waiters,
                       cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                       tfTimerFired, innerTriggeredCancel, innerDropSawCancelled,
                       sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `TimeoutFuture::poll`: `inner` cooperatively checked deadline, called
\* `cancel.trigger()`, and returned `request_timeout_response()` as `Poll::Ready`.
TfPollInnerReadyCooperativeTimeout ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ ~expired /\ ~tfTimerFired
    /\ expired' = TRUE
    /\ cancelled' = TRUE
    /\ innerTriggeredCancel' = TRUE
    /\ guardState' = "Cancelled"
    /\ tfState' = "Done"
    /\ tfSleepArmed' = FALSE
    /\ innerAlive' = FALSE
    /\ tfOutcome' = "Ok"
    /\ UNCHANGED <<mode, hasDeadline, waiters,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `TimeoutFuture::poll`: `inner.poll(cx)` unwinds and the caller catches the
\* panic (`timeout.rs:701` before line 737 `this.state = TimeoutState::Done`).
\* As-is leaves `tfState = "Running"`, `innerAlive = TRUE`, `guardState = "Armed"`!
TfPollInnerPanicsCaught ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ ~expired /\ ~tfTimerFired
    /\ tfOutcome = "Pending"
    /\ tfOutcome' = "Panicked"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* Caller drops `TimeoutFuture` while `Running` (`timeout.rs:619-625`):
\* `TimeoutState::Running` declares `inner` FIRST and `cancel` LAST, so Rust
\* drops `inner` BEFORE `CancelGuard::drop` triggers cancellation!
TfDropRunning ==
    /\ mode = "TimeoutFuture"
    /\ tfState = "Running"
    /\ tfOutcome \in {"Pending", "Panicked"}
    /\ innerDropSawCancelled' = IF IsCancelled THEN "True" ELSE "False"
    /\ innerAlive' = FALSE
    /\ cancelled' = TRUE
    /\ guardState' = "Cancelled"
    /\ tfState' = "Done"
    /\ tfSleepArmed' = FALSE
    /\ tfOutcome' = "Dropped"
    /\ UNCHANGED <<mode, hasDeadline, expired, waiters,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfTimerFired, innerTriggeredCancel,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* ===========================================================================
\* Mode 3: StdSleep / StdTimerSlot / StdTimerState (timeout.rs:154-320)
\* ===========================================================================

SleepClockExpires ==
    /\ mode = "StdSleep"
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired, inEntries, slotWaker, sleepState>>

\* `StdSleep::poll` fast path (`timeout.rs:261-264`): sees `slot.fired || now >= deadline`,
\* sets `slot.fired = true` and returns `Poll::Ready(())` WITHOUT removing from `entries`
\* or clearing `waker`!
StdSleepPollFastReady ==
    /\ mode = "StdSleep"
    /\ sleepState = "Alive"
    /\ (slotFired \/ expired)
    /\ slotFired' = TRUE
    /\ sleepState' = "Ready"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, inEntries, slotWaker>>

\* `StdSleep::poll` registers waker + entry (`timeout.rs:265-297`).
\* Clock may cross deadline between line 261 and line 293 (post-registration recheck):
\* line 294 returns `Poll::Ready(())` while leaving `inEntries = TRUE` and `slotWaker = TRUE`!
StdSleepPollRegister ==
    /\ mode = "StdSleep"
    /\ sleepState = "Alive"
    /\ ~slotFired /\ ~expired /\ ~sleepRegistered
    /\ \E expiredAfterInsert \in BOOLEAN :
        /\ slotWaker' = TRUE
        /\ inEntries' = TRUE
        /\ sleepRegistered' = TRUE
        /\ expired' = expiredAfterInsert
        /\ sleepState' = IF expiredAfterInsert THEN "Ready" ELSE "Alive"
        /\ UNCHANGED <<mode, cancelled, hasDeadline, waiters, guardState,
                       cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                       tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                       innerTriggeredCancel, innerDropSawCancelled, slotFired>>

\* `std_timer_loop` pops expired entry and wakes waker (`timeout.rs:200-232`).
StdTimerThreadFire ==
    /\ mode = "StdSleep"
    /\ inEntries /\ expired
    /\ inEntries' = FALSE
    /\ slotFired' = TRUE
    /\ slotWaker' = FALSE
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, sleepState>>

\* `StdSleep::drop` (`timeout.rs:301-320`): only removes from `entries` if
\* `registered && !slot.fired`!
StdSleepDrop ==
    /\ mode = "StdSleep"
    /\ sleepState /= "Dropped"
    /\ inEntries' = IF sleepRegistered /\ ~slotFired THEN FALSE ELSE inEntries
    /\ slotWaker' = FALSE
    /\ sleepState' = "Dropped"
    /\ UNCHANGED <<mode, cancelled, hasDeadline, expired, waiters, guardState,
                   cfState, cfWoken, cfOps, sawCancelled, isCancelledDroppedBack,
                   tfState, tfSleepArmed, tfTimerFired, tfOutcome, innerAlive,
                   innerTriggeredCancel, innerDropSawCancelled,
                   sleepRegistered, slotFired>>

\* ===========================================================================
\* Next & Spec
\* ===========================================================================

Terminated ==
    /\ \/ (mode = "Cancel" /\ guardState /= "Armed" /\ cfState \in {"Ready", "Dropped"})
       \/ (mode = "TimeoutFuture" /\ tfOutcome \in {"Ok", "TimedOut", "Dropped"})
       \/ (mode = "StdSleep" /\ sleepState = "Dropped")
    /\ UNCHANGED vars

Next ==
    \/ CancelClockExpires \/ CancelObserve \/ GuardCancel \/ GuardDisarm
    \/ CfPollFirst \/ CfPollWoken \/ CfRepollNewWaker \/ CfDrop
    \/ TfClockExpires \/ TfTimerFires \/ TfPollPending \/ TfPollAbort
    \/ TfPollInnerReadyNormal \/ TfPollInnerReadyCooperativeTimeout
    \/ TfPollInnerPanicsCaught \/ TfDropRunning
    \/ SleepClockExpires \/ StdSleepPollFastReady \/ StdSleepPollRegister
    \/ StdTimerThreadFire \/ StdSleepDrop
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Intended invariants (violations confirm bugs TO-1 .. TO-4)
\* ===========================================================================

\* TO-1a: A disarmed guard (request completed normally) must NOT flip
\* `is_cancelled()` to TRUE when wall-clock passes the old deadline.
DisarmedNotCancelled ==
    (mode = "Cancel" /\ guardState = "Disarmed") => ~IsCancelled

\* TO-1b: Whenever `is_cancelled()` is TRUE while a `CancelledFuture` is parked,
\* that future must have been woken (no permanent hang while `is_cancelled() == true`).
NoLostDeadlineWakeup ==
    (mode = "Cancel" /\ cfState = "Parked" /\ IsCancelled) => cfWoken

\* TO-2: Waiter list never holds more wakers than live parked futures (no leak
\* on drop or re-poll with a new waker).
WaitersBoundedByLive ==
    mode = "Cancel" => waiters <= (IF cfState = "Parked" THEN 1 ELSE 0)

\* TO-3a: A caught panic inside `inner.poll(cx)` must leave `TimeoutFuture`
\* `Done`, `inner` dropped, and `CancelGuard` cancelled (not `Running`/`Armed`).
PanicLeavesDoneAndDisposed ==
    (mode = "TimeoutFuture" /\ tfOutcome = "Panicked")
        => (tfState = "Done" /\ ~innerAlive /\ guardState = "Cancelled" /\ cancelled)

\* TO-3b: Returning `Poll::Ready(Ok(output))` normally (without inner
\* cooperatively triggering cancel) must NOT mark `Cancellation` cancelled.
NoCancelOnNormalOk ==
    (mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ ~innerTriggeredCancel) => ~cancelled

\* TO-3c: Whenever `inner` is dropped on timeout or `TimeoutFuture::drop`,
\* `inner`'s Drop impl must observe `is_cancelled() == true`.
DropCancelsBeforeInnerDrop ==
    mode = "TimeoutFuture" => innerDropSawCancelled /= "False"

\* TO-4a: Dropping `StdSleep` must NEVER leave a dead entry in `STD_TIMER.entries`.
DroppedSleepHasNoEntry ==
    (mode = "StdSleep" /\ sleepState = "Dropped") => (~inEntries /\ ~slotWaker)

\* TO-4b: Once `StdSleep::poll` returns `Poll::Ready(())`, no entry or waker
\* remains in `STD_TIMER`.
ReadySleepHasNoEntry ==
    (mode = "StdSleep" /\ sleepState = "Ready") => (~inEntries /\ ~slotWaker)

\* Probes
ProbeCancelTrigger == ~(mode = "Cancel" /\ cfState = "Ready" /\ cancelled)
ProbeCancelDisarmed == ~(mode = "Cancel" /\ guardState = "Disarmed")
ProbeTfTimedOut == ~(mode = "TimeoutFuture" /\ tfOutcome = "TimedOut")
ProbeTfNormalOk == ~(mode = "TimeoutFuture" /\ tfOutcome = "Ok" /\ ~innerTriggeredCancel)
ProbeStdSleepFired == ~(mode = "StdSleep" /\ sleepState = "Ready" /\ slotFired /\ ~inEntries)
=============================================================================
