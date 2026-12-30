----------------------------- MODULE WsInitHook -----------------------------
\* Model of `InitHookFuture` and `OpState` in
\* `crates/artemis-axum/src/ws/connection.rs`.
\*
\* `InitHookFuture` replaces the unguarded `CatchUnwind` wrapper + boxed
\* `async move` future with an explicit 3-state enum
\* (`NotStarted | Polling | Done`) advancing via `std::mem::replace(..., Done)`.
\* `OpState` adds an explicit `Done` terminal variant replacing the empty-slice
\* `ImmediateError(Box::new([]))` sentinel.
\*
\* Both machines keep user closures/futures/streams outside `catch_unwind`
\* closures so a poll panic stops unwinding BEFORE the user object is dropped;
\* `drop_isolated` then runs in normal execution, preventing both an uncaught
\* drop panic from escaping `Connection::poll_signals` / `poll_next_op` and a
\* double-panic process abort when a future panics in both `poll` and `Drop`.
\*
\* `Plant = "none"` checks the fixed Rust implementation.
\* `Plant = "catchUnwind"` re-introduces the original `CatchUnwind` bug (inner
\* future dropped un-isolated inside `async move` before `poll_signals` runs
\* `drop_isolated`, and not moved to `Done` on completion/panic).
\* `Plant = "moveBeforeCatch"` re-introduces moving an `OpState` future/stream
\* into a local inside `catch_unwind`, causing a double-panic abort when both
\* `poll` and `Drop` panic.
EXTENDS Naturals

CONSTANTS MaxNexts, Plant

InitStates == {"notStarted", "polling", "done"}
OpStates   == {"immediateError", "subscribing", "streaming", "done"}
Outcomes   == {"none", "accepted", "rejected", "panicked"}

VARIABLES
    \* --- InitHookFuture ---
    initState,       \* "notStarted" | "polling" | "done"
    closureHeld,     \* Arc<AsyncInitFn> held in NotStarted
    initFutHeld,     \* BoxFuture held in Polling (or leaked in CatchUnwind plant)
    initOutcome,     \* "none" | "accepted" | "rejected" | "panicked"
    \* --- OpState ---
    opState,         \* "immediateError" | "subscribing" | "streaming" | "done"
    subFutHeld,      \* SubscribeFuture held in Subscribing
    streamHeld,      \* ResponseStream held in Streaming
    opNexts,         \* 0..MaxNexts (model bound on Ready(Some) yields)
    opDoneFrame,     \* "none" | "error" | "complete" | "dropped"
    \* --- Safety & probe observables ---
    uncaughtPanic,   \* a panic escaped into the connection task
    doublePanic,     \* a drop panicked while already unwinding (process abort)
    repolled,        \* a consumed/panicked user future was polled again
    hist             \* reachability flags for probes

vars == <<initState, closureHeld, initFutHeld, initOutcome,
          opState, subFutHeld, streamHeld, opNexts, opDoneFrame,
          uncaughtPanic, doublePanic, repolled, hist>>

Init ==
    /\ initState = "notStarted"
    /\ closureHeld = TRUE
    /\ initFutHeld = FALSE
    /\ initOutcome = "none"
    /\ opState \in {"immediateError", "subscribing"}
    /\ subFutHeld = (opState = "subscribing")
    /\ streamHeld = FALSE
    /\ opNexts = 0
    /\ opDoneFrame = "none"
    /\ uncaughtPanic = FALSE
    /\ doublePanic = FALSE
    /\ repolled = FALSE
    /\ hist = [
         initClosurePanic     |-> FALSE,
         initPollAndDropPanic |-> FALSE,
         initReadyDropPanic   |-> FALSE,
         initDropMidAwait     |-> FALSE,
         opSubErrDropPanic    |-> FALSE,
         opSubOkDropPanic     |-> FALSE,
         opStreamPollDrop     |-> FALSE,
         opStreamEndDrop      |-> FALSE,
         opDropMidAwait       |-> FALSE
       ]

TypeOK ==
    /\ initState \in InitStates
    /\ closureHeld \in BOOLEAN
    /\ initFutHeld \in BOOLEAN
    /\ initOutcome \in Outcomes
    /\ opState \in OpStates
    /\ subFutHeld \in BOOLEAN
    /\ streamHeld \in BOOLEAN
    /\ opNexts \in 0..MaxNexts
    /\ opDoneFrame \in {"none", "error", "complete", "dropped"}
    /\ uncaughtPanic \in BOOLEAN
    /\ doublePanic \in BOOLEAN
    /\ repolled \in BOOLEAN

-----------------------------------------------------------------------------
\* InitHookFuture transitions (`InitHookFuture::poll` & `InitHookFuture::drop`).

\* First poll from NotStarted: closure panics before returning a future.
\* `hook` is borrowed by `catch_unwind(|| hook(init))` and dropped via
\* `drop_isolated(hook)` AFTER unwinding stops, so a drop panic on `hook`
\* neither escapes nor causes a double-panic abort.
InitClosurePanics ==
    /\ initState = "notStarted"
    /\ \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ closureHeld' = FALSE
       /\ initFutHeld' = FALSE
       /\ initOutcome' = "panicked"
       /\ hist' = [hist EXCEPT !.initClosurePanic = TRUE]
       /\ UNCHANGED <<opState, subFutHeld, streamHeld, opNexts, opDoneFrame,
                      uncaughtPanic, doublePanic, repolled>>

\* First poll from NotStarted: closure returns a future, immediately polled
\* via `poll_inner` (`Pending`, `Ready(accepted|rejected)`, or `poll` panic).
InitStartToPending ==
    /\ initState = "notStarted"
    /\ initState' = "polling"
    /\ closureHeld' = FALSE
    /\ initFutHeld' = TRUE
    /\ UNCHANGED <<initOutcome, opState, subFutHeld, streamHeld, opNexts,
                   opDoneFrame, uncaughtPanic, doublePanic, repolled, hist>>

InitStartToReady ==
    /\ initState = "notStarted"
    /\ \E res \in {"accepted", "rejected"} :
       \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ closureHeld' = FALSE
       /\ initFutHeld' = (Plant = "catchUnwind")
       /\ initOutcome' = res
       /\ uncaughtPanic' = (uncaughtPanic \/ (Plant = "catchUnwind" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.initReadyDropPanic = hist.initReadyDropPanic \/ dropPanics]
       /\ UNCHANGED <<opState, subFutHeld, streamHeld, opNexts, opDoneFrame,
                      doublePanic, repolled>>

InitStartPollPanics ==
    /\ initState = "notStarted"
    /\ \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ closureHeld' = FALSE
       /\ initFutHeld' = (Plant = "catchUnwind")
       /\ initOutcome' = "panicked"
       /\ uncaughtPanic' = (uncaughtPanic \/ (Plant = "catchUnwind" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.initPollAndDropPanic = hist.initPollAndDropPanic \/ dropPanics]
       /\ UNCHANGED <<opState, subFutHeld, streamHeld, opNexts, opDoneFrame,
                      doublePanic, repolled>>

\* Subsequent poll in Polling (`poll_inner`).
InitPollPending ==
    /\ initState = "polling"
    /\ UNCHANGED vars

InitPollReady ==
    /\ initState = "polling"
    /\ \E res \in {"accepted", "rejected"} :
       \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ initFutHeld' = (Plant = "catchUnwind")
       /\ initOutcome' = res
       /\ uncaughtPanic' = (uncaughtPanic \/ (Plant = "catchUnwind" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.initReadyDropPanic = hist.initReadyDropPanic \/ dropPanics]
       /\ UNCHANGED <<closureHeld, opState, subFutHeld, streamHeld, opNexts,
                      opDoneFrame, doublePanic, repolled>>

InitPollPanics ==
    /\ initState = "polling"
    /\ \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ initFutHeld' = (Plant = "catchUnwind")
       /\ initOutcome' = "panicked"
       /\ uncaughtPanic' = (uncaughtPanic \/ (Plant = "catchUnwind" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.initPollAndDropPanic = hist.initPollAndDropPanic \/ dropPanics]
       /\ UNCHANGED <<closureHeld, opState, subFutHeld, streamHeld, opNexts,
                      opDoneFrame, doublePanic, repolled>>

\* Hostile poll after completion: with `InitHookFuture::Done` the inner future
\* is already gone (`~initFutHeld`), so it can never be re-polled.
InitHostileRepoll ==
    /\ initState = "done"
    /\ initFutHeld
    /\ repolled' = TRUE
    /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                   opState, subFutHeld, streamHeld, opNexts, opDoneFrame,
                   uncaughtPanic, doublePanic, hist>>

\* Mid-`.await` cancellation (`InitHookFuture::drop` from NotStarted or Polling).
InitDropped ==
    /\ initState \in {"notStarted", "polling"}
    /\ \E dropPanics \in BOOLEAN :
       /\ initState' = "done"
       /\ closureHeld' = FALSE
       /\ initFutHeld' = FALSE
       /\ hist' = [hist EXCEPT !.initDropMidAwait =
                       hist.initDropMidAwait \/ (initState = "polling" /\ dropPanics)]
       /\ UNCHANGED <<initOutcome, opState, subFutHeld, streamHeld, opNexts,
                      opDoneFrame, uncaughtPanic, doublePanic, repolled>>

-----------------------------------------------------------------------------
\* OpState transitions (`poll_op_parts`, `poll_op_inner`, `poll_op_streaming`,
\* and `OpSlot::drop`).

OpImmediateError ==
    /\ opState = "immediateError"
    /\ opState' = "done"
    /\ opDoneFrame' = "error"
    /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                   subFutHeld, streamHeld, opNexts,
                   uncaughtPanic, doublePanic, repolled, hist>>

OpSubPending ==
    /\ opState = "subscribing"
    /\ UNCHANGED vars

OpSubErr ==
    /\ opState = "subscribing"
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "done"
       /\ subFutHeld' = FALSE
       /\ opDoneFrame' = "error"
       /\ hist' = [hist EXCEPT !.opSubErrDropPanic = hist.opSubErrDropPanic \/ dropPanics]
       /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                      streamHeld, opNexts, uncaughtPanic, doublePanic, repolled>>

\* `Subscribing` resolves `Ok(stream)` -> drops `SubscribeFuture` via
\* `drop_isolated`, enters `Streaming(stream)`, and immediately polls `stream`.
OpSubOkToStreaming ==
    /\ opState = "subscribing"
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "streaming"
       /\ subFutHeld' = FALSE
       /\ streamHeld' = TRUE
       /\ hist' = [hist EXCEPT !.opSubOkDropPanic = hist.opSubOkDropPanic \/ dropPanics]
       /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                      opNexts, opDoneFrame, uncaughtPanic, doublePanic, repolled>>

OpSubPollPanics ==
    /\ opState = "subscribing"
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "done"
       /\ subFutHeld' = FALSE
       /\ opDoneFrame' = "error"
       /\ doublePanic' = (doublePanic \/ (Plant = "moveBeforeCatch" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.opSubErrDropPanic = hist.opSubErrDropPanic \/ dropPanics]
       /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                      streamHeld, opNexts, uncaughtPanic, repolled>>

OpStreamNext ==
    /\ opState = "streaming"
    /\ opNexts < MaxNexts
    /\ opNexts' = opNexts + 1
    /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                   opState, subFutHeld, streamHeld, opDoneFrame,
                   uncaughtPanic, doublePanic, repolled, hist>>

OpStreamEnd ==
    /\ opState = "streaming"
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "done"
       /\ streamHeld' = FALSE
       /\ opDoneFrame' = "complete"
       /\ hist' = [hist EXCEPT !.opStreamEndDrop = hist.opStreamEndDrop \/ dropPanics]
       /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                      subFutHeld, opNexts, uncaughtPanic, doublePanic, repolled>>

\* Serialization panic (or stream poll panic) inside `poll_op_streaming`:
\* `state` stays `Streaming(stream)` across the unwind boundary so `stream` is
\* dropped only after `catch_unwind` in `poll_op_parts` via `drop_isolated`.
\* (Note: a source that panics in both `poll_next` and `Drop` unwinds inside
\* `artemis-core`'s `ResponseStream`, documented in `spec/README.md`.)
OpStreamPollPanics ==
    /\ opState = "streaming"
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "done"
       /\ streamHeld' = FALSE
       /\ opDoneFrame' = "error"
       /\ doublePanic' = (doublePanic \/ (Plant = "moveBeforeCatch" /\ dropPanics))
       /\ hist' = [hist EXCEPT !.opStreamPollDrop = hist.opStreamPollDrop \/ dropPanics]
       /\ UNCHANGED <<initState, closureHeld, initFutHeld, initOutcome,
                      subFutHeld, opNexts, uncaughtPanic, repolled>>

\* Mid-`.await` cancellation (`OpSlot::drop` from any active state).
OpDropped ==
    /\ opState \in {"immediateError", "subscribing", "streaming"}
    /\ \E dropPanics \in BOOLEAN :
       /\ opState' = "done"
       /\ subFutHeld' = FALSE
       /\ streamHeld' = FALSE
       /\ opDoneFrame' = "dropped"
       /\ hist' = [hist EXCEPT !.opDropMidAwait =
                       hist.opDropMidAwait \/ (opState = "streaming" /\ dropPanics)]
       /\ UNCHANGED <<initOutcome, initState, closureHeld, initFutHeld,
                      opNexts, uncaughtPanic, doublePanic, repolled>>

Terminated ==
    /\ initState = "done" /\ opState = "done"
    /\ UNCHANGED vars

Next ==
    \/ InitClosurePanics \/ InitStartToPending \/ InitStartToReady \/ InitStartPollPanics
    \/ InitPollPending \/ InitPollReady \/ InitPollPanics \/ InitHostileRepoll \/ InitDropped
    \/ OpImmediateError \/ OpSubPending \/ OpSubErr \/ OpSubOkToStreaming \/ OpSubPollPanics
    \/ OpStreamNext \/ OpStreamEnd \/ OpStreamPollPanics \/ OpDropped
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants

NoUncaughtPanic == ~uncaughtPanic
NoDoublePanicAbort == ~doublePanic
NoRepollAfterDone == ~repolled

InitResourcesMatchState ==
    /\ closureHeld = (initState = "notStarted")
    /\ initFutHeld = (initState = "polling")
    /\ (initOutcome # "none") => (initState = "done")

OpResourcesMatchState ==
    /\ subFutHeld = (opState = "subscribing")
    /\ streamHeld = (opState = "streaming")
    /\ (opDoneFrame # "none") => (opState = "done")

DoneIsTerminal ==
    [][ /\ (initState = "done" => initState' = "done")
        /\ (opState = "done" => opState' = "done") ]_vars

-----------------------------------------------------------------------------
\* Reachability probes (each must be reported violated = reachable)

ProbeInitClosurePanic     == ~hist.initClosurePanic
ProbeInitPollAndDropPanic == ~hist.initPollAndDropPanic
ProbeInitReadyDropPanic   == ~hist.initReadyDropPanic
ProbeInitDropMidAwait     == ~hist.initDropMidAwait
ProbeOpSubErrDropPanic    == ~hist.opSubErrDropPanic
ProbeOpSubOkDropPanic     == ~hist.opSubOkDropPanic
ProbeOpStreamPollDrop     == ~hist.opStreamPollDrop
ProbeOpStreamEndDrop      == ~hist.opStreamEndDrop
ProbeOpDropMidAwait       == ~hist.opDropMidAwait
=============================================================================
