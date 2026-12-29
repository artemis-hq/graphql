---------------------------- MODULE ShutdownDrain ----------------------------
\* Full composition of `Shutdown`'s drain tracker (`DrainState`, `DrainEvent`,
\* `DrainEffect`, `transition`, `ShutdownInner::apply`, `Shutdown::trigger`,
\* `Shutdown::wait_drained`, `StreamGuard::drop`, `StreamShutdown` in
\* `src/shutdown.rs`) with:
\* - Actor 1 (`ws`): `GraphQLWs::handle` (`src/ws/mod.rs`) eagerly registering
\*   `StreamShutdown::from_shutdown` BEFORE returning HTTP `101 Switching
\*   Protocols` + `upgrade.on_upgrade(move |socket| connection::run_with_shutdown(...))`
\*   (`src/ws/connection.rs`), including both normal upgrade completion and
\*   aborted upgrades (closure dropped without running `connection::run_with_shutdown`).
\* - Actor 2 (`st`): direct SSE / `multipart/mixed` stream (`src/sse.rs`,
\*   `src/multipart.rs`), which registers synchronously before returning the
\*   HTTP response, calls `release_wait()` on terminal frame (`complete` /
\*   close delimiter), and releases `StreamGuard` on `Drop`.
\*
\* `ShutdownWait.tla` models the line-by-line `poll_triggered` /
\* `register_waiter` / `reregister_waiter` / `Notify` interleavings separately.
EXTENDS Naturals

VARIABLES
    \* DrainState in ShutdownInner.state (`src/shutdown.rs`)
    phase,            \* "Running" | "Draining" | "Drained"
    active,           \* 0..2
    \* Deferred Notify calls after CAS in ShutdownInner::apply (`src/shutdown.rs`)
    pendTrigNotif,    \* BOOLEAN: trigger_notify.notify_waiters() pending
    pendDrainNotif,   \* BOOLEAN: drain_notify.notify_waiters() pending
    \* Trigger caller
    trigCalled,       \* BOOLEAN: Shutdown::trigger() has been invoked
    \* Shutdown::wait_drained (`src/shutdown.rs`)
    waiterPc,         \* "idle" | "fast" | "enable" | "seqcst" | "await" | "done" | "cancelled"
    drainWaitReg,     \* "none" | "registered" | "notified"
    \* Actor 1: WebSocket upgrade through GraphQLWs::handle -> on_upgrade
    wsStage,          \* "init" | "upgrading" | "open" | "closing" | "closed" | "aborted"
    wsPreTrigger,     \* BOOLEAN: HTTP 101 was accepted before Shutdown::trigger
    wsTrigInGap,      \* BOOLEAN: trigger fired while wsStage = "upgrading"
    wsShut,           \* "uncreated" | "armed" | "draining" | "already" | "none"
    \* Actor 2: Direct stream (SSE / multipart)
    stStage,          \* "init" | "open" | "draining" | "closed"
    stPreTrigger,     \* BOOLEAN: stream opened before Shutdown::trigger
    stShut            \* "uncreated" | "armed" | "draining" | "already" | "none"

vars == <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
          waiterPc, drainWaitReg,
          wsStage, wsPreTrigger, wsTrigInGap, wsShut,
          stStage, stPreTrigger, stShut>>

TypeOK ==
    /\ phase \in {"Running", "Draining", "Drained"}
    /\ active \in 0..2
    /\ pendTrigNotif \in BOOLEAN
    /\ pendDrainNotif \in BOOLEAN
    /\ trigCalled \in BOOLEAN
    /\ waiterPc \in {"idle", "fast", "enable", "seqcst", "await", "done", "cancelled"}
    /\ drainWaitReg \in {"none", "registered", "notified"}
    /\ wsStage \in {"init", "upgrading", "open", "closing", "closed", "aborted"}
    /\ wsPreTrigger \in BOOLEAN
    /\ wsTrigInGap \in BOOLEAN
    /\ wsShut \in {"uncreated", "armed", "draining", "already", "none"}
    /\ stStage \in {"init", "open", "draining", "closed"}
    /\ stPreTrigger \in BOOLEAN
    /\ stShut \in {"uncreated", "armed", "draining", "already", "none"}

Init ==
    /\ phase = "Running"
    /\ active = 0
    /\ pendTrigNotif = FALSE
    /\ pendDrainNotif = FALSE
    /\ trigCalled = FALSE
    /\ waiterPc = "idle"
    /\ drainWaitReg = "none"
    /\ wsStage = "init"
    /\ wsPreTrigger = FALSE
    /\ wsTrigInGap = FALSE
    /\ wsShut = "uncreated"
    /\ stStage = "init"
    /\ stPreTrigger = FALSE
    /\ stShut = "uncreated"

\* Pure transition(DrainState, DrainEvent::Release) (`src/shutdown.rs`)
ReleaseGuard ==
    IF phase = "Running" THEN
        /\ active' = IF active > 0 THEN active - 1 ELSE 0
        /\ UNCHANGED <<phase, pendDrainNotif>>
    ELSE IF phase = "Draining" THEN
        IF active <= 1 THEN
            /\ phase' = "Drained"
            /\ active' = 0
            /\ pendDrainNotif' = TRUE
        ELSE
            /\ active' = active - 1
            /\ UNCHANGED <<phase, pendDrainNotif>>
    ELSE
        UNCHANGED <<phase, active, pendDrainNotif>>

\* ---------------------------------------------------------------------------
\* Shutdown::trigger (`src/shutdown.rs`, `ShutdownInner::apply`)
\* ---------------------------------------------------------------------------
Trigger ==
    /\ ~trigCalled
    /\ trigCalled' = TRUE
    /\ wsTrigInGap' = (wsStage = "upgrading" /\ wsPreTrigger)
    /\ IF phase = "Running" THEN
           IF active = 0 THEN
               /\ phase' = "Drained"
               /\ active' = 0
               /\ pendTrigNotif' = TRUE
               /\ pendDrainNotif' = TRUE
           ELSE
               /\ phase' = "Draining"
               /\ pendTrigNotif' = TRUE
               /\ UNCHANGED <<active, pendDrainNotif>>
       ELSE
           UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif>>
    /\ UNCHANGED <<waiterPc, drainWaitReg,
                   wsStage, wsPreTrigger, wsShut,
                   stStage, stPreTrigger, stShut>>

\* Deferred notify_waiters() calls after CAS (`src/shutdown.rs`)
FlushTriggerNotify ==
    /\ pendTrigNotif
    /\ pendTrigNotif' = FALSE
    /\ UNCHANGED <<phase, active, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

FlushDrainNotify ==
    /\ pendDrainNotif
    /\ pendDrainNotif' = FALSE
    /\ drainWaitReg' = IF drainWaitReg = "registered" THEN "notified" ELSE drainWaitReg
    /\ UNCHANGED <<phase, active, pendTrigNotif, trigCalled,
                   waiterPc,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

\* ---------------------------------------------------------------------------
\* Shutdown::wait_drained (`src/shutdown.rs`)
\* ---------------------------------------------------------------------------
WaitStart ==
    /\ waiterPc = "idle"
    /\ waiterPc' = "fast"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

WaitFastCheck ==
    /\ waiterPc = "fast"
    /\ waiterPc' = IF phase = "Drained" THEN "done" ELSE "enable"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

WaitEnable ==
    /\ waiterPc = "enable"
    /\ drainWaitReg' = "registered"
    /\ waiterPc' = "seqcst"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

WaitSeqCstCheck ==
    /\ waiterPc = "seqcst"
    /\ IF phase = "Drained" THEN
           /\ waiterPc' = "done"
           /\ drainWaitReg' = "none"
       ELSE
           /\ waiterPc' = "await"
           /\ UNCHANGED drainWaitReg
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

WaitAwaitWake ==
    /\ waiterPc = "await"
    /\ drainWaitReg = "notified"
    /\ drainWaitReg' = "none"
    /\ waiterPc' = "fast"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

WaitCancel ==
    /\ waiterPc \in {"fast", "enable", "seqcst", "await"}
    /\ waiterPc' = "cancelled"
    /\ drainWaitReg' = "none"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut,
                   stStage, stPreTrigger, stShut>>

\* ---------------------------------------------------------------------------
\* Actor 1 (FIXED): GraphQLWs::handle (`src/ws/mod.rs`) -> on_upgrade
\* ---------------------------------------------------------------------------
\* Registers StreamShutdown::from_shutdown eagerly BEFORE returning HTTP 101.
WsHandleUpgrade ==
    /\ wsStage = "init"
    /\ wsStage' = "upgrading"
    /\ wsPreTrigger' = (phase = "Running")
    /\ IF phase = "Running" THEN
           /\ active' = active + 1
           /\ wsShut' = "armed"
           /\ UNCHANGED phase
       ELSE
           /\ wsShut' = "already"
           /\ UNCHANGED <<phase, active>>
    /\ UNCHANGED <<pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* Upgrade cancelled / response dropped before on_upgrade runs:
\* dropping the on_upgrade closure drops StreamShutdown -> StreamGuard::drop.
WsUpgradeAborted ==
    /\ wsStage = "upgrading"
    /\ wsStage' = "aborted"
    /\ IF wsShut = "armed" THEN ReleaseGuard
       ELSE UNCHANGED <<phase, active, pendDrainNotif>>
    /\ wsShut' = "none"
    /\ UNCHANGED <<pendTrigNotif, trigCalled,
                   waiterPc, drainWaitReg, wsPreTrigger, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* Hyper spawns on_upgrade -> connection::run_with_shutdown checks `is_triggered()`
\* (handling BOTH `AlreadyTriggered` AND `ArmedUnregistered` triggered in the gap!).
WsOnUpgradeStart ==
    /\ wsStage = "upgrading"
    /\ IF wsShut = "already" \/ (wsShut = "armed" /\ phase /= "Running") THEN
           \* Immediately enters Closing(GoingAway); teardown_state calls release_wait()
           /\ wsStage' = "closing"
           /\ wsShut' = IF wsShut = "armed" THEN "draining" ELSE "none"
       ELSE
           /\ wsStage' = "open"
           /\ UNCHANGED wsShut
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg, wsPreTrigger, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* Open WS connection observes Shutdown::trigger (poll_signals / poll_triggered)
WsNoticeShutdown ==
    /\ wsStage = "open"
    /\ phase /= "Running"
    /\ wsStage' = "closing"
    /\ wsShut' = IF wsShut = "armed" THEN "draining" ELSE "none"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg, wsPreTrigger, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* Open WS connection closes on its own (client close / error / 4406 / timeout)
WsNormalClose ==
    /\ wsStage = "open"
    /\ wsStage' = "closing"
    /\ wsShut' = IF wsShut = "armed" THEN "draining" ELSE "none"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg, wsPreTrigger, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* Closing WS connection finishes flushing close frame -> enter_closed -> release_all()
WsFinishClosed ==
    /\ wsStage = "closing"
    /\ wsStage' = "closed"
    /\ IF wsShut \in {"armed", "draining"} THEN ReleaseGuard
       ELSE UNCHANGED <<phase, active, pendDrainNotif>>
    /\ wsShut' = "none"
    /\ UNCHANGED <<pendTrigNotif, trigCalled,
                   waiterPc, drainWaitReg, wsPreTrigger, wsTrigInGap,
                   stStage, stPreTrigger, stShut>>

\* ---------------------------------------------------------------------------
\* Actor 2: Direct stream (SSE / multipart: registers synchronously in response())
\* ---------------------------------------------------------------------------
StOpen ==
    /\ stStage = "init"
    /\ stPreTrigger' = (phase = "Running")
    /\ IF phase = "Running" THEN
           /\ active' = active + 1
           /\ stShut' = "armed"
           /\ stStage' = "open"
           /\ UNCHANGED phase
       ELSE
           /\ stShut' = "already"
           /\ stStage' = "open"
           /\ UNCHANGED <<phase, active>>
    /\ UNCHANGED <<pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut>>

StEmitTerminal ==
    /\ stStage = "open"
    /\ stStage' = "draining"
    /\ stShut' = IF stShut = "armed" THEN "draining" ELSE "none"
    /\ UNCHANGED <<phase, active, pendTrigNotif, pendDrainNotif, trigCalled,
                   waiterPc, drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut, stPreTrigger>>

StDrop ==
    /\ stStage \in {"open", "draining"}
    /\ stStage' = "closed"
    /\ IF stShut \in {"armed", "draining"} THEN ReleaseGuard
       ELSE UNCHANGED <<phase, active, pendDrainNotif>>
    /\ stShut' = "none"
    /\ UNCHANGED <<pendTrigNotif, trigCalled,
                   waiterPc, drainWaitReg,
                   wsStage, wsPreTrigger, wsTrigInGap, wsShut, stPreTrigger>>

Done ==
    /\ trigCalled
    /\ ~pendTrigNotif
    /\ ~pendDrainNotif
    /\ waiterPc \in {"done", "cancelled"}
    /\ wsStage \in {"init", "closed", "aborted"}
    /\ stStage \in {"init", "closed"}
    /\ UNCHANGED vars

Next ==
    \/ Trigger
    \/ FlushTriggerNotify
    \/ FlushDrainNotify
    \/ WaitStart
    \/ WaitFastCheck
    \/ WaitEnable
    \/ WaitSeqCstCheck
    \/ WaitAwaitWake
    \/ WaitCancel
    \/ WsHandleUpgrade
    \/ WsUpgradeAborted
    \/ WsOnUpgradeStart
    \/ WsNoticeShutdown
    \/ WsNormalClose
    \/ WsFinishClosed
    \/ StOpen
    \/ StEmitTerminal
    \/ StDrop
    \/ Done

\* A direct stream may end or be dropped at any time, but is only obliged to
\* end once it notices shutdown, and to drop once its terminal frame is out:
\* with plain fairness on `StDrop`, `DrainedEventuallyReached` would hold even
\* for a stream that ignores shutdown.
\* Fairness of `WsOnUpgradeStart \/ WsUpgradeAborted` assumes hyper resolves
\* every pending upgrade, including one whose `101` was replaced by another
\* response: true since hyper 1.13.1, which the `ws` feature requires.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(FlushTriggerNotify)
        /\ WF_vars(FlushDrainNotify)
        /\ WF_vars(WaitFastCheck)
        /\ WF_vars(WaitEnable)
        /\ WF_vars(WaitSeqCstCheck)
        /\ WF_vars(WaitAwaitWake)
        /\ WF_vars(WsOnUpgradeStart \/ WsUpgradeAborted)
        /\ WF_vars(WsNoticeShutdown)
        /\ WF_vars(WsFinishClosed)
        /\ WF_vars(phase /= "Running" /\ StEmitTerminal)
        /\ WF_vars(stStage = "draining" /\ StDrop)

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------
LiveGuards ==
    (IF wsShut \in {"armed", "draining"} THEN 1 ELSE 0)
    + (IF stShut \in {"armed", "draining"} THEN 1 ELSE 0)

ActiveCountMatchesGuards == active = LiveGuards
DrainedMeansZeroActive == (phase = "Drained") => (active = 0)
DrainingMeansPositiveActive == (phase = "Draining") => (active > 0)
DrainedOnlyAfterTrigger == (phase = "Drained") => trigCalled
WaitDrainedOnlyAfterDrained == (waiterPc = "done") => (phase = "Drained")

\* A WebSocket accepted (HTTP 101) before Shutdown::trigger MUST prevent
\* DrainState from reaching Drained (and wait_drained from completing) until
\* the connection finishes closing or its upgrade is aborted.
NoPrematureDrainDuringWsUpgrade ==
    (wsPreTrigger /\ wsStage \in {"upgrading", "open", "closing"})
        => (phase /= "Drained" /\ waiterPc /= "done")

\* Every pre-trigger accepted WS upgrade or direct stream holds a guard until
\* it closes or its upgrade is aborted.
PreTriggerAcceptedHoldsGuard ==
    /\ (wsPreTrigger /\ wsStage \in {"upgrading", "open", "closing"})
           => (wsShut \in {"armed", "draining"})
    /\ (stPreTrigger /\ stStage \in {"open", "draining"})
           => (stShut \in {"armed", "draining"})

\* Post-trigger streams and WS upgrades never hold a guard (never block drain).
PostTriggerNeverHoldsGuard ==
    /\ (~wsPreTrigger /\ wsStage /= "init") => (wsShut \notin {"armed", "draining"})
    /\ (~stPreTrigger /\ stStage /= "init") => (stShut \notin {"armed", "draining"})

\* ---------------------------------------------------------------------------
\* Temporal properties
\* ---------------------------------------------------------------------------
DrainedIsFinal == [][phase = "Drained" => phase' = "Drained"]_vars

DrainedEventuallyReached == trigCalled ~> (phase = "Drained")

WaitDrainedCompletes ==
    (trigCalled /\ waiterPc \in {"fast", "enable", "seqcst", "await"})
        ~> (waiterPc \in {"done", "cancelled"})

WsUpgradeGapClosesAndDrains ==
    (wsPreTrigger /\ wsStage = "upgrading" /\ trigCalled)
        ~> (wsStage \in {"closed", "aborted"} /\ phase = "Drained")

\* ---------------------------------------------------------------------------
\* Reachability probes (every probe must be REACHABLE)
\* ---------------------------------------------------------------------------
ProbeWsUpgradeGapWaitPending ==
    ~(wsPreTrigger /\ wsStage = "upgrading" /\ trigCalled /\ phase = "Draining" /\ waiterPc = "await")
ProbeWsUpgradeGapTriggeredEntersClosing ==
    ~(wsPreTrigger /\ wsTrigInGap /\ wsStage = "closing" /\ wsShut = "draining")
ProbeWsNormalDrain ==
    ~(wsPreTrigger /\ wsStage = "closed" /\ waiterPc = "done")
ProbeWsUpgradeAbortedDrain ==
    ~(wsPreTrigger /\ wsStage = "aborted" /\ waiterPc = "done")
ProbeWsPostTrigger ==
    ~(~wsPreTrigger /\ wsStage = "closing" /\ wsShut = "none" /\ phase = "Drained")
ProbeDirectStreamDrain ==
    ~(stPreTrigger /\ stStage = "closed" /\ waiterPc = "done")
ProbeBothActive == ~(active = 2)
ProbeWaitCancelled == ~(waiterPc = "cancelled")
ProbeWaitSeqCstCatchesDrain ==
    ~(waiterPc = "seqcst" /\ phase = "Drained" /\ drainWaitReg = "registered")
ProbeWaitWokenByNotify ==
    ~(waiterPc = "await" /\ drainWaitReg = "notified")
ProbeZeroActiveImmediateDrain ==
    ~(trigCalled /\ phase = "Drained" /\ wsStage = "init" /\ stStage = "init" /\ waiterPc = "done")
=============================================================================
