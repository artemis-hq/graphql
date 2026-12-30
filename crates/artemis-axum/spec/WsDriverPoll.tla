---------------------------- MODULE WsDriverPoll ----------------------------
\* Model of `Connection::poll_conn`, `poll_signals`, `poll_write`, and
\* `should_self_wake` (src/ws/connection.rs) capturing the coupling between:
\*   - the per-poll `BUDGET` loop,
\*   - signal/future waker registration (`poll_signals`), where Tokio's
\*     `Sleep`, `Interval`, and the async `InitHookFuture` only register their
\*     waker / begin executing on their first `poll(cx)`,
\*   - the phase-DAG order of `poll_signals` (shutdown -> AwaitingInit ->
\*     Initialising -> Ready -> Closing/Answering),
\*   - the budget-exhaustion yield decision (`should_self_wake`):
\*       `!needs_flush || (phase.is_open() && control_len < CONTROL_LIMIT && readable)`.
\*
\* Models the unified `ConnState` driver with DAG-ordered `poll_signals` and
\* a post-loop `poll_signals` call before checking `Phase::Closed` /
\* `should_self_wake`. All safety invariants and liveness properties pass
\* even when the peer stops reading permanently (no `WF(StartReading)`).
EXTENDS Naturals, Sequences

CONSTANTS Limit, Budget, MaxMsgs

Msgs == {"init", "ping", "pong", "invalid", "close"}
Phases == {"awaitingInit", "initialising", "ready", "closing", "answering", "closed"}
CloseFrames == {"none", "queued", "flushing"}
Pcs == {"idle", "signals", "read", "write", "flush"}

VARIABLES
    \* --- Unified ConnState (`src/ws/connection.rs`) ---
    phase,           \* ConnState::phase()
    closeFrame,      \* CloseFrameState in Closing ("queued" | "flushing"), else "none"
    control,         \* ControlQueue length (0..Limit+2)
    needsFlush,      \* needs_flush: bool
    readable,        \* wake.readable: AtomicBool

    \* --- Futures / timers: whether present in ConnState and polled at least once ---
    initTimerArmed,  \* ConnState::AwaitingInit.timer polled
    hookPending,     \* ConnState::Initialising.hook present
    hookArmed,       \* hook polled at least once
    kaExists,        \* ConnState::Ready.keep_alive.is_some()
    kaArmed,         \* keep_alive polled at least once
    closeTimerArmed, \* ConnState::Closing.timer / Answering.timer polled

    \* --- Poll loop locals ---
    pc,              \* "idle" | "signals" | "read" | "write" | "flush"
    budget,          \* 0..Budget
    progress,        \* made progress in current outer iteration

    \* --- Runtime / waker state ---
    taskWoken,       \* connection task is scheduled to be polled
    readWait,        \* socket read waker registered (poll_next returned Pending)
    writeWait,       \* socket write waker registered (poll_ready/poll_flush returned Pending)

    \* --- External signal readiness (can fire only once armed) ---
    sigInitTimeout,  \* init timer expired
    sigHookDone,     \* "none" | "accept" | "reject": async hook resolved
    sigCloseTimeout, \* close timer expired

    \* --- Environment (peer & socket) ---
    sinkReady,       \* socket write/flush can make progress
    inbound,         \* client messages waiting to be read
    sent,            \* client messages sent so far (model-only bound)
    clientClosed,    \* client already sent close frame
    asyncHook,       \* whether config.init is Async (TRUE) or Sync/None (FALSE)

    \* --- Observables for properties / probes ---
    closes,          \* number of close frames handed to socket
    afterClose,      \* frame handed to socket after our close frame
    closeOut,        \* our close frame was flushed
    replyOut,        \* peer close reply was flushed
    gaveUp           \* closed by CloseTimeout

vars == <<phase, closeFrame, control, needsFlush, readable,
          initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
          pc, budget, progress, taskWoken, readWait, writeWait,
          sigInitTimeout, sigHookDone, sigCloseTimeout,
          sinkReady, inbound, sent, clientClosed, asyncHook,
          closes, afterClose, closeOut, replyOut, gaveUp>>

Open == phase \in {"awaitingInit", "initialising", "ready"}
ReadPending == Open /\ control < Limit /\ readable

TypeOK ==
    /\ phase \in Phases
    /\ closeFrame \in CloseFrames
    /\ control \in 0..(Limit + 2)
    /\ needsFlush \in BOOLEAN
    /\ readable \in BOOLEAN
    /\ initTimerArmed \in BOOLEAN
    /\ hookPending \in BOOLEAN
    /\ hookArmed \in BOOLEAN
    /\ kaExists \in BOOLEAN
    /\ kaArmed \in BOOLEAN
    /\ closeTimerArmed \in BOOLEAN
    /\ pc \in Pcs
    /\ budget \in 0..Budget
    /\ progress \in BOOLEAN
    /\ taskWoken \in BOOLEAN
    /\ readWait \in BOOLEAN
    /\ writeWait \in BOOLEAN
    /\ sigInitTimeout \in BOOLEAN
    /\ sigHookDone \in {"none", "accept", "reject"}
    /\ sigCloseTimeout \in BOOLEAN
    /\ sinkReady \in BOOLEAN
    /\ inbound \in Seq(Msgs)
    /\ sent \in 0..MaxMsgs
    /\ clientClosed \in BOOLEAN
    /\ asyncHook \in BOOLEAN
    /\ closes \in 0..2
    /\ afterClose \in BOOLEAN
    /\ closeOut \in BOOLEAN
    /\ replyOut \in BOOLEAN
    /\ gaveUp \in BOOLEAN

Init ==
    /\ phase = "awaitingInit"
    /\ closeFrame = "none"
    /\ control = 0
    /\ needsFlush = FALSE
    /\ readable = TRUE
    /\ initTimerArmed = FALSE
    /\ hookPending = FALSE
    /\ hookArmed = FALSE
    /\ kaExists = FALSE
    /\ kaArmed = FALSE
    /\ closeTimerArmed = FALSE
    /\ pc = "idle"
    /\ budget = 0
    /\ progress = FALSE
    /\ taskWoken = TRUE
    /\ readWait = FALSE
    /\ writeWait = FALSE
    /\ sigInitTimeout = FALSE
    /\ sigHookDone = "none"
    /\ sigCloseTimeout = FALSE
    /\ sinkReady = TRUE
    /\ inbound = << >>
    /\ sent = 0
    /\ clientClosed = FALSE
    /\ asyncHook \in BOOLEAN
    /\ closes = 0
    /\ afterClose = FALSE
    /\ closeOut = FALSE
    /\ replyOut = FALSE
    /\ gaveUp = FALSE

CancelTimersAndHook ==
    /\ initTimerArmed' = FALSE
    /\ hookPending' = FALSE
    /\ hookArmed' = FALSE
    /\ kaExists' = FALSE
    /\ kaArmed' = FALSE
    /\ sigInitTimeout' = FALSE
    /\ sigHookDone' = "none"

-----------------------------------------------------------------------------
\* Environment: client, socket backpressure, timers, and async hook.

ClientSend(m) ==
    /\ pc = "idle"
    /\ sent < MaxMsgs /\ ~clientClosed
    /\ inbound' = Append(inbound, m) /\ sent' = sent + 1
    /\ clientClosed' = (m = "close")
    /\ IF readWait
       THEN /\ readable' = TRUE /\ readWait' = FALSE /\ taskWoken' = TRUE
       ELSE UNCHANGED <<readable, readWait, taskWoken>>
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, writeWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   sinkReady, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

StopReading_ ==
    /\ pc \in {"idle", "flush"}
    /\ sinkReady /\ sinkReady' = FALSE
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, taskWoken, readWait, writeWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

StartReading ==
    /\ pc = "idle"
    /\ ~sinkReady /\ sinkReady' = TRUE
    /\ IF writeWait
       THEN /\ writeWait' = FALSE /\ taskWoken' = TRUE
       ELSE UNCHANGED <<writeWait, taskWoken>>
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, readWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

\* External timers and async hook can fire only once polled/armed!
FireInitTimeout ==
    /\ phase = "awaitingInit" /\ initTimerArmed /\ ~sigInitTimeout
    /\ sigInitTimeout' = TRUE
    /\ taskWoken' = TRUE
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, readWait, writeWait,
                   sigHookDone, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

FireHookDone(res) ==
    /\ phase = "initialising" /\ hookPending /\ hookArmed /\ sigHookDone = "none"
    /\ sigHookDone' = res
    /\ taskWoken' = TRUE
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, readWait, writeWait,
                   sigInitTimeout, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

FireCloseTimeout ==
    /\ phase \in {"closing", "answering"} /\ closeTimerArmed /\ ~sigCloseTimeout
    /\ sigCloseTimeout' = TRUE
    /\ taskWoken' = TRUE
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   pc, budget, progress, readWait, writeWait,
                   sigInitTimeout, sigHookDone,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

-----------------------------------------------------------------------------
\* Connection::poll_conn

PollStart ==
    /\ pc = "idle" /\ taskWoken
    /\ taskWoken' = FALSE
    /\ IF phase = "closed"
       THEN UNCHANGED <<pc, budget, progress>>
       ELSE /\ pc' = "signals" /\ budget' = Budget /\ progress' = FALSE
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   readWait, writeWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

\* `poll_signals(cx)` runs in DAG order (AwaitingInit -> Initialising ->
\* Ready -> Closing/Answering), so transitioning into Closing immediately
\* arms `closeTimerArmed = TRUE` (and transitioning into Ready immediately
\* arms `kaArmed = TRUE`).
PollSignals ==
    /\ pc = "signals"
    /\ IF phase = "closed"
       THEN /\ pc' = "idle" /\ budget' = 0 /\ progress' = FALSE
            /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                           initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                           sigInitTimeout, sigHookDone, sigCloseTimeout, gaveUp>>
       ELSE /\ pc' = "read" /\ UNCHANGED budget
            /\ CASE phase = "awaitingInit" ->
                    IF sigInitTimeout
                    THEN /\ phase' = "closing" /\ closeFrame' = "queued"
                         /\ closeTimerArmed' = TRUE /\ sigCloseTimeout' = FALSE
                         /\ CancelTimersAndHook
                         /\ progress' = TRUE
                         /\ UNCHANGED <<control, needsFlush, gaveUp>>
                    ELSE /\ initTimerArmed' = TRUE /\ progress' = FALSE
                         /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                                        hookPending, hookArmed, kaExists, kaArmed,
                                        closeTimerArmed, sigInitTimeout, sigHookDone,
                                        sigCloseTimeout, gaveUp>>
                 [] phase = "initialising" ->
                    IF hookPending /\ sigHookDone = "accept"
                    THEN /\ phase' = "ready" /\ closeFrame' = "none" /\ control' = control + 1
                         /\ hookPending' = FALSE /\ hookArmed' = FALSE /\ sigHookDone' = "none"
                         /\ kaExists' = TRUE /\ kaArmed' = TRUE
                         /\ progress' = TRUE
                         /\ UNCHANGED <<needsFlush, initTimerArmed, closeTimerArmed,
                                        sigInitTimeout, sigCloseTimeout, gaveUp>>
                    ELSE IF hookPending /\ sigHookDone = "reject"
                    THEN /\ phase' = "closing" /\ closeFrame' = "queued"
                         /\ closeTimerArmed' = TRUE /\ sigCloseTimeout' = FALSE
                         /\ CancelTimersAndHook
                         /\ progress' = TRUE
                         /\ UNCHANGED <<control, needsFlush, gaveUp>>
                    ELSE /\ hookArmed' = hookPending /\ progress' = FALSE
                         /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                                        initTimerArmed, hookPending, kaExists, kaArmed,
                                        closeTimerArmed, sigInitTimeout, sigHookDone,
                                        sigCloseTimeout, gaveUp>>
                 [] phase = "ready" ->
                    /\ kaArmed' = kaExists /\ progress' = FALSE
                    /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                                   initTimerArmed, hookPending, hookArmed, kaExists,
                                   closeTimerArmed, sigInitTimeout, sigHookDone,
                                   sigCloseTimeout, gaveUp>>
                 [] phase \in {"closing", "answering"} ->
                    IF sigCloseTimeout
                    THEN /\ phase' = "closed" /\ closeFrame' = "none"
                         /\ closeTimerArmed' = FALSE /\ sigCloseTimeout' = FALSE
                         /\ gaveUp' = TRUE /\ progress' = TRUE
                         /\ CancelTimersAndHook
                         /\ UNCHANGED <<control, needsFlush>>
                    ELSE /\ closeTimerArmed' = TRUE /\ progress' = FALSE
                         /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                                        initTimerArmed, hookPending, hookArmed, kaExists,
                                        kaArmed, sigInitTimeout, sigHookDone,
                                        sigCloseTimeout, gaveUp>>
    /\ UNCHANGED <<readable, taskWoken, readWait, writeWait,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut>>

PollReadMsg ==
    /\ pc = "read"
    /\ budget > 0 /\ Open /\ control < Limit /\ readable /\ inbound /= << >>
    /\ LET m == Head(inbound) IN
       /\ inbound' = Tail(inbound)
       /\ budget' = budget - 1
       /\ progress' = TRUE
       /\ readable' = TRUE
       /\ CASE m = "close" ->
                /\ phase' = "answering" /\ closeFrame' = "none" /\ control' = 0
                /\ needsFlush' = TRUE
                /\ closeTimerArmed' = FALSE /\ sigCloseTimeout' = FALSE
                /\ CancelTimersAndHook
            [] m = "init" /\ phase = "awaitingInit" ->
                IF asyncHook
                THEN /\ phase' = "initialising" /\ closeFrame' = "none"
                     /\ initTimerArmed' = FALSE /\ sigInitTimeout' = FALSE
                     /\ hookPending' = TRUE /\ hookArmed' = FALSE /\ sigHookDone' = "none"
                     /\ UNCHANGED <<control, needsFlush, kaExists, kaArmed,
                                    closeTimerArmed, sigCloseTimeout>>
                ELSE /\ phase' = "ready" /\ closeFrame' = "none" /\ control' = control + 1
                     /\ initTimerArmed' = FALSE /\ sigInitTimeout' = FALSE
                     /\ kaExists' = TRUE /\ kaArmed' = FALSE
                     /\ UNCHANGED <<needsFlush, hookPending, hookArmed, closeTimerArmed,
                                    sigHookDone, sigCloseTimeout>>
            [] m = "ping" ->
                /\ control' = control + 1
                /\ UNCHANGED <<phase, closeFrame, needsFlush,
                               initTimerArmed, hookPending, hookArmed, kaExists, kaArmed,
                               closeTimerArmed, sigInitTimeout, sigHookDone, sigCloseTimeout>>
            [] m = "pong" ->
                UNCHANGED <<phase, closeFrame, control, needsFlush,
                            initTimerArmed, hookPending, hookArmed, kaExists, kaArmed,
                            closeTimerArmed, sigInitTimeout, sigHookDone, sigCloseTimeout>>
            [] OTHER ->
                /\ phase' = "closing" /\ closeFrame' = "queued"
                /\ closeTimerArmed' = FALSE /\ sigCloseTimeout' = FALSE
                /\ CancelTimersAndHook
                /\ UNCHANGED <<control, needsFlush>>
    /\ UNCHANGED <<pc, taskWoken, readWait, writeWait,
                   sinkReady, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

PollReadDone ==
    /\ pc = "read"
    /\ \/ /\ budget > 0 /\ Open /\ control < Limit /\ readable /\ inbound = << >>
          /\ readable' = FALSE /\ readWait' = TRUE
       \/ /\ ~(budget > 0 /\ Open /\ control < Limit /\ readable)
          /\ UNCHANGED <<readable, readWait>>
    /\ pc' = "write"
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   budget, progress, taskWoken, writeWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

PollWriteFrame ==
    /\ pc = "write"
    /\ phase \in {"awaitingInit", "initialising", "ready", "closing"}
    /\ budget > 0
    /\ \/ /\ control > 0
          /\ IF sinkReady
             THEN /\ control' = control - 1 /\ needsFlush' = TRUE /\ budget' = budget - 1
                  /\ progress' = TRUE /\ afterClose' = (afterClose \/ closes > 0)
                  /\ UNCHANGED <<pc, closeFrame, writeWait, closes>>
             ELSE /\ writeWait' = TRUE /\ pc' = "flush"
                  /\ UNCHANGED <<control, closeFrame, needsFlush, budget, progress,
                                 closes, afterClose>>
       \/ /\ control = 0 /\ phase = "closing" /\ closeFrame = "queued"
          /\ IF sinkReady
             THEN /\ closeFrame' = "flushing" /\ needsFlush' = TRUE
                  /\ budget' = budget - 1 /\ progress' = TRUE
                  /\ closes' = closes + 1 /\ afterClose' = (afterClose \/ closes > 0)
                  /\ pc' = "flush"
                  /\ UNCHANGED <<control, writeWait>>
             ELSE /\ writeWait' = TRUE /\ pc' = "flush"
                  /\ UNCHANGED <<control, closeFrame, needsFlush, budget, progress,
                                 closes, afterClose>>
    /\ UNCHANGED <<phase, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   taskWoken, readWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closeOut, replyOut, gaveUp>>

PollWriteToFlush ==
    /\ pc = "write"
    /\ \/ phase = "answering"
       \/ phase = "closed"
       \/ budget = 0
       \/ (control = 0 /\ ~(phase = "closing" /\ closeFrame = "queued"))
    /\ pc' = "flush"
    /\ UNCHANGED <<phase, closeFrame, control, needsFlush, readable,
                   initTimerArmed, hookPending, hookArmed, kaExists, kaArmed, closeTimerArmed,
                   budget, progress, taskWoken, readWait, writeWait,
                   sigInitTimeout, sigHookDone, sigCloseTimeout,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose, closeOut, replyOut, gaveUp>>

PollFlushAndEnd ==
    /\ pc = "flush"
    /\ LET
         flushResult ==
             IF phase = "answering"
             THEN IF sinkReady THEN "answering_done" ELSE "pending"
             ELSE IF needsFlush
                  THEN IF sinkReady THEN "flushed" ELSE "pending"
                  ELSE "noop"
         p1 ==
             IF flushResult = "answering_done"
                \/ (flushResult = "flushed" /\ phase = "closing" /\ closeFrame = "flushing")
             THEN "closed"
             ELSE phase
         nf1 ==
             IF flushResult \in {"flushed", "answering_done"} THEN FALSE ELSE needsFlush
         prog1 ==
             progress \/ (flushResult \in {"answering_done", "flushed"})
         ww1 ==
             IF flushResult = "pending" THEN TRUE ELSE writeWait
       IN
       /\ needsFlush' = nf1
       /\ writeWait' = ww1
       /\ replyOut' = (replyOut \/ flushResult = "answering_done")
       /\ closeOut' = (closeOut \/ (flushResult = "flushed" /\ phase = "closing" /\ closeFrame = "flushing"))
       /\ IF p1 = "closed"
          THEN /\ phase' = "closed" /\ closeFrame' = "none"
               /\ closeTimerArmed' = FALSE /\ sigCloseTimeout' = FALSE
               /\ CancelTimersAndHook
               /\ pc' = "idle" /\ budget' = 0 /\ progress' = FALSE
               /\ UNCHANGED <<control, taskWoken, gaveUp>>
          ELSE IF budget > 0 /\ prog1
               THEN /\ phase' = p1 /\ pc' = "signals" /\ progress' = FALSE
                    /\ UNCHANGED <<closeFrame, control, initTimerArmed, hookPending, hookArmed,
                                   kaExists, kaArmed, closeTimerArmed, budget, taskWoken,
                                   sigInitTimeout, sigHookDone, sigCloseTimeout, gaveUp>>
               ELSE IF budget > 0 /\ ~prog1
                    THEN /\ phase' = p1 /\ pc' = "idle" /\ budget' = 0 /\ progress' = FALSE
                         /\ UNCHANGED <<closeFrame, control, initTimerArmed, hookPending,
                                        hookArmed, kaExists, kaArmed, closeTimerArmed, taskWoken,
                                        sigInitTimeout, sigHookDone, sigCloseTimeout, gaveUp>>
                    ELSE \* budget == 0: run DAG-ordered post-loop `poll_signals(cx)`
                         \* before checking `phase = "closed"` and `should_self_wake`.
                         LET
                           \* Step 2: InitTimeout
                           s2Phase == IF p1 = "awaitingInit" /\ sigInitTimeout THEN "closing" ELSE p1
                           s2Cf    == IF p1 = "awaitingInit" /\ sigInitTimeout THEN "queued" ELSE closeFrame
                           s2ItArm == IF p1 = "awaitingInit" /\ ~sigInitTimeout THEN TRUE ELSE FALSE
                           \* Step 3: HookDone
                           s3Accept == s2Phase = "initialising" /\ hookPending /\ sigHookDone = "accept"
                           s3Reject == s2Phase = "initialising" /\ hookPending /\ sigHookDone = "reject"
                           s3Phase == IF s3Accept THEN "ready"
                                      ELSE IF s3Reject THEN "closing"
                                      ELSE s2Phase
                           s3Cf    == IF s3Reject THEN "queued"
                                      ELSE IF s3Accept THEN "none"
                                      ELSE s2Cf
                           s3Ctrl  == IF s3Accept THEN control + 1 ELSE control
                           s3HPend == IF s3Phase = "initialising" THEN hookPending ELSE FALSE
                           s3HArm  == IF s3Phase = "initialising" THEN hookPending ELSE FALSE
                           \* Step 4: KeepAlive
                           s4KaEx  == IF s3Accept THEN TRUE
                                      ELSE IF s3Phase = "ready" THEN kaExists
                                      ELSE FALSE
                           s4KaArm == IF s3Phase = "ready" THEN s4KaEx ELSE FALSE
                           \* Step 5: CloseTimeout
                           s5Timed == s3Phase \in {"closing", "answering"} /\ sigCloseTimeout
                           finalPhase == IF s5Timed THEN "closed" ELSE s3Phase
                           finalCf    == IF s5Timed THEN "none" ELSE s3Cf
                           finalCtArm == IF s3Phase \in {"closing", "answering"} /\ ~s5Timed
                                         THEN TRUE ELSE FALSE
                           finalRp    == finalPhase \in {"awaitingInit", "initialising", "ready"}
                                         /\ s3Ctrl < Limit /\ readable
                         IN
                         /\ phase' = finalPhase
                         /\ closeFrame' = finalCf
                         /\ control' = s3Ctrl
                         /\ initTimerArmed' = IF finalPhase = "awaitingInit" THEN s2ItArm ELSE FALSE
                         /\ hookPending' = IF finalPhase = "initialising" THEN s3HPend ELSE FALSE
                         /\ hookArmed' = IF finalPhase = "initialising" THEN s3HArm ELSE FALSE
                         /\ kaExists' = IF finalPhase = "ready" THEN s4KaEx ELSE FALSE
                         /\ kaArmed' = IF finalPhase = "ready" THEN s4KaArm ELSE FALSE
                         /\ closeTimerArmed' = finalCtArm
                         /\ sigInitTimeout' = IF finalPhase = "awaitingInit" THEN sigInitTimeout ELSE FALSE
                         /\ sigHookDone' = IF finalPhase = "initialising" THEN sigHookDone ELSE "none"
                         /\ sigCloseTimeout' = IF finalPhase \in {"closing", "answering"} THEN sigCloseTimeout ELSE FALSE
                         /\ gaveUp' = (gaveUp \/ s5Timed)
                         /\ pc' = "idle" /\ budget' = 0 /\ progress' = FALSE
                         /\ taskWoken' = IF finalPhase = "closed"
                                         THEN taskWoken
                                         ELSE (taskWoken \/ ~nf1 \/ finalRp)
    /\ UNCHANGED <<readable, readWait,
                   sinkReady, inbound, sent, clientClosed, asyncHook, closes, afterClose>>

Terminated ==
    /\ phase = "closed" /\ pc = "idle"
    /\ UNCHANGED vars

Next ==
    \/ \E m \in Msgs : ClientSend(m)
    \/ StopReading_ \/ StartReading
    \/ FireInitTimeout \/ FireHookDone("accept") \/ FireHookDone("reject") \/ FireCloseTimeout
    \/ PollStart \/ PollSignals \/ PollReadMsg \/ PollReadDone
    \/ PollWriteFrame \/ PollWriteToFlush \/ PollFlushAndEnd
    \/ Terminated

\* Deliberately NO WF(StartReading): every liveness property below MUST hold
\* even when the peer stops reading forever!
Spec == Init /\ [][Next]_vars
        /\ WF_vars(PollStart)
        /\ WF_vars(PollSignals)
        /\ WF_vars(PollReadMsg)
        /\ WF_vars(PollReadDone)
        /\ WF_vars(PollWriteFrame)
        /\ WF_vars(PollWriteToFlush)
        /\ WF_vars(PollFlushAndEnd)
        /\ WF_vars(FireCloseTimeout)
        /\ WF_vars(FireInitTimeout)
        /\ WF_vars(FireHookDone("accept"))
        /\ WF_vars(FireHookDone("reject"))

-----------------------------------------------------------------------------
\* Safety invariants

CloseOnce == closes <= 1 /\ ~afterClose
ControlBounded == control <= Limit + 2

\* Structural invariant guaranteed by the unified `ConnState` enum in Rust:
StateConsistent ==
    /\ (closeFrame /= "none") => (phase = "closing")
    /\ (phase = "closing") => (closeFrame \in {"queued", "flushing"})
    /\ hookPending => (phase = "initialising")
    /\ kaExists => (phase = "ready")
    /\ initTimerArmed => (phase = "awaitingInit")
    /\ closeTimerArmed => (phase \in {"closing", "answering"})

ParkedInitTimerArmed ==
    (pc = "idle" /\ ~taskWoken /\ phase = "awaitingInit") => initTimerArmed
ParkedHookArmed ==
    (pc = "idle" /\ ~taskWoken /\ phase = "initialising" /\ hookPending) => hookArmed
ParkedKeepAliveArmed ==
    (pc = "idle" /\ ~taskWoken /\ phase = "ready" /\ kaExists) => kaArmed
ParkedCloseTimerArmed ==
    (pc = "idle" /\ ~taskWoken /\ phase \in {"closing", "answering"}) => closeTimerArmed

\* Liveness properties (must hold even if peer stops reading forever!)
ClosingEnds == phase \in {"closing", "answering"} ~> phase = "closed"
HookStarts == (phase = "initialising" /\ hookPending) ~> (hookArmed \/ phase /= "initialising")
KeepAliveArmed == (phase = "ready" /\ kaExists) ~> (kaArmed \/ phase /= "ready")

\* Reachability probes
ProbeAnswered == ~(phase = "closed" /\ replyOut)
ProbeCloseOut == ~(phase = "closed" /\ closeOut)
ProbeClosedByTimeout == ~(phase = "closed" /\ gaveUp)
ProbeReadySync == ~(phase = "ready" /\ ~asyncHook /\ kaArmed /\ control = 0 /\ ~needsFlush /\ pc = "idle" /\ ~taskWoken)
ProbeReadyAsync == ~(phase = "ready" /\ asyncHook /\ kaArmed /\ control = 0 /\ ~needsFlush)
=============================================================================
