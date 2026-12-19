------------------------------ MODULE WsDriver ------------------------------
\* The graphql-transport-ws connection *driver* (src/ws/connection.rs) as
\* the socket sees it: an independent model of the state the tables in
\* src/ws/lifecycle.rs do not hold and WsConnection.tla abstracts away —
\* the control queue's fill level (pongs, the ack, keep-alive pings) and the
\* read gate on it (CONTROL_LIMIT), a sink that is ready or blocked (a
\* client that does not read), what was handed to the socket and whether it
\* was flushed, the close frame axum's WebSocket (tungstenite) queues by
\* itself when it reads the peer's close frame and only sends on a flush,
\* the init timer, the async init hook, the keep-alive interval, the close
\* timeout, and one operation polled directly in this task only when the
\* sink is ready (zero frames buffered ahead of the socket).
\*
\* The client sends any message at any time (nothing after its own close
\* frame), may stop reading (the sink blocks) and start again, and may
\* vanish (end of stream, write errors). Checked:
\*   CloseOnce          at most one close frame of ours, nothing after it.
\*   ControlBounded     the control queue holds at most CONTROL_LIMIT
\*                      replies + the ack + one keep-alive ping, whatever
\*                      the client does (memory is bounded).
\*   PeerCloseAnswered  RFC 6455 §5.5.1: a peer's close frame is answered
\*                      with a close frame before the socket is released
\*                      (unless the peer vanished or the close timeout
\*                      gave up on a peer that does not read).
\*   ClosingEnds        closing or answering always ends (close timeout).
\*   ReadsResume        reading, stopped on a full control queue, resumes
\*                      once the client reads again (no deadlock unless
\*                      the client never reads).
\* Probe ProbeCancelledWhileBlocked shows that a client `complete` is read
\* and honoured while the sink is blocked (reading only stops on a full
\* control queue, never on operations).
\* The unified `ConnState` (`CloseFrameState::Queued | Flushing`, per-phase
\* timers/hooks/keep-alive/ops) is checked by `StateConsistent`. The
\* lower-level poll-loop budget/signal-arming/yield coupling is modelled
\* separately in `WsDriverPoll.tla`.
EXTENDS Naturals, Sequences

CONSTANTS Limit, MaxMsgs, MaxTicks

Msgs == {"init", "ping", "pong", "subscribe", "complete", "invalid", "close"}
Phases == {"awaitingInit", "initialising", "ready", "closing", "answering", "closed"}
CloseFrames == {"none", "queued", "flushing"}

VARIABLES
    phase,       \* ConnState::phase()
    control,     \* the control queue (pong, ack, ping)
    closeFrame,  \* CloseFrameState in Closing ("queued" | "flushing"), else "none"
    closes,      \* close frames of ours handed to the socket
    afterClose,  \* something was handed to the socket after our close
    flushed,     \* everything handed to the socket was flushed
    closeOut,    \* our close frame was flushed
    sinkReady,   \* the client reads (the socket takes frames)
    gone,        \* the peer vanished (EOF, write errors)
    inbound,     \* client messages not read yet
    sent,        \* client messages sent so far (bound)
    clientClosed,\* the client sent its close frame
    peerClosed,  \* we read the client's close frame
    owed,        \* tungstenite's reply to it is queued, unflushed
    replyOut,    \* that reply was flushed
    gaveUp,      \* the close timeout gave up on the peer
    hook,        \* "none" | "pending": the async init hook
    timer,       \* the init timer is armed (and polled)
    ka,          \* the keep-alive interval is armed
    ticks,       \* keep-alive ticks so far (bound)
    pingUnsent,  \* a keep-alive ping is queued, unsent (held inside Ready's KeepAliveState)
    op           \* "none" | "running" | "cancelled" | "done"

vars == <<phase, control, closeFrame, closes, afterClose, flushed, closeOut, sinkReady, gone,
          inbound, sent, clientClosed, peerClosed, owed, replyOut, gaveUp, hook, timer, ka,
          ticks, pingUnsent, op>>

TypeOK ==
    /\ phase \in Phases
    /\ control \in Seq({"pong", "ack", "ping"})
    /\ closeFrame \in CloseFrames /\ closes \in 0..2 /\ afterClose \in BOOLEAN
    /\ flushed \in BOOLEAN /\ closeOut \in BOOLEAN /\ sinkReady \in BOOLEAN /\ gone \in BOOLEAN
    /\ inbound \in Seq(Msgs) /\ sent \in 0..MaxMsgs /\ clientClosed \in BOOLEAN
    /\ peerClosed \in BOOLEAN /\ owed \in BOOLEAN /\ replyOut \in BOOLEAN /\ gaveUp \in BOOLEAN
    /\ hook \in {"none", "pending"} /\ timer \in BOOLEAN /\ ka \in BOOLEAN
    /\ ticks \in 0..MaxTicks /\ pingUnsent \in BOOLEAN
    /\ op \in {"none", "running", "cancelled", "done"}

Init ==
    /\ phase = "awaitingInit" /\ control = << >> /\ closeFrame = "none" /\ closes = 0
    /\ afterClose = FALSE /\ flushed = TRUE /\ closeOut = FALSE /\ sinkReady = TRUE
    /\ gone = FALSE /\ inbound = << >> /\ sent = 0 /\ clientClosed = FALSE
    /\ peerClosed = FALSE /\ owed = FALSE /\ replyOut = FALSE /\ gaveUp = FALSE
    /\ hook = "none" /\ timer = TRUE /\ ka = FALSE /\ ticks = 0 /\ pingUnsent = FALSE
    /\ op = "none"

Open == phase \in {"awaitingInit", "initialising", "ready"}

\* teardown_state: operations cancelled (their streams dropped), timers,
\* keep-alive (with ping_unsent), and the hook dropped with the old ConnState.
CancelAll ==
    /\ op' = IF op = "running" THEN "cancelled" ELSE op
    /\ hook' = "none" /\ timer' = FALSE /\ ka' = FALSE /\ pingUnsent' = FALSE

\* Action::Close: what is queued in `control` still goes first.
BeginClose ==
    /\ phase' = "closing" /\ closeFrame' = "queued"
    /\ CancelAll

Env == <<sinkReady, gone, sent, clientClosed>>

-----------------------------------------------------------------------------
\* The client.

ClientSend(m) ==
    /\ sent < MaxMsgs /\ ~clientClosed /\ ~gone
    /\ inbound' = Append(inbound, m) /\ sent' = sent + 1
    /\ clientClosed' = (m = "close")
    /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut, sinkReady,
                   gone, peerClosed, owed, replyOut, gaveUp, hook, timer, ka, ticks, pingUnsent,
                   op>>

StopReading_ ==
    /\ sinkReady /\ sinkReady' = FALSE
    /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut, gone,
                   inbound, sent, clientClosed, peerClosed, owed, replyOut, gaveUp, hook, timer,
                   ka, ticks, pingUnsent, op>>
StartReading ==
    /\ ~sinkReady /\ sinkReady' = TRUE
    /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut, gone,
                   inbound, sent, clientClosed, peerClosed, owed, replyOut, gaveUp, hook, timer,
                   ka, ticks, pingUnsent, op>>
Vanish ==
    /\ ~gone /\ gone' = TRUE
    /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut, sinkReady,
                   inbound, sent, clientClosed, peerClosed, owed, replyOut, gaveUp, hook, timer,
                   ka, ticks, pingUnsent, op>>

-----------------------------------------------------------------------------
\* The connection task.

\* Connection::poll reads only while open and `control` is below the limit.
Read ==
    /\ Open /\ Len(control) < Limit /\ inbound /= << >>
    /\ LET m == Head(inbound) IN
       /\ inbound' = Tail(inbound)
       /\ CASE m = "close" ->
                \* Event::CloseReceived -> Answering (Action::Answer):
                \* nothing more is written, the socket's reply is flushed.
                /\ phase' = "answering" /\ closeFrame' = "none" /\ control' = << >> /\ flushed' = FALSE
                /\ peerClosed' = TRUE /\ owed' = TRUE
                /\ CancelAll
                /\ UNCHANGED <<closes, afterClose, closeOut, replyOut, gaveUp, ticks>>
            [] m = "init" /\ phase = "awaitingInit" ->
                \* RunHook; the init timer is dropped (PROTOCOL.md).
                /\ phase' = "initialising" /\ hook' = "pending" /\ timer' = FALSE
                /\ UNCHANGED <<control, closeFrame, closes, afterClose, flushed, closeOut,
                               peerClosed, owed, replyOut, gaveUp, ka, ticks, pingUnsent, op>>
            [] m = "ping" ->
                /\ control' = Append(control, "pong")
                /\ UNCHANGED <<phase, closeFrame, closes, afterClose, flushed, closeOut, peerClosed,
                               owed, replyOut, gaveUp, hook, timer, ka, ticks, pingUnsent, op>>
            [] m = "subscribe" /\ phase = "ready" /\ op /= "running" ->
                /\ op' = "running"
                /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut,
                               peerClosed, owed, replyOut, gaveUp, hook, timer, ka, ticks, pingUnsent>>
            [] m = "complete" /\ phase = "ready" /\ op = "running" ->
                \* Action::Cancel: removed and dropped synchronously.
                /\ op' = "cancelled"
                /\ UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut,
                               peerClosed, owed, replyOut, gaveUp, hook, timer, ka, ticks, pingUnsent>>
            [] m \in {"pong", "complete"} ->
                UNCHANGED <<phase, control, closeFrame, closes, afterClose, flushed, closeOut,
                            peerClosed, owed, replyOut, gaveUp, hook, timer, ka, ticks, pingUnsent, op>>
            [] OTHER ->
                \* invalid (4400), init again (4429), subscribe before the
                \* ack (4401) or with an active id (4409).
                /\ BeginClose
                /\ UNCHANGED <<control, closes, afterClose, flushed, closeOut, peerClosed, owed,
                               replyOut, gaveUp, ticks>>
    /\ UNCHANGED Env

\* End of stream (or a read error): Event::PeerClosed, Action::Release.
ReadEnd ==
    /\ Open /\ Len(control) < Limit /\ inbound = << >> /\ gone
    /\ phase' = "closed" /\ closeFrame' = "none" /\ CancelAll
    /\ UNCHANGED <<control, closes, afterClose, flushed, closeOut, inbound, peerClosed,
                   owed, replyOut, gaveUp, ticks>>
    /\ UNCHANGED Env

InitTimeout ==
    /\ phase = "awaitingInit" /\ timer
    /\ BeginClose
    /\ UNCHANGED <<control, closes, afterClose, flushed, closeOut, inbound, peerClosed, owed,
                   replyOut, gaveUp, ticks>>
    /\ UNCHANGED Env

HookDone(accepted) ==
    /\ phase = "initialising" /\ hook = "pending"
    /\ IF accepted
       THEN /\ phase' = "ready" /\ control' = Append(control, "ack") /\ ka' = TRUE /\ hook' = "none"
            /\ UNCHANGED <<closeFrame, timer, pingUnsent, op>>
       ELSE /\ BeginClose /\ UNCHANGED control
    /\ UNCHANGED <<closes, afterClose, flushed, closeOut, inbound, peerClosed, owed, replyOut,
                   gaveUp, ticks>>
    /\ UNCHANGED Env

\* Event::KeepAlive { ping_unsent }: no second ping while one is unsent.
KeepAlive ==
    /\ phase = "ready" /\ ka /\ ticks < MaxTicks
    /\ ticks' = ticks + 1
    /\ IF pingUnsent THEN UNCHANGED <<control, pingUnsent>>
       ELSE /\ control' = Append(control, "ping") /\ pingUnsent' = TRUE
    /\ UNCHANGED <<phase, closeFrame, closes, afterClose, flushed, closeOut, inbound, peerClosed,
                   owed, replyOut, gaveUp, hook, timer, ka, op>>
    /\ UNCHANGED Env

\* poll_write, one start_send: control first, then polling a running operation
\* directly once the sink is ready, then our close frame.
Write ==
    /\ phase \in {"awaitingInit", "initialising", "ready", "closing"}
    /\ sinkReady /\ ~gone
    /\ \/ /\ control /= << >>
          /\ control' = Tail(control)
          /\ pingUnsent' = IF phase = "ready" /\ Head(control) = "ping" THEN FALSE ELSE pingUnsent
          /\ afterClose' = (afterClose \/ closes > 0)
          /\ flushed' = FALSE
          /\ UNCHANGED <<closeFrame, closes, op>>
       \/ /\ control = << >> /\ phase = "ready" /\ op = "running"
          /\ \E f \in {"next", "last"} :
               op' = IF f = "last" THEN "done" ELSE "running"
          /\ afterClose' = (afterClose \/ closes > 0) /\ flushed' = FALSE
          /\ UNCHANGED <<control, pingUnsent, closeFrame, closes>>
       \/ /\ control = << >> /\ phase = "closing" /\ closeFrame = "queued"
          /\ closeFrame' = "flushing" /\ closes' = closes + 1 /\ flushed' = FALSE
          /\ afterClose' = (afterClose \/ closes > 0)
          /\ UNCHANGED <<control, pingUnsent, op>>
    /\ UNCHANGED <<phase, closeOut, inbound, peerClosed, owed, replyOut, gaveUp, hook, timer, ka, ticks>>
    /\ UNCHANGED Env

\* poll_flush. tungstenite writes the close reply it queued on a flush;
\* our close frame out ends Closing (CloseSent); Answering ends with the
\* flush (whatever its result).
Flush ==
    /\ ~flushed /\ sinkReady /\ ~gone /\ phase \in {"awaitingInit", "initialising", "ready", "closing", "answering"}
    /\ flushed' = TRUE
    /\ replyOut' = (replyOut \/ owed) /\ owed' = FALSE
    /\ closeOut' = (closeOut \/ (phase = "closing" /\ closeFrame = "flushing"))
    /\ IF phase = "answering" \/ (phase = "closing" /\ closeFrame = "flushing")
       THEN /\ phase' = "closed" /\ closeFrame' = "none"
       ELSE UNCHANGED <<phase, closeFrame>>
    /\ UNCHANGED <<control, closes, afterClose, inbound, peerClosed, gaveUp, hook,
                   timer, ka, ticks, pingUnsent, op>>
    /\ UNCHANGED Env

\* A write or flush fails: the peer is gone (socket_failed: PeerClosed
\* while open, CloseSent while closing or answering). poll_write only
\* touches the socket when something is queued, an operation is active, or
\* the socket needs flushing.
WriteFails ==
    /\ gone
    /\ \/ phase \in {"closing", "answering"}
       \/ Open /\ (control /= << >> \/ (phase = "ready" /\ op = "running") \/ ~flushed)
    /\ phase' = "closed" /\ closeFrame' = "none"
    /\ IF Open THEN CancelAll ELSE UNCHANGED <<op, hook, timer, ka, pingUnsent>>
    /\ UNCHANGED <<control, closes, afterClose, flushed, closeOut, inbound, peerClosed,
                   owed, replyOut, gaveUp, ticks>>
    /\ UNCHANGED Env

CloseTimeout ==
    /\ phase \in {"closing", "answering"}
    /\ phase' = "closed" /\ closeFrame' = "none" /\ gaveUp' = TRUE
    /\ UNCHANGED <<control, closes, afterClose, flushed, closeOut, inbound, peerClosed,
                   owed, replyOut, hook, timer, ka, ticks, pingUnsent, op>>
    /\ UNCHANGED Env

Next ==
    \/ \E m \in Msgs : ClientSend(m)
    \/ StopReading_ \/ StartReading \/ Vanish
    \/ Read \/ ReadEnd \/ InitTimeout \/ HookDone(TRUE) \/ HookDone(FALSE)
    \/ KeepAlive \/ Write \/ Flush \/ WriteFails \/ CloseTimeout

\* The world guarantees timers fire and the socket is driven; a client that
\* reads again infinitely often gets its frames written (SF).
Spec == Init /\ [][Next]_vars
        /\ WF_vars(CloseTimeout) /\ WF_vars(InitTimeout) /\ WF_vars(Read) /\ WF_vars(ReadEnd)
        /\ SF_vars(Write) /\ SF_vars(Flush) /\ WF_vars(WriteFails) /\ WF_vars(StartReading)

-----------------------------------------------------------------------------
CloseOnce == closes <= 1 /\ ~afterClose
ControlBounded == Len(control) <= Limit + 2
StateConsistent ==
    /\ (closeFrame /= "none") <=> (phase = "closing")
    /\ (hook = "pending") => (phase = "initialising")
    /\ timer => (phase = "awaitingInit")
    /\ ka => (phase = "ready")
    /\ pingUnsent => (phase = "ready" /\ ka)
    /\ (op = "running") => (phase = "ready")
PeerCloseAnswered ==
    (phase = "closed" /\ peerClosed /\ ~gone /\ ~gaveUp) => (replyOut \/ closeOut)
ClosingEnds == phase \in {"closing", "answering"} ~> phase = "closed"
ReadsResume == (Open /\ Len(control) >= Limit) ~> (~Open \/ Len(control) < Limit)

ProbeAnswered == ~(phase = "closed" /\ replyOut)
ProbeCloseOut == ~(phase = "closed" /\ closeOut)
ProbeReadsStopped == ~(Open /\ Len(control) >= Limit)
ProbePingKept == ~(phase = "ready" /\ pingUnsent /\ ticks >= 2)
ProbeGaveUp == ~gaveUp
ProbeCancelledWhileBlocked == ~(op = "cancelled" /\ ~sinkReady /\ phase = "ready")
ProbeOpDone == op /= "done"
=============================================================================
