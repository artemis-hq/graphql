------------------------------ MODULE WsClient ------------------------------
\* Model of the protocol checker in `WsClient`'s in-memory socket
\* (src/ws/check.rs, `ws::Checker`), against the server model of
\* crates/artemis-axum/spec/WsConnection.tla.
\*
\* The checker sits in the socket: it sees every client message at the
\* moment the server *reads* it and every frame at the moment the server
\* *writes* it, in the order the connection task did both (one task does
\* both, through the socket, so the order is exact). From that it tracks
\* what the server may legitimately send:
\*   - the connection: `connection_init` read, `connection_ack` written,
\*     our close frame written, the client's close frame read, and the
\*     close code a client message requires (`expect`: 4401 subscribe
\*     before `connection_init`, 4409 subscribe for an operation known to
\*     be running, 4429 a second `connection_init`);
\*   - per operation id: `subs`, the subscribes read and not yet answered
\*     by `complete` / `error` or cancelled by the client's `complete`
\*     (two when the server may have refused the first: the checker does
\*     not know `max_operations`), `framed` (a `next` was written, so the
\*     server registered it), and `owed`, refusals (`error`) that may still
\*     come for subscribes the client cancelled before they were answered.
\*
\* The server is WsConnection.tla's (`W`, the transition tables of
\* src/ws/lifecycle.rs) plus what that model abstracts away and the
\* checker sees: the control queue (`connection_ack`, the `error` that
\* refuses a subscribe at the operation limit, `pong`, the keep-alive
\* `ping`), written in order and always before operation frames
\* (`Connection::poll_write`); an operation's last frame, `complete` or
\* `error`; the close frame written once the control queue is empty.
\*
\* `Plant` adds one deliberately wrong server behaviour (WsClientPlant*.cfg);
\* "none" is the server as modelled.
\*
\* Checked:
\*   ServerAccepted   (Plant = "none") no frame the server model writes is
\*                    flagged: the checker raises no false alarm.
\*   PlantFlagged     (each plant) the wrong frame is flagged: listed as
\*                    violated (`NoViolation`) in every WsClientPlant*.cfg.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Ids, MaxSerial, MaxEvents, MaxOps, Plant, MaxCtrl

VARIABLES phase, code, acked, ops, nextSerial, opState, events, cancelled, last, bad
VARIABLES ctrl, chk, closeWritten, planted

W == INSTANCE WsConnection
srv == <<phase, code, acked, ops, nextSerial, opState, events, cancelled, last, bad>>
vars == <<srv, ctrl, chk, closeWritten, planted>>

Plants == {"none", "nextAfterComplete", "nextAfterCancel", "nextBeforeAck", "duplicateAck",
           "frameAfterClose", "wrongCloseCode", "unknownId", "writeAfterPeerClose",
           "keepServingDuplicate", "completeAfterError", "errorForStreaming"}

NoOp == [subs |-> 0, framed |-> FALSE, owed |-> 0]
ChkInit == [initRead |-> FALSE, acked |-> FALSE, closed |-> FALSE, peerClosed |-> FALSE,
            expect |-> 0, op |-> [i \in Ids |-> NoOp], violation |-> FALSE]

Init ==
    /\ W!Init
    /\ ctrl = <<>> /\ chk = ChkInit /\ closeWritten = FALSE /\ planted = FALSE

Min2(n) == IF n > 2 THEN 2 ELSE n

-----------------------------------------------------------------------------
\* The checker: one function per event (`ws::Checker::read` / `write`).

Settled(c) == c.closed \/ c.peerClosed \/ c.expect /= 0

Read(c, m, id) ==
    CASE m = "init" ->
              IF Settled(c) THEN c
              ELSE IF c.initRead THEN [c EXCEPT !.expect = 4429]
              ELSE [c EXCEPT !.initRead = TRUE]
      [] m = "subscribe" ->
              IF Settled(c) THEN c
              ELSE IF ~c.initRead THEN [c EXCEPT !.expect = 4401]
              ELSE IF c.op[id].subs >= 1 /\ c.op[id].framed THEN [c EXCEPT !.expect = 4409]
              ELSE [c EXCEPT !.op[id].subs = Min2(@ + 1)]
      [] m = "complete" ->
              IF c.op[id].subs = 0 THEN c
              ELSE LET o == c.op[id]
                   IN [c EXCEPT !.op[id] = [subs |-> 0, framed |-> FALSE,
                                            owed |-> Min2(o.owed + (IF o.framed THEN 0 ELSE o.subs))]]
      [] m = "close" -> [c EXCEPT !.peerClosed = TRUE]
      [] OTHER -> c   \* ping, pong, invalid

Bad(c) == [c EXCEPT !.violation = TRUE]
Answered(o) == [subs |-> o.subs - 1, framed |-> o.framed /\ o.subs > 1, owed |-> o.owed]

Write(c, f, id, cd) ==
    IF c.closed \/ c.peerClosed THEN Bad(c)
    ELSE CASE f = "ack" ->
              IF ~c.initRead \/ c.acked THEN Bad(c) ELSE [c EXCEPT !.acked = TRUE]
           [] f \in {"ping", "pong"} -> c
           \* An operation frame is written with the control queue empty: every
           \* refusal owed for this id has been written by now.
           [] f = "next" ->
              IF ~c.acked \/ c.expect /= 0 \/ c.op[id].subs = 0 THEN Bad(c)
              ELSE [c EXCEPT !.op[id] = [subs |-> c.op[id].subs, framed |-> TRUE, owed |-> 0]]
           [] f = "complete" ->
              IF ~c.acked \/ c.expect /= 0 \/ c.op[id].subs = 0 THEN Bad(c)
              ELSE [c EXCEPT !.op[id] = [Answered(c.op[id]) EXCEPT !.owed = 0]]
           \* Refusals go out in order: an owed one comes before any answer to a
           \* later subscribe of the same id.
           [] f = "error" ->
              IF ~c.acked THEN Bad(c)
              ELSE IF c.op[id].owed >= 1 THEN [c EXCEPT !.op[id].owed = @ - 1]
              ELSE IF c.op[id].subs >= 1 /\ (c.expect = 0 \/ ~c.op[id].framed)
                   THEN [c EXCEPT !.op[id] = [Answered(c.op[id]) EXCEPT !.owed = 0]]
              ELSE Bad(c)
           [] f = "close" ->
              IF c.expect /= 0 /\ cd \notin {c.expect, 1009} THEN Bad([c EXCEPT !.closed = TRUE])
              ELSE [c EXCEPT !.closed = TRUE]

-----------------------------------------------------------------------------
\* The server: WsConnection's actions, with what they read and write.

Frame(t, i) == [t |-> t, id |-> i]
Keep == UNCHANGED <<ctrl, closeWritten, planted>>

\* The server reads only while its control queue is below CONTROL_LIMIT
\* (`Connection::poll`'s read gate; MaxCtrl here).
Gate == Len(ctrl) < MaxCtrl

ReadInit == W!Open /\ Gate /\ W!Init_ /\ chk' = Read(chk, "init", "-") /\ Keep
HookAccepts ==
    /\ W!HookAccepts /\ ctrl' = Append(ctrl, Frame("ack", "-"))
    /\ UNCHANGED <<chk, closeWritten, planted>>
HookFails == (W!HookRejects \/ W!HookPanics) /\ UNCHANGED chk /\ Keep

Refuses(id) == phase = "ready" /\ ops[id].stage = "none" /\ Cardinality(W!Active) >= MaxOps
ReadSubscribe(id) ==
    /\ W!Open /\ Gate /\ W!Subscribe(id)
    /\ chk' = Read(chk, "subscribe", id)
    /\ ctrl' = IF Refuses(id) THEN Append(ctrl, Frame("error", id)) ELSE ctrl
    /\ UNCHANGED <<closeWritten, planted>>
ReadComplete(id) == W!Open /\ Gate /\ W!ClientComplete(id) /\ chk' = Read(chk, "complete", id) /\ Keep
ReadPing ==
    /\ W!Open /\ Gate
    /\ chk' = Read(chk, "ping", "-") /\ ctrl' = Append(ctrl, Frame("pong", "-"))
    /\ UNCHANGED <<srv, closeWritten, planted>>
ReadInvalid == W!Open /\ Gate /\ W!Invalid /\ chk' = Read(chk, "invalid", "-") /\ Keep
\* Too large: closed with 1009 before it is decoded, whatever it was.
ReadTooLarge ==
    /\ W!Open /\ Gate /\ W!TooLarge
    /\ \E m \in {"init", "subscribe", "complete", "ping", "invalid"}, id \in Ids :
          chk' = Read(chk, m, id)
    /\ Keep
ReadCloseFrame == Gate /\ W!PeerCloseFrame /\ chk' = Read(chk, "close", "-") /\ ctrl' = <<>>
                  /\ UNCHANGED <<closeWritten, planted>>
Signals == (W!Shutdown \/ W!InitTimeout) /\ UNCHANGED chk /\ Keep
PeerGone == W!PeerCloses /\ ctrl' = <<>> /\ UNCHANGED <<chk, closeWritten, planted>>
\* At most one keep-alive ping unsent (`ping_unsent`).
KeepAlive ==
    /\ phase = "ready" /\ \A k \in 1..Len(ctrl) : ctrl[k].t /= "ping"
    /\ ctrl' = Append(ctrl, Frame("ping", "-"))
    /\ UNCHANGED <<srv, chk, closeWritten, planted>>

\* Control frames go out first, in order, while the server still writes.
WriteCtrl ==
    /\ phase \in {"awaitingInit", "initialising", "ready", "closing"} /\ ctrl /= <<>>
    /\ chk' = Write(chk, Head(ctrl).t, Head(ctrl).id, 0)
    /\ ctrl' = Tail(ctrl)
    /\ UNCHANGED <<srv, closeWritten, planted>>

\* An operation is polled once the control queue is empty; its frame (if
\* any) is written in the same step.
PollOp(id) ==
    /\ ctrl = <<>> /\ W!PollOp(id)
    /\ LET s == ops[id].serial
           f == IF events'[s] > events[s] THEN {"next"}
                ELSE IF opState[s] = "setup" /\ opState'[s] = "finished" THEN {"error"}
                ELSE IF opState[s] = "streaming" /\ opState'[s] = "finished" THEN {"complete", "error"}
                ELSE {"none"}
       IN \E x \in f : chk' = IF x = "none" THEN chk ELSE Write(chk, x, id, 0)
    /\ Keep

\* Our close frame (closing), or the socket's reply (answering, not ours).
CloseSent ==
    /\ W!CloseSent
    /\ IF phase = "closing"
       THEN /\ ctrl = <<>>
            \* The wrong code where the checker knows one is due. (A subscribe
            \* read after `connection_init` and before the ack is written is
            \* closed with 4401 if the hook still runs, registered if it has
            \* just accepted: the socket cannot tell, so it requires nothing.)
            /\ LET wrong == Plant = "wrongCloseCode" /\ chk.expect \in {4401, 4409, 4429}
                   cd == IF wrong THEN 4400 ELSE code
               IN /\ chk' = Write(chk, "close", "-", cd)
                  /\ planted' = (planted \/ wrong)
            /\ closeWritten' = TRUE
       ELSE UNCHANGED <<chk, closeWritten, planted>>
    /\ UNCHANGED ctrl

-----------------------------------------------------------------------------
\* Planted server bugs: each is one wrong frame, written once.

Finished(id) == \E s \in last : ops[id].stage = "none" /\ \E i \in Ids : i = id
PlantWrite(f, id) == /\ ~planted /\ planted' = TRUE
                     /\ chk' = Write(chk, f, id, 0)
                     /\ UNCHANGED <<srv, ctrl, closeWritten>>

Planted ==
    \/ /\ Plant = "nextAfterComplete" /\ phase = "ready"
       /\ \E id \in Ids : chk.op[id].subs = 0 /\ chk.op[id].owed = 0 /\ chk.acked
                          /\ \E s \in last : TRUE
                          /\ PlantWrite("next", id)
    \* A `next` for an id whose unanswered subscribe the client cancelled.
    \* (A `next` for a subscribe the server refused at the limit is not
    \* planted: the checker does not know the limit, so it cannot tell a
    \* refused subscribe from a registered one.)
    \/ /\ Plant = "nextAfterCancel" /\ phase = "ready" /\ cancelled /= {}
       /\ \E id \in Ids : ops[id].stage = "none" /\ chk.op[id].subs = 0 /\ chk.op[id].owed >= 1
                          /\ PlantWrite("next", id)
    \/ /\ Plant = "nextBeforeAck" /\ W!Open /\ ~chk.acked
       /\ \E id \in Ids : chk.op[id].subs >= 1 /\ PlantWrite("next", id)
    \/ /\ Plant = "duplicateAck" /\ W!Open /\ chk.acked /\ PlantWrite("ack", "-")
    \/ /\ Plant = "frameAfterClose" /\ closeWritten /\ PlantWrite("ping", "-")
    \/ /\ Plant = "unknownId" /\ phase = "ready" /\ chk.acked
       /\ \E id \in Ids : chk.op[id].subs = 0 /\ chk.op[id].owed = 0 /\ nextSerial = 1
                          /\ PlantWrite("next", id)
    \/ /\ Plant = "writeAfterPeerClose" /\ phase = "answering" /\ PlantWrite("pong", "-")
    \/ /\ Plant = "keepServingDuplicate" /\ chk.expect = 4409 /\ phase = "closing"
       /\ \E id \in Ids : PlantWrite("next", id)
    \/ /\ Plant = "completeAfterError" /\ phase = "ready" /\ last /= {}
       /\ \E id \in Ids : chk.op[id].subs = 0 /\ chk.op[id].owed = 0 /\ PlantWrite("complete", id)
    \/ /\ Plant = "errorForStreaming" /\ chk.expect = 4409
       /\ \E id \in Ids : chk.op[id].framed /\ chk.op[id].subs >= 1 /\ PlantWrite("error", id)

Next ==
    \/ ReadInit \/ HookAccepts \/ HookFails
    \/ \E id \in Ids : ReadSubscribe(id) \/ ReadComplete(id) \/ PollOp(id)
    \/ ReadPing \/ ReadInvalid \/ ReadTooLarge \/ ReadCloseFrame \/ Signals \/ PeerGone
    \/ KeepAlive \/ WriteCtrl \/ CloseSent
    \/ Planted

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
NoViolation == ~chk.violation
\* A planted frame is flagged when it is written.
PlantCaught == planted => chk.violation
ProbePlanted == ~planted

TypeOK == W!TypeOK /\ Plant \in Plants /\ Len(ctrl) <= MaxCtrl + 2

ProbeRefused == ~(\E i \in Ids : chk.op[i].subs >= 1 /\ \E k \in 1..Len(ctrl) : ctrl[k].t = "error")
ProbeOwed == ~(\E i \in Ids : chk.op[i].owed >= 1)
ProbeExpect4409 == chk.expect /= 4409
ProbeExpect4401 == chk.expect /= 4401
ProbeExpect4429 == chk.expect /= 4429
ProbeClosedAsExpected == ~(closeWritten /\ chk.expect /= 0)
ProbeStreamed == ~(\E i \in Ids : chk.op[i].framed)
ProbeAmbiguous == ~(\E i \in Ids : chk.op[i].subs = 2)
=============================================================================
