------------------------------ MODULE WsSocket ------------------------------
\* Model of the explicit `WsClient` + `Shared` socket, deferred violation,
\* active subscription, close-frame, and stash lifecycles
\* (`crates/artemis-test/src/ws/mod.rs`).
\*
\* Fixes the bugs the pre-fix model (git history) surfaced:
\* - W-16 (Bug 4a): `send_message` checks `endpoints.client_gone()` BEFORE
\*   mutating `subscribed`.
\* - W-17 (Bug 4b): `subscribed` decrements on consumed `complete`/`error`
\*   (in both `next_for` and `recv`) and clears on client `complete`.
\* - W-18 (Bug 5a): `ViolationState` (`None -> Pending -> Reported`) consumes
\*   the violation at `poll_socket`, `close`, or clean `Drop` so it is
\*   reported at most once and never lost on clean close/drop.
\* - W-19 (Bug 5b): `next_for_subscribed` stashes `WsMessage::Close` and
\*   records `close_frame` so subsequent `recv()` and other `next_for()` calls
\*   both observe it.
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Ids, MaxClientMsgs, MaxServerMsgs

VARIABLES
    endpoints,
    toClient, sent, received,
    violation, violationAt, hadViolation, violationPanics,
    subscribed, activeOps,
    stash, closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
    closed, hungInNextFor, subAfterHangUpTracked,
    clientMsgs, reportedAtRecv, reportedAtClose, completedCount

vars == <<
    endpoints,
    toClient, sent, received,
    violation, violationAt, hadViolation, violationPanics,
    subscribed, activeOps,
    stash, closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
    closed, hungInNextFor, subAfterHangUpTracked,
    clientMsgs, reportedAtRecv, reportedAtClose, completedCount
>>

EndpointsStates == {"open", "clientGone", "serverGone", "closed"}
ViolationStates == {"none", "pending", "reported"}

ClientGone(e) == e \in {"clientGone", "closed"}
ServerGone(e) == e \in {"serverGone", "closed"}

\* Exact transition table of `ws::endpoints_transition`.
EndpointsStep(e, ev) ==
    CASE e = "open" /\ ev = "clientHangUp" -> "clientGone"
      [] e = "open" /\ ev = "serverDrop" -> "serverGone"
      [] e = "clientGone" /\ ev = "clientHangUp" -> "clientGone"
      [] e = "clientGone" /\ ev = "serverDrop" -> "closed"
      [] e = "serverGone" /\ ev = "clientHangUp" -> "closed"
      [] e = "serverGone" /\ ev = "serverDrop" -> "serverGone"
      [] e = "closed" -> "closed"

\* Exact transition table of `ws::violation_tag_transition`.
ViolationNext(v, ev) ==
    CASE v = "none" /\ ev = "record" -> "pending"
      [] v = "pending" /\ ev \in {"receiveMatch", "drainUnreported"} -> "reported"
      [] OTHER -> v

ViolationReports(v, ev) ==
    v = "pending" /\ ev \in {"receiveMatch", "drainUnreported"}

Init ==
    /\ endpoints = "open"
    /\ toClient = <<>>
    /\ sent = 0
    /\ received = 0
    /\ violation = "none"
    /\ violationAt = -1
    /\ hadViolation = FALSE
    /\ violationPanics = 0
    /\ subscribed = [i \in Ids |-> 0]
    /\ activeOps = [i \in Ids |-> 0]
    /\ stash = <<>>
    /\ closeSent = FALSE
    /\ closeFrame = FALSE
    /\ closeSeenByNextFor = FALSE
    /\ closeSeenByRecv = FALSE
    /\ closed = FALSE
    /\ hungInNextFor = FALSE
    /\ subAfterHangUpTracked = FALSE
    /\ clientMsgs = 0
    /\ reportedAtRecv = FALSE
    /\ reportedAtClose = FALSE
    /\ completedCount = 0

HasStashedFor(id) == \E k \in 1..Len(stash) : stash[k].id = id
FirstStashIdx(id) == CHOOSE k \in 1..Len(stash) :
                        stash[k].id = id /\ \A j \in 1..(k - 1) : stash[j].id /= id
RemoveAt(seq, idx) == SubSeq(seq, 1, idx - 1) \o SubSeq(seq, idx + 1, Len(seq))
Dec(n) == IF n > 0 THEN n - 1 ELSE 0

\* `WsClient::send_message` with Subscribe:
\* Checks `ClientGone(endpoints)` FIRST; does nothing if client hung up.
ClientSubscribe(id) ==
    /\ ~closed
    /\ clientMsgs < MaxClientMsgs
    /\ clientMsgs' = clientMsgs + 1
    /\ IF ClientGone(endpoints)
       THEN UNCHANGED <<subscribed, activeOps, subAfterHangUpTracked>>
       ELSE /\ subscribed' = [subscribed EXCEPT ![id] = @ + 1]
            /\ activeOps' = [activeOps EXCEPT ![id] = @ + 1]
            /\ UNCHANGED subAfterHangUpTracked
    /\ UNCHANGED <<endpoints, toClient, sent, received,
                   violation, violationAt, hadViolation, violationPanics,
                   stash, closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
                   closed, hungInNextFor, reportedAtRecv, reportedAtClose, completedCount>>

\* `WsClient::complete` -> `send_message` with Complete(id):
\* Checks `ClientGone(endpoints)` first, then removes `id` from `subscribed`.
ClientCancel(id) ==
    /\ ~closed
    /\ ~ClientGone(endpoints)
    /\ activeOps[id] > 0
    /\ clientMsgs < MaxClientMsgs
    /\ clientMsgs' = clientMsgs + 1
    /\ subscribed' = [subscribed EXCEPT ![id] = 0]
    /\ activeOps' = [activeOps EXCEPT ![id] = 0]
    /\ UNCHANGED <<endpoints, toClient, sent, received,
                   violation, violationAt, hadViolation, violationPanics,
                   stash, closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
                   closed, hungInNextFor, subAfterHangUpTracked,
                   reportedAtRecv, reportedAtClose, completedCount>>

\* `WsClient::hang_up`
ClientHangUp ==
    /\ ~closed
    /\ ~ClientGone(endpoints)
    /\ endpoints' = EndpointsStep(endpoints, "clientHangUp")
    /\ UNCHANGED <<toClient, sent, received,
                   violation, violationAt, hadViolation, violationPanics,
                   subscribed, activeOps, stash, closeSent, closeFrame,
                   closeSeenByNextFor, closeSeenByRecv, closed, hungInNextFor,
                   subAfterHangUpTracked, clientMsgs, reportedAtRecv, reportedAtClose, completedCount>>

\* `ServerEnd::start_send` for an op frame (valid or violating).
ServerSendOp(id, kind, bad) ==
    /\ ~ServerGone(endpoints)
    /\ ~ClientGone(endpoints)
    /\ ~closeSent
    /\ sent < MaxServerMsgs
    /\ (bad \/ activeOps[id] > 0)
    /\ LET msg == [kind |-> kind, id |-> id] IN
       /\ toClient' = Append(toClient, msg)
       /\ sent' = sent + 1
       /\ IF bad
          THEN /\ violation' = ViolationNext(violation, "record")
               /\ violationAt' = IF violation = "none" THEN sent ELSE violationAt
               /\ hadViolation' = TRUE
          ELSE UNCHANGED <<violation, violationAt, hadViolation>>
    /\ UNCHANGED <<endpoints, received, violationPanics, subscribed, activeOps,
                   stash, closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
                   closed, hungInNextFor, subAfterHangUpTracked, clientMsgs,
                   reportedAtRecv, reportedAtClose, completedCount>>

\* `ServerEnd::start_send` for a `Close` frame.
ServerSendClose ==
    /\ ~ServerGone(endpoints)
    /\ ~ClientGone(endpoints)
    /\ ~closeSent
    /\ sent < MaxServerMsgs
    /\ toClient' = Append(toClient, [kind |-> "close", id |-> "-"])
    /\ sent' = sent + 1
    /\ closeSent' = TRUE
    /\ UNCHANGED <<endpoints, received, violation, violationAt, hadViolation, violationPanics,
                   subscribed, activeOps, stash, closeFrame, closeSeenByNextFor, closeSeenByRecv,
                   closed, hungInNextFor, subAfterHangUpTracked, clientMsgs,
                   reportedAtRecv, reportedAtClose, completedCount>>

\* `ServerEnd::drop`
ServerDrop ==
    /\ ~ServerGone(endpoints)
    /\ endpoints' = EndpointsStep(endpoints, "serverDrop")
    /\ UNCHANGED <<toClient, sent, received, violation, violationAt, hadViolation, violationPanics,
                   subscribed, activeOps, stash, closeSent, closeFrame,
                   closeSeenByNextFor, closeSeenByRecv, closed, hungInNextFor,
                   subAfterHangUpTracked, clientMsgs, reportedAtRecv, reportedAtClose, completedCount>>

\* `WsClient::recv`: pops stash first, else `toClient`; decrements `subscribed` on
\* consumed `complete`/`error`; consumes violation via `ViolationNext`.
ClientRecv ==
    /\ ~closed
    /\ IF Len(stash) > 0
       THEN LET m == Head(stash)
                endsOp == m.kind \in {"complete", "error"} /\ m.id \in Ids
            IN
            /\ stash' = Tail(stash)
            /\ closeSeenByRecv' = (closeSeenByRecv \/ m.kind = "close")
            /\ subscribed' = IF endsOp THEN [subscribed EXCEPT ![m.id] = Dec(@)] ELSE subscribed
            /\ activeOps' = IF endsOp THEN [activeOps EXCEPT ![m.id] = Dec(@)] ELSE activeOps
            /\ completedCount' = IF endsOp /\ completedCount < 2 THEN completedCount + 1 ELSE completedCount
            /\ UNCHANGED <<endpoints, toClient, sent, received,
                           violation, violationAt, hadViolation, violationPanics,
                           closeSent, closeFrame, closeSeenByNextFor, closed, hungInNextFor,
                           subAfterHangUpTracked, clientMsgs, reportedAtRecv, reportedAtClose>>
       ELSE /\ Len(toClient) > 0
            /\ LET m == Head(toClient)
                   idx == received
                   ev == IF violation = "pending" /\ violationAt = idx
                         THEN "receiveMatch" ELSE "receiveOther"
                   rep == ViolationReports(violation, ev)
                   endsOp == m.kind \in {"complete", "error"} /\ m.id \in Ids
               IN
               /\ toClient' = Tail(toClient)
               /\ received' = received + 1
               /\ violation' = ViolationNext(violation, ev)
               /\ IF rep
                  THEN /\ violationPanics' = IF violationPanics < 2 THEN violationPanics + 1 ELSE 2
                       /\ reportedAtRecv' = TRUE
                       /\ UNCHANGED <<subscribed, activeOps, closeSeenByRecv, completedCount>>
                  ELSE /\ closeSeenByRecv' = (closeSeenByRecv \/ m.kind = "close")
                       /\ subscribed' = IF endsOp THEN [subscribed EXCEPT ![m.id] = Dec(@)] ELSE subscribed
                       /\ activeOps' = IF endsOp THEN [activeOps EXCEPT ![m.id] = Dec(@)] ELSE activeOps
                       /\ completedCount' = IF endsOp /\ completedCount < 2 THEN completedCount + 1 ELSE completedCount
                       /\ UNCHANGED <<violationPanics, reportedAtRecv>>
            /\ UNCHANGED <<endpoints, sent, violationAt, hadViolation, stash,
                           closeSent, closeFrame, closeSeenByNextFor, closed, hungInNextFor,
                           subAfterHangUpTracked, clientMsgs, reportedAtClose>>

\* `WsClient::next_for`: guarded by `subscribed[id] > 0`.
\* Decrements `subscribed[id]` on `complete`/`error`; stashes `Close` and records `closeFrame`;
\* consumes violation via `ViolationNext`.
ClientNextFor(id) ==
    /\ ~closed
    /\ subscribed[id] > 0
    /\ IF HasStashedFor(id)
       THEN LET idx == FirstStashIdx(id)
                m == stash[idx]
                endsOp == m.kind \in {"complete", "error"}
            IN
            /\ stash' = RemoveAt(stash, idx)
            /\ subscribed' = IF endsOp THEN [subscribed EXCEPT ![id] = Dec(@)] ELSE subscribed
            /\ activeOps' = IF endsOp THEN [activeOps EXCEPT ![id] = Dec(@)] ELSE activeOps
            /\ completedCount' = IF endsOp /\ completedCount < 2 THEN completedCount + 1 ELSE completedCount
            /\ UNCHANGED <<endpoints, toClient, sent, received,
                           violation, violationAt, hadViolation, violationPanics,
                           closeSent, closeFrame, closeSeenByNextFor, closeSeenByRecv,
                           closed, hungInNextFor, subAfterHangUpTracked, clientMsgs,
                           reportedAtRecv, reportedAtClose>>
       ELSE IF Len(toClient) > 0
       THEN LET m == Head(toClient)
                idx == received
                ev == IF violation = "pending" /\ violationAt = idx
                      THEN "receiveMatch" ELSE "receiveOther"
                rep == ViolationReports(violation, ev)
                endsOp == m.kind \in {"complete", "error"}
            IN
            /\ toClient' = Tail(toClient)
            /\ received' = received + 1
            /\ violation' = ViolationNext(violation, ev)
            /\ IF rep
               THEN /\ violationPanics' = IF violationPanics < 2 THEN violationPanics + 1 ELSE 2
                    /\ reportedAtRecv' = TRUE
                    /\ UNCHANGED <<subscribed, activeOps, stash, closeFrame, closeSeenByNextFor, completedCount>>
               ELSE IF m.kind = "close"
               THEN \* Stash `Close` for `recv()` and record `closeFrame` for other `next_for` calls.
                    /\ closeSeenByNextFor' = TRUE
                    /\ closeFrame' = TRUE
                    /\ stash' = Append(stash, m)
                    /\ UNCHANGED <<subscribed, activeOps, violationPanics, reportedAtRecv, completedCount>>
               ELSE IF m.id = id
               THEN /\ subscribed' = IF endsOp THEN [subscribed EXCEPT ![id] = Dec(@)] ELSE subscribed
                    /\ activeOps' = IF endsOp THEN [activeOps EXCEPT ![id] = Dec(@)] ELSE activeOps
                    /\ completedCount' = IF endsOp /\ completedCount < 2 THEN completedCount + 1 ELSE completedCount
                    /\ UNCHANGED <<stash, closeFrame, closeSeenByNextFor, violationPanics, reportedAtRecv>>
               ELSE /\ stash' = Append(stash, m)
                    /\ UNCHANGED <<subscribed, activeOps, closeFrame, closeSeenByNextFor,
                                   violationPanics, reportedAtRecv, completedCount>>
            /\ UNCHANGED <<endpoints, sent, violationAt, hadViolation,
                           closeSent, closeSeenByRecv, closed, hungInNextFor,
                           subAfterHangUpTracked, clientMsgs, reportedAtClose>>
       ELSE /\ ~ServerGone(endpoints)
            /\ activeOps[id] = 0
            /\ hungInNextFor' = TRUE
            /\ UNCHANGED <<endpoints, toClient, sent, received,
                           violation, violationAt, hadViolation, violationPanics,
                           subscribed, activeOps, stash, closeSent, closeFrame,
                           closeSeenByNextFor, closeSeenByRecv, closed,
                           subAfterHangUpTracked, clientMsgs, reportedAtRecv,
                           reportedAtClose, completedCount>>

\* `WsClient::close` (or clean `Drop` when not unwinding):
\* Hangs up, awaits server drop, and drains any unreported violation via `ViolationNext`.
ClientClose ==
    /\ ~closed
    /\ closed' = TRUE
    /\ endpoints' = EndpointsStep(EndpointsStep(endpoints, "clientHangUp"), "serverDrop")
    /\ LET rep == ViolationReports(violation, "drainUnreported") IN
       /\ violation' = ViolationNext(violation, "drainUnreported")
       /\ IF rep
          THEN /\ violationPanics' = IF violationPanics < 2 THEN violationPanics + 1 ELSE 2
               /\ reportedAtClose' = TRUE
          ELSE UNCHANGED <<violationPanics, reportedAtClose>>
    /\ UNCHANGED <<toClient, sent, received, violationAt, hadViolation,
                   subscribed, activeOps, stash, closeSent, closeFrame,
                   closeSeenByNextFor, closeSeenByRecv, hungInNextFor,
                   subAfterHangUpTracked, clientMsgs, reportedAtRecv, completedCount>>

\* Intended terminal state: once closed (via `close()` or `Drop`), the client is done.
Terminated ==
    /\ closed
    /\ UNCHANGED vars

Next ==
    \/ \E id \in Ids : ClientSubscribe(id) \/ ClientCancel(id) \/ ClientNextFor(id)
    \/ ClientHangUp
    \/ \E id \in Ids, kind \in {"next", "complete", "error"}, bad \in BOOLEAN :
          ServerSendOp(id, kind, bad)
    \/ ServerSendClose
    \/ ServerDrop
    \/ ClientRecv
    \/ ClientClose
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ endpoints \in EndpointsStates
    /\ violation \in ViolationStates
    /\ sent \in 0..MaxServerMsgs
    /\ received \in 0..MaxServerMsgs
    /\ violationPanics \in 0..2
    /\ \A i \in Ids : subscribed[i] \in 0..MaxClientMsgs
    /\ \A i \in Ids : activeOps[i] \in 0..MaxClientMsgs

\* Queue accounting invariant.
SentEqualsReceivedPlusQueued == sent = received + Len(toClient)

\* W-16 & W-17: `next_for` never passes the W-12 guard on a dead/cancelled/completed op.
NoNextForHang == ~hungInNextFor

\* W-18: a protocol violation is reported at most once (never double-panicked).
ViolationReportedAtMostOnce == violationPanics <= 1

\* No unreported violation is silently dropped on clean close/drop.
ViolationNotLostOnClose == (closed /\ hadViolation) => violationPanics = 1

\* W-19: if `next_for` saw `WsMessage::Close`, a subsequent `recv()` still observes it.
CloseNotLostToRecv ==
    (closeSeenByNextFor /\ ServerGone(endpoints) /\ Len(toClient) = 0 /\ Len(stash) = 0) => closeSeenByRecv

\* Probes (every state and key end scenario is reachable).
ProbeEndpointsClientGone == ~(endpoints = "clientGone")
ProbeEndpointsServerGone == ~(endpoints = "serverGone")
ProbeEndpointsClosed == ~(endpoints = "closed")
ProbeViolationPending == ~(violation = "pending")
ProbeViolationReportedAtRecv == ~reportedAtRecv
ProbeViolationReportedAtClose == ~reportedAtClose
ProbeStashed == ~(Len(stash) >= 1)
ProbeCloseSeenByBoth == ~(closeSeenByNextFor /\ closeSeenByRecv)
ProbeOpCompleted == ~(completedCount >= 1)
=============================================================================
