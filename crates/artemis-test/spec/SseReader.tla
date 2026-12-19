----------------------------- MODULE SseReader -----------------------------
\* Model of the GraphQL-over-SSE reader (src/http.rs: `SseDecoder` and
\* `sse_transition`, used by `sse_responses` and `SseStream`) against the
\* server's body, crates/artemis-axum/spec/SseResponse.tla (`S`).
\*
\* The server writes the body (`written`: the opening comment, `next`
\* events, keep-alive comments, `complete`); the reader takes the items in
\* order (`rd` of them) and moves one `SseState` by `sse_transition`:
\*   Open --Comment | Next--> Open        Open --Complete--> Completed
\*   Open --Other | End--> error           Completed --End--> Ended
\*   Completed --anything else--> error    Ended --anything--> error
\* The body ends when the server is done (hyper ends it after the last
\* frame), or the transport cuts it at any time (`Cut`), possibly inside a
\* frame (`partial`: the decoder's "the body ends inside an event").
\*
\* `Plant` adds one deliberately wrong server body: "noComplete" (the body
\* ends while streaming), "eventAfterComplete", "commentAfterComplete",
\* "otherEvent" (an event that is neither `next` nor `complete`).
\*
\* Checked:
\*   AcceptedMeansValid  a body the reader accepts was written whole by the
\*                       server, ends with `complete`, nothing planted, and
\*                       every `next` was returned.
\*   ValidIsAccepted     a whole body the server finished is accepted: no
\*                       false alarm on anything SseResponse can write.
EXTENDS Naturals, Sequences

CONSTANTS MaxEvents, Plant

VARIABLES stage, written, sourceAlive, pulled, polls, shutdown
VARIABLES rd, rs, nexts, bodyEnded, partial, planted

S == INSTANCE SseResponse
srv == <<stage, written, sourceAlive, pulled, polls, shutdown>>
rdr == <<rd, rs, nexts>>
vars == <<srv, rdr, bodyEnded, partial, planted>>

Plants == {"none", "noComplete", "eventAfterComplete", "commentAfterComplete", "otherEvent"}

Init == S!Init /\ rd = 0 /\ rs = "open" /\ nexts = 0
        /\ bodyEnded = FALSE /\ partial = FALSE /\ planted = FALSE

\* The reader's transition (`sse_transition`).
Step(s, i) ==
    CASE s = "open" /\ i \in {"comment", "next"} -> "open"
      [] s = "open" /\ i = "complete" -> "completed"
      [] s = "completed" /\ i = "end" -> "ended"
      [] OTHER -> "error"

\* The server, while the body is not cut.
Server == ~bodyEnded /\ S!Next /\ UNCHANGED <<rdr, bodyEnded, partial, planted>>
\* hyper ends the body after the server's last frame.
Finish == ~bodyEnded /\ stage = "done" /\ bodyEnded' = TRUE
          /\ UNCHANGED <<srv, rdr, partial, planted>>
\* The transport cuts the body, maybe inside a frame.
Cut == ~bodyEnded /\ bodyEnded' = TRUE /\ partial' \in BOOLEAN
       /\ UNCHANGED <<srv, rdr, planted>>

Plant1(w) == /\ ~planted /\ ~bodyEnded /\ planted' = TRUE
             /\ written' = Append(written, w)
             /\ UNCHANGED <<stage, sourceAlive, pulled, polls, shutdown, rdr, bodyEnded, partial>>
Planted ==
    \/ /\ Plant = "noComplete" /\ stage = "streaming" /\ ~planted /\ ~bodyEnded
       /\ planted' = TRUE /\ bodyEnded' = TRUE
       /\ UNCHANGED <<srv, rdr, partial>>
    \/ Plant = "eventAfterComplete" /\ stage = "done" /\ Plant1("next")
    \/ Plant = "commentAfterComplete" /\ stage = "done" /\ Plant1("comment")
    \/ Plant = "otherEvent" /\ stage = "streaming" /\ Plant1("other")

Read ==
    /\ rd < Len(written) /\ rs \notin {"error", "ended"}
    /\ rs' = Step(rs, written[rd + 1])
    /\ rd' = rd + 1
    /\ nexts' = nexts + (IF written[rd + 1] = "next" /\ rs' /= "error" THEN 1 ELSE 0)
    /\ UNCHANGED <<srv, bodyEnded, partial, planted>>

\* The end of the body, once everything before it is read.
ReadEnd ==
    /\ bodyEnded /\ rd = Len(written) /\ rs \notin {"error", "ended"}
    /\ rs' = IF partial THEN "error" ELSE Step(rs, "end")
    /\ UNCHANGED <<srv, rd, nexts, bodyEnded, partial, planted>>

Next == Server \/ Finish \/ Cut \/ Planted \/ Read \/ ReadEnd

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Count(w) == Len(SelectSeq(written, LAMBDA x : x = w))
Whole == stage = "done" /\ ~partial /\ ~planted

AcceptedMeansValid == rs = "ended" => Whole /\ nexts = Count("next")
ValidIsAccepted == (bodyEnded /\ Whole /\ rd = Len(written)) => rs /= "error"

TypeOK == S!TypeOK /\ rs \in {"open", "completed", "ended", "error"} /\ rd \in 0..Len(written)
          /\ Plant \in Plants

ProbeAccepted == ~(rs = "ended" /\ nexts >= 2 /\ Count("comment") >= 2)
ProbeShutdownAccepted == ~(rs = "ended" /\ shutdown)
ProbeCutRefused == ~(rs = "error" /\ ~planted /\ ~partial)
ProbePartialRefused == ~(rs = "error" /\ partial /\ stage = "done")
ProbePlanted == ~(planted /\ rs \in {"error", "ended"})
=============================================================================
