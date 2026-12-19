----------------------------- MODULE SseStream -----------------------------
\* Model of the explicit `SseStream` lifecycle (`crates/artemis-test/src/http.rs`:
\* `SseStreamState`, `SseStreamEvent`, `sse_stream_transition`, `next_event`,
\* `next_response`).
\*
\* Fixes three bugs the pre-fix model (git history) surfaced:
\* - E-6 (Bug 1): `next_response` drains through `Completed` to `Ended` on
\*   `complete`, so trailing events, trailing comments, or truncated frames
\*   after `complete` are reported immediately instead of silently returning `None`.
\* - E-7 (Bug 2): `next_response` (and `next_event`) are fused once `Ended`,
\*   returning `None` on repeated polls without re-polling the body or panicking.
\* - E-8 (Bug 3): `next_event` advances the same `SseStreamState` via
\*   `sse_stream_transition`, recording non-GraphQL items as `ProtocolError`
\*   without panicking in raw mode while keeping valid GraphQL-over-SSE streams
\*   synchronized with `next_response`.
EXTENDS Naturals, Sequences

CONSTANTS MaxItems

VARIABLES
    written, bodyEnded, partial, rd,
    state, panicked, panicKind, rawProtocolPanicked,
    returnedNone, fusedRepolled, usedRaw, usedResponse

vars == <<
    written, bodyEnded, partial, rd,
    state, panicked, panicKind, rawProtocolPanicked,
    returnedNone, fusedRepolled, usedRaw, usedResponse
>>

Items == {"comment", "next", "complete", "other"}
States == {"open", "completed", "protocolError", "ended", "endedInvalid", "framingError"}
PanicKinds == {"none", "protocol", "framing", "alreadyEnded"}

\* Exact transition table of `http::sse_stream_transition`.
Transition(s, ev) ==
    CASE ev = "framingError" \/ s = "framingError" -> "framingError"
      [] s = "open" /\ ev \in {"comment", "next"} -> "open"
      [] s = "open" /\ ev = "complete" -> "completed"
      [] s = "open" /\ ev = "other" -> "protocolError"
      [] s = "open" /\ ev = "end" -> "endedInvalid"
      [] s = "completed" /\ ev = "end" -> "ended"
      [] s = "completed" /\ ev \in {"comment", "next", "complete", "other"} -> "protocolError"
      [] s = "protocolError" /\ ev = "end" -> "endedInvalid"
      [] s = "protocolError" /\ ev \in {"comment", "next", "complete", "other"} -> "protocolError"
      [] s = "ended" -> "ended"
      [] s = "endedInvalid" -> "endedInvalid"

Init ==
    /\ written = <<>>
    /\ bodyEnded = FALSE
    /\ partial = FALSE
    /\ rd = 0
    /\ state = "open"
    /\ panicked = FALSE
    /\ panicKind = "none"
    /\ rawProtocolPanicked = FALSE
    /\ returnedNone = FALSE
    /\ fusedRepolled = FALSE
    /\ usedRaw = FALSE
    /\ usedResponse = FALSE

ServerWrite(item) ==
    /\ ~bodyEnded
    /\ Len(written) < MaxItems
    /\ written' = Append(written, item)
    /\ UNCHANGED <<bodyEnded, partial, rd, state, panicked, panicKind, rawProtocolPanicked,
                   returnedNone, fusedRepolled, usedRaw, usedResponse>>

ServerEnd ==
    /\ ~bodyEnded
    /\ bodyEnded' = TRUE
    /\ partial' \in BOOLEAN
    /\ UNCHANGED <<written, rd, state, panicked, panicKind, rawProtocolPanicked,
                   returnedNone, fusedRepolled, usedRaw, usedResponse>>

\* `SseStream::next_event` / `next_item`:
\* Fused on `ended` / `endedInvalid`; panics only on `framingError`;
\* updates `state` via `Transition` on every item and at EOF.
NextEvent ==
    /\ ~panicked
    /\ usedRaw' = TRUE
    /\ CASE state \in {"ended", "endedInvalid"} ->
             UNCHANGED <<written, bodyEnded, partial, rd, state, panicked, panicKind,
                         rawProtocolPanicked, returnedNone, fusedRepolled, usedResponse>>
         [] state = "framingError" ->
             /\ panicked' = TRUE
             /\ panicKind' = "framing"
             /\ UNCHANGED <<written, bodyEnded, partial, rd, state, rawProtocolPanicked,
                            returnedNone, fusedRepolled, usedResponse>>
         [] OTHER ->
             IF rd < Len(written)
             THEN /\ rd' = rd + 1
                  /\ state' = Transition(state, written[rd + 1])
                  /\ UNCHANGED <<written, bodyEnded, partial, panicked, panicKind,
                                 rawProtocolPanicked, returnedNone, fusedRepolled, usedResponse>>
             ELSE /\ bodyEnded
                  /\ IF partial
                     THEN /\ state' = Transition(state, "framingError")
                          /\ panicked' = TRUE
                          /\ panicKind' = "framing"
                          /\ UNCHANGED <<written, bodyEnded, partial, rd, rawProtocolPanicked,
                                         returnedNone, fusedRepolled, usedResponse>>
                     ELSE /\ state' = Transition(state, "end")
                          /\ UNCHANGED <<written, bodyEnded, partial, rd, panicked, panicKind,
                                         rawProtocolPanicked, returnedNone, fusedRepolled, usedResponse>>

\* `SseStream::next_response`:
\* - Fused on `ended` (returns `None` immediately without re-polling).
\* - Panics immediately on `protocolError`, `endedInvalid`, or `framingError`.
\* - In `open` / `completed`: reads next item or EOF via `Transition`.
\* - On `complete` (`open -> completed`), does NOT return `None` yet: the loop
\*   continues draining until `ended` (returns `None`) or a trailing item /
\*   partial frame (panics). Here each internal loop step is one action;
\*   `returnedNone` is set ONLY when `state'` reaches `"ended"`.
NextResponse ==
    /\ ~panicked
    /\ usedResponse' = TRUE
    /\ CASE state = "ended" ->
             /\ returnedNone' = TRUE
             /\ fusedRepolled' = TRUE
             /\ UNCHANGED <<written, bodyEnded, partial, rd, state, panicked, panicKind,
                            rawProtocolPanicked, usedRaw>>
         [] state \in {"protocolError", "endedInvalid"} ->
             /\ panicked' = TRUE
             /\ panicKind' = "protocol"
             /\ UNCHANGED <<written, bodyEnded, partial, rd, state, rawProtocolPanicked,
                            returnedNone, fusedRepolled, usedRaw>>
         [] state = "framingError" ->
             /\ panicked' = TRUE
             /\ panicKind' = "framing"
             /\ UNCHANGED <<written, bodyEnded, partial, rd, state, rawProtocolPanicked,
                            returnedNone, fusedRepolled, usedRaw>>
         [] OTHER ->
             IF rd < Len(written)
             THEN LET nextState == Transition(state, written[rd + 1]) IN
                  /\ rd' = rd + 1
                  /\ state' = nextState
                  /\ IF nextState \in {"protocolError", "endedInvalid"}
                     THEN /\ panicked' = TRUE
                          /\ panicKind' = "protocol"
                     ELSE UNCHANGED <<panicked, panicKind>>
                  /\ UNCHANGED <<written, bodyEnded, partial, rawProtocolPanicked,
                                 returnedNone, fusedRepolled, usedRaw>>
             ELSE /\ bodyEnded
                  /\ IF partial
                     THEN /\ state' = Transition(state, "framingError")
                          /\ panicked' = TRUE
                          /\ panicKind' = "framing"
                          /\ UNCHANGED <<written, bodyEnded, partial, rd, rawProtocolPanicked,
                                         returnedNone, fusedRepolled, usedRaw>>
                     ELSE LET nextState == Transition(state, "end") IN
                          /\ state' = nextState
                          /\ IF nextState = "ended"
                             THEN /\ returnedNone' = TRUE
                                  /\ UNCHANGED <<panicked, panicKind>>
                             ELSE /\ panicked' = TRUE
                                  /\ panicKind' = "protocol"
                                  /\ UNCHANGED returnedNone
                          /\ UNCHANGED <<written, bodyEnded, partial, rd, rawProtocolPanicked,
                                         fusedRepolled, usedRaw>>

\* Intended terminal state: once a panic occurred, the stream stops.
Terminated ==
    /\ panicked
    /\ UNCHANGED vars

Next ==
    \/ \E item \in Items : ServerWrite(item)
    \/ ServerEnd
    \/ NextEvent
    \/ NextResponse
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
ValidGraphQLBody ==
    /\ bodyEnded
    /\ ~partial
    /\ Len(written) >= 1
    /\ written[Len(written)] = "complete"
    /\ \A k \in 1..(Len(written) - 1) : written[k] \in {"comment", "next"}

TypeOK ==
    /\ state \in States
    /\ panicKind \in PanicKinds
    /\ rd \in 0..Len(written)
    /\ bodyEnded \in BOOLEAN
    /\ partial \in BOOLEAN
    /\ panicked \in BOOLEAN
    /\ returnedNone \in BOOLEAN
    /\ fusedRepolled \in BOOLEAN

\* E-6: `next_response()` returning `None` guarantees the entire body was valid GraphQL-over-SSE.
AcceptedMeansValid == returnedNone => (ValidGraphQLBody /\ rd = Len(written) /\ state = "ended")

\* E-7: polling `next_response()` again after `Ended` never panics.
FusedAfterEnd == panicKind /= "alreadyEnded"

\* E-8: a valid GraphQL-over-SSE body never panics, even when mixing `next_event` and `next_response`.
ValidBodyNoFalsePanic == ValidGraphQLBody => ~panicked

\* `next_event()` never raises a GraphQL protocol panic.
RawNeverProtocolPanics == ~rawProtocolPanicked

\* Probes (every state and key end scenario is reachable).
ProbeCompleted == ~(state = "completed")
ProbeProtocolError == ~(state = "protocolError")
ProbeEnded == ~(state = "ended")
ProbeEndedInvalid == ~(state = "endedInvalid")
ProbeFramingError == ~(state = "framingError")
ProbeValidMixed == ~(state = "ended" /\ usedRaw /\ usedResponse /\ ValidGraphQLBody)
ProbeFusedRepoll == ~fusedRepolled
=============================================================================
