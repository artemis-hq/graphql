---------------------------- MODULE SpanLifecycle ----------------------------
\* Explicit model of the spans OpenTelemetryInstrumentation
\* (src/instrumentation.rs) starts below the request span, and of the
\* request span's close: graphql.parse / graphql.validate (a synchronous
\* `next.run`), graphql.execute / graphql.subscribe /
\* graphql.subscription.event (a future), and field spans on both routes of
\* `wrap_field` (route A: default field, span detached, moved into a context
\* only if an inner wrapper returns Pending; route B: custom resolver,
\* context attached around `next.resolve` and on every poll).
\*
\* Every span is owned by a `SpanGuard` (src/lifecycle.rs) created in the
\* step that starts it, and its phase changes only through
\* Transition(phase, event), the exact table of `span_transition`, pinned on
\* all 6 (SpanPhase, SpanEvent) pairs by
\* `lifecycle::tests::span_transition_agrees_with_spec_on_every_pair`.
\*
\* Environment: the inner call may
\* return Ready (ok or error), return Pending, or unwind; a pending future may
\* complete, unwind inside a poll, or be dropped at any point, including
\* before its first poll (a sibling field panicking in the same poll).
EXTENDS Naturals

CONSTANTS Sites   \* subset of {"parse", "fieldA", "fieldB", "execute"}

Kind(s) == CASE s = "parse"   -> "sync"
             [] s = "fieldA"  -> "field"
             [] s = "fieldB"  -> "field"
             [] s = "execute" -> "async"

Phases  == {"Open", "Ended"}
Events  == {"Completed", "Failed", "Abandoned"}
Actions == {"End", "EndCancelled", "Ignore"}

\* span_transition(phase, event) -> (phase', action)
Transition(p, e) ==
    CASE p = "Open"  /\ e \in {"Completed", "Failed"} -> <<"Ended", "End">>
      [] p = "Open"  /\ e = "Abandoned"               -> <<"Ended", "EndCancelled">>
      [] p = "Ended"                                   -> <<"Ended", "Ignore">>

VARIABLES
    site,     \* the span site this behaviour exercises
    step,     \* environment: "idle" | "calling" | "pending" | "done"
    phase,    \* the guard's SpanPhase ("None" before the span starts)
    polled,   \* the future was polled at least once
    ends,     \* explicit Span::end calls
    endKind,  \* "none" | "ok" | "error" | "cancelled"
    outcome,  \* ground truth: "none" | "ok" | "error" | "abandoned"
    current,  \* Context::current() as seen by code outside this field's call/poll
    dropped   \* the guard value itself has been dropped

vars == <<site, step, phase, polled, ends, endKind, outcome, current, dropped>>

TypeOK ==
    /\ site \in Sites
    /\ step \in {"idle", "calling", "pending", "done"}
    /\ phase \in Phases \cup {"None"}
    /\ polled \in BOOLEAN
    /\ ends \in 0..3
    /\ endKind \in {"none", "ok", "error", "cancelled"}
    /\ outcome \in {"none", "ok", "error", "abandoned"}
    /\ current \in {"enclosing", "field"}
    /\ dropped \in BOOLEAN

Init ==
    /\ site \in Sites
    /\ step = "idle" /\ phase = "None" /\ polled = FALSE
    /\ ends = 0 /\ endKind = "none" /\ outcome = "none"
    /\ current = "enclosing" /\ dropped = FALSE

\* SpanGuard::apply: the only writer of `phase`, `ends`, `endKind`.
\* `res` is the outcome a Completed/Failed event reports.
Apply(e, res) ==
    LET t == Transition(phase, e) IN
    /\ phase' = t[1]
    /\ ends' = IF t[2] = "Ignore" THEN ends ELSE ends + 1
    /\ endKind' = CASE t[2] = "End"          -> res
                    [] t[2] = "EndCancelled" -> "cancelled"
                    [] OTHER                 -> endKind

\* start_with_context + SpanGuard::open in one step. Sync and field sites
\* then call `next` synchronously; async sites return their future unpolled.
Start ==
    /\ step = "idle"
    /\ phase' = "Open"
    /\ step' = IF Kind(site) = "async" THEN "pending" ELSE "calling"
    /\ current' = IF site = "fieldB" THEN "field" ELSE "enclosing"
    /\ UNCHANGED <<site, polled, ends, endKind, outcome, dropped>>

EventOf(res) == IF res = "ok" THEN "Completed" ELSE "Failed"

\* next returns Ready(res): guard.complete() / guard.fail().
ReturnReady(res) ==
    /\ step = "calling"
    /\ outcome' = res
    /\ Apply(EventOf(res), res)
    /\ step' = "done"
    /\ current' = "enclosing"
    /\ UNCHANGED <<site, polled, dropped>>

\* next returns Pending: the guard moves into the future (route A first
\* moves the span into a context: SpanHandle::attach_to).
ReturnPending ==
    /\ step = "calling"
    /\ Kind(site) = "field"
    /\ step' = "pending"
    /\ current' = "enclosing"
    /\ UNCHANGED <<site, phase, polled, ends, endKind, outcome, dropped>>

\* A panic inside next: the guard drops while unwinding.
UnwindInCall ==
    /\ step = "calling"
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ current' = "enclosing"
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, polled>>

PollPending ==
    /\ step = "pending" /\ ~polled
    /\ polled' = TRUE
    /\ UNCHANGED <<site, step, phase, ends, endKind, outcome, current, dropped>>

PollComplete(res) ==
    /\ step = "pending"
    /\ outcome' = res
    /\ Apply(EventOf(res), res)
    /\ step' = "done"
    /\ polled' = TRUE
    /\ UNCHANGED <<site, current, dropped>>

\* Dropped between polls or before the first one, or unwound in a poll.
Abandon(inPoll) ==
    /\ step = "pending"
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ polled' = (polled \/ inPoll)
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, current>>

\* The guard is dropped after complete()/fail() consumed it: Drop sees Ended.
DropAfterEnd ==
    /\ step = "done" /\ phase = "Ended" /\ outcome \in {"ok", "error"} /\ ~dropped
    /\ Apply("Abandoned", "none")
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, step, polled, outcome, current>>

Done == step = "done" /\ UNCHANGED vars

Next ==
    \/ Start
    \/ \E r \in {"ok", "error"} : ReturnReady(r) \/ PollComplete(r)
    \/ ReturnPending \/ UnwindInCall \/ PollPending
    \/ \E b \in BOOLEAN : Abandon(b)
    \/ DropAfterEnd \/ Done

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Properties.
EndedOnce == step = "done" => ends = 1
NoDoubleEnd == ends <= 1
CancelledIffAbandoned ==
    step = "done" => ((endKind = "cancelled") <=> (outcome = "abandoned"))
StatusMatchesOutcome ==
    step = "done" /\ outcome \in {"ok", "error"} => endKind = outcome
ContextRestored == step # "calling" => current = "enclosing"
\* New: a started span always has a live guard until it ends.
GuardedWhileRunning == step \in {"calling", "pending"} => phase = "Open" /\ ~dropped
\* Ended is final.
EndedIsFinal == [][phase = "Ended" => phase' = "Ended"]_vars

ProbeReadyOk        == ~(step = "done" /\ ~polled /\ outcome = "ok" /\ Kind(site) # "async")
ProbeReadyError     == ~(step = "done" /\ ~polled /\ outcome = "error")
ProbePendingOk      == ~(step = "done" /\ polled /\ outcome = "ok")
ProbeUnpolledDrop   == ~(step = "done" /\ ~polled /\ outcome = "abandoned" /\ Kind(site) # "sync")
ProbePolledDrop     == ~(step = "done" /\ polled /\ outcome = "abandoned")
ProbeUnwindInCall   == ~(step = "done" /\ outcome = "abandoned" /\ Kind(site) = "sync")
ProbeDropAfterEnd   == ~(dropped /\ outcome \in {"ok", "error"})
=============================================================================
