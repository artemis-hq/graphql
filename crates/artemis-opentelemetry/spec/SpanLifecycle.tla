---------------------------- MODULE SpanLifecycle ----------------------------
\* Explicit model of every span OpenTelemetryInstrumentation
\* (src/instrumentation.rs) starts:
\* - graphql.parse / graphql.validate (a synchronous `next.run`, `SpanGuard<SpanHandle>`)
\* - graphql.execute / graphql.subscribe / graphql.subscription.event (a future,
\*   `SpanGuard<Context>`)
\* - field spans on both routes of `wrap_field` (route A: default field,
\*   `SpanHandle::Detached` moved into `SpanHandle::Attached` via
\*   `SpanHandle::attach_to` only if an inner wrapper returns Pending; route B:
\*   custom resolver, `SpanGuard<Context>` attached around `next.resolve` and
\*   on every poll)
\* - request span (`SharedSpanGuard` in `src/lifecycle.rs`): atomic CAS on
\*   `phase` (`Open -> Ended`), with `complete`, `complete_with`, `fail_with`,
\*   `cancel`, and `Drop`. When `complete_with` or `fail_with` wins the CAS
\*   `Open -> Ended`, it hands span-ending responsibility to a stack-local
\*   `SpanGuard::open(self.cx.clone())` (`innerPhase = "Open"`) while the user
\*   `response_attributes` callback runs, so a panic in the callback still
\*   marks `graphql.cancelled = true` and calls `end()` exactly once while any
\*   concurrent/re-entrant close hook sees `phase = "Ended"` and is ignored.
\*
\* Every span's phase changes only through Transition(phase, event), the exact
\* 6-pair table of `span_transition` (src/lifecycle.rs).
\*
\* Environment: the inner call may return Ready (ok or error), return Pending,
\* or unwind; a pending future may complete, unwind inside a poll, or be
\* dropped at any point, including before its first poll (a sibling field
\* panicking in the same poll). For `request` (`SharedSpanGuard`), hostile
\* callers may invoke duplicate, out-of-order, or concurrent/re-entrant close
\* hooks (including while `response_attributes` is executing), `response_attributes`
\* may unwind, or `SharedSpanGuard` may be dropped without any close hook.
\* `SharedSpanGuard::drop(&mut self)` cannot run while `complete_with(&self)`
\* or `fail_with(&self)` is on the stack (enforced by Rust's borrow checker).
EXTENDS Naturals

CONSTANTS Sites   \* subset of {"parse", "fieldA", "fieldB", "execute", "request"}

MaxHookCalls == 2 \* model-only bound on hostile close calls on SharedSpanGuard

Kind(s) == CASE s = "parse"   -> "sync"
             [] s = "fieldA"  -> "field"
             [] s = "fieldB"  -> "field"
             [] s = "execute" -> "async"
             [] s = "request" -> "shared"

Phases  == {"Open", "Ended"}
Events  == {"Completed", "Failed", "Abandoned"}
Actions == {"End", "EndCancelled", "Ignore"}

\* span_transition(phase, event) -> (phase', action)
Transition(p, e) ==
    CASE p = "Open"  /\ e \in {"Completed", "Failed"} -> <<"Ended", "End">>
      [] p = "Open"  /\ e = "Abandoned"               -> <<"Ended", "EndCancelled">>
      [] p = "Ended"                                   -> <<"Ended", "Ignore">>

VARIABLES
    site,          \* the span site this behaviour exercises
    step,          \* environment: "idle" | "calling" | "pending" | "annotating" | "done"
    phase,         \* outer guard's SpanPhase ("None" before the span starts)
    innerPhase,    \* stack-local SpanGuard's SpanPhase in SharedSpanGuard::{complete_with, fail_with}
    handleState,   \* SpanHandle state: "none" | "detached" | "attached"
    polled,        \* the future was polled at least once
    ends,          \* explicit Span::end calls
    endKind,       \* "none" | "ok" | "error" | "cancelled"
    outcome,       \* ground truth: "none" | "ok" | "error" | "abandoned"
    annotateKind,  \* "none" | "ok" (complete_with) | "error" (fail_with)
    annotateCalls, \* 0..2: number of times user annotate callback ran
    current,       \* Context::current() as seen by code outside this field's call/poll
    dropped,       \* the outer guard value itself has been dropped
    hookCalls      \* 0..MaxHookCalls: hostile close-hook invocations on SharedSpanGuard

vars == <<site, step, phase, innerPhase, handleState, polled, ends, endKind,
          outcome, annotateKind, annotateCalls, current, dropped, hookCalls>>

TypeOK ==
    /\ site \in Sites
    /\ step \in {"idle", "calling", "pending", "annotating", "done"}
    /\ phase \in Phases \cup {"None"}
    /\ innerPhase \in Phases \cup {"None"}
    /\ handleState \in {"none", "detached", "attached"}
    /\ polled \in BOOLEAN
    /\ ends \in 0..3
    /\ endKind \in {"none", "ok", "error", "cancelled"}
    /\ outcome \in {"none", "ok", "error", "abandoned"}
    /\ annotateKind \in {"none", "ok", "error"}
    /\ annotateCalls \in 0..2
    /\ current \in {"enclosing", "field"}
    /\ dropped \in BOOLEAN
    /\ hookCalls \in 0..MaxHookCalls

Init ==
    /\ site \in Sites
    /\ step = "idle" /\ phase = "None" /\ innerPhase = "None"
    /\ handleState = "none" /\ polled = FALSE
    /\ ends = 0 /\ endKind = "none" /\ outcome = "none"
    /\ annotateKind = "none" /\ annotateCalls = 0
    /\ current = "enclosing" /\ dropped = FALSE /\ hookCalls = 0

\* SpanGuard::apply / SharedSpanGuard::apply_transition + end/cancel:
\* the only writer of outer `phase`, `ends`, `endKind` (outside inner guard).
Apply(e, res) ==
    LET t == Transition(phase, e) IN
    /\ phase' = t[1]
    /\ ends' = IF t[2] = "Ignore" THEN ends ELSE ends + 1
    /\ endKind' = CASE t[2] = "End"          -> res
                    [] t[2] = "EndCancelled" -> "cancelled"
                    [] OTHER                 -> endKind

\* Stack-local SpanGuard::apply inside SharedSpanGuard::{complete_with, fail_with}.
ApplyInner(e, res) ==
    LET t == Transition(innerPhase, e) IN
    /\ innerPhase' = t[1]
    /\ ends' = IF t[2] = "Ignore" THEN ends ELSE ends + 1
    /\ endKind' = CASE t[2] = "End"          -> res
                    [] t[2] = "EndCancelled" -> "cancelled"
                    [] OTHER                 -> endKind

\* start_with_context + SpanGuard::open (or SharedSpanGuard::open) in one step.
Start ==
    /\ step = "idle"
    /\ phase' = "Open"
    /\ step' = IF Kind(site) = "async" THEN "pending" ELSE "calling"
    /\ handleState' = IF site \in {"parse", "fieldA"} THEN "detached" ELSE "attached"
    /\ current' = IF site = "fieldB" THEN "field" ELSE "enclosing"
    /\ UNCHANGED <<site, innerPhase, polled, ends, endKind, outcome,
                   annotateKind, annotateCalls, dropped, hookCalls>>

EventOf(res) == IF res = "ok" THEN "Completed" ELSE "Failed"

\* next returns Ready(res): guard.complete() / guard.fail().
ReturnReady(res) ==
    /\ step = "calling" /\ Kind(site) # "shared"
    /\ outcome' = res
    /\ Apply(EventOf(res), res)
    /\ step' = "done"
    /\ current' = "enclosing"
    /\ UNCHANGED <<site, innerPhase, handleState, polled, annotateKind,
                   annotateCalls, dropped, hookCalls>>

\* next returns Pending: the guard moves into the future (route A first
\* moves the span into a context via SpanHandle::attach_to).
ReturnPending ==
    /\ step = "calling"
    /\ Kind(site) = "field"
    /\ step' = "pending"
    /\ handleState' = "attached"
    /\ current' = "enclosing"
    /\ UNCHANGED <<site, phase, innerPhase, polled, ends, endKind, outcome,
                   annotateKind, annotateCalls, dropped, hookCalls>>

\* A panic inside next: the guard drops while unwinding.
UnwindInCall ==
    /\ step = "calling" /\ Kind(site) # "shared"
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ current' = "enclosing"
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, innerPhase, handleState, polled, annotateKind,
                   annotateCalls, hookCalls>>

PollPending ==
    /\ step = "pending" /\ ~polled
    /\ polled' = TRUE
    /\ UNCHANGED <<site, step, phase, innerPhase, handleState, ends, endKind,
                   outcome, annotateKind, annotateCalls, current, dropped, hookCalls>>

PollComplete(res) ==
    /\ step = "pending"
    /\ outcome' = res
    /\ Apply(EventOf(res), res)
    /\ step' = "done"
    /\ polled' = TRUE
    /\ UNCHANGED <<site, innerPhase, handleState, current, annotateKind,
                   annotateCalls, dropped, hookCalls>>

\* Dropped between polls or before the first one, or unwound in a poll.
Abandon(inPoll) ==
    /\ step = "pending"
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ polled' = (polled \/ inPoll)
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, innerPhase, handleState, current, annotateKind,
                   annotateCalls, hookCalls>>

\* --- SharedSpanGuard (site = "request", src/lifecycle.rs) ---

\* SharedSpanGuard::complete() while Open.
SharedComplete ==
    /\ Kind(site) = "shared" /\ step = "calling" /\ ~dropped /\ hookCalls < MaxHookCalls
    /\ outcome' = "ok"
    /\ Apply("Completed", "ok")
    /\ step' = "done"
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<site, innerPhase, handleState, polled, annotateKind,
                   annotateCalls, current, dropped>>

\* SharedSpanGuard::complete_with / fail_with winning CAS Open -> Ended:
\* transitions outer `phase` to Ended and arms stack-local `SpanGuard::open`.
SharedBeginWith(res) ==
    /\ Kind(site) = "shared" /\ step = "calling" /\ ~dropped /\ hookCalls < MaxHookCalls
    /\ LET t == Transition(phase, EventOf(res)) IN
       /\ t[2] = "End"
       /\ phase' = t[1]
    /\ innerPhase' = "Open"
    /\ annotateKind' = res
    /\ annotateCalls' = annotateCalls + 1
    /\ step' = "annotating"
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<site, handleState, polled, ends, endKind, outcome, current, dropped>>

\* User `annotate` callback finishes normally: stack-local guard.complete()/fail()
\* runs, ending the span once; stack-local Drop then sees Ended -> Ignore.
SharedAnnotateFinish ==
    /\ Kind(site) = "shared" /\ step = "annotating"
    /\ outcome' = annotateKind
    /\ ApplyInner(EventOf(annotateKind), annotateKind)
    /\ step' = "done"
    /\ UNCHANGED <<site, phase, handleState, polled, annotateKind,
                   annotateCalls, current, dropped, hookCalls>>

\* User `annotate` callback panics (unwinds): stack-local SpanGuard::drop()
\* drives SpanEvent::Abandoned -> (Ended, EndCancelled), setting
\* graphql.cancelled = true and ending the span once.
SharedAnnotatePanic ==
    /\ Kind(site) = "shared" /\ step = "annotating"
    /\ outcome' = "abandoned"
    /\ ApplyInner("Abandoned", "none")
    /\ step' = "done"
    /\ UNCHANGED <<site, phase, handleState, polled, annotateKind,
                   annotateCalls, current, dropped, hookCalls>>

\* SharedSpanGuard::cancel() while Open.
SharedCancel ==
    /\ Kind(site) = "shared" /\ step = "calling" /\ ~dropped /\ hookCalls < MaxHookCalls
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<site, innerPhase, handleState, polled, annotateKind,
                   annotateCalls, current, dropped>>

\* SharedSpanGuard::drop() while still Open (dropped without any close hook).
SharedDropWhileOpen ==
    /\ Kind(site) = "shared" /\ step = "calling" /\ ~dropped
    /\ outcome' = "abandoned"
    /\ Apply("Abandoned", "none")
    /\ step' = "done"
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, innerPhase, handleState, polled, annotateKind,
                   annotateCalls, current, hookCalls>>

\* Hostile duplicate, out-of-order, or concurrent/re-entrant call to
\* complete/complete_with/fail_with/cancel while outer `phase` is already Ended
\* (including while `annotate` is running on another thread or re-entrantly).
\* `annotate` would run again if the transition answered "End", so
\* AnnotationRunsAtMostOnce depends on the table, not on this action's guard.
SharedLateOrConcurrentHook(e) ==
    /\ Kind(site) = "shared" /\ step \in {"annotating", "done"}
    /\ ~dropped /\ hookCalls < MaxHookCalls
    /\ Apply(e, "none")
    /\ annotateCalls' = IF Transition(phase, e)[2] = "End"
                         THEN annotateCalls + 1 ELSE annotateCalls
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<site, step, innerPhase, handleState, polled, outcome,
                   annotateKind, current, dropped>>

\* Outer guard is dropped after the span already transitioned to Ended
\* (SpanGuard::drop after complete()/fail(), or SharedSpanGuard::drop after
\* complete/complete_with/fail_with/cancel, including after annotate panicked).
DropAfterEnd ==
    /\ step = "done" /\ phase = "Ended" /\ ~dropped
    /\ Apply("Abandoned", "none")
    /\ dropped' = TRUE
    /\ UNCHANGED <<site, step, innerPhase, handleState, polled, outcome,
                   annotateKind, annotateCalls, current, hookCalls>>

Done == step = "done" /\ UNCHANGED vars

Next ==
    \/ Start
    \/ \E r \in {"ok", "error"} : ReturnReady(r) \/ PollComplete(r) \/ SharedBeginWith(r)
    \/ ReturnPending \/ UnwindInCall \/ PollPending
    \/ \E b \in BOOLEAN : Abandon(b)
    \/ SharedComplete \/ SharedAnnotateFinish \/ SharedAnnotatePanic
    \/ SharedCancel \/ SharedDropWhileOpen
    \/ \E e \in Events : SharedLateOrConcurrentHook(e)
    \/ DropAfterEnd \/ Done

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Properties.
EndedOnce == step = "done" => ends = 1
NoDoubleEnd == ends <= 1
NoDualOpenGuards == ~(phase = "Open" /\ innerPhase = "Open")
AnnotationRunsAtMostOnce == annotateCalls <= 1
PendingIsAttached == step = "pending" => handleState = "attached"
CancelledIffAbandoned ==
    step = "done" => ((endKind = "cancelled") <=> (outcome = "abandoned"))
StatusMatchesOutcome ==
    step = "done" /\ outcome \in {"ok", "error"} => endKind = outcome
ContextRestored == step # "calling" => current = "enclosing"
\* Every active span has exactly one live Open guard until it ends:
\* outer `phase = "Open"` while calling/pending, or stack-local
\* `innerPhase = "Open"` while `response_attributes` runs.
GuardedWhileRunning ==
    /\ (step \in {"calling", "pending"} => phase = "Open" /\ innerPhase = "None" /\ ~dropped)
    /\ (step = "annotating" => phase = "Ended" /\ innerPhase = "Open" /\ ~dropped)
\* Ended is final on both outer and stack-local guards.
EndedIsFinal == [][phase = "Ended" => phase' = "Ended"]_vars
InnerEndedIsFinal == [][innerPhase = "Ended" => innerPhase' = "Ended"]_vars

\* Probes (most specific first; every probe must be REACHABLE).
ProbeSharedConcurrentHookDuringAnnotate ==
    ~(site = "request" /\ step = "annotating" /\ hookCalls = 2)
ProbeSharedCompleteWithPanic ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "ok"
      /\ outcome = "abandoned" /\ endKind = "cancelled" /\ ends = 1)
ProbeSharedFailWithPanic ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "error"
      /\ outcome = "abandoned" /\ endKind = "cancelled" /\ ends = 1)
ProbeSharedCompleteWithOk ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "ok"
      /\ outcome = "ok" /\ ends = 1)
ProbeSharedFailWithError ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "error"
      /\ outcome = "error" /\ ends = 1)
ProbeSharedCancelBeforeDrop ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "none"
      /\ outcome = "abandoned" /\ hookCalls >= 1 /\ ends = 1)
ProbeSharedDropWithoutHook ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "none"
      /\ outcome = "abandoned" /\ hookCalls = 0 /\ ends = 1)
ProbeSharedCompleteNoHook ==
    ~(site = "request" /\ step = "done" /\ dropped /\ annotateKind = "none"
      /\ outcome = "ok" /\ ends = 1)
ProbeDropAfterEnd   == ~(site # "request" /\ dropped /\ outcome \in {"ok", "error"})
ProbeReadyOk        == ~(site # "request" /\ step = "done" /\ ~polled /\ outcome = "ok" /\ Kind(site) # "async")
ProbeReadyError     == ~(site # "request" /\ step = "done" /\ ~polled /\ outcome = "error")
ProbePendingOk      == ~(step = "done" /\ polled /\ outcome = "ok")
ProbeUnpolledDrop   == ~(site # "request" /\ step = "done" /\ ~polled /\ outcome = "abandoned" /\ Kind(site) # "sync")
ProbePolledDrop     == ~(step = "done" /\ polled /\ outcome = "abandoned")
ProbeUnwindInCall   == ~(site # "request" /\ step = "done" /\ outcome = "abandoned" /\ Kind(site) = "sync")
=============================================================================
