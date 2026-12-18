---------------------------- MODULE TraceLifecycle ----------------------------
\* One request's `ftv1` trace lifecycle and selective field-filtering decision
\* tables after making both explicit (the historical as-is models are
\* `asis/TraceLifecycleAsIs.tla` and `asis/TraceFilteringAsIs.tla`).
\*
\* src/tracing/mod.rs + src/tracing/lifecycle.rs:
\*   - `TraceState` holds one `TracePhase` (`AtomicU8` written only under the
\*     tree lock by `TraceState::step_locked`, or transitioned to `Finished` on
\*     mutex poison).
\*   - Every hook routes through three pure tables in `lifecycle.rs`:
\*       1. `DecideFieldStart` (`lifecycle::decide_field_start`, 48 rows)
\*       2. `ClassifyFieldEnd` (`lifecycle::classify_field_end`, 16 rows)
\*       3. `Step` (`lifecycle::transition`, 3 x 9 = 27 pairs)
\*   - `DecideFieldStart` enforces in one table that `Streaming`/`Finished`
\*     never invoke `should_trace_field`, that subscription root fields always
\*     transition `Recording -> Streaming` regardless of field filtering and
\*     without invoking `should_trace_field`, and that trivial fields are
\*     skipped before invoking `should_trace_field` under `PredicateCustomOnly`.
\*   - When no predicate is configured (`All` / `CustomOnly`), `on_field_start`
\*     returns `None` (zero-allocation hot path) and `TraceTree::end_field`
\*     enforces node-level pairing via `SpanState::Started` (lookup-only).
\*     When a predicate is configured (`PredicateAll` / `PredicateCustomOnly`),
\*     `on_field_start` returns `Some(Box::new(TracedField))` and `on_field_end`
\*     requires `is::<TracedField>()` in addition to `SpanState::Started`.
\*   - If the `TraceTree` mutex is poisoned, `TraceState::step_locked` sends
\*     `Poisoned` through `Step`, transitioning `Recording | Streaming ->
\*     Finished` (Discard) without exposing torn tree state.
\*
\* Pinned to the code by:
\*   - `tracing::lifecycle::tests::transition_agrees_with_the_model` (27 pairs)
\*   - `tracing::lifecycle::tests::decide_field_start_agrees_with_the_model` (48 rows)
\*   - `tracing::lifecycle::tests::classify_field_end_agrees_with_the_model` (16 rows)
EXTENDS Naturals

CONSTANTS Hostile, MaxEvents

Kinds == {"query", "incremental", "subscription"}
Responses == {"requestError", "single", "streamEvent"}
Phases == {"Recording", "Streaming", "Finished"}
Policies == {"All", "CustomOnly", "PredicateAll", "PredicateCustomOnly"}
Events == {"FieldStart", "FieldEnd", "FieldSkipped", "SubscriptionField",
           "Subscribed", "Respond", "EndStream", "Cancel", "Poisoned"}
Actions == {"Record", "Ignore", "Emit", "Discard"}

\* lifecycle::decide_field_start (src/tracing/lifecycle.rs).
DecideFieldStart(p, isSubRoot, pol, isCustom) ==
    CASE p \in {"Streaming", "Finished"} -> "Ignore"
      [] isSubRoot -> "TransitionToStreaming"
      [] pol = "All" \/ (pol = "CustomOnly" /\ isCustom) -> "RecordWithoutToken"
      [] pol \in {"CustomOnly", "PredicateCustomOnly"} /\ ~isCustom -> "Ignore"
      [] OTHER -> "EvaluatePredicate"

\* lifecycle::classify_field_end (src/tracing/lifecycle.rs).
ClassifyFieldEnd(pol, isCustom, hasValidToken) ==
    CASE pol = "All" \/ (pol = "CustomOnly" /\ isCustom) -> "FieldEnd"
      [] pol = "CustomOnly" /\ ~isCustom -> "FieldSkipped"
      [] hasValidToken -> "FieldEnd"
      [] OTHER -> "FieldSkipped"

\* lifecycle::transition (src/tracing/lifecycle.rs).
Step(p, e) ==
    CASE p = "Finished" -> <<"Finished", "Ignore">>
      [] p = "Recording" /\ e \in {"FieldStart", "FieldEnd"} -> <<"Recording", "Record">>
      [] p = "Recording" /\ e = "FieldSkipped" -> <<"Recording", "Ignore">>
      [] p = "Recording" /\ e \in {"SubscriptionField", "Subscribed"} -> <<"Streaming", "Ignore">>
      [] p = "Recording" /\ e = "Respond" -> <<"Finished", "Emit">>
      [] p = "Streaming" /\ e \in {"Respond", "EndStream", "Cancel", "Poisoned"} -> <<"Finished", "Discard">>
      [] p = "Recording" /\ e \in {"EndStream", "Cancel", "Poisoned"} -> <<"Finished", "Discard">>
      [] p = "Streaming" -> <<"Streaming", "Ignore">>

VARIABLES
    kind, outer, active, policy, isCustom, predResult,
    stage, events, fieldExec, late,
    phase, token, spanState, endsApplied, badEnd, predCalled,
    emits, emittedOn, recordedEvent, recordedLate, poisoned

vars == <<kind, outer, active, policy, isCustom, predResult,
          stage, events, fieldExec, late,
          phase, token, spanState, endsApplied, badEnd, predCalled,
          emits, emittedOn, recordedEvent, recordedLate, poisoned>>

StaticEnv == <<kind, outer, active, policy, isCustom, predResult>>

TypeOK ==
    /\ kind \in Kinds /\ outer \in BOOLEAN /\ active \in BOOLEAN
    /\ policy \in Policies /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage \in {"start", "exec", "stream", "event", "closed"}
    /\ events \in 0..MaxEvents
    /\ fieldExec \in {"idle", "running", "done"}
    /\ late \in 0..1
    /\ phase \in Phases
    /\ token \in {"none", "traced"}
    /\ spanState \in {"absent", "started", "ended"}
    /\ endsApplied \in 0..2
    /\ badEnd \in BOOLEAN /\ predCalled \in BOOLEAN
    /\ emits \in 0..2 /\ emittedOn \subseteq Responses
    /\ recordedEvent \in BOOLEAN /\ recordedLate \in BOOLEAN
    /\ poisoned \in BOOLEAN

Init ==
    /\ kind \in Kinds /\ outer \in BOOLEAN /\ active \in BOOLEAN
    /\ policy \in Policies /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage = "start" /\ events = 0 /\ fieldExec = "idle" /\ late = 0
    /\ phase = "Recording" /\ token = "none" /\ spanState = "absent"
    /\ endsApplied = 0 /\ badEnd = FALSE /\ predCalled = FALSE
    /\ emits = 0 /\ emittedOn = {}
    /\ recordedEvent = FALSE /\ recordedLate = FALSE
    /\ poisoned = FALSE

\* ---- ftv1 hooks routed through DecideFieldStart / ClassifyFieldEnd / Step --

\* on_field_start (src/tracing/mod.rs).
FieldStartHook(isSubRoot, src) ==
    LET dec == DecideFieldStart(phase, isSubRoot, policy, isCustom)
        sSub == Step(phase, "SubscriptionField")
        sRec == Step(phase, "FieldStart")
        canRecord == sRec[2] = "Record" /\ spanState = "absent"
    IN IF ~active \/ dec = "Ignore" THEN
           /\ token' = "none"
           /\ UNCHANGED <<phase, spanState, endsApplied, badEnd, predCalled,
                          emits, emittedOn, recordedEvent, recordedLate, poisoned>>
       ELSE IF dec = "TransitionToStreaming" THEN
           /\ phase' = sSub[1]
           /\ token' = "none"
           /\ UNCHANGED <<spanState, endsApplied, badEnd, predCalled,
                          emits, emittedOn, recordedEvent, recordedLate, poisoned>>
       ELSE IF dec = "EvaluatePredicate" /\ ~predResult THEN
           /\ predCalled' = TRUE
           /\ token' = "none"
           /\ UNCHANGED <<phase, spanState, endsApplied, badEnd,
                          emits, emittedOn, recordedEvent, recordedLate, poisoned>>
       ELSE
           \* RecordWithoutToken, or EvaluatePredicate with predResult = TRUE.
           /\ predCalled' = (predCalled \/ dec = "EvaluatePredicate")
           /\ phase' = sRec[1]
           /\ IF canRecord THEN
                  /\ spanState' = "started"
                  /\ token' = IF dec = "EvaluatePredicate" THEN "traced" ELSE "none"
                  /\ recordedEvent' = (recordedEvent \/ src = "event")
                  /\ recordedLate' = (recordedLate \/ stage = "closed")
              ELSE
                  /\ token' = "none"
                  /\ UNCHANGED <<spanState, recordedEvent, recordedLate>>
           /\ UNCHANGED <<endsApplied, badEnd, emits, emittedOn, poisoned>>

\* on_field_end (src/tracing/mod.rs) + TraceTree::end_field SpanState::Started guard.
FieldEndHook(passedToken, src) ==
    LET hasValid == passedToken = "traced"
        ev == ClassifyFieldEnd(policy, isCustom, hasValid)
        s == Step(phase, ev)
    IN IF ~active \/ (s[1] = phase /\ s[2] = "Ignore") THEN
           UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                       emits, emittedOn, recordedEvent, recordedLate, poisoned>>
       ELSE
           /\ phase' = s[1]
           /\ IF s[2] = "Record" /\ spanState = "started" THEN
                  /\ spanState' = "ended"
                  /\ endsApplied' = IF endsApplied < 2 THEN endsApplied + 1 ELSE 2
                  /\ recordedEvent' = (recordedEvent \/ src = "event")
                  /\ recordedLate' = (recordedLate \/ stage = "closed")
                  /\ UNCHANGED badEnd
              ELSE
                  \* TraceTree::end_field lookup-only + SpanState::Started guard:
                  \* ignores absent/bare/already-ended nodes without mutating them.
                  /\ UNCHANGED <<spanState, endsApplied, badEnd, recordedEvent, recordedLate>>
           /\ UNCHANGED <<token, predCalled, emits, emittedOn, poisoned>>

\* Non-field lifecycle hooks (`wrap_subscribe`, `on_request_end`, `on_request_cancelled`, poison).
EndHook(e, r, isPoison) ==
    IF ~active THEN
        UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                    emits, emittedOn, recordedEvent, recordedLate, poisoned>>
    ELSE LET s == Step(phase, e) IN
         /\ phase' = s[1]
         /\ poisoned' = (poisoned \/ isPoison)
         /\ IF s[2] = "Emit" THEN
                /\ emits' = IF emits < 2 THEN emits + 1 ELSE 2
                /\ emittedOn' = emittedOn \cup {r}
            ELSE UNCHANGED <<emits, emittedOn>>
         /\ UNCHANGED <<token, spanState, endsApplied, badEnd, predCalled,
                        recordedEvent, recordedLate>>

\* ---- artemis-core environment -------------------------------------------
PrepareFails ==
    /\ stage = "start" /\ stage' = "closed"
    /\ EndHook("Respond", "requestError", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

BeginExecute ==
    /\ stage = "start" /\ kind \in {"query", "incremental"} /\ stage' = "exec"
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late, phase, token, spanState,
                   endsApplied, badEnd, predCalled, emits, emittedOn,
                   recordedEvent, recordedLate, poisoned>>

OperationFieldStart ==
    /\ stage = "exec" /\ fieldExec = "idle"
    /\ fieldExec' = "running"
    /\ FieldStartHook(FALSE, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, late>>

OperationFieldEnd ==
    /\ stage = "exec" /\ fieldExec = "running"
    /\ fieldExec' = "done"
    /\ FieldEndHook(token, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, late>>

FinishQuery ==
    /\ stage = "exec" /\ kind = "query" /\ fieldExec /= "running" /\ stage' = "closed"
    /\ EndHook("Respond", "single", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

FinishIncremental ==
    /\ stage = "exec" /\ kind = "incremental" /\ fieldExec /= "running" /\ stage' = "closed"
    /\ EndHook("EndStream", "none", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

Subscribed ==
    /\ stage = "start" /\ kind = "subscription" /\ stage' = "stream"
    /\ IF outer THEN
           UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                       emits, emittedOn, recordedEvent, recordedLate, poisoned>>
       ELSE EndHook("Subscribed", "none", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

SubscribeFails ==
    /\ stage = "start" /\ kind = "subscription" /\ stage' = "closed"
    /\ EndHook("Respond", "requestError", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

EventRootField ==
    /\ stage = "stream" /\ events < MaxEvents
    /\ events' = events + 1 /\ stage' = "event"
    /\ FieldStartHook(TRUE, "event")
    /\ UNCHANGED <<StaticEnv, fieldExec, late>>

EventChildFieldStart ==
    /\ stage = "event" /\ fieldExec = "idle"
    /\ fieldExec' = "running"
    /\ FieldStartHook(FALSE, "event")
    /\ UNCHANGED <<StaticEnv, stage, events, late>>

EventChildFieldEnd ==
    /\ stage = "event" /\ fieldExec = "running"
    /\ fieldExec' = "done"
    /\ FieldEndHook(token, "event")
    /\ UNCHANGED <<StaticEnv, stage, events, late>>

EventDone ==
    /\ stage = "event" /\ fieldExec /= "running"
    /\ stage' = "stream" /\ fieldExec' = "idle"
    /\ UNCHANGED <<StaticEnv, events, late, phase, token, spanState,
                   endsApplied, badEnd, predCalled, emits, emittedOn,
                   recordedEvent, recordedLate, poisoned>>

SourceError ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ EndHook("Respond", "streamEvent", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

SourceDone ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ EndHook("EndStream", "none", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

Cancel ==
    /\ stage /= "closed" /\ stage' = "closed"
    /\ EndHook("Cancel", "none", FALSE)
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

\* ---- Hostile actions (contract breaches & mutex poison) -----------------
LateRespond ==
    /\ Hostile /\ stage = "closed" /\ late = 0 /\ late' = 1
    /\ EndHook("Respond", "single", FALSE)
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

LateField ==
    /\ Hostile /\ stage = "closed" /\ late = 0 /\ late' = 1
    /\ FieldStartHook(FALSE, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

HostileUnpairedEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "idle" /\ late = 0 /\ late' = 1
    /\ FieldEndHook("none", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

HostileDuplicateEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "done" /\ late = 0 /\ late' = 1
    /\ FieldEndHook("none", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

HostileForeignTokenEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "idle" /\ late = 0 /\ late' = 1
    /\ FieldEndHook("foreign", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

HostilePoison ==
    /\ Hostile /\ active /\ stage /= "closed" /\ late = 0 /\ late' = 1
    /\ EndHook("Poisoned", "none", TRUE)
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

Closed == stage = "closed"
Terminated == Closed /\ UNCHANGED vars

Next == PrepareFails \/ BeginExecute \/ OperationFieldStart \/ OperationFieldEnd
        \/ FinishQuery \/ FinishIncremental \/ Subscribed \/ SubscribeFails
        \/ EventRootField \/ EventChildFieldStart \/ EventChildFieldEnd \/ EventDone
        \/ SourceError \/ SourceDone \/ Cancel
        \/ LateRespond \/ LateField
        \/ HostileUnpairedEnd \/ HostileDuplicateEnd \/ HostileForeignTokenEnd
        \/ HostilePoison \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(FinishQuery) /\ WF_vars(FinishIncremental)
        /\ WF_vars(SourceDone) /\ WF_vars(PrepareFails)
        /\ WF_vars(OperationFieldEnd) /\ WF_vars(EventChildFieldEnd) /\ WF_vars(EventDone)

\* ---- Properties ---------------------------------------------------------
\* Accepted exception: an outer instrumentation answered wrap_subscribe and
\* the source failed before its first event (docs/known-limitations.md).
EmitOnlyOnSingleResponses ==
    "streamEvent" \in emittedOn => (outer /\ events = 0)
EmitAtMostOnce == emits <= 1
NoEventRecording == ~recordedEvent
NoRecordingAfterEnd == ~recordedLate
NoUnstartedFieldEnd == ~badEnd
NoDoubleFieldEnd == endsApplied <= 1
PredicateSkipsTrivial == (policy = "PredicateCustomOnly" /\ ~isCustom) => ~predCalled
PredicateSkipsSubscriptions == (kind = "subscription") => ~predCalled
PoisonedNeverEmits == poisoned => emits = 0
ClosedMeansFinished == (Closed /\ active) => phase = "Finished"
FinishedIsFinal == [][phase = "Finished" => phase' = "Finished"]_vars
Finishes == <>Closed
Releases == active ~> (phase = "Finished")

\* ---- Probes -------------------------------------------------------------
ProbeEmittedSingle == ~("single" \in emittedOn)
ProbeEmittedRequestError == ~("requestError" \in emittedOn)
ProbeIncrementalClosed == ~(Closed /\ kind = "incremental" /\ active)
ProbeStreamClosed == ~(Closed /\ kind = "subscription" /\ events = MaxEvents)
ProbeOuterStreaming == ~(phase = "Streaming" /\ outer)
ProbeStreaming == ~(phase = "Streaming" /\ ~outer)
ProbeCancelledWhileRecording == ~(Closed /\ active /\ emits = 0 /\ ~poisoned /\ kind = "query")
ProbeSkipped == ~(Closed /\ ~active /\ kind = "query")
ProbeFilteredTrivial == ~(Closed /\ active /\ kind = "query" /\ policy = "CustomOnly" /\ ~isCustom /\ fieldExec = "done" /\ spanState = "absent")
ProbeFilteredByPredicate == ~(Closed /\ active /\ kind = "query" /\ policy = "PredicateAll" /\ ~predResult /\ fieldExec = "done" /\ spanState = "absent" /\ predCalled)
ProbeTracedWithToken == ~(Closed /\ active /\ kind = "query" /\ policy = "PredicateAll" /\ predResult /\ spanState = "ended" /\ endsApplied = 1)
ProbeOuterSubFiltered == ~(Closed /\ active /\ kind = "subscription" /\ outer /\ policy = "PredicateCustomOnly" /\ ~isCustom /\ events > 0 /\ emits = 0)
ProbePoisonedDiscards == ~(Closed /\ active /\ poisoned /\ phase = "Finished" /\ emits = 0)
=============================================================================
