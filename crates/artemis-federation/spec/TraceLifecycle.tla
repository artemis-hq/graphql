---------------------------- MODULE TraceLifecycle ----------------------------
\* One request's `ftv1` trace lifecycle and selective field-filtering decision
\* tables after making both explicit and hardening the lock-free `phase` /
\* `Mutex<TraceTree>` protocol.
\*
\* src/tracing/mod.rs + src/tracing/lifecycle.rs:
\*   - `TraceState` holds one `TracePhase` (`AtomicU8` updated under the tree
\*     lock with `Ordering::Release` by `TraceState::step_locked`, or
\*     atomically via `compare_exchange_weak(AcqRel, Acquire)` on mutex poison,
\*     and read lock-free with `Ordering::Acquire` in `phase()` / `ignores()` /
\*     `on_field_start()`).
\*   - Every hook routes through three pure tables in `lifecycle.rs` (pinned
\*     row-by-row by `lifecycle::tests::decision_and_transition_tables_match_spec`):
\*       1. `DecideFieldStart` (`lifecycle::decide_field_start`, 48 rows)
\*       2. `ClassifyFieldEnd` (`lifecycle::classify_field_end`, 16 rows)
\*       3. `Step` (`lifecycle::transition`, 3 x 9 = 27 pairs)
\*   - `on_field_start` executes a two-step protocol so `Mutex<TraceTree>` is
\*     never held across user `should_trace_field` callbacks (preventing mutex
\*     poison on predicate panic and deadlock on re-entrancy):
\*       1. Lock-free `Acquire` pre-check via `DecideFieldStart`: once
\*          `Streaming` or `Finished` is published, no newly started
\*          `on_field_start` invokes `should_trace_field` or locks the tree.
\*       2. Out-of-lock `eval_field_predicate(ctx)` (may return `TRUE`,
\*          `FALSE`, or panic without poisoning `Mutex<TraceTree>`).
\*       3. Locked commit via `step_locked(FieldStart)`: re-reads `phase` under
\*          `Mutex<TraceTree>`. Even if a concurrent `Subscribed`,
\*          `SubscriptionField`, `Respond`, `EndStream`, `Cancel`, or mutex
\*          poison moved `phase` to `Streaming` / `Finished` while the
\*          predicate was in flight, `step_locked` discards the result so zero
\*          nodes are recorded and no `TracedField` token is returned.
\*   - When no predicate is configured (`All` / `CustomOnly`), `on_field_start`
\*     returns `None` (zero-allocation hot path) and `TraceTree::end_field`
\*     enforces node-level pairing via `SpanState::Started` (lookup-only).
\*     When a predicate is configured (`PredicateAll` / `PredicateCustomOnly`),
\*     `on_field_start` returns `Some(Box::new(TracedField))` only if the
\*     locked commit recorded the node, and `on_field_end` requires
\*     `is::<TracedField>()` in addition to `SpanState::Started`.
\*   - If a panic while holding `Mutex<TraceTree>` poisons the lock, `phase`
\*     remains unchanged until the next `step_locked` observes `Err(PoisonError)`
\*     and atomically transitions `Recording | Streaming -> Finished` (Discard)
\*     without exposing torn tree state.
EXTENDS Naturals

CONSTANTS Hostile, MaxEvents

Kinds == {"query", "incremental", "subscription"}
Responses == {"requestError", "single", "streamEvent"}
Phases == {"Recording", "Streaming", "Finished"}
Policies == {"All", "CustomOnly", "PredicateAll", "PredicateCustomOnly"}
FieldExecStates == {"idle", "evalPred", "commitNoToken", "commitWithToken", "running", "done"}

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

\* TraceState::step_locked (src/tracing/mod.rs): on mutex poison, atomically
\* advances `phase` through `Step(phase, "Poisoned")` (`-> Finished`) and
\* returns `None` without touching the tree.
StepLocked(p, e, isPoisoned) ==
    IF isPoisoned THEN Step(p, "Poisoned") ELSE Step(p, e)

VARIABLES
    kind, outer, active, policy, isCustom, predResult,
    stage, events, fieldExec, late,
    phase, token, spanState, endsApplied, badEnd, predCalled,
    emits, emittedOn, recordedEvent, recordedLate, treePoisoned,
    predPanicked, predEnteredNonRec, predRanNonRec,
    committedNonRec, tokenNonRec,
    discardedStreaming, discardedFinished, discardedByPoison, poisonSecondHit

vars == <<kind, outer, active, policy, isCustom, predResult,
          stage, events, fieldExec, late,
          phase, token, spanState, endsApplied, badEnd, predCalled,
          emits, emittedOn, recordedEvent, recordedLate, treePoisoned,
          predPanicked, predEnteredNonRec, predRanNonRec,
          committedNonRec, tokenNonRec,
          discardedStreaming, discardedFinished, discardedByPoison, poisonSecondHit>>

StaticEnv == <<kind, outer, active, policy, isCustom, predResult>>
Tracking == <<predPanicked, predEnteredNonRec, predRanNonRec,
              committedNonRec, tokenNonRec,
              discardedStreaming, discardedFinished, discardedByPoison, poisonSecondHit>>

InFlightFieldStart == fieldExec \in {"evalPred", "commitNoToken", "commitWithToken"}

TypeOK ==
    /\ kind \in Kinds /\ outer \in BOOLEAN /\ active \in BOOLEAN
    /\ policy \in Policies /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage \in {"start", "exec", "stream", "event", "closed"}
    /\ events \in 0..MaxEvents
    /\ fieldExec \in FieldExecStates
    /\ late \in 0..1
    /\ phase \in Phases
    /\ token \in {"none", "traced"}
    /\ spanState \in {"absent", "started", "ended"}
    /\ endsApplied \in 0..2
    /\ badEnd \in BOOLEAN /\ predCalled \in BOOLEAN
    /\ emits \in 0..2 /\ emittedOn \subseteq Responses
    /\ recordedEvent \in BOOLEAN /\ recordedLate \in BOOLEAN
    /\ treePoisoned \in BOOLEAN
    /\ predPanicked \in BOOLEAN
    /\ predEnteredNonRec \in BOOLEAN /\ predRanNonRec \in BOOLEAN
    /\ committedNonRec \in BOOLEAN /\ tokenNonRec \in BOOLEAN
    /\ discardedStreaming \in BOOLEAN /\ discardedFinished \in BOOLEAN
    /\ discardedByPoison \in BOOLEAN /\ poisonSecondHit \in BOOLEAN

Init ==
    /\ kind \in Kinds /\ outer \in BOOLEAN /\ active \in BOOLEAN
    /\ policy \in Policies /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage = "start" /\ events = 0 /\ fieldExec = "idle" /\ late = 0
    /\ phase = "Recording" /\ token = "none" /\ spanState = "absent"
    /\ endsApplied = 0 /\ badEnd = FALSE /\ predCalled = FALSE
    /\ emits = 0 /\ emittedOn = {}
    /\ recordedEvent = FALSE /\ recordedLate = FALSE
    /\ treePoisoned = FALSE
    /\ predPanicked = FALSE
    /\ predEnteredNonRec = FALSE /\ predRanNonRec = FALSE
    /\ committedNonRec = FALSE /\ tokenNonRec = FALSE
    /\ discardedStreaming = FALSE /\ discardedFinished = FALSE
    /\ discardedByPoison = FALSE /\ poisonSecondHit = FALSE

\* ---- ftv1 hooks routed through DecideFieldStart / ClassifyFieldEnd / Step --

\* Synchronous single-step on_field_start for subscription events and late calls
\* (no out-of-lock predicate window on SubscriptionField or when Ignore).
FieldStartImmediate(isSubRoot, src) ==
    LET dec == DecideFieldStart(phase, isSubRoot, policy, isCustom)
        sSub == StepLocked(phase, "SubscriptionField", treePoisoned)
        sRec == StepLocked(phase, "FieldStart", treePoisoned)
        canRecord == sRec[2] = "Record" /\ spanState = "absent"
    IN IF ~active \/ dec = "Ignore" THEN
           /\ token' = "none"
           /\ UNCHANGED <<phase, spanState, endsApplied, badEnd, predCalled,
                          emits, emittedOn, recordedEvent, recordedLate,
                          treePoisoned, Tracking>>
       ELSE IF dec = "TransitionToStreaming" THEN
           /\ phase' = sSub[1]
           /\ token' = "none"
           /\ poisonSecondHit' = (poisonSecondHit \/ (treePoisoned /\ phase = "Finished"))
           /\ UNCHANGED <<spanState, endsApplied, badEnd, predCalled,
                          emits, emittedOn, recordedEvent, recordedLate,
                          treePoisoned, predPanicked, predEnteredNonRec, predRanNonRec,
                          committedNonRec, tokenNonRec,
                          discardedStreaming, discardedFinished, discardedByPoison>>
       ELSE IF dec = "EvaluatePredicate" /\ ~predResult THEN
           /\ predCalled' = TRUE
           /\ predEnteredNonRec' = (predEnteredNonRec \/ phase /= "Recording")
           /\ predRanNonRec' = (predRanNonRec \/ phase /= "Recording")
           /\ token' = "none"
           /\ UNCHANGED <<phase, spanState, endsApplied, badEnd,
                          emits, emittedOn, recordedEvent, recordedLate,
                          treePoisoned, predPanicked, committedNonRec, tokenNonRec,
                          discardedStreaming, discardedFinished, discardedByPoison, poisonSecondHit>>
       ELSE
           /\ predCalled' = (predCalled \/ dec = "EvaluatePredicate")
           /\ predEnteredNonRec' = (predEnteredNonRec \/ (dec = "EvaluatePredicate" /\ phase /= "Recording"))
           /\ predRanNonRec' = (predRanNonRec \/ (dec = "EvaluatePredicate" /\ phase /= "Recording"))
           /\ phase' = sRec[1]
           /\ IF canRecord THEN
                  /\ spanState' = "started"
                  /\ token' = IF dec = "EvaluatePredicate" THEN "traced" ELSE "none"
                  /\ recordedEvent' = (recordedEvent \/ src = "event")
                  /\ recordedLate' = (recordedLate \/ stage = "closed")
                  /\ committedNonRec' = (committedNonRec \/ phase /= "Recording")
                  /\ tokenNonRec' = (tokenNonRec \/ (dec = "EvaluatePredicate" /\ phase /= "Recording"))
                  /\ UNCHANGED <<discardedStreaming, discardedFinished, discardedByPoison>>
              ELSE
                  /\ token' = "none"
                  /\ discardedStreaming' = (discardedStreaming \/ phase = "Streaming")
                  /\ discardedFinished' = (discardedFinished \/ phase = "Finished")
                  /\ discardedByPoison' = (discardedByPoison \/ (treePoisoned /\ phase = "Recording"))
                  /\ UNCHANGED <<spanState, recordedEvent, recordedLate,
                                 committedNonRec, tokenNonRec>>
           /\ poisonSecondHit' = (poisonSecondHit \/ (treePoisoned /\ phase = "Finished"))
           /\ UNCHANGED <<endsApplied, badEnd, emits, emittedOn, treePoisoned, predPanicked>>

\* on_field_end (src/tracing/mod.rs) + TraceTree::end_field SpanState::Started guard.
FieldEndHook(passedToken, src) ==
    LET hasValid == passedToken = "traced"
        ev == ClassifyFieldEnd(policy, isCustom, hasValid)
        sPre == Step(phase, ev)
        s == StepLocked(phase, ev, treePoisoned)
    IN IF ~active \/ (sPre[1] = phase /\ sPre[2] = "Ignore") THEN
           UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                       emits, emittedOn, recordedEvent, recordedLate,
                       treePoisoned, Tracking>>
       ELSE
           /\ phase' = s[1]
           /\ poisonSecondHit' = (poisonSecondHit \/ (treePoisoned /\ phase = "Finished"))
           /\ IF s[2] = "Record" /\ spanState = "started" THEN
                  /\ spanState' = "ended"
                  /\ endsApplied' = IF endsApplied < 2 THEN endsApplied + 1 ELSE 2
                  /\ recordedEvent' = (recordedEvent \/ src = "event")
                  /\ recordedLate' = (recordedLate \/ stage = "closed")
                  \* Trips `NoUnstartedFieldEnd` if the guard above is weakened.
                  /\ badEnd' = (badEnd \/ spanState /= "started")
              ELSE
                  \* TraceTree::end_field lookup-only + SpanState::Started guard:
                  \* ignores absent/bare/already-ended nodes without mutating them.
                  /\ UNCHANGED <<spanState, endsApplied, badEnd, recordedEvent, recordedLate>>
           /\ UNCHANGED <<token, predCalled, emits, emittedOn, treePoisoned,
                          predPanicked, predEnteredNonRec, predRanNonRec,
                          committedNonRec, tokenNonRec,
                          discardedStreaming, discardedFinished, discardedByPoison>>

\* Non-field lifecycle hooks (`wrap_subscribe`, `on_request_end`, `on_request_cancelled`).
EndHook(e, r) ==
    IF ~active THEN
        UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                    emits, emittedOn, recordedEvent, recordedLate,
                    treePoisoned, Tracking>>
    ELSE LET sPre == Step(phase, e)
             s == StepLocked(phase, e, treePoisoned)
         IN IF sPre[1] = phase /\ sPre[2] = "Ignore" THEN
                UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                            emits, emittedOn, recordedEvent, recordedLate,
                            treePoisoned, Tracking>>
            ELSE
                /\ phase' = s[1]
                /\ poisonSecondHit' = (poisonSecondHit \/ (treePoisoned /\ phase = "Finished"))
                /\ IF s[2] = "Emit" THEN
                       /\ emits' = IF emits < 2 THEN emits + 1 ELSE 2
                       /\ emittedOn' = emittedOn \cup {r}
                   ELSE UNCHANGED <<emits, emittedOn>>
                /\ UNCHANGED <<token, spanState, endsApplied, badEnd, predCalled,
                               recordedEvent, recordedLate, treePoisoned,
                               predPanicked, predEnteredNonRec, predRanNonRec,
                               committedNonRec, tokenNonRec,
                               discardedStreaming, discardedFinished, discardedByPoison>>

\* ---- Two-step on_field_start protocol (src/tracing/mod.rs) ---------------

\* Step 1: Lock-free `Acquire` pre-check via `state.phase()` + `decide_field_start`.
OperationFieldPreCheck ==
    /\ stage = "exec" /\ fieldExec = "idle"
    /\ LET dec == DecideFieldStart(phase, FALSE, policy, isCustom)
       IN IF ~active \/ dec = "Ignore" THEN
              /\ fieldExec' = "running"
              /\ token' = "none"
              /\ UNCHANGED <<StaticEnv, stage, events, late, phase, spanState,
                             endsApplied, badEnd, predCalled, emits, emittedOn,
                             recordedEvent, recordedLate, treePoisoned, Tracking>>
          ELSE IF dec = "RecordWithoutToken" THEN
              /\ fieldExec' = "commitNoToken"
              /\ UNCHANGED <<StaticEnv, stage, events, late, phase, token, spanState,
                             endsApplied, badEnd, predCalled, emits, emittedOn,
                             recordedEvent, recordedLate, treePoisoned, Tracking>>
          ELSE
              \* dec = "EvaluatePredicate": runs outside Mutex<TraceTree>.
              /\ fieldExec' = "evalPred"
              /\ predEnteredNonRec' = (predEnteredNonRec \/ phase /= "Recording")
              /\ UNCHANGED <<StaticEnv, stage, events, late, phase, token, spanState,
                             endsApplied, badEnd, predCalled, emits, emittedOn,
                             recordedEvent, recordedLate, treePoisoned,
                             predPanicked, predRanNonRec, committedNonRec, tokenNonRec,
                             discardedStreaming, discardedFinished, discardedByPoison,
                             poisonSecondHit>>

\* Step 2a: Out-of-lock `eval_field_predicate(ctx)` returns normally.
OperationFieldEvalPred ==
    /\ fieldExec = "evalPred"
    /\ predCalled' = TRUE
    /\ predRanNonRec' = (predRanNonRec \/ phase /= "Recording")
    /\ IF predResult THEN
           /\ fieldExec' = "commitWithToken"
           /\ UNCHANGED token
       ELSE
           /\ fieldExec' = IF stage = "closed" THEN "done" ELSE "running"
           /\ token' = "none"
    /\ UNCHANGED <<StaticEnv, stage, events, late, phase, spanState,
                   endsApplied, badEnd, emits, emittedOn,
                   recordedEvent, recordedLate, treePoisoned,
                   predPanicked, predEnteredNonRec, committedNonRec, tokenNonRec,
                   discardedStreaming, discardedFinished, discardedByPoison,
                   poisonSecondHit>>

\* Whether `on_field_start` holds `Mutex<TraceTree>` while the predicate runs.
\* `TRUE` models the lock being held across the callback and must violate
\* `PredicatePanicNeverPoisons`.
PredicateHoldsTreeLock == FALSE

\* Step 2b: Out-of-lock `eval_field_predicate(ctx)` panics (unwinds without
\* touching or poisoning `Mutex<TraceTree>`).
OperationFieldPredPanic ==
    /\ Hostile /\ fieldExec = "evalPred" /\ ~predPanicked
    /\ predCalled' = TRUE
    /\ predPanicked' = TRUE
    /\ predRanNonRec' = (predRanNonRec \/ phase /= "Recording")
    /\ fieldExec' = IF stage = "closed" THEN "done" ELSE "idle"
    /\ token' = "none"
    /\ treePoisoned' = (treePoisoned \/ PredicateHoldsTreeLock)
    /\ UNCHANGED <<StaticEnv, stage, events, late, phase, spanState,
                   endsApplied, badEnd, emits, emittedOn,
                   recordedEvent, recordedLate,
                   predEnteredNonRec, committedNonRec, tokenNonRec,
                   discardedStreaming, discardedFinished, discardedByPoison,
                   poisonSecondHit>>

\* Step 3: Locked commit via `state.step_locked(TraceEvent::FieldStart)`.
OperationFieldCommit ==
    /\ fieldExec \in {"commitNoToken", "commitWithToken"}
    /\ LET emitToken == fieldExec = "commitWithToken"
           s == StepLocked(phase, "FieldStart", treePoisoned)
           canRecord == s[2] = "Record" /\ spanState = "absent"
       IN /\ fieldExec' = IF stage = "closed" THEN "done" ELSE "running"
          /\ phase' = s[1]
          /\ poisonSecondHit' = (poisonSecondHit \/ (treePoisoned /\ phase = "Finished"))
          /\ IF canRecord THEN
                 /\ spanState' = "started"
                 /\ token' = IF emitToken THEN "traced" ELSE "none"
                 /\ recordedLate' = (recordedLate \/ stage = "closed")
                 /\ committedNonRec' = (committedNonRec \/ phase /= "Recording" \/ treePoisoned)
                 /\ tokenNonRec' = (tokenNonRec \/ (emitToken /\ (phase /= "Recording" \/ treePoisoned)))
                 /\ UNCHANGED <<discardedStreaming, discardedFinished, discardedByPoison>>
             ELSE
                 /\ token' = "none"
                 /\ discardedStreaming' = (discardedStreaming \/ phase = "Streaming")
                 /\ discardedFinished' = (discardedFinished \/ phase = "Finished")
                 /\ discardedByPoison' = (discardedByPoison \/ (treePoisoned /\ phase = "Recording"))
                 /\ UNCHANGED <<spanState, recordedLate, committedNonRec, tokenNonRec>>
          /\ UNCHANGED <<StaticEnv, stage, events, late, endsApplied, badEnd,
                         predCalled, emits, emittedOn, recordedEvent,
                         treePoisoned, predPanicked, predEnteredNonRec, predRanNonRec>>

\* ---- artemis-core environment -------------------------------------------
PrepareFails ==
    /\ stage = "start" /\ stage' = "closed"
    /\ EndHook("Respond", "requestError")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

BeginExecute ==
    /\ stage = "start" /\ kind \in {"query", "incremental"} /\ stage' = "exec"
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late, phase, token, spanState,
                   endsApplied, badEnd, predCalled, emits, emittedOn,
                   recordedEvent, recordedLate, treePoisoned, Tracking>>

OperationFieldEnd ==
    /\ stage = "exec" /\ fieldExec = "running"
    /\ fieldExec' = "done"
    /\ FieldEndHook(token, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, late>>

FinishQuery ==
    /\ stage = "exec" /\ kind = "query"
    /\ (fieldExec \in {"idle", "done"} \/ (Hostile /\ InFlightFieldStart))
    /\ stage' = "closed"
    /\ EndHook("Respond", "single")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

FinishIncremental ==
    /\ stage = "exec" /\ kind = "incremental"
    /\ (fieldExec \in {"idle", "done"} \/ (Hostile /\ InFlightFieldStart))
    /\ stage' = "closed"
    /\ EndHook("EndStream", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

Subscribed ==
    /\ stage = "start" /\ kind = "subscription" /\ stage' = "stream"
    /\ IF outer THEN
           UNCHANGED <<phase, token, spanState, endsApplied, badEnd, predCalled,
                       emits, emittedOn, recordedEvent, recordedLate,
                       treePoisoned, Tracking>>
       ELSE EndHook("Subscribed", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

SubscribeFails ==
    /\ stage = "start" /\ kind = "subscription" /\ stage' = "closed"
    /\ EndHook("Respond", "requestError")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

EventRootField ==
    /\ stage = "stream" /\ events < MaxEvents
    /\ events' = events + 1 /\ stage' = "event"
    /\ FieldStartImmediate(TRUE, "event")
    /\ UNCHANGED <<StaticEnv, fieldExec, late>>

EventChildFieldStart ==
    /\ stage = "event" /\ fieldExec = "idle"
    /\ fieldExec' = "running"
    /\ FieldStartImmediate(FALSE, "event")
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
                   recordedEvent, recordedLate, treePoisoned, Tracking>>

SourceError ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ EndHook("Respond", "streamEvent")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

SourceDone ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ EndHook("EndStream", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

Cancel ==
    /\ stage /= "closed" /\ stage' = "closed"
    /\ EndHook("Cancel", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, late>>

\* ---- Hostile actions (concurrent transitions, contract breaches, poison) --

\* Concurrent Subscribed or SubscriptionField during an in-flight on_field_start.
HostileConcurrentSubscribed ==
    /\ Hostile /\ active /\ InFlightFieldStart /\ late = 0 /\ late' = 1
    /\ EndHook("Subscribed", "none")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

HostileConcurrentSubscriptionField ==
    /\ Hostile /\ active /\ InFlightFieldStart /\ late = 0 /\ late' = 1
    /\ EndHook("SubscriptionField", "none")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

LateRespond ==
    /\ Hostile /\ stage = "closed" /\ ~InFlightFieldStart /\ late = 0 /\ late' = 1
    /\ EndHook("Respond", "single")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

LateField ==
    /\ Hostile /\ stage = "closed" /\ ~InFlightFieldStart /\ late = 0 /\ late' = 1
    /\ FieldStartImmediate(FALSE, "operation")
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

\* A panic while holding `Mutex<TraceTree>` poisons the mutex without updating
\* `phase`; the next `step_locked` observes poison and publishes `Finished`.
HostileTreePanic ==
    /\ Hostile /\ active /\ stage /= "closed" /\ ~treePoisoned /\ late = 0 /\ late' = 1
    /\ treePoisoned' = TRUE
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec, phase, token, spanState,
                   endsApplied, badEnd, predCalled, emits, emittedOn,
                   recordedEvent, recordedLate, Tracking>>

Closed == stage = "closed" /\ ~InFlightFieldStart
Terminated == Closed /\ UNCHANGED vars

Next == PrepareFails \/ BeginExecute
        \/ OperationFieldPreCheck \/ OperationFieldEvalPred
        \/ OperationFieldPredPanic \/ OperationFieldCommit \/ OperationFieldEnd
        \/ FinishQuery \/ FinishIncremental \/ Subscribed \/ SubscribeFails
        \/ EventRootField \/ EventChildFieldStart \/ EventChildFieldEnd \/ EventDone
        \/ SourceError \/ SourceDone \/ Cancel
        \/ HostileConcurrentSubscribed \/ HostileConcurrentSubscriptionField
        \/ LateRespond \/ LateField
        \/ HostileUnpairedEnd \/ HostileDuplicateEnd \/ HostileForeignTokenEnd
        \/ HostileTreePanic \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(FinishQuery) /\ WF_vars(FinishIncremental)
        /\ WF_vars(SourceDone) /\ WF_vars(PrepareFails)
        /\ WF_vars(OperationFieldEvalPred) /\ WF_vars(OperationFieldCommit)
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
PoisonedNeverEmits == treePoisoned => emits = 0
ClosedMeansFinished == (stage = "closed" /\ active) => phase = "Finished"
EventStageNeverRecording == (stage = "event" /\ active) => phase /= "Recording"
NoNewPredicateAfterNonRecording == ~predEnteredNonRec
NoCommitAfterNonRecording == ~committedNonRec
NoTokenAfterNonRecording == ~tokenNonRec
FinishedIsFinal == [][phase = "Finished" => phase' = "Finished"]_vars
PredicatePanicNeverPoisons == [][(predPanicked' /\ ~predPanicked) => (treePoisoned' = treePoisoned)]_vars
Finishes == <>Closed
Releases == active ~> (phase = "Finished")

\* ---- Probes -------------------------------------------------------------
ProbeInFlightPredStreamingDiscarded == ~(active /\ predRanNonRec /\ discardedStreaming /\ spanState = "absent" /\ token = "none")
ProbeInFlightPredFinishedDiscarded == ~(Closed /\ active /\ predRanNonRec /\ discardedFinished /\ spanState = "absent" /\ token = "none")
ProbeInFlightCommitPoisonDiscarded == ~(Closed /\ active /\ treePoisoned /\ discardedByPoison /\ spanState = "absent" /\ token = "none")
ProbePredicatePanicThenEmits == ~(Closed /\ active /\ predPanicked /\ ~treePoisoned /\ spanState = "ended" /\ "single" \in emittedOn)
ProbePoisonSecondHit == ~(Closed /\ active /\ treePoisoned /\ poisonSecondHit /\ emits = 0)
ProbeOuterSubFiltered == ~(Closed /\ active /\ kind = "subscription" /\ outer /\ policy = "PredicateCustomOnly" /\ ~isCustom /\ events > 0 /\ emits = 0)
ProbeFilteredTrivial == ~(Closed /\ active /\ kind = "query" /\ policy = "CustomOnly" /\ ~isCustom /\ fieldExec = "done" /\ spanState = "absent")
ProbeFilteredByPredicate == ~(Closed /\ active /\ kind = "query" /\ policy = "PredicateAll" /\ ~predResult /\ fieldExec = "done" /\ spanState = "absent" /\ predCalled)
ProbeTracedWithToken == ~(Closed /\ active /\ kind = "query" /\ policy = "PredicateAll" /\ predResult /\ spanState = "ended" /\ endsApplied = 1)
ProbePoisonedDiscards == ~(Closed /\ active /\ treePoisoned /\ phase = "Finished" /\ emits = 0)
ProbeEmittedSingle == ~("single" \in emittedOn)
ProbeEmittedRequestError == ~("requestError" \in emittedOn)
ProbeIncrementalClosed == ~(Closed /\ kind = "incremental" /\ active)
ProbeStreamClosed == ~(Closed /\ kind = "subscription" /\ events = MaxEvents)
ProbeOuterStreaming == ~(phase = "Streaming" /\ outer)
ProbeStreaming == ~(phase = "Streaming" /\ ~outer)
ProbeCancelledWhileRecording == ~(Closed /\ active /\ emits = 0 /\ ~treePoisoned /\ kind = "query")
ProbeSkipped == ~(Closed /\ ~active /\ kind = "query")
=============================================================================
