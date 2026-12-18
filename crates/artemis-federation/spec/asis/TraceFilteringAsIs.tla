-------------------------- MODULE TraceFilteringAsIs --------------------------
\* As-is model of selective `ftv1` field filtering and the `on_field_start` <->
\* `on_field_end` handoff in `crates/artemis-federation/src/tracing/mod.rs`
\* after commit 240cf00 (#154).
\*
\* State spread across:
\*   - `TraceState::phase: AtomicU8` (Recording / Streaming / Finished)
\*   - `FederatedTracingOptions::include_trivial_fields: bool`
\*   - `FederatedTracingOptions::should_trace_field: Option<ShouldTraceFieldFn>`
\*   - `field_state: Option<Box<dyn Any + Send>>` carrying `TracedField` only
\*     when `should_trace_field.is_some()` (mod.rs:875-877, 888-892)
\*   - `TraceTree::end_field` calling `ensure_node(path)` unconditionally
\*     (mod.rs:687-696), so an unpaired `on_field_end` creates a bare node with
\*     `start_time = 0, end_time = end_ns` and empty `parent_type`/`return_type`.
\*
\* With `Hostile = TRUE`, the caller may invoke an unpaired `on_field_end`,
\* invoke `on_field_end` twice, or pass a foreign `Box<dyn Any + Send>` as
\* `field_state` (testing the `field_state.is_some()` check at mod.rs:889).
EXTENDS Naturals

CONSTANTS Hostile, MaxEvents

Kinds == {"query", "subscription"}
Phases == {"Recording", "Streaming", "Finished"}
TokenKinds == {"none", "traced", "foreign"}

\* Current `lifecycle::transition` (src/tracing/lifecycle.rs:72-88).
Step(p, e) ==
    CASE p = "Finished" -> <<"Finished", "Ignore">>
      [] p = "Recording" /\ e \in {"FieldStart", "FieldEnd"} -> <<"Recording", "Record">>
      [] p = "Recording" /\ e \in {"SubscriptionField", "Subscribed"} -> <<"Streaming", "Ignore">>
      [] p = "Recording" /\ e = "Respond" -> <<"Finished", "Emit">>
      [] p = "Streaming" /\ e \in {"Respond", "EndStream", "Cancel"} -> <<"Finished", "Discard">>
      [] p = "Recording" /\ e \in {"EndStream", "Cancel"} -> <<"Finished", "Discard">>
      [] p = "Streaming" -> <<"Streaming", "Ignore">>

VARIABLES
    \* Options (fixed per request)
    includeTrivial, \* options.include_trivial_fields
    hasPred,        \* options.should_trace_field.is_some()
    \* Request & field environment
    kind,           \* "query" | "subscription"
    outer,          \* outer instrumentation answers wrap_subscribe
    isCustom,       \* ctx.has_custom_resolver for the tracked field
    predResult,     \* should_trace_field(ctx) return value when called
    stage,          \* "start" | "exec" | "stream" | "event" | "closed"
    events,         \* subscription events executed
    fieldExec,      \* "idle" | "running" | "done"
    hostileUsed,    \* model bound: at most 1 hostile call
    \* TraceState + per-field handoff
    phase,          \* TraceState::phase
    token,          \* field_state returned by on_field_start: "none" | "traced"
    nodeStarted,    \* whether tree.start_field ran for the field
    endsApplied,    \* number of times tree.end_field mutated the field's node
    badEnd,         \* tree.end_field ran when nodeStarted = FALSE (bare/phantom node)
    predCalled,     \* whether should_trace_field was invoked
    recordedEvent,  \* a subscription event field was recorded
    recordedLate,   \* a field was recorded after close
    emits,          \* number of ftv1 extensions emitted
    emittedOn       \* set of response kinds that received ftv1

vars == <<includeTrivial, hasPred, kind, outer, isCustom, predResult,
          stage, events, fieldExec, hostileUsed, phase, token,
          nodeStarted, endsApplied, badEnd, predCalled,
          recordedEvent, recordedLate, emits, emittedOn>>

TypeOK ==
    /\ includeTrivial \in BOOLEAN /\ hasPred \in BOOLEAN
    /\ kind \in Kinds /\ outer \in BOOLEAN
    /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage \in {"start", "exec", "stream", "event", "closed"}
    /\ events \in 0..MaxEvents
    /\ fieldExec \in {"idle", "running", "done"}
    /\ hostileUsed \in 0..1
    /\ phase \in Phases
    /\ token \in {"none", "traced"}
    /\ nodeStarted \in BOOLEAN
    /\ endsApplied \in 0..2
    /\ badEnd \in BOOLEAN
    /\ predCalled \in BOOLEAN
    /\ recordedEvent \in BOOLEAN /\ recordedLate \in BOOLEAN
    /\ emits \in 0..2 /\ emittedOn \subseteq {"single", "streamEvent"}

Init ==
    /\ includeTrivial \in BOOLEAN /\ hasPred \in BOOLEAN
    /\ kind \in Kinds /\ outer \in BOOLEAN
    /\ isCustom \in BOOLEAN /\ predResult \in BOOLEAN
    /\ stage = "start" /\ events = 0 /\ fieldExec = "idle" /\ hostileUsed = 0
    /\ phase = "Recording" /\ token = "none"
    /\ nodeStarted = FALSE /\ endsApplied = 0 /\ badEnd = FALSE
    /\ predCalled = FALSE
    /\ recordedEvent = FALSE /\ recordedLate = FALSE
    /\ emits = 0 /\ emittedOn = {}

StaticEnv == <<includeTrivial, hasPred, kind, outer, isCustom, predResult>>

\* ---- mod.rs:843-880 on_field_start as written ---------------------------
RunFieldStart(isSubRoot, src) ==
    LET ev == IF isSubRoot THEN "SubscriptionField" ELSE "FieldStart"
        s0 == Step(phase, ev)
        skipTrivial == ~includeTrivial /\ ~isCustom
        callPred == ~skipTrivial /\ hasPred
        traced == ~skipTrivial /\ (~hasPred \/ predResult)
    IN IF s0[1] = phase /\ s0[2] = "Ignore" THEN
           \* mod.rs:851: if state.ignores(event) { return None; }
           /\ token' = "none"
           /\ UNCHANGED <<phase, nodeStarted, endsApplied, badEnd, predCalled,
                          recordedEvent, recordedLate, emits, emittedOn>>
       ELSE IF ev = "SubscriptionField" THEN
           \* mod.rs:854-859: SubscriptionField transitions BEFORE traces_field!
           /\ phase' = s0[1]
           /\ token' = "none"
           /\ UNCHANGED <<nodeStarted, endsApplied, badEnd, predCalled,
                          recordedEvent, recordedLate, emits, emittedOn>>
       ELSE
           \* mod.rs:860: if !self.options.traces_field(ctx) { return None; }
           /\ predCalled' = (predCalled \/ callPred)
           /\ IF ~traced THEN
                  /\ token' = "none"
                  /\ UNCHANGED <<phase, nodeStarted, endsApplied, badEnd,
                                 recordedEvent, recordedLate, emits, emittedOn>>
              ELSE
                  \* mod.rs:864-878: step_locked(FieldStart) -> start_field
                  /\ phase' = s0[1]
                  /\ IF s0[2] = "Record" THEN
                         /\ nodeStarted' = TRUE
                         /\ token' = IF hasPred THEN "traced" ELSE "none"
                         /\ recordedEvent' = (recordedEvent \/ src = "event")
                         /\ recordedLate' = (recordedLate \/ stage = "closed")
                     ELSE
                         /\ token' = "none"
                         /\ UNCHANGED <<nodeStarted, recordedEvent, recordedLate>>
                  /\ UNCHANGED <<endsApplied, badEnd, emits, emittedOn>>

\* ---- mod.rs:882-906 on_field_end as written -----------------------------
RunFieldEnd(passedToken, src) ==
    \* mod.rs:888-892: asymmetric check!
    \*   if should_trace_field.is_some() { field_state.is_some() }
    \*   else { include_trivial_fields || ctx.has_custom_resolver }
    LET wasTraced == IF hasPred THEN passedToken /= "none"
                     ELSE (includeTrivial \/ isCustom)
        s == Step(phase, "FieldEnd")
    IN IF ~wasTraced \/ (s[1] = phase /\ s[2] = "Ignore") THEN
           UNCHANGED <<phase, token, nodeStarted, endsApplied, badEnd, predCalled,
                       recordedEvent, recordedLate, emits, emittedOn>>
       ELSE
           \* mod.rs:903-905: step_locked(FieldEnd) -> tree.end_field(path, end_ns)
           \* mod.rs:687-696: end_field calls ensure_node(path) if not found!
           /\ phase' = s[1]
           /\ IF s[2] = "Record" THEN
                  /\ endsApplied' = IF endsApplied < 2 THEN endsApplied + 1 ELSE 2
                  /\ badEnd' = (badEnd \/ ~nodeStarted)
                  /\ recordedEvent' = (recordedEvent \/ src = "event")
                  /\ recordedLate' = (recordedLate \/ stage = "closed")
              ELSE UNCHANGED <<endsApplied, badEnd, recordedEvent, recordedLate>>
           /\ UNCHANGED <<token, nodeStarted, predCalled, emits, emittedOn>>

RunEndHook(ev, respKind) ==
    LET s == Step(phase, ev)
    IN /\ phase' = s[1]
       /\ IF s[2] = "Emit" THEN
              /\ emits' = emits + 1
              /\ emittedOn' = emittedOn \cup {respKind}
          ELSE UNCHANGED <<emits, emittedOn>>
       /\ UNCHANGED <<token, nodeStarted, endsApplied, badEnd, predCalled,
                      recordedEvent, recordedLate>>

\* ---- Environment actions ------------------------------------------------
BeginQuery ==
    /\ stage = "start" /\ kind = "query" /\ stage' = "exec"
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed, phase, token,
                   nodeStarted, endsApplied, badEnd, predCalled,
                   recordedEvent, recordedLate, emits, emittedOn>>

StartQueryField ==
    /\ stage = "exec" /\ fieldExec = "idle"
    /\ fieldExec' = "running"
    /\ RunFieldStart(FALSE, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, hostileUsed>>

EndQueryField ==
    /\ stage = "exec" /\ fieldExec = "running"
    /\ fieldExec' = "done"
    /\ RunFieldEnd(token, "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, hostileUsed>>

FinishQuery ==
    /\ stage = "exec" /\ fieldExec /= "running" /\ stage' = "closed"
    /\ RunEndHook("Respond", "single")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed>>

Subscribed ==
    /\ stage = "start" /\ kind = "subscription" /\ stage' = "stream"
    /\ IF outer THEN
           UNCHANGED <<phase, token, nodeStarted, endsApplied, badEnd, predCalled,
                       recordedEvent, recordedLate, emits, emittedOn>>
       ELSE RunEndHook("Subscribed", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed>>

EventRootStart ==
    /\ stage = "stream" /\ events < MaxEvents
    /\ events' = events + 1 /\ stage' = "event"
    /\ RunFieldStart(TRUE, "event")
    /\ UNCHANGED <<StaticEnv, fieldExec, hostileUsed>>

EventChildStart ==
    /\ stage = "event" /\ fieldExec = "idle"
    /\ fieldExec' = "running"
    /\ RunFieldStart(FALSE, "event")
    /\ UNCHANGED <<StaticEnv, stage, events, hostileUsed>>

EventChildEnd ==
    /\ stage = "event" /\ fieldExec = "running"
    /\ fieldExec' = "done"
    /\ RunFieldEnd(token, "event")
    /\ UNCHANGED <<StaticEnv, stage, events, hostileUsed>>

EventDone ==
    /\ stage = "event" /\ fieldExec /= "running"
    /\ stage' = "stream" /\ fieldExec' = "idle"
    /\ UNCHANGED <<StaticEnv, events, hostileUsed, phase, token, nodeStarted,
                   endsApplied, badEnd, predCalled, recordedEvent, recordedLate,
                   emits, emittedOn>>

SourceError ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ RunEndHook("Respond", "streamEvent")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed>>

SourceDone ==
    /\ stage = "stream" /\ stage' = "closed"
    /\ RunEndHook("EndStream", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed>>

Cancel ==
    /\ stage /= "closed" /\ stage' = "closed"
    /\ RunEndHook("Cancel", "none")
    /\ UNCHANGED <<StaticEnv, events, fieldExec, hostileUsed>>

\* ---- Hostile environment actions (allowed by the Rust types) ------------
\* Direct/hostile caller invokes on_field_end without a prior on_field_start.
HostileUnpairedEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "idle" /\ hostileUsed = 0
    /\ hostileUsed' = 1
    /\ RunFieldEnd("none", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

\* Direct/hostile caller invokes on_field_end a second time after field finished.
HostileDuplicateEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "done" /\ hostileUsed = 0
    /\ hostileUsed' = 1
    /\ RunFieldEnd("none", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

\* Direct/hostile caller passes a foreign Box<dyn Any + Send> to on_field_end.
HostileForeignTokenEnd ==
    /\ Hostile /\ stage = "exec" /\ fieldExec = "idle" /\ hostileUsed = 0
    /\ hostileUsed' = 1
    /\ RunFieldEnd("foreign", "operation")
    /\ UNCHANGED <<StaticEnv, stage, events, fieldExec>>

Closed == stage = "closed"
Terminated == Closed /\ UNCHANGED vars

Next == BeginQuery \/ StartQueryField \/ EndQueryField \/ FinishQuery
        \/ Subscribed \/ EventRootStart \/ EventChildStart \/ EventChildEnd
        \/ EventDone \/ SourceError \/ SourceDone \/ Cancel
        \/ HostileUnpairedEnd \/ HostileDuplicateEnd \/ HostileForeignTokenEnd
        \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(BeginQuery) /\ WF_vars(Subscribed)
        /\ WF_vars(FinishQuery) /\ WF_vars(SourceDone)
        /\ WF_vars(EndQueryField) /\ WF_vars(EventChildEnd) /\ WF_vars(EventDone)

\* ---- Properties ---------------------------------------------------------
\* An unstarted field must never have tree.end_field mutate/create a bare node.
NoUnstartedFieldEnd == ~badEnd
\* A field's end must be recorded at most once.
NoDoubleFieldEnd == endsApplied <= 1
\* Predicate must not be invoked on trivial fields when include_trivial_fields = false.
PredicateSkipsTrivial == (~includeTrivial /\ ~isCustom) => ~predCalled
\* Predicate must not be invoked on subscription streams.
PredicateSkipsSubscriptions == (kind = "subscription") => ~predCalled
\* Subscription events never record fields and never emit ftv1 after an event.
EmitOnlyOnSingleResponses == "streamEvent" \in emittedOn => (outer /\ events = 0)
NoEventRecording == ~recordedEvent
NoRecordingAfterEnd == ~recordedLate
EmitAtMostOnce == emits <= 1
Finishes == <>Closed

\* ---- Probes -------------------------------------------------------------
ProbeTracedNoPred == ~(Closed /\ kind = "query" /\ ~hasPred /\ nodeStarted /\ endsApplied = 1)
ProbeTracedWithPred == ~(Closed /\ kind = "query" /\ hasPred /\ nodeStarted /\ endsApplied = 1)
ProbeFilteredTrivial == ~(Closed /\ kind = "query" /\ ~includeTrivial /\ ~isCustom /\ fieldExec = "done" /\ ~nodeStarted)
ProbeFilteredByPred == ~(Closed /\ kind = "query" /\ hasPred /\ ~predResult /\ fieldExec = "done" /\ ~nodeStarted)
ProbeOuterSubFiltered == ~(Closed /\ kind = "subscription" /\ outer /\ ~includeTrivial /\ events > 0)
=============================================================================
