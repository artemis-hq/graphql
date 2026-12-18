---------------------------- MODULE ParentContext ----------------------------
\* Explicit model of parent context extraction/resolution (src/propagation.rs,
\* src/lifecycle.rs) and `TracedRequest` RAII span ownership
\* (src/instrumentation.rs, src/lifecycle.rs).
\*
\* Mirrors the exact pure decision and transition tables in `src/lifecycle.rs`,
\* each pinned by an exhaustive table-driven unit test:
\* - `ResolveSource`  -> `lifecycle::parent_context_source`
\*                       (`parent_context_source_agrees_with_spec_on_every_input`, 4 inputs)
\* - `ExtractDecision` -> `lifecycle::extract_decision`
\*                       (`extract_decision_agrees_with_spec_on_every_input`, 8 inputs)
\* - `RequestMode`    -> `lifecycle::request_mode`
\*                       (`request_mode_agrees_with_spec_on_every_input`, 16 inputs)
\* - `SpanTransition` -> `lifecycle::span_transition`
\*                       (`span_transition_agrees_with_spec_on_every_pair`, 6 pairs)
\*
\* Compares directly against `spec/asis/ParentContextAsIs.tla` under the same
\* hostile environment (including `NoopTextMapPropagator` returning
\* `Context::current()`, carrier repeating the ambient `SpanContext`, ambient
\* suppression/values without an active span, `TracedRequest` dropped without a
\* close hook, and duplicate or mixed close hook invocations).
EXTENDS Naturals

CONSTANTS
    Tracers \* subset of {"recording", "noop"}

\* lifecycle::parent_context_source (src/lifecycle.rs)
ResolveSource(hasParentTraceCtx, hasRawCtx) ==
    IF hasParentTraceCtx THEN "ParentTraceContext"
    ELSE IF hasRawCtx THEN "RawContext"
    ELSE "Ambient"

\* lifecycle::extract_decision (src/lifecycle.rs)
ExtractDecision(extractedValid, ambientValid, differsFromAmbient) ==
    IF ~extractedValid THEN "Reject"
    ELSE IF ~ambientValid \/ differsFromAmbient THEN "Accept"
    ELSE "ProbeEmpty"

\* lifecycle::request_mode (src/lifecycle.rs)
RequestMode(spanValid, spanRecording, parentValid, parentSuppressed) ==
    IF spanValid \/ spanRecording THEN "traced"
    ELSE IF parentValid \/ parentSuppressed THEN "passThrough"
    ELSE "skip"

\* lifecycle::span_transition (src/lifecycle.rs)
SpanTransition(p, e) ==
    CASE p = "Open" /\ e \in {"Completed", "Failed"} -> <<"Ended", "End">>
      [] p = "Open" /\ e = "Abandoned"               -> <<"Ended", "EndCancelled">>
      [] p = "Ended"                                 -> <<"Ended", "Ignore">>

VARIABLES
    env,          \* immutable inputs chosen in Init
    step,         \* "init" | "extracted" | "resolved" | "running" | "done"
    ext,          \* ParentTraceContext::extract / extract_with result
    res,          \* resolve_parent_context result
    mode,         \* "unstarted" | "traced" | "passThrough" | "skip"
    seen,         \* what resolvers observe as Context::current()
    hasState,     \* BOOLEAN: TracedRequest currently alive
    spanPhase,    \* "None" | "Open" | "Ended" (SharedSpanGuard::phase)
    ends,         \* 0..3: explicit Span::end calls
    endKind,      \* "none" | "ok" | "error" | "cancelled"
    firstOutcome, \* "none" | "ok" | "error" | "cancelled" | "abandoned"
    hookCalls     \* 0..2: model-only bound on hostile duplicate hook calls

vars == <<env, step, ext, res, mode, seen, hasState, spanPhase, ends, endKind, firstOutcome, hookCalls>>

MaxHookCalls == 2

EnvSet ==
    [tracer : Tracers,
     ambientSpan : {"none", "valid", "sameAsCarrier"},
     ambientSuppressed : BOOLEAN,
     ambientValues : BOOLEAN,
     carrier : {"empty", "validW3c"},
     globalProp : {"noop", "w3cWithValues"},
     dataSource : {"none", "extract", "extractWith", "rawOnly", "parentOnly", "bothData"}]

ExtRec(present, valid, suppressed, values, propValues) ==
    [present |-> present, valid |-> valid, suppressed |-> suppressed,
     values |-> values, propValues |-> propValues]

ResRec(source, valid, suppressed, values) ==
    [source |-> source, valid |-> valid, suppressed |-> suppressed, values |-> values]

SeenRec(suppressed, values) ==
    [suppressed |-> suppressed, values |-> values]

TypeOK ==
    /\ env \in EnvSet
    /\ step \in {"init", "extracted", "resolved", "running", "done"}
    /\ ext \in [present : BOOLEAN, valid : BOOLEAN, suppressed : BOOLEAN,
                values : BOOLEAN, propValues : BOOLEAN]
    /\ res \in [source : {"none", "ParentTraceContext", "RawContext", "Ambient"},
                valid : BOOLEAN, suppressed : BOOLEAN, values : BOOLEAN]
    /\ mode \in {"unstarted", "traced", "passThrough", "skip"}
    /\ seen \in [suppressed : BOOLEAN, values : BOOLEAN]
    /\ hasState \in BOOLEAN
    /\ spanPhase \in {"None", "Open", "Ended"}
    /\ ends \in 0..3
    /\ endKind \in {"none", "ok", "error", "cancelled"}
    /\ firstOutcome \in {"none", "ok", "error", "cancelled", "abandoned"}
    /\ hookCalls \in 0..MaxHookCalls

Init ==
    /\ env \in EnvSet
    /\ step = "init"
    /\ ext = ExtRec(FALSE, FALSE, FALSE, FALSE, FALSE)
    /\ res = ResRec("none", FALSE, FALSE, FALSE)
    /\ mode = "unstarted"
    /\ seen = SeenRec(FALSE, FALSE)
    /\ hasState = FALSE
    /\ spanPhase = "None"
    /\ ends = 0
    /\ endKind = "none"
    /\ firstOutcome = "none"
    /\ hookCalls = 0

\* Models `ParentTraceContext::extract_from_ambient` for `prop \in {"noop", "w3cWithValues"}`.
\* Note: `NoopTextMapPropagator::extract_with_context` returns `Context::current()`, so
\* during `ProbeEmpty` we attach `Context::new()` before probing (making Noop yield invalid).
ExtractFromAmbient(prop) ==
    LET ambientValid == env.ambientSpan # "none"
        propExtractedCarrier == (prop = "w3cWithValues" /\ env.carrier = "validW3c")
        extractedValid == propExtractedCarrier \/ ambientValid
        differsFromAmbient == propExtractedCarrier /\ env.ambientSpan # "sameAsCarrier"
        decision == ExtractDecision(extractedValid, ambientValid, differsFromAmbient)
        \* Under `Context::new().attach()`, probe is valid iff `prop` actually extracted from carrier.
        probeValid == propExtractedCarrier
        accepted ==
            CASE decision = "Accept"     -> TRUE
              [] decision = "Reject"     -> FALSE
              [] decision = "ProbeEmpty" -> probeValid
    IN
    IF accepted
    THEN ExtRec(TRUE, TRUE, env.ambientSuppressed, (env.ambientValues \/ propExtractedCarrier), propExtractedCarrier)
    ELSE ExtRec(FALSE, FALSE, FALSE, FALSE, FALSE)

\* ParentTraceContext::extract (src/propagation.rs)
ExtractViaGlobal ==
    LET globalRes == ExtractFromAmbient(env.globalProp) IN
    IF globalRes.present THEN globalRes
    ELSE IF env.carrier = "validW3c"
         THEN ExtRec(TRUE, TRUE, env.ambientSuppressed, env.ambientValues, FALSE)
         ELSE ExtRec(FALSE, FALSE, FALSE, FALSE, FALSE)

Extract ==
    /\ step = "init"
    /\ step' = "extracted"
    /\ ext' = CASE env.dataSource = "extract"     -> ExtractViaGlobal
                [] env.dataSource = "extractWith" -> ExtractFromAmbient("w3cWithValues")
                [] OTHER                          -> ext
    /\ UNCHANGED <<env, res, mode, seen, hasState, spanPhase, ends, endKind, firstOutcome, hookCalls>>

\* resolve_parent_context (src/propagation.rs), driven by `parent_context_source`.
Resolve ==
    /\ step = "extracted"
    /\ step' = "resolved"
    /\ LET hasParentTraceCtx ==
             (env.dataSource \in {"parentOnly", "bothData"})
             \/ (env.dataSource \in {"extract", "extractWith"} /\ ext.present)
           hasRawCtx == (env.dataSource \in {"rawOnly", "bothData"})
           src == ResolveSource(hasParentTraceCtx, hasRawCtx)
       IN
       res' =
           CASE src = "ParentTraceContext" ->
                  IF env.dataSource \in {"parentOnly", "bothData"}
                  THEN ResRec("ParentTraceContext", TRUE, FALSE, TRUE)
                  ELSE ResRec("ParentTraceContext", ext.valid, ext.suppressed, ext.values)
             [] src = "RawContext" ->
                  ResRec("RawContext", TRUE, FALSE, TRUE)
             [] src = "Ambient" ->
                  ResRec("Ambient", env.ambientSpan # "none", env.ambientSuppressed, env.ambientValues)
    /\ UNCHANGED <<env, ext, mode, seen, hasState, spanPhase, ends, endKind, firstOutcome, hookCalls>>

\* on_request_start (src/instrumentation.rs): arms SharedSpanGuard::open when Traced.
RequestStart ==
    /\ step = "resolved"
    /\ LET spanValid == IF env.tracer = "recording" THEN ~res.suppressed ELSE res.valid
           spanRecording == (env.tracer = "recording") /\ ~res.suppressed
           m == RequestMode(spanValid, spanRecording, res.valid, res.suppressed)
       IN
       /\ mode' = m
       /\ step' = "running"
       /\ hasState' = (m = "traced")
       /\ spanPhase' = IF m = "traced" THEN "Open" ELSE "None"
       /\ seen' = IF m = "skip"
                  THEN SeenRec(env.ambientSuppressed, env.ambientValues)
                  ELSE SeenRec(res.suppressed, res.values)
    /\ UNCHANGED <<env, ext, res, ends, endKind, firstOutcome, hookCalls>>

\* SharedSpanGuard::apply_transition: the only writer of spanPhase, ends, endKind.
ApplySpan(e, resKind) ==
    LET t == SpanTransition(spanPhase, e) IN
    /\ spanPhase' = t[1]
    /\ ends' = IF t[2] = "Ignore" THEN ends ELSE ends + 1
    /\ endKind' = CASE t[2] = "End"          -> resKind
                    [] t[2] = "EndCancelled" -> "cancelled"
                    [] OTHER                 -> endKind

\* on_request_end (src/instrumentation.rs): SharedSpanGuard::complete / fail_with.
HookEnd(r) ==
    /\ step = "running" /\ hasState /\ hookCalls < MaxHookCalls
    /\ ApplySpan(IF r = "ok" THEN "Completed" ELSE "Failed", r)
    /\ firstOutcome' = IF firstOutcome = "none" THEN r ELSE firstOutcome
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<env, step, ext, res, mode, seen, hasState>>

\* on_request_cancelled (src/instrumentation.rs): SharedSpanGuard::cancel.
HookCancel ==
    /\ step = "running" /\ hasState /\ hookCalls < MaxHookCalls
    /\ ApplySpan("Abandoned", "none")
    /\ firstOutcome' = IF firstOutcome = "none" THEN "cancelled" ELSE firstOutcome
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<env, step, ext, res, mode, seen, hasState>>

\* Drop for TracedRequest (SharedSpanGuard::drop): drives SpanEvent::Abandoned.
DropTracedState ==
    /\ step = "running" /\ hasState
    /\ hasState' = FALSE
    /\ step' = "done"
    /\ ApplySpan("Abandoned", "none")
    /\ firstOutcome' = IF firstOutcome = "none" THEN "abandoned" ELSE firstOutcome
    /\ UNCHANGED <<env, ext, res, mode, seen, hookCalls>>

\* PassThrough / Skip finish without TracedRequest.
FinishNonTraced ==
    /\ step = "running" /\ ~hasState
    /\ step' = "done"
    /\ UNCHANGED <<env, ext, res, mode, seen, hasState, spanPhase, ends, endKind, firstOutcome, hookCalls>>

Done == step = "done" /\ UNCHANGED vars

Next ==
    \/ Extract
    \/ Resolve
    \/ RequestStart
    \/ \E r \in {"ok", "error"} : HookEnd(r)
    \/ HookCancel
    \/ DropTracedState
    \/ FinishNonTraced
    \/ Done

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Properties for Parent Context Resolution & Extraction:

AmbientSuppressionPreserved ==
    (step \in {"running", "done"}
        /\ env.dataSource \notin {"parentOnly", "bothData", "rawOnly"}
        /\ ~ext.present
        /\ env.ambientSuppressed)
    => (res.suppressed /\ seen.suppressed /\ (env.tracer = "recording" => mode # "traced"))

AmbientValuesPreserved ==
    (step \in {"running", "done"}
        /\ env.dataSource \notin {"parentOnly", "bothData", "rawOnly"}
        /\ ~ext.present
        /\ env.ambientValues)
    => (res.values /\ seen.values)

ExtractConsistentWithCarrier ==
    (step \in {"extracted", "resolved", "running", "done"} /\ env.carrier = "validW3c")
    => (/\ (env.dataSource = "extractWith" => ext.present /\ ext.propValues)
        /\ (env.dataSource = "extract" /\ env.globalProp = "w3cWithValues"
                => ext.present /\ ext.propValues))

EmptyCarrierReturnsNone ==
    (step \in {"extracted", "resolved", "running", "done"}
        /\ env.dataSource \in {"extract", "extractWith"}
        /\ env.carrier = "empty")
    => ~ext.present

PrecedenceRespected ==
    step \in {"resolved", "running", "done"}
    => (/\ (env.dataSource = "bothData" => res.source = "ParentTraceContext")
        /\ (env.dataSource = "parentOnly" => res.source = "ParentTraceContext")
        /\ (env.dataSource = "rawOnly" => res.source = "RawContext"))

\* Properties for TracedRequest Span Ownership:

RequestSpanEndedOnce ==
    (step = "done" /\ mode = "traced") => (ends = 1 /\ spanPhase = "Ended")

NoDoubleEnd == ends <= 1

DroppedWithoutHookIsCancelled ==
    (step = "done" /\ mode = "traced" /\ firstOutcome = "abandoned")
    => (endKind = "cancelled" /\ ends = 1)

OutcomeNotCorrupted ==
    (step \in {"running", "done"} /\ mode = "traced" /\ firstOutcome \in {"ok", "error", "cancelled"})
    => (endKind = firstOutcome)

SpanPhaseEndedIsFinal == [][spanPhase = "Ended" => spanPhase' = "Ended"]_vars

\* Probes (every one must be REACHABLE)
ProbeNormalEnd                      == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "ok" /\ ends = 1)
ProbeNormalError                    == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "error" /\ ends = 1)
ProbeNormalCancel                   == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "cancelled" /\ ends = 1)
ProbeDroppedWithoutHook             == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "abandoned" /\ endKind = "cancelled")
ProbeDuplicateHookIgnored           == ~(step = "done" /\ mode = "traced" /\ hookCalls = 2 /\ ends = 1)
ProbeAmbientSuppressedOnly          == ~(step = "done" /\ env.dataSource = "none" /\ env.ambientSpan = "none" /\ env.ambientSuppressed /\ mode = "passThrough")
ProbeAmbientValuesOnly              == ~(step = "done" /\ env.dataSource = "none" /\ env.ambientSpan = "none" /\ ~env.ambientSuppressed /\ env.ambientValues /\ seen.values)
ProbeSameSpanAsCarrier              == ~(step = "done" /\ env.dataSource = "extract" /\ env.globalProp = "w3cWithValues" /\ env.carrier = "validW3c" /\ env.ambientSpan = "sameAsCarrier" /\ ext.propValues)
ProbeSameSpanExtractWith            == ~(step = "done" /\ env.dataSource = "extractWith" /\ env.carrier = "validW3c" /\ env.ambientSpan = "sameAsCarrier" /\ ext.present)
ProbeEmptyCarrierWithAmbientSpan    == ~(step = "done" /\ env.dataSource = "extract" /\ env.globalProp = "noop" /\ env.carrier = "empty" /\ env.ambientSpan = "valid" /\ ~ext.present)
=============================================================================
