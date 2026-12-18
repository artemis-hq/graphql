--------------------------- MODULE ParentContextAsIs ---------------------------
\* As-is model of parent context extraction/resolution (src/propagation.rs) and
\* `TracedRequest` span ownership (src/instrumentation.rs).
\*
\* Covers two intertwined implicit state machines as implemented today:
\* 1. `ParentTraceContext::extract` / `extract_with` / `extract_from_ambient`
\*    (src/propagation.rs:57-100) and `resolve_parent_context`
\*    (src/propagation.rs:471-485), feeding into `on_request_start`
\*    (src/instrumentation.rs:844-909).
\*    - `resolve_parent_context` (l. 478-484) checks only
\*      `cx.span().span_context().is_valid()` on ambient `Context::current()`,
\*      returning `Context::new()` otherwise: this drops ambient
\*      `is_telemetry_suppressed()` and ambient baggage/custom values whenever
\*      no valid ambient span exists.
\*    - `extract_from_ambient` (l. 97) checks
\*      `extracted_sc.is_valid() && extracted_sc != ambient.span().span_context()`,
\*      which rejects a carrier carrying the same `SpanContext` as ambient;
\*      meanwhile `extract` (l. 65-66) falls back to `W3cTraceContextPropagator`
\*      without that check, causing `extract` and `extract_with` to disagree
\*      and dropping extra values from the global propagator.
\* 2. `TracedRequest` span ownership (src/instrumentation.rs:673-684,
\*    1065-1088): `TracedRequest` holds a bare `request_cx: Context` with no
\*    `SpanGuard` / `SpanPhase` and no `Drop` impl, and `on_request_end` /
\*    `on_request_cancelled` synthesize a fresh `SpanGuard::open(...)` per call:
\*    - dropping `TracedRequest` without either hook firing leaks the request
\*      span unended (or without `graphql.cancelled = true` on SDK drop);
\*    - calling close hooks twice (or both end and cancel) calls `span.end()`
\*      twice and can corrupt the recorded outcome.
EXTENDS Naturals

CONSTANTS
    Tracers \* subset of {"recording", "noop"}

\* request_mode (src/lifecycle.rs:47-55)
RequestMode(spanValid, spanRecording, parentValid, parentSuppressed) ==
    IF spanValid \/ spanRecording THEN "traced"
    ELSE IF parentValid \/ parentSuppressed THEN "passThrough"
    ELSE "skip"

VARIABLES
    env,          \* immutable inputs chosen in Init
    step,         \* "init" | "extracted" | "resolved" | "running" | "done"
    ext,          \* ParentTraceContext::extract / extract_with result
    res,          \* resolve_parent_context result
    mode,         \* "unstarted" | "traced" | "passThrough" | "skip"
    seen,         \* what resolvers observe as Context::current()
    hasState,     \* BOOLEAN: TracedRequest currently alive
    ends,         \* 0..3: explicit Span::end calls
    endKind,      \* "none" | "ok" | "error" | "cancelled"
    firstOutcome, \* "none" | "ok" | "error" | "cancelled" | "abandoned"
    hookCalls     \* 0..2: model-only bound on hostile duplicate hook calls

vars == <<env, step, ext, res, mode, seen, hasState, ends, endKind, firstOutcome, hookCalls>>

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
    /\ res \in [source : {"none", "parentTraceCtx", "rawCtx", "ambient", "empty"},
                valid : BOOLEAN, suppressed : BOOLEAN, values : BOOLEAN]
    /\ mode \in {"unstarted", "traced", "passThrough", "skip"}
    /\ seen \in [suppressed : BOOLEAN, values : BOOLEAN]
    /\ hasState \in BOOLEAN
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
    /\ ends = 0
    /\ endKind = "none"
    /\ firstOutcome = "none"
    /\ hookCalls = 0

\* Helper: ParentTraceContext::extract (src/propagation.rs:57-68)
ExtractViaGlobal ==
    LET globalOk ==
          env.globalProp = "w3cWithValues"
          /\ env.carrier = "validW3c"
          /\ env.ambientSpan # "sameAsCarrier" \* l. 97: extracted_sc != ambient_sc
        fallbackOk ==
          ~globalOk /\ env.carrier = "validW3c" \* l. 65-66: no != ambient check
    IN
    IF globalOk
    THEN ExtRec(TRUE, TRUE, env.ambientSuppressed, TRUE, TRUE)
    ELSE IF fallbackOk
    THEN ExtRec(TRUE, TRUE, env.ambientSuppressed, env.ambientValues, FALSE)
    ELSE ExtRec(FALSE, FALSE, FALSE, FALSE, FALSE)

\* Helper: ParentTraceContext::extract_with(&carrier, &W3cWithValues) (src/propagation.rs:81-100)
ExtractWithExplicit ==
    IF env.carrier = "validW3c" /\ env.ambientSpan # "sameAsCarrier" \* l. 97
    THEN ExtRec(TRUE, TRUE, env.ambientSuppressed, TRUE, TRUE)
    ELSE ExtRec(FALSE, FALSE, FALSE, FALSE, FALSE)

Extract ==
    /\ step = "init"
    /\ step' = "extracted"
    /\ ext' = CASE env.dataSource = "extract"     -> ExtractViaGlobal
                [] env.dataSource = "extractWith" -> ExtractWithExplicit
                [] OTHER                          -> ext
    /\ UNCHANGED <<env, res, mode, seen, hasState, ends, endKind, firstOutcome, hookCalls>>

\* resolve_parent_context (src/propagation.rs:471-485)
Resolve ==
    /\ step = "extracted"
    /\ step' = "resolved"
    /\ res' =
        IF env.dataSource \in {"parentOnly", "bothData"} THEN
            \* l. 472-473: explicit ParentTraceContext in RequestData
            ResRec("parentTraceCtx", TRUE, FALSE, TRUE)
        ELSE IF env.dataSource \in {"extract", "extractWith"} /\ ext.present THEN
            \* l. 472-473: extracted ParentTraceContext in RequestData
            ResRec("parentTraceCtx", ext.valid, ext.suppressed, ext.values)
        ELSE IF env.dataSource = "rawOnly" THEN
            \* l. 475-476: raw Context in RequestData
            ResRec("rawCtx", TRUE, FALSE, TRUE)
        ELSE IF env.ambientSpan # "none" THEN
            \* l. 478-480: ambient Context::current() ONLY if span is valid!
            ResRec("ambient", TRUE, env.ambientSuppressed, env.ambientValues)
        ELSE
            \* l. 482: drops ambient Context::current() and returns Context::new()!
            ResRec("empty", FALSE, FALSE, FALSE)
    /\ UNCHANGED <<env, ext, mode, seen, hasState, ends, endKind, firstOutcome, hookCalls>>

\* on_request_start (src/instrumentation.rs:844-909)
RequestStart ==
    /\ step = "resolved"
    /\ LET spanValid == IF env.tracer = "recording" THEN ~res.suppressed ELSE res.valid
           spanRecording == (env.tracer = "recording") /\ ~res.suppressed
           m == RequestMode(spanValid, spanRecording, res.valid, res.suppressed)
       IN
       /\ mode' = m
       /\ step' = "running"
       /\ hasState' = (m = "traced")
       /\ seen' = IF m = "skip"
                  THEN SeenRec(env.ambientSuppressed, env.ambientValues)
                  ELSE SeenRec(res.suppressed, res.values)
    /\ UNCHANGED <<env, ext, res, ends, endKind, firstOutcome, hookCalls>>

\* on_request_end (src/instrumentation.rs:1065-1079):
\* No phase guard; synthesizes fresh SpanGuard::open(state.request_cx.clone()) every call.
HookEnd(r) ==
    /\ step = "running" /\ hasState /\ hookCalls < MaxHookCalls
    /\ ends' = ends + 1
    /\ endKind' = r
    /\ firstOutcome' = IF firstOutcome = "none" THEN r ELSE firstOutcome
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<env, step, ext, res, mode, seen, hasState>>

\* on_request_cancelled (src/instrumentation.rs:1081-1087):
\* No phase guard; synthesizes fresh SpanGuard::open(state.request_cx.clone()) and drops it.
HookCancel ==
    /\ step = "running" /\ hasState /\ hookCalls < MaxHookCalls
    /\ ends' = ends + 1
    /\ endKind' = "cancelled"
    /\ firstOutcome' = IF firstOutcome = "none" THEN "cancelled" ELSE firstOutcome
    /\ hookCalls' = hookCalls + 1
    /\ UNCHANGED <<env, step, ext, res, mode, seen, hasState>>

\* TracedRequest dropped (either after normal close, or without any close hook firing,
\* e.g. a wrapper instrumentation panicked or returned Skip in on_request_start).
\* AS-IS: TracedRequest has NO Drop impl (src/instrumentation.rs:673-684)!
DropTracedState ==
    /\ step = "running" /\ hasState
    /\ hasState' = FALSE
    /\ step' = "done"
    /\ firstOutcome' = IF firstOutcome = "none" THEN "abandoned" ELSE firstOutcome
    /\ UNCHANGED <<env, ext, res, mode, seen, ends, endKind, hookCalls>>

\* PassThrough / Skip finish without TracedRequest.
FinishNonTraced ==
    /\ step = "running" /\ ~hasState
    /\ step' = "done"
    /\ UNCHANGED <<env, ext, res, mode, seen, hasState, ends, endKind, firstOutcome, hookCalls>>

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

\* 1. When no explicit RequestData parent exists (nor was extracted), ambient
\*    telemetry suppression MUST be preserved into parent resolution and resolvers,
\*    and no spans may be created.
AmbientSuppressionPreserved ==
    (step \in {"running", "done"}
        /\ env.dataSource \notin {"parentOnly", "bothData", "rawOnly"}
        /\ ~ext.present
        /\ env.ambientSuppressed)
    => (res.suppressed /\ seen.suppressed /\ (env.tracer = "recording" => mode # "traced"))

\* 2. Ambient baggage / custom values MUST be preserved when falling back to ambient.
AmbientValuesPreserved ==
    (step \in {"running", "done"}
        /\ env.dataSource \notin {"parentOnly", "bothData", "rawOnly"}
        /\ ~ext.present
        /\ env.ambientValues)
    => (res.values /\ seen.values)

\* 3. Carrier with valid W3C header is always extracted by extract_with(W3C) and
\*    extract(), preserving global propagator values when globalProp = "w3cWithValues".
ExtractConsistentWithCarrier ==
    (step \in {"extracted", "resolved", "running", "done"} /\ env.carrier = "validW3c")
    => (/\ (env.dataSource = "extractWith" => ext.present /\ ext.propValues)
        /\ (env.dataSource = "extract" /\ env.globalProp = "w3cWithValues"
                => ext.present /\ ext.propValues))

\* 4. Empty carrier never extracts a ParentTraceContext (even if ambient has a valid span).
EmptyCarrierReturnsNone ==
    (step \in {"extracted", "resolved", "running", "done"}
        /\ env.dataSource \in {"extract", "extractWith"}
        /\ env.carrier = "empty")
    => ~ext.present

\* 5. Precedence: ParentTraceContext beats raw Context, which beats ambient.
PrecedenceRespected ==
    step \in {"resolved", "running", "done"}
    => (/\ (env.dataSource = "bothData" => res.source = "parentTraceCtx")
        /\ (env.dataSource = "parentOnly" => res.source = "parentTraceCtx")
        /\ (env.dataSource = "rawOnly" => res.source = "rawCtx"))

\* Properties for TracedRequest Span Ownership:

\* 6. Once TracedRequest is dropped, its span was ended exactly once (never leaked).
RequestSpanEndedOnce ==
    (step = "done" /\ mode = "traced") => ends = 1

\* 7. A request span is never ended more than once (even under duplicate close hooks).
NoDoubleEnd == ends <= 1

\* 8. Dropping TracedRequest without on_request_end/on_request_cancelled marks it cancelled.
DroppedWithoutHookIsCancelled ==
    (step = "done" /\ mode = "traced" /\ firstOutcome = "abandoned")
    => (endKind = "cancelled" /\ ends = 1)

\* 9. Once closed with an outcome, later duplicate close hooks never overwrite endKind.
OutcomeNotCorrupted ==
    (step \in {"running", "done"} /\ mode = "traced" /\ firstOutcome \in {"ok", "error", "cancelled"})
    => (endKind = firstOutcome)

\* Probes
ProbeNormalEnd             == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "ok" /\ ends = 1)
ProbeNormalCancel          == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "cancelled" /\ ends = 1)
ProbeDroppedWithoutHook    == ~(step = "done" /\ mode = "traced" /\ firstOutcome = "abandoned")
ProbeAmbientSuppressedOnly == ~(step = "done" /\ env.dataSource = "none" /\ env.ambientSpan = "none" /\ env.ambientSuppressed)
ProbeSameSpanAsCarrier     == ~(step = "done" /\ env.dataSource = "extract" /\ env.globalProp = "w3cWithValues" /\ env.carrier = "validW3c" /\ env.ambientSpan = "sameAsCarrier")
=============================================================================
