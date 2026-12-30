---------------------------- MODULE RequestTrace ----------------------------
\* Explicit model of one request's trace state in OpenTelemetryInstrumentation
\* (src/instrumentation.rs, src/lifecycle.rs): the decision in
\* `on_request_start` between three modes, what each stores
\* (`RequestTraceContext` in request data, `RequestState` as per-request
\* state), what resolvers then see as `Context::current()`, and the request
\* span's lifecycle under artemis-core's hook guarantees (docs/limits.md:
\* exactly one of on_request_end and on_request_cancelled after Continue;
\* none after Skip; every execute closed before the request).
\*
\* Decide(t, p) is `request_mode` over its four inputs (span valid, span
\* recording, parent valid, parent suppressed; 16 inputs):
\*   traced        the request span is recording: the full span tree;
\*   propagateSpan the request span is non-recording (sampled out or no-op
\*                 tracer) but carries a valid SpanContext: no child spans,
\*                 `wrap_execute` / `wrap_subscribe` attach that context;
\*   passThrough   it is neither, but the parent carries a valid span or
\*                 suppression: no spans, `wrap_execute` / `wrap_subscribe`
\*                 attach the parent context itself;
\*   skip          nothing to record or carry: RequestAction::Skip.
\* The pre-fix model (git history) violated PropagatesIncomingTrace
\* (suppressed parent with a span) and RequestContextAgrees (shut-down
\* tracer with a valid parent).
EXTENDS Naturals

CONSTANTS
    Tracers,  \* subset of {"recording", "unsampled", "noop", "shutdown"}
    Parents   \* subset of {"none", "sampled", "unsampled", "suppressed", "suppressedSpan"}

ParentValid(p)      == p \in {"sampled", "unsampled", "suppressedSpan"}
ParentSuppressed(p) == p \in {"suppressed", "suppressedSpan"}

\* The request span opentelemetry gives back for (tracer, parent).
SpanValid(t, p) ==
    CASE t = "noop"     -> ParentValid(p)
      [] t = "shutdown" -> FALSE
      [] OTHER          -> ~ParentSuppressed(p)
SpanRecording(t, p) == t = "recording" /\ ~ParentSuppressed(p)

\* request_mode(RequestSpanState, ParentTraceState)
Mode(spanValid, spanRecording, parentValid, parentSuppressed) ==
    IF spanRecording THEN "traced"
    ELSE IF spanValid THEN "propagateSpan"
    ELSE IF parentValid \/ parentSuppressed THEN "passThrough"
    ELSE "skip"

Decide(t, p) ==
    Mode(SpanValid(t, p), SpanRecording(t, p), ParentValid(p), ParentSuppressed(p))

VARIABLES
    tracer, parent,
    mode,      \* "unstarted" | "skip" | "passThrough" | "propagateSpan" | "traced"
    req,       \* request span: "none" | "open" | "ended" | "cancelled"
    reqEnds,   \* end() calls on the request span
    execs,     \* executions started and not yet closed (<= 2: @defer)
    started,   \* executions started so far
    seen,      \* what a resolver saw as Context::current() (meaningful once observed)
    observed,  \* a resolver has run
    stored,    \* span in RequestTraceContext: "request" | "parent" | "none"
    closed     \* core ran on_request_end / on_request_cancelled (or would have)

vars == <<tracer, parent, mode, req, reqEnds, execs, started, seen, observed, stored, closed>>

MaxExecs == 2

\* A resolver's view: does Context::current() carry a valid span, is it
\* the incoming parent's trace, and is telemetry suppressed?
View(valid, inTrace, suppressed) ==
    [valid |-> valid, inTrace |-> inTrace, suppressed |-> suppressed]

TypeOK ==
    /\ tracer \in Tracers /\ parent \in Parents
    /\ mode \in {"unstarted", "skip", "passThrough", "propagateSpan", "traced"}
    /\ req \in {"none", "open", "ended", "cancelled"}
    /\ reqEnds \in 0..3
    /\ execs \in 0..MaxExecs /\ started \in 0..MaxExecs
    /\ stored \in {"request", "parent", "none"}
    /\ closed \in BOOLEAN /\ observed \in BOOLEAN
    /\ seen \in [valid : BOOLEAN, inTrace : BOOLEAN, suppressed : BOOLEAN]

Init ==
    /\ tracer \in Tracers /\ parent \in Parents
    /\ mode = "unstarted" /\ req = "none" /\ reqEnds = 0
    /\ execs = 0 /\ started = 0 /\ stored = "none"
    /\ seen = View(FALSE, FALSE, FALSE) /\ observed = FALSE
    /\ closed = FALSE

RequestStart ==
    /\ mode = "unstarted"
    /\ LET m == Decide(tracer, parent) IN
       /\ mode' = m
       /\ req' = IF m = "traced" THEN "open" ELSE "none"
       \* RequestTraceContext: the request cx when traced/propagateSpan, else the parent.
       /\ stored' = IF m \in {"traced", "propagateSpan"} THEN "request" ELSE "parent"
    /\ UNCHANGED <<tracer, parent, reqEnds, execs, started, seen, observed, closed>>

\* An execution (or subscription event, or deferred fragment) starts and a
\* resolver inside it reads Context::current().
Execute ==
    /\ mode \in {"skip", "passThrough", "propagateSpan", "traced"} /\ ~closed
    /\ started < MaxExecs
    /\ started' = started + 1
    /\ execs' = execs + 1
    /\ observed' = TRUE
    /\ seen' =
         CASE mode \in {"traced", "propagateSpan"}
              \* traced: exec_cx = request_cx.with_span(execute span)
              \* propagateSpan: next.run(ctx).with_context(propagate_cx)
              -> View(SpanValid(tracer, parent),
                      ParentValid(parent) /\ SpanValid(tracer, parent),
                      ParentSuppressed(parent))
           [] mode = "passThrough"
              \* wrap_execute: next.run(ctx).with_context(parent_cx)
              -> View(ParentValid(parent), ParentValid(parent), ParentSuppressed(parent))
              \* skipped: nothing attached, the caller's ambient context
           [] OTHER -> View(FALSE, FALSE, FALSE)
    /\ UNCHANGED <<tracer, parent, mode, req, reqEnds, stored, closed>>

ExecuteClose ==
    /\ execs > 0
    /\ execs' = execs - 1
    /\ UNCHANGED <<tracer, parent, mode, req, reqEnds, started, seen, observed, stored, closed>>

\* on_request_end or on_request_cancelled (a SpanGuard on the request span): core
\* closes every execution first and calls exactly one, only after Continue.
RequestClose(kind) ==
    /\ mode \in {"skip", "passThrough", "propagateSpan", "traced"} /\ ~closed /\ execs = 0
    /\ closed' = TRUE
    /\ IF mode = "traced"
       THEN /\ req' = kind /\ reqEnds' = reqEnds + 1
       ELSE UNCHANGED <<req, reqEnds>>
    /\ UNCHANGED <<tracer, parent, mode, execs, started, seen, observed, stored>>

\* A dropped request: every open execution is cancelled, then the request.
Cancel ==
    /\ mode \in {"skip", "passThrough", "propagateSpan", "traced"} /\ ~closed /\ execs > 0
    /\ execs' = 0
    /\ UNCHANGED <<tracer, parent, mode, req, reqEnds, started, seen, observed, stored, closed>>

Done == closed /\ UNCHANGED vars

Next == RequestStart \/ Execute \/ ExecuteClose \/ Cancel
        \/ RequestClose("ended") \/ RequestClose("cancelled") \/ Done

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Lifecycle: the request span is ended once, never while an execution runs.
RequestEndedOnce == closed /\ mode = "traced" => reqEnds = 1
NoEndWhileExecuting == req \in {"ended", "cancelled"} => execs = 0
NoSpanWhenSkipped == mode \in {"skip", "passThrough", "propagateSpan"} => req = "none"

\* Propagation: when the caller sent a valid trace context, a resolver's
\* Context::current() carries a valid span of that trace, so
\* inject_current_context continues it (unsampled included).
PropagatesIncomingTrace ==
    observed /\ ParentValid(parent) => seen.valid /\ seen.inTrace
\* Suppression the caller asked for stays in force inside resolvers.
KeepsSuppression ==
    observed /\ ParentSuppressed(parent) => seen.suppressed
\* request_context() and current_context() agree on the trace: a resolver
\* that reads one or the other links outbound calls to the same trace.
RequestContextAgrees ==
    observed /\ ParentValid(parent) =>
        ((stored = "parent") \/ (stored = "request" /\ SpanValid(tracer, parent)))
            = seen.inTrace
\* Fast path: no span work at all when there is nothing to record or carry.
SkipsWhenNothingToCarry ==
    mode # "unstarted" /\ ~SpanValid(tracer, parent) /\ ~SpanRecording(tracer, parent)
        /\ ~ParentValid(parent) /\ ~ParentSuppressed(parent) => mode = "skip"

ProbeTraced           == ~(closed /\ mode = "traced" /\ SpanRecording(tracer, parent))
ProbeUnsampledParent  == ~(observed /\ parent = "unsampled" /\ tracer = "recording")
ProbeSkipped          == ~(closed /\ mode = "skip")
ProbePassThroughShutdown   == ~(observed /\ mode = "passThrough" /\ tracer = "shutdown" /\ parent = "unsampled")
ProbePassThroughSuppressed == ~(observed /\ mode = "passThrough" /\ parent = "suppressed")
ProbeCancelled        == ~(req = "cancelled")
ProbeTwoExecutions    == ~(started = 2)
=============================================================================
