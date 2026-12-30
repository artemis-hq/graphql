# Model-checked state machines

This directory holds TLA+ specifications for the explicit state machines in
`artemis-opentelemetry`. Each one has an enum of phases, an enum of events
(or inputs) and one transition function in the Rust code that mirrors the
model's table; the unit test that pins the two is named where there is one.

- [`ParentContext.tla`](ParentContext.tla) models parent context extraction
  and resolution (`ParentTraceContext::extract`, `extract_with`,
  `extract_from_ambient`, and `resolve_parent_context` in
  `src/propagation.rs`), feeding into `on_request_start`, together with
  `TracedRequest`'s RAII span ownership (`SharedSpanGuard` in
  `src/lifecycle.rs`, used by `src/instrumentation.rs`). Every decision and
  transition mirrors a pure `const fn` in `src/lifecycle.rs`:
  - `ResolveSource` -> `select_parent_context` (4 inputs):
    `ParentTraceContext` beats raw `Context`, which beats ambient
    `Context::current()` (preserving active spans, `is_telemetry_suppressed()`,
    and baggage/custom values without discarding ambient context when no valid
    span is active), returning the chosen `&Context` directly on the enum
    variant.
  - `ExtractDecision` -> `extract_decision` (8 inputs):
    when `extracted` and `ambient` share the same valid `SpanContext`,
    `ProbeEmpty` attaches an empty `Context::new()` and probes
    `propagator.extract_with_context(&Context::new(), extractor)` (handling
    `NoopTextMapPropagator`, which ignores `cx` and returns
    `Context::current()`), so a carrier repeating the ambient span is still
    accepted with propagator-added values while an empty carrier still returns
    `None`.
  - `SpanTransition` -> `span_transition` (6 pairs),
    driven atomically by `SharedSpanGuard` on `TracedRequest` and in `Drop`.
  It checks `AmbientSuppressionPreserved`, `AmbientValuesPreserved`,
  `ExtractConsistentWithCarrier`, `EmptyCarrierReturnsNone`,
  `PrecedenceRespected`, `RequestSpanEndedOnce`, `NoDoubleEnd`,
  `DroppedWithoutHookIsCancelled`, `OutcomeNotCorrupted`, and
  `SpanPhaseEndedIsFinal`. 5,472 distinct states (`MaxHookCalls = 2`;
  6,768 states with `MaxHookCalls = 3`). Regression tests live in
  `tests/suite/implicit_states.rs` and `tests/global_propagator.rs`.

- [`SpanLifecycle.tla`](SpanLifecycle.tla) models every span the
  instrumentation starts: `graphql.parse` / `graphql.validate` (around a
  synchronous `next.run`, `SpanGuard<SpanHandle>`), `graphql.execute` /
  `graphql.subscribe` / `graphql.subscription.event` (a future,
  `SpanGuard<Context>`), field spans on both routes of `wrap_field` (route A:
  a default field, `SpanHandle::Detached` moved into `SpanHandle::Attached`
  via `SpanHandle::attach_to` only if an inner wrapper returns `Pending`;
  route B: a custom resolver, its context attached around `next.resolve` and
  on every poll), and the request span (`SharedSpanGuard` in
  `src/lifecycle.rs`: `open`, `complete`, `complete_with`, `fail_with`,
  `cancel`, and `Drop`, including the atomic `Open -> Ended` CAS handing off
  to a stack-local `SpanGuard` while `response_attributes` runs).
  The environment is hostile: the inner call returns Ready (ok or error),
  returns Pending or unwinds; a pending future completes, unwinds in a poll,
  or is dropped at any point, including before its first poll; and on
  `SharedSpanGuard`, `response_attributes` may unwind, hostile callers may
  invoke duplicate/out-of-order/re-entrant close hooks (including while
  `response_attributes` is running), or `SharedSpanGuard` may drop without any
  close hook. Every span's phase changes only through `Transition(p, e)`
  mirroring `span_transition` across all 6 `(SpanPhase, SpanEvent)` pairs. It
  checks that every started span is ended exactly once (`EndedOnce`,
  `NoDoubleEnd`, `EndedIsFinal`, `InnerEndedIsFinal`), that outer and
  stack-local guards are never simultaneously `Open` (`NoDualOpenGuards`),
  that `response_attributes` runs at most once (`AnnotationRunsAtMostOnce`),
  that pending spans are attached (`PendingIsAttached`), that
  `graphql.cancelled` is set exactly on abandoned work
  (`CancelledIffAbandoned`), that the status matches the outcome
  (`StatusMatchesOutcome`), that a running span always has a live `Open` guard
  (`GuardedWhileRunning`), and that a field's context is never current outside
  its own call or poll (`ContextRestored`). 76 distinct states
  (`MaxHookCalls = 2`; 90 states with `MaxHookCalls = 3`). Regression tests
  live in `tests/suite/implicit_states.rs` and `src/lifecycle.rs`.

- [`RequestTrace.tla`](RequestTrace.tla) models one request's trace state:
  the decision in `on_request_start`, what it stores (`RequestTraceContext`
  in request data, `RequestState` as per-request state), what resolvers see
  as `Context::current()` (and so what `current_context`,
  `current_span_context` and `inject_current_context` return), and the
  request span's lifecycle under artemis-core's hook guarantees (exactly
  one of `on_request_end` and `on_request_cancelled` after `Continue`, none
  after `Skip`, every execution closed first; see `docs/limits.md`). Init
  picks the tracer (recording SDK, unsampled SDK, no-op, shut-down SDK) and
  the incoming parent (absent or malformed, valid and sampled, valid and
  unsampled, suppressed, suppressed with a valid span). `Decide` is
  `request_mode` (`src/lifecycle.rs`) over its four inputs (16 rows):
  `traced` (the request span is recording), `propagateSpan` (the request span
  is non-recording — sampled out or a no-op tracer — but carries a valid
  `SpanContext`: no child spans, and `wrap_execute` / `wrap_subscribe` attach
  that context, reusing the parent context directly when identical),
  `passThrough` (it is neither, but the parent carries a valid span or
  suppression: no spans, and `wrap_execute` / `wrap_subscribe` attach the
  parent context itself), `skip` (nothing to record or carry:
  `RequestAction::Skip`). It checks that
  the request span ends once and after its executions
  (`RequestEndedOnce`, `NoEndWhileExecuting`, `NoSpanWhenSkipped`), that a
  valid incoming trace reaches resolvers, unsampled included
  (`PropagatesIncomingTrace`), that suppression stays in force
  (`KeepsSuppression`), that `request_context()` and `current_context()`
  agree on the trace (`RequestContextAgrees`), and that the no-op fast path
  is kept whenever there is nothing to carry (`SkipsWhenNothingToCarry`).
  209 distinct states. Regression tests live in `tests/suite/implicit_states.rs`.

- [`OperationMetadata.tla`](OperationMetadata.tla) models the request
  span's operation metadata, applied once per request by the first of
  `wrap_parse`, `wrap_validate`, `wrap_subscribe` and `wrap_execute` that
  sees the document, and the `graphql.operation.name` value shared with
  every phase span. It is now one `OnceLock` filled by `get_or_init`; the
  model checks with concurrent callers that the metadata is applied once
  (`AppliedAtMostOnce`, `OneInitialiser`), that every caller gets the name
  (`EveryCallerGetsName`) and that waiters wake (`WaitersWake`). 10 distinct
  states with 2 callers, 32 with 3.

- [`Traceparent.tla`](Traceparent.tla) models the `traceparent` scanner of
  `W3cTraceContextPropagator` (`src/propagation.rs`): one phase per field
  with the number of lowercase hex digits read, one transition per byte
  class. `Transition(p, c)` is `traceparent_step` (174
  `(TraceparentPhase, TraceparentByte)` pairs). The environment feeds every
  sequence of byte classes up to 58 bytes; beside the scanner the model
  keeps an independent, positional statement of the W3C syntax, and checks
  that the scanner accepts exactly the well-formed headers
  (`AcceptsIffWellFormed`), rejects at the first misplaced byte and never
  before (`RejectsIffMalformed`), and that its terminal phases are absorbing
  (`Absorbing`). 117 distinct states. The value rules (version `ff`,
  version `00` with an extension, all-zero ids) apply to the parsed values
  after the scan and are tested in `tests/suite/implicit_states.rs`. Historical
  pre-refactor models are preserved in git history.

## Running

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by
`npx`. Invariants named `Probe*` are reachability probes and are *supposed*
to be reported as violated; any other name is a bug in the code or in the
model.
The checker reports only the first violated invariant of each
state, so a probe whose states are a subset of another's must be listed
first in the `.cfg` (`ProbeCancelled` before `ProbeTraced`).

```bash
for spec in ParentContext SpanLifecycle RequestTrace OperationMetadata Traceparent; do
  npx --yes tla@0.0.37 -continue crates/artemis-opentelemetry/spec/$spec.tla \
    | grep "is violated" | sort | uniq -c
done
```

## When to re-run

- `select_parent_context`, `extract_decision`, `SharedSpanGuard`
  (`src/lifecycle.rs`), `ParentTraceContext::extract*`,
  `resolve_parent_context` (`src/propagation.rs`), or `TracedRequest`'s
  `on_request_end` / `on_request_cancelled` / `Drop` wiring change
  (`ParentContext.tla`).
- `span_transition`, `SpanGuard`, `SharedSpanGuard`, or `SpanHandle`
  (`src/lifecycle.rs`) change, a hook starts a span without creating its
  guard in the same step, or a new span site is added (`SpanLifecycle.tla`).
- `request_mode`, `RequestSpanState`, `ParentTraceState`, the `RequestState` modes, or what a hook
  attaches as current change; artemis-core changes its request hook
  guarantees; a new tracer or parent behaviour matters (for example a
  propagator that extracts suppression) (`RequestTrace.tla`).
- The operation metadata stops being one `OnceLock` per request
  (`OperationMetadata.tla`).
- `traceparent_step`, `classify` or the accepted header syntax change, or
  the W3C Trace Context version 00 grammar changes (`Traceparent.tla`).

## What they do not cover

- `ParentContext.tla` bounds hostile duplicate close-hook calls to
  `MaxHookCalls = 2` (also checked at `3` with the same result) and models
  sequential interleavings of `on_request_end` / `on_request_cancelled` /
  `Drop`; atomic visibility of `SharedSpanGuard::phase` under concurrent
  threads relies on `AtomicU8::compare_exchange_weak` (`AcqRel`/`Acquire`).
- `SpanLifecycle.tla` models one span site per behaviour; sibling fields
  are independent sites (their only interaction, a sibling's panic dropping
  an unpolled future, is the environment's `Abandon` before the first
  poll). For `request` (`SharedSpanGuard`), hostile close calls are bounded by
  `MaxHookCalls = 2` (also checked at `3` with the same result), and
  `SharedSpanGuard::drop(&mut self)` is disabled while `complete_with(&self)`
  or `fail_with(&self)` is on the stack (enforced by Rust's borrow checker).
  It does not model span *parenting*: that a field span is a child
  of the execute or event span (flat, as documented in
  `docs/opentelemetry.md`) and that both routes give the same tree is
  covered by the integration tests, not the model.
- `RequestTrace.tla` abstracts the tracer to four behaviours and the
  caller's ambient context to "none". Baggage or other values in a raw
  `Context` passed as request data reach resolvers only when the request
  is traced or passed through; a parent with neither a valid span nor
  suppression is skipped, and resolvers then see the ambient context.
  A tracer whose span is recording but invalid is treated as traced.
- `OperationMetadata.tla` does not model an initialiser that unwinds (std's
  `OnceLock` then leaves the cell empty and the next caller initialises it).
- `Traceparent.tla` checks the syntax only; `tracestate` parsing is
  `opentelemetry`'s `TraceState::from_str`.
- `sanitize.rs` is not a state machine (it prints the parsed AST with
  literal values replaced; there is no scanner with string or comment
  modes), so it has no model. Its redaction is covered by unit tests.
