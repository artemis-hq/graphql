# Model-checked state machines

This directory holds TLA+ specifications for the explicit state machines in
`artemis-opentelemetry`. Each one has an enum of phases, an enum of events
(or inputs) and one transition function in the Rust code, pinned to the
model's table by a unit test.

- [`ParentContext.tla`](ParentContext.tla) models parent context extraction
  and resolution (`ParentTraceContext::extract`, `extract_with`,
  `extract_from_ambient`, and `resolve_parent_context` in
  `src/propagation.rs`), feeding into `on_request_start`, together with
  `TracedRequest`'s RAII span ownership (`SharedSpanGuard` in
  `src/lifecycle.rs`, used by `src/instrumentation.rs`). Every decision and
  transition mirrors a pure `const fn` in `src/lifecycle.rs` pinned by an
  exhaustive unit test:
  - `ResolveSource` -> `parent_context_source` (4 inputs,
    `lifecycle::tests::parent_context_source_agrees_with_spec_on_every_input`):
    `ParentTraceContext` beats raw `Context`, which beats ambient
    `Context::current()` (preserving active spans, `is_telemetry_suppressed()`,
    and baggage/custom values without discarding ambient context when no valid
    span is active).
  - `ExtractDecision` -> `extract_decision` (8 inputs,
    `lifecycle::tests::extract_decision_agrees_with_spec_on_every_input`):
    when `extracted` and `ambient` share the same valid `SpanContext`,
    `ProbeEmpty` attaches an empty `Context::new()` and probes
    `propagator.extract_with_context(&Context::new(), extractor)` (handling
    `NoopTextMapPropagator`, which ignores `cx` and returns
    `Context::current()`), so a carrier repeating the ambient span is still
    accepted with propagator-added values while an empty carrier still returns
    `None`.
  - `SpanTransition` -> `span_transition` (6 pairs,
    `lifecycle::tests::span_transition_agrees_with_spec_on_every_pair`),
    driven atomically by `SharedSpanGuard` on `TracedRequest` and in `Drop`.
  It checks `AmbientSuppressionPreserved`, `AmbientValuesPreserved`,
  `ExtractConsistentWithCarrier`, `EmptyCarrierReturnsNone`,
  `PrecedenceRespected`, `RequestSpanEndedOnce`, `NoDoubleEnd`,
  `DroppedWithoutHookIsCancelled`, `OutcomeNotCorrupted`, and
  `SpanPhaseEndedIsFinal`. 8,544 distinct states (`MaxHookCalls = 2`;
  11,376 states with `MaxHookCalls = 3`).
  [`asis/ParentContextAsIs.tla`](asis/ParentContextAsIs.tla) is the code
  before this pass: `resolve_parent_context` returned `Context::new()` when
  ambient had no valid span (violating `AmbientSuppressionPreserved` and
  `AmbientValuesPreserved`), `extract_from_ambient` checked
  `extracted_sc != ambient_sc` while `extract`'s W3C fallback did not
  (violating `ExtractConsistentWithCarrier`), and `TracedRequest` held a bare
  `Context` with no `Drop` impl and synthesized fresh `SpanGuard`s per close
  hook (violating `RequestSpanEndedOnce`, `DroppedWithoutHookIsCancelled`,
  `NoDoubleEnd`, and `OutcomeNotCorrupted`). Reproduced by
  `tests/implicit_states.rs` and `tests/global_propagator.rs`:
  - `ambient_telemetry_suppression_without_span_is_preserved`,
  - `ambient_context_values_without_span_are_preserved`,
  - `extract_with_accepts_carrier_even_when_matching_ambient_span`,
  - `extract_via_registered_global_propagator_preserves_ambient_values_and_ignores_ambient_span`
    (case 4 in `tests/global_propagator.rs`),
  - `traced_request_dropped_without_close_hook_ends_span_as_cancelled`,
  - `duplicate_request_close_hooks_end_request_span_at_most_once`.

- [`SpanLifecycle.tla`](SpanLifecycle.tla) models every span the
  instrumentation starts below the request span, and the request span's
  close: `graphql.parse` / `graphql.validate` (around a synchronous
  `next.run`), `graphql.execute` / `graphql.subscribe` /
  `graphql.subscription.event` (a future), and field spans on both routes of
  `wrap_field` (route A: a default field, span held detached and moved into a
  context only if an inner wrapper returns `Pending`; route B: a custom
  resolver, its context attached around `next.resolve` and on every poll).
  The environment is hostile: the inner call returns Ready (ok or error),
  returns Pending or unwinds; a pending future completes, unwinds in a poll,
  or is dropped at any point, including before its first poll. Every span
  is owned by a `SpanGuard` (`src/lifecycle.rs`) created in the step that
  starts it. `Transition(p, e)` is `span_transition`, pinned on all 6
  `(SpanPhase, SpanEvent)` pairs by
  `lifecycle::tests::span_transition_agrees_with_spec_on_every_pair`. It
  checks that every started span is ended exactly once (`EndedOnce`,
  `NoDoubleEnd`, `EndedIsFinal`), that `graphql.cancelled` is set exactly on
  abandoned work (`CancelledIffAbandoned`), that the status matches the
  outcome (`StatusMatchesOutcome`), that a running span always has a live
  guard (`GuardedWhileRunning`), and that a field's context is never current
  outside its own call or poll (`ContextRestored`). 44 distinct states.
  [`asis/SpanLifecycleAsIs.tla`](asis/SpanLifecycleAsIs.tla) is the code
  before this pass: sync sites had no guard, and async sites created
  `SpanEndGuard` inside the `async move` block, so it was armed by the
  first poll. It violates `EndedOnce` and `CancelledIffAbandoned` (TLC
  reports the first violated invariant of a state, so the second shows
  only when the first is removed from the `.cfg`; the probes for the same
  states then show as unreached). Reproduced by
  `tests/implicit_states.rs`:
  - `a_panicking_sync_resolver_ends_its_field_span_as_cancelled` (route B,
    `UnwindInCall`),
  - `a_panic_under_a_default_field_span_ends_it_as_cancelled` (route A),
  - `a_panicking_inner_validator_ends_the_validate_span_as_cancelled`
    (parse / validate),
  - `an_unpolled_sibling_field_span_ends_as_cancelled` (a field future
    dropped before its first poll because a sibling panicked in the same
    poll).

  Before the fix, `opentelemetry_sdk` ended those spans from `Drop`, so they
  were exported without `graphql.cancelled` and looked like successes. A
  tracer whose spans do not end on drop leaked them. For `graphql.execute`
  and `graphql.subscribe` the unpolled drop is latent: artemis-core awaits
  both futures as soon as it gets them.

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
  `request_mode` (`src/lifecycle.rs`) over its four inputs, pinned on all
  16 by `lifecycle::tests::request_mode_agrees_with_spec_on_every_input`:
  `traced` (the request span is valid or recording), `passThrough` (it is
  neither, but the parent carries a valid span or suppression: no spans,
  and `wrap_execute` / `wrap_subscribe` attach the parent context itself),
  `skip` (nothing to record or carry: `RequestAction::Skip`). It checks that
  the request span ends once and after its executions
  (`RequestEndedOnce`, `NoEndWhileExecuting`, `NoSpanWhenSkipped`), that a
  valid incoming trace reaches resolvers, unsampled included
  (`PropagatesIncomingTrace`), that suppression stays in force
  (`KeepsSuppression`), that `request_context()` and `current_context()`
  agree on the trace (`RequestContextAgrees`), and that the no-op fast path
  is kept whenever there is nothing to carry (`SkipsWhenNothingToCarry`).
  227 distinct states.
  [`asis/RequestTraceAsIs.tla`](asis/RequestTraceAsIs.tla) is the code
  before this pass. It violates `PropagatesIncomingTrace` (a suppressed
  parent with a valid span: the SDK returns an empty span and
  `parent.with_span(..)` hid the caller's span from resolvers) and, with
  [`asis/RequestTraceAsIsShutdown.cfg`](asis/RequestTraceAsIsShutdown.cfg),
  `RequestContextAgrees` (a shut-down tracer with a valid parent: the
  request was skipped, so resolvers saw no span while `RequestTraceContext`
  held the parent). Reproduced by `tests/implicit_states.rs`
  (`a_suppressed_parent_is_propagated_and_stays_suppressed`,
  `a_shut_down_tracer_still_propagates_the_incoming_trace`). The unsampled
  case was already right and stays covered
  (`an_unsampled_parent_is_propagated_unsampled`, `ProbeUnsampledParent`).

- [`OperationMetadata.tla`](OperationMetadata.tla) models the request
  span's operation metadata, applied once per request by the first of
  `wrap_parse`, `wrap_validate`, `wrap_subscribe` and `wrap_execute` that
  sees the document, and the `graphql.operation.name` value shared with
  every phase span. It is now one `OnceLock` filled by `get_or_init`; the
  model checks with concurrent callers that the metadata is applied once
  (`AppliedAtMostOnce`, `OneInitialiser`), that every caller gets the name
  (`EveryCallerGetsName`) and that waiters wake (`WaitersWake`). 10 distinct
  states with 2 callers, 32 with 3.
  [`asis/OperationMetadataAsIs.tla`](asis/OperationMetadataAsIs.tla) is the
  `AtomicBool` + `OnceLock` pair it replaces: a caller that lost the
  `swap` read the name before the winner set it, and its span had no
  `graphql.operation.name` (`EveryCallerGetsName`). Latent: one request's
  hooks do not run concurrently in artemis-core today, so no test can
  reach it through the public API.

- [`Traceparent.tla`](Traceparent.tla) models the `traceparent` scanner of
  `W3cTraceContextPropagator` (`src/propagation.rs`): one phase per field
  with the number of lowercase hex digits read, one transition per byte
  class. `Transition(p, c)` is `traceparent_step`, pinned on all 174
  `(TraceparentPhase, TraceparentByte)` pairs by
  `propagation::tests::traceparent_step_agrees_with_spec_on_every_pair`
  (and `classify` on all 256 bytes by
  `classify_matches_the_spec_byte_classes`). The environment feeds every
  sequence of byte classes up to 58 bytes; beside the scanner the model
  keeps an independent, positional statement of the W3C syntax, and checks
  that the scanner accepts exactly the well-formed headers
  (`AcceptsIffWellFormed`), rejects at the first misplaced byte and never
  before (`RejectsIffMalformed`), and that its terminal phases are absorbing
  (`Absorbing`). 117 distinct states. The value rules (version `ff`,
  version `00` with an extension, all-zero ids) apply to the parsed values
  after the scan and are tested in `tests/implicit_states.rs`.
  [`asis/TraceparentAsIs.tla`](asis/TraceparentAsIs.tla) is the
  split-and-`from_str_radix` parser it replaces, with each field abstracted
  to its shape (length class, leading `+`, uppercase): it violates
  `AcceptsOnlyValid` (it accepted `00-abc-def-01`, fields of the wrong length
  and a leading `+`; this predates the performance pass). Reproduced by
  `traceparent_rejects_fields_of_the_wrong_length_or_with_a_sign`.

## Running

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by
`npx`. Invariants named `Probe*` are reachability probes and are *supposed*
to be reported as violated; any other name is a bug in the code or in the
model.

```bash
for spec in ParentContext SpanLifecycle RequestTrace OperationMetadata Traceparent; do
  npx --yes tla@0.0.22 -continue crates/artemis-opentelemetry/spec/$spec.tla \
    | grep "is violated" | sort | uniq -c
done
# As-is models (violate their properties on purpose):
for spec in ParentContextAsIs SpanLifecycleAsIs RequestTraceAsIs OperationMetadataAsIs TraceparentAsIs; do
  npx --yes tla@0.0.22 -continue crates/artemis-opentelemetry/spec/asis/$spec.tla \
    | grep "is violated" | sort | uniq -c
done
npx --yes tla@0.0.22 -continue \
  -config "$PWD/crates/artemis-opentelemetry/spec/asis/RequestTraceAsIsShutdown.cfg" \
  crates/artemis-opentelemetry/spec/asis/RequestTraceAsIs.tla \
  | grep "is violated" | sort | uniq -c
```

## When to re-run

- `parent_context_source`, `extract_decision`, `SharedSpanGuard`
  (`src/lifecycle.rs`), `ParentTraceContext::extract*`,
  `resolve_parent_context` (`src/propagation.rs`), or `TracedRequest`'s
  `on_request_end` / `on_request_cancelled` / `Drop` wiring change
  (`ParentContext.tla`).
- `span_transition`, `SpanGuard` or `SpanHandle` (`src/lifecycle.rs`)
  change, a hook starts a span without creating its guard in the same step,
  or a new span site is added (`SpanLifecycle.tla`).
- `request_mode`, `RequestFacts`, the `RequestState` modes, or what a hook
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
  poll). It does not model span *parenting*: that a field span is a child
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
