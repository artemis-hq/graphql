# Model-checked state machines

TLA+ specifications for the state machines in `artemis-server`.

- [`Build.tla`](Build.tla) models `ServerBuilder::build` (`src/builder.rs`).
  The build's state is one `Stage` (`src/lifecycle.rs`): `Loading`, then
  `Incomplete(federation)` (a source unreadable or with a syntax error, or
  none added; terminal), or `Plain` / `Subgraph` once every source parsed;
  a subgraph goes to `Linked` or `Unlinked` (terminal) through the
  federation transform; `Plain` and `Linked` end `Built` or `Rejected`. It
  only moves through `lifecycle::transition` (`Transition`). Federation is
  decided by `decide_federation(mode, detection)` (`Decide`), where detection
  is `Detected` (a marker in what parsed), `NotDetected` (all parsed, none)
  or `Unknown` (something did not parse and the rest has no marker). Every
  check asks the stage what is known: `federation`, `index_complete`,
  `entities_known`, `builds_schema`, `directives` (`FederationOf`,
  `IndexComplete`, `EntitiesKnown`, `BuildsSchema`, `DirectivesOf`).
  A build is abstracted to two SDL sources (each ok, unreadable or with a
  syntax error), a federation marker in the second (none, `@link`, a renamed
  link spec with `@key` imported under another name, or federation v1
  `@key`), the `FederationMode`, a semantic schema error, a failing
  federation transform, and one registration of each schema-dependent kind:
  a resolver on a type of the second source, an entity resolver (`entity_fn`,
  or `entity_loader_named` whose named loader has the right or other types),
  a directive wiring (built-in, incremental built-in with `incremental_delivery`
  on or off, declared, undeclared), and the registration
  of a root subscription field declared in the second source (a subscribe
  resolver; none; a field resolver instead; an event resolver alone; or a
  subscribe resolver targeting a non-subscription field), which
  decides the three subscription diagnostics (`RESOLVER_ON_SUBSCRIPTION_FIELD`,
  `NOT_A_SUBSCRIPTION_FIELD`, `MISSING_SUBSCRIBE_RESOLVER`). It checks that an
  incomplete SDL only reports schema-independent problems
  (`NoNoiseOnIncompleteSdl`), that `FEDERATION_DISABLED` and
  `UNKNOWN_DIRECTIVE` are only reported when true, that a server that builds
  is a subgraph exactly when its SDL is one (`ServesWhatTheSdlIs`), that an
  entity resolver's named loader is verified with its types
  (`EntityLoaderVerified`), that a complete SDL still gets every check
  (`UndeclaredWiringReported`, `SchemaErrorsReported`, `EntitiesChecked`,
  `SubscriptionMisuseReported`), that a correct subscription registration
  gets no subscription diagnostic and a server that builds subscribes every
  root subscription field (`SubscriptionOkIsQuiet`, `OkSubscribes`),
  that no step is an undefined transition, and that the build finishes.
  Pinned by `lifecycle::tests::decide_federation_agrees_with_the_model`
  (9 rows), `lifecycle::tests::transition_agrees_with_the_model_on_every_pair`
  (all 12 × 9 `(Stage, BuildEvent)` pairs) and
  `lifecycle::tests::stage_queries_agree_with_the_model` (12 stages), plus
  `lifecycle::tests::builtin_directives_match_core` (both `incremental_delivery`
  modes).
- [`Pipeline.tla`](Pipeline.tla) models a built server's instrumentation
  pipeline (`src/pipeline.rs`) and the route a request takes through it
  (`Server::execute`, `execution_request`, `src/server.rs`), with the
  transports' check in front of `execute` (`handles_persisted_requests`,
  used by `artemis-axum` over HTTP, SSE and WebSocket). The pipeline used to
  be five values added by three PRs (#53, #54, #57) and read in three
  places: `has_request_hooks`, `has_custom_instrumentations`,
  `has_federated_tracing`, and the `persisted_operations` and
  `document_cache` options. It is now one `Pipeline` (`Bare`, `Cached`,
  `Persisted { supplies }`, `Instrumented { persisted, tracing, user }`),
  decided once
  by `assemble` from what was installed; `execute_route`,
  `handles_persisted_requests`, `copies_extensions` and
  `has_federated_tracing` are queries on it. The persisted-operations
  setters are decided by `decide_persisted` (`DecidePersisted`: off,
  explicit, trusted, APQ, permissive store with APQ, or one of the two
  `INVALID_PERSISTED_OPERATIONS` rejections). The model takes every input
  (the three persisted setters, federated tracing, the document cache, the
  caller's instrumentations: none, observing only, with a `REQUEST` hook
  that only observes, or with one that supplies documents), builds, and sends one request of every kind the persisted
  operations distinguish (an error answer, a validated hit, a plain query,
  an APQ registration, a cold manifest entry or custom store source), with
  or without `query` text, through `execute` or a stream. It checks that
  the build rejects exactly the documented conflicts
  (`RejectsExactlyConflicts`), that a built server installs what was asked
  for and its queries describe that list (`ServesWhatWasAsked`), that the
  server says it handles requests without `query` text exactly when an
  installed instrumentation may resolve one (`HandlesPersistedIsTrue`:
  persisted operations that look requests up, or a caller's hook whose
  `Instrumentation::supplies_documents` is `true`), which is exactly
  "some installed instrumentation supplies documents"
  (`HandlesIsAnyInstalled`, so federated tracing needs no special case),
  so such a request only fails to parse when a caller's own supplying hook
  declined it (`QuerylessNotMisanswered`), that no route skips federated tracing or a
  caller's instrumentation (`NoSkippedInstrumentation`), that the resolve
  route answers as the full route does and admits APQ registrations
  (`RoutesAgree`, `RegistersOnEitherRoute`), that streams always take the
  full route (`StreamsRunTheFullChain`) and that every request is answered.
  5,366 distinct states, all 16 probes reached. Pinned by
  `pipeline::tests::decide_persisted_agrees_with_the_model` (12 rows),
  `assemble_and_queries_agree_with_the_model` (36 inputs) and
  `build_installs_the_pipeline_it_records` (real builds over every
  persisted setting, tracing, cache and caller hook: the recorded
  `Pipeline` is `assemble`'s, the installed list is the one it describes,
  and `handles_persisted_requests` is "some installed instrumentation
  supplies documents").
  `tests/pipeline_states.rs` runs `RoutesAgree` on the real server: every
  persisted configuration, with and without the document cache, answers a
  script of 21 requests (every resolution, registrations, warm and cold
  manifest entries, depth rejections, a subscription) the same way on both
  routes and leaves the caches with the same statistics; and
  `Ctx::request_extensions` sees the same map on every route and entry
  point, with and without loaders.
  With `AsIs = TRUE` ([`asis/PipelineAsIs.cfg`](asis/PipelineAsIs.cfg),
  the code before this pass) it reports:
  - `QuerylessNotMisanswered` and `HandlesPersistedIsTrue` (P-1):
    `has_request_hooks` was computed over the whole list, and federated
    tracing has a `REQUEST` hook, so a server with federated tracing and no
    persisted operations said it handled requests without `query` text.
    Shortest trace: tracing on, nothing else; a request with only
    `extensions.persistedQuery` (what Apollo Router sends a subgraph with
    APQ on) passes the transport's check and `execute` answers
    `expected a definition, found <EOF>` instead of
    `PERSISTED_QUERY_NOT_SUPPORTED`, the answer clients and routers fall
    back on. Reproduced by `tests/pipeline_states.rs`
    (`federated_tracing_alone_does_not_handle_persisted_requests`,
    `tracing_server_answers_hash_only_apq_with_not_supported`).

  With `AsIsRequestHooks = TRUE`
  ([`asis/PipelineRequestHooksAsIs.cfg`](asis/PipelineRequestHooksAsIs.cfg),
  the code after P-1's fix and before this one) it reports the same two
  rules (P-3): `handles_persisted_requests` was "persisted operations
  installed, or a caller's instrumentation with a `REQUEST` hook", so an
  observing hook (OpenTelemetry's) made a server without persisted
  operations claim requests without `query` text. Shortest trace (5
  steps): a caller's observing `REQUEST` hook, build, a hash-only request
  passes the transport and fails to parse. Fixed: `UserHooks` and
  `PersistedHooks` record whether a hook supplies documents
  (`Instrumentation::supplies_documents`), and `Pipeline::Persisted`
  records whether the persisted operations look anything up (an explicit
  `apq_not_supported()` only answers). Reproduced by
  `tests/pipeline_states.rs`
  (`an_observing_request_hook_does_not_handle_persisted_requests`,
  `a_supplying_instrumentation_handles_persisted_requests`) and
  `artemis-opentelemetry`'s `tests/persisted_requests.rs`.

  `ProbeDecidedTwice` documents P-2, which belongs to `artemis-core`: on the
  resolve route a cold manifest entry or a custom `OperationStore` source
  runs the persisted decision twice (`__resolve_for_server`, then
  `on_request_start` on the full route), so a custom store's `get` is
  called twice per request where the full route calls it once.
- [`RequestScope.tla`](RequestScope.tla) models the explicit `RequestScope` +
  thread-local `ACTIVE_SCOPE` / `SPARE_SCOPE` + `ScopeOwner` / `ScopeGuard`
  lifecycle state machine in `src/scope.rs`, `src/context.rs`, `src/server.rs`,
  and `src/subscription.rs`.
  The lifecycle is governed by four pure tables in `src/scope.rs`:
  - `decide_storage(has_loaders, prefer_in_data, tls_alive)` (`DecideStorage`
    in `RequestScope.tla`): `None`, `InData` (streaming/incremental/event or
    `Server::execute` fallback when TLS is already destroyed), or `ThreadLocal`.
  - `transition_owner(phase, event)` (`TransitionOwner`): `Idle`, `Active`,
    `Released` driven by `EnterTlsOk`, `EnterTlsDead`, `LeaveTlsOk`,
    `LeaveTlsDead`, and `Release`.
  - `decide_recycle(unique, unused, tls_alive)` (`DecideRecycle`): `StoreSpare`
    only after `Arc::get_mut` proves exclusivity (Acquire ordering,
    `strong_count == 1 && weak_count == 0`) and `OnceLock::get_mut().is_none()`
    holds under `&mut RequestScope`, unbinding `owner` to `ServerId::UNBOUND`.
  - `decide_lookup(data_match, active_match)` (`DecideLookup`): `RequestData`,
    `ActiveTls`, or `Missing`, requiring `RequestScope::owner == shared.server_id`
    on both slots.
  The model runs two requests across two servers (`S1`, `S2`) sharing two heap
  `RequestScope` instances on one thread plus a concurrent worker thread that
  can clone `Arc<RequestScope>`, initialize its `OnceLock`, and drop its clone
  at arbitrary interleavings, plus thread-local teardown (`tlsAlive = FALSE`)
  at any point. Request 2 can execute via `Server::execute` (nested or
  sequential, reusing `SPARE_SCOPE` across servers), `InData` (streaming /
  subscription event nested inside `ACTIVE_SCOPE`), or direct
  `artemis_core::execute` on `S2` while `S1` is polling.
  It checks `NoInvalidTransition`, `SpareScopeAlwaysUnused`,
  `SpareScopeUnique`, `NoCrossServerOrRequestBleed`, `NoScopePoisoning`,
  `ActiveEmptyWhenAllDone`, and `CleanReleaseAtDone`. 4,224 distinct states
  (depth 16), all 12 probes reached; no property violated.
  Pinned to `src/scope.rs` by `scope::tests::decide_storage_agrees_with_the_model`
  (8 rows), `transition_owner_agrees_with_the_model_on_every_pair` (15 pairs),
  `decide_recycle_agrees_with_the_model` (8 rows), and
  `decide_lookup_agrees_with_the_model` (9 pairs).
  The as-is model before this pass is [`asis/RequestScopeAsIs.tla`](asis/RequestScopeAsIs.tla)
  (3,700 distinct states, depth 15, all 5 probes reached), which reports:
  - `SpareScopeAlwaysUnused` (RS-1): `recycle_scope` checked
    `scope.is_unused()` before `Arc::strong_count(&scope) == 1` (which also
    uses `Ordering::Relaxed` and ignores `Weak` refs). A concurrent `Arc`
    holder could initialize `OnceLock` and drop its clone in between, placing
    an initialized `RequestScope` into `SPARE_SCOPE` for the next request.
    Reproduced by `context::scope_bug_tests::recycle_scope_never_recycles_concurrently_initialized_scope`
    and `recycle_scope_does_not_recycle_while_weak_ref_exists`.
  - `NoCrossServerOrRequestBleed` and `NoScopePoisoning` (RS-2): `RequestScope`
    carried no owning `ServerId`, so a direct
    `artemis_core::execute(server_b.schema(), ...)` inside Server A's
    `Server::execute` read Server A's `ACTIVE_SCOPE` with Server B's loader
    index — silently bleeding Server A's cached loaders, poisoning an
    uninitialized scope with Server B's `ScopedLoaders`, or panicking out of
    bounds on `ls[idx]` / `debug_assert_eq!(idx, 0)`.
    Reproduced by `tests/core_features/request_scope_states.rs`
    (`direct_core_execute_on_second_server_does_not_bleed_active_scope`,
    `direct_core_execute_on_second_server_does_not_poison_uninit_active_scope`,
    `direct_core_execute_with_more_loaders_does_not_panic_oob`).
  - Structural LIFO drop-order coupling (RS-3): `Server::execute` relied on
    declaring `RecycleScope` one line before `fut` so `exec.dispatcher` dropped
    before recycling. Fixed structurally by `scope::run_scoped`, which drops
    `fut` in an inner block before calling `owner.finish()`.
  - `NoTlsTeardownPanic` (RS-4): `take_spare_scope`, `ScopeGuard::enter`, and
    `loader_at` called `.with(...)` instead of `.try_with(...)`, aborting the
    process (`AccessError`) if a request ran or was polled during thread-local
    destruction. Fixed by combining TLS into one `SCOPE_TLS` using `try_with`
    everywhere and falling back to `ScopeStorage::InData` on new requests
    during TLS teardown. Reproduced by `tests/core_features/request_scope_states.rs`
    (`execute_during_tls_destruction_does_not_panic`,
    `polling_precreated_execute_future_during_tls_destruction_does_not_panic`).
- [`JoinAllFutures.tla`](JoinAllFutures.tla) models the shared explicit
  lifecycle state machine (`src/join.rs::join_transition`) driving both
  `JoinAllSum` (`src/context.rs`, multi-loader dispatch) and `JoinAll`
  (`src/entity.rs`, federation entity batch resolution). Both futures store
  an explicit `Running { ... } | Completed` state enum and move `Running` out
  via `std::mem::replace(this, Self::Completed)` before polling any slot so
  that: (a) any child panic unwinds with `self` already `Completed` and
  immediately drops all sibling futures, already-resolved `Slot::Ready`
  values, and the backing `Vec`; (b) normal completion consumes/drops the
  moved-out storage (removing `Slot::Taken` and freeing the `Vec`); (c)
  `JoinAllSum` accumulates counts with `saturating_add`; and (d) any re-poll
  after normal completion or a caught panic traps via
  `(Completed, PollEntered) -> (Completed, Trap)`.
  The model runs both combinators over two slots (also verified at three
  slots, `MaxSpuriousWakes = 2`, `MaxRepolls = 2`: 1,431 distinct states,
  depth 22), including `EntityTryAsyncFn` pre-ready slots, multi-poll
  pending-then-ready sequences, caught panics before or after a sibling
  resolves, hostile post-completion re-polls, and mid-flight drops.
  It checks `NoInvalidTransition`, `NoDoubleCompletion`,
  `JoinAllSumNoTotalOverflow`, `JoinAllSumPanicDropsSiblings`,
  `JoinAllPanicDropsSiblings`, `NoRepollPanickedChild`,
  `CompletedFreesStorage`, `SelfStateMatchesPhase`, `CompletedIsTerminal`,
  and `EventuallyCompleted`. 332 distinct states (depth 13), all 12 probes
  reached; no property violated.
  Pinned to `src/join.rs` by
  `join::tests::join_transition_agrees_with_spec_on_every_pair` (all
  3 × 5 = 15 `(JoinPhase, JoinEvent)` pairs).
  The as-is model before this pass is
  [`asis/JoinAllFuturesAsIs.tla`](asis/JoinAllFuturesAsIs.tla) (466 distinct
  states, depth 15, all 5 probes reached), which reports:
  - `JoinAllSumNoDoubleCompletion`: `JoinAllSum` had no `Running | Completed`
    state; re-polling after `Poll::Ready` saw all `None` slots and silently
    returned `Poll::Ready(self.total)` a second time. Reproduced by
    `context::join_all_sum_tests::join_all_sum_repoll_after_completion_panics`.
  - `JoinAllSumPanicDropsSiblings` & `NoRepollPanickedChild`: `JoinAllSum`
    polled `self.futs` in place without moving it out first, so a caught
    panic left sibling `DispatchFuture` / `DispatchGuard` instances alive
    during unwind and a re-poll re-polled the panicked child. Reproduced by
    `context::join_all_sum_tests::join_all_sum_caught_panic_drops_sibling_and_traps_repoll`
    and `join_all_sum_caught_panic_via_request_scope_drops_sibling_loader_guard`.
  - `JoinAllSumNoTotalOverflow`: `JoinAllSum` used unchecked `this.total += n`
    instead of `saturating_add`. Reproduced by
    `context::join_all_sum_tests::join_all_sum_saturates_total_without_overflow`.
  - `JoinAllPanicDropsSiblings`, `NoRepollPanickedChild`, and
    `CompletedFreesStorage`: `JoinAll` polled `self.slots` in place (leaking
    sibling pending futures and already-resolved `Slot::Ready` values on
    caught panic and re-polling panicked children on re-poll) and replaced
    completed slots with `Slot::Taken` in place instead of freeing the `Vec`.
    Reproduced by
    `entity::join_all_tests::join_all_caught_panic_drops_sibling_pending_future_and_traps_repoll`
    and `join_all_caught_panic_drops_already_resolved_values_immediately`.
- [`SubscriptionScope.tla`](SubscriptionScope.tla) models the dataloader
  scopes of `Server::subscribe` (`execution_request` and `EventLoaders`,
  `src/server.rs` and `src/subscription.rs`) composed with `artemis-core`'s
  response stream and `artemis-dataloader`'s abort-on-last-drop: two
  subscriptions interleaved on one task, two events each; the server with or
  without loaders, the request with or without extensions (PR #28's fast
  path); the subscribe resolver loading on the subscription's registry; the
  source awaiting a load through a loader taken from the subscribe `Ctx`;
  each event loading through `Ctx::loader` (from its cache or in a wave);
  a stream dropped at any point, mid-wave included. It checks that no event
  reads a cache entry another event or the subscription wrote
  (`NoCacheAcrossEvents`), that every event gets a registry no other event
  or subscription used (`FreshEventRegistries`), that nothing is queued or in
  flight on a dropped registry (`NoWorkOnDroppedRegistries`: the per-event
  form of PR #12's dropped-loader property), that a dropped stream holds no
  registry and an event's registry lives only while it executes, that the
  source's loads resolve (`SourceLoadsResolve`) and that subscriptions
  finish. Since PR #57 a subscription on a server without loaders gets no
  scope at all; its extensions go into the request data as
  `RequestExtensions`. The model follows that rule and checks that
  `Ctx::request_extensions` sees the request's extensions in the subscribe
  resolver and in every event, with or without loaders (`ExtensionsVisible`:
  the per-event scope copies them from the subscription's), and that no
  registry is built for extensions alone (`NoScopeWithoutLoaders`).
  106,508 distinct states. With `DrivesSource = FALSE`
  ([`asis/SubscriptionScopeAsIs.cfg`](asis/SubscriptionScopeAsIs.cfg), the
  code before this pass) it violates `SourceLoadsResolve` and
  `SubscriptionsFinish`: bug S-1 of `artemis-core/spec/README.md`,
  reproduced by `tests/subscription_states.rs`
  (`a_source_awaiting_the_subscriptions_loader_is_dispatched`); the
  per-event scoping found no bug. `dropping_mid_wave_cancels_the_events_batch`
  pins the drop-mid-wave case.
- [`asis/BuildAsIs.tla`](asis/BuildAsIs.tla) models `build` before its state
  was made explicit (`read_errors`, `syntax_ok`, `schema_known`,
  `index.federation_detected`, `federated`, `transform_ok`, `metadata` and
  the `built` option), kept as evidence. It reports:
  - `NoNoiseOnIncompleteSdl` (S-1): a read error did not make the schema
    unknown (`schema_known = syntax_ok && !docs.is_empty()`), so with an
    unreadable `sdl_path` the registrations were checked, and the schema
    built, against the other sources: `UNKNOWN_TYPE` for types in the
    unread file, `INVALID_SCHEMA` for references to them, `UNKNOWN_DIRECTIVE`
    for directives it declares.
  - `FederationDisabledIsTrue` (S-2): in `Auto` mode federation was decided
    from the sources that parsed, so a syntax error in the source that links
    federation turned entity resolvers into `FEDERATION_DISABLED`.
  - `UnknownDirectiveIsTrue` (S-3): built-in directives were only known
    from the built schema, so a wiring for `@deprecated` was reported unknown
    whenever the schema failed to build for another reason.
  - `ServesWhatTheSdlIs` (S-4): detection only recognised a federation link
    applied as `@link`, so a federation v2 subgraph whose link spec is
    renamed (`as: "lk"`, federation linked with `@lk`) built as a plain
    schema without `_service` / `_entities` (or failed with a misleading
    `FEDERATION_DISABLED` when it had entity resolvers).
  - `EntityLoaderVerified` (S-5): `entity_loader_named` was checked by
    loader name only, so a loader registered under that name with other
    types passed startup and every `_entities` call for the type failed
    with "Internal server error".

  All five are reproduced by `tests/implicit_states.rs`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.11 -continue crates/artemis-server/spec/Build.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/BuildSubscriptions.cfg \
  crates/artemis-server/spec/Build.tla | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/RequestScope.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/asis/RequestScopeAsIs.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.22 -continue crates/artemis-server/spec/JoinAllFutures.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.22 -continue crates/artemis-server/spec/asis/JoinAllFuturesAsIs.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/Pipeline.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/asis/PipelineAsIs.cfg \
  crates/artemis-server/spec/Pipeline.tla | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/asis/PipelineRequestHooksAsIs.cfg \
  crates/artemis-server/spec/Pipeline.tla | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/SubscriptionScope.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/asis/SubscriptionScopeAsIs.cfg \
  crates/artemis-server/spec/SubscriptionScope.tla | grep "violated" | sort | uniq -c
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all 13 probes in
`Build.cfg`, all 11 in `BuildSubscriptions.cfg`, all 12 in `RequestScope.cfg`,
all 12 in `JoinAllFutures.cfg`, all 16 in
`Pipeline.cfg` and all 8 in `SubscriptionScope.cfg` must appear; the as-is configuration of `SubscriptionScope` stops at its
temporal violation, so it lists fewer). Any other name in
the list is a bug in the code or in the model; drop the `grep` to see its
shortest counterexample trace. A temporal violation prints `Temporal property
... was violated`. `asis/BuildAsIs.tla` is expected to list
`NoNoiseOnIncompleteSdl`, `FederationDisabledIsTrue`, `UnknownDirectiveIsTrue`,
`ServesWhatTheSdlIs` and `EntityLoaderVerified`; `asis/RequestScopeAsIs.tla`
is expected to list `SpareScopeAlwaysUnused`, `NoCrossServerOrRequestBleed`,
`NoScopePoisoning` and `NoTlsTeardownPanic` (and all 5 probes);
`asis/JoinAllFuturesAsIs.tla` is expected to list
`JoinAllSumNoDoubleCompletion`, `JoinAllSumPanicDropsSiblings`,
`JoinAllSumNoTotalOverflow`, `JoinAllPanicDropsSiblings`,
`NoRepollPanickedChild`, and `CompletedFreesStorage` (and all 5 probes);
`asis/PipelineAsIs.cfg`
and `asis/PipelineRequestHooksAsIs.cfg` list `QuerylessNotMisanswered` and
`HandlesPersistedIsTrue`. `Build.tla` takes two to four minutes (124,416
distinct states: every combination of inputs including incremental-delivery
built-in directive wirings times six build steps, with the subscription
registered correctly); `asis/BuildAsIs.tla` takes one to three minutes (82,944
distinct states). `BuildSubscriptions.cfg` holds the entity and wiring
inputs to two and one cases and varies the subscription registration over
all five cases (51,840 distinct states, under a minute); every input at once
does not finish in 30 minutes. `RequestScope.tla` takes ~1 second (4,224
distinct states; `asis/RequestScopeAsIs.tla` 3,700 distinct states),
`JoinAllFutures.tla` takes <1 second (332 distinct states;
`asis/JoinAllFuturesAsIs.tla` 466 distinct states), `Pipeline.tla` seconds (5,366) and
`SubscriptionScope.tla` explores 106,508 in about a minute.

## Rerun when

- `Pipeline.tla`: `decide_persisted`, `assemble` or a `Pipeline` query in
  `src/pipeline.rs` changes; `build` installs an instrumentation, or changes
  their order; `Server::execute`'s handling of `ServerPersistedResolution`
  changes, or `subscribe` / `execute_incremental` get a route of their own;
  `artemis-core`'s `__resolve_for_server` or `decide_parts` changes what
  they return for a kind of request; a transport starts deciding on
  another pipeline query; an instrumentation's `supplies_documents`
  changes.

- `Build.tla`: `transition`, `decide_federation` or a `Stage` query in
  `src/lifecycle.rs` changes, or a stage or event is added; `build` gains a
  step, or a check starts or stops depending on the stage; federation
  detection (`SchemaIndex`, `is_federation_link`, `has_key` in `src/sdl.rs`)
  changes; a registration kind gains a schema-dependent check; or
  `artemis-core` declares a new built-in directive (`builtin_directives` /
  `BUILTIN_DIRECTIVES` / `BUILTIN_DIRECTIVES_INCREMENTAL`, pinned by
  `lifecycle::tests::builtin_directives_match_core`).
- `Build.tla` also: a subscription diagnostic is added, or its gating on the
  stage changes.
- `SubscriptionScope.tla`: `Server::subscribe`, `execution_request`,
  `EventLoaders`, `EventScope` use in `artemis-core`'s `execute_event`, the
  response stream's `NextEvent`, or what a `RequestScope` holds change.
- `RequestScope.tla`: `decide_storage`, `transition_owner`, `decide_recycle`,
  `decide_lookup`, `ScopeOwner`, `ScopeGuard`, `acquire_scope`,
  `recycle_scope`, `run_scoped`, or `ServerId` in `src/scope.rs` change;
  `loader_at` in `src/context.rs`, `Server::execute` / `execution_request_with`
  in `src/server.rs`, or `EventLoaders` in `src/subscription.rs` change; a new
  writer touches `SCOPE_TLS`; or `artemis-core`'s `DispatchDriver` /
  `artemis-dataloader`'s drop behaviour change (rerun their own specs too).
- `JoinAllFutures.tla`: `join_transition`, `JoinPhase`, `JoinEvent`, or
  `JoinAction` in `src/join.rs` change; `JoinAllSum` or `RequestScope::dispatch`
  in `src/context.rs` change; `JoinAll`, `Slot`, `EntityAsyncFn`,
  `EntityTryAsyncFn`, or `BorrowingEntityAsyncFn` in `src/entity.rs` change.

## What they do not cover

- `Pipeline.tla` abstracts `artemis-core`'s persisted decision to the kind
  of answer it gives (it does not model hashes, manifest contents, APQ
  eviction or the order of checks inside `decide_parts`) and the caller's
  instrumentations to four cases. That the two routes give the same
  response and cache statistics for each concrete kind of request is
  checked by `tests/pipeline_states.rs`, for the five persisted
  configurations and one script, not exhaustively. Whether a caller's
  hook supplies documents is what its `supplies_documents` says; the
  model trusts it (a hook that resolves requests without saying so gets
  `PERSISTED_QUERY_NOT_SUPPORTED` from the transports). Federated tracing on a server that is not a
  federation subgraph is accepted and works (a trace is returned when
  requested); the model does not distinguish it.

- `Build.tla` uses one registration of each schema-dependent kind over two
  sources. Duplicate registrations, the per-kind target checks (unknown
  field, wrong type kind, reserved fields, required resolvers, scalars) and
  diagnostic wording are covered by `tests/verification.rs`; the model
  checks *when* they run. It does not model `@external` under a renamed
  import when the federation transform fails (`Unlinked`): the required-
  resolver check then falls back to the name `external`.
- In a subgraph that did not build (`Unlinked`, `Rejected { federated: true }`)
  wirings are not checked against the schema's directives, since its linked
  directives are unknown: an undeclared wiring is reported once the other
  problems are fixed.
- `RequestScope.tla` bounds the world to two requests, two servers (`S1`, `S2`),
  two heap `RequestScope` objects, one thread-local stack, and one concurrent
  worker thread cloning Request 1's `Arc<RequestScope>`. It does not model
  batch wave dispatch interleavings inside `artemis-core` (`DispatchDriver.tla`,
  `Publisher.tla`, and `IncrementalDispatch.tla` cover those) or weak-memory
  reordering directly (the Rust code relies on `Arc::get_mut`'s Acquire fence
  before reading `OnceLock::get_mut()`). Calling `artemis_core::execute`
  directly on the *same* server (`S1`) while `S1`'s `Server::execute` is active
  on the same thread shares `S1`'s `ServerId` and is outside the `Server::execute`
  entry point.
- `JoinAllFutures.tla` bounds the batch to two slots (also checked at three
  slots), `MaxSpuriousWakes = 1`, and `MaxRepolls = 1` (also checked at 2 each).
  It abstracts `JoinAllSum`'s `usize` count arithmetic to `{"0", "1", "MAX"}`
  and `JoinAll`'s per-slot result payload to `Slot::Ready` presence (whether
  the value is dropped on unwind or consumed on completion). Internal
  `DataLoader::dispatch` wave loops and `DispatchGuard` abort semantics are
  covered by `artemis-dataloader/spec/WaveDispatch.tla` and `BatchWaiters.tla`.
- `SubscriptionScope.tla` abstracts an event's execution to "loads one key
  through its own registry, from cache or in a wave" and the source to one
  load before each event; waves are atomic (the driver is
  `DispatchDriver.tla`'s, the stream's lifecycle `SubscriptionStream.tla`'s).
  A loader kept from the subscribe-time scope and awaited inside an event's
  execution (not in the source) is still `RequestScope.tla`'s accepted
  `ProbeForeignLoaderStuck`: the event's driver dispatches only the event's
  registry.
  Since PR #34 registries are created lazily (on the first `Ctx::loader`),
  an event run on artemis-core's compiled plan (a resolver-free selection)
  gets no event scope at all (`EventScope::resolver_only`), and the
  subscription's scope is dropped as the stream's dispatcher when no loader
  was taken from it (`BatchDispatcher::is_active`). The model still creates
  a registry per event and per subscription: that over-approximates (a
  registry nobody loads from changes no property), and the source can only
  load through a loader taken during the subscribe step, which activates
  the scope (`tests/subscription_plan_equivalence.rs`
  `source_loads_are_dispatched_on_both_paths`).
- Not modelled because they hold no state: the error-mapping pipeline
  (`ErrorPolicy::map` is a pure fold over the cause chain: `FieldError` /
  `GraphQLError`, then mappers in registration order, per error from the
  outermost; the hook runs only for unmapped errors; the error's own
  extensions override the mapped ones; covered by `error::tests` and
  `tests/errors.rs`), scalar coercion (`FnScalar` maps errors through the
  same policy), and directive application (a fold: field-level applications
  wrap first, then object-level ones, in document order; covered by
  `tests/scalars_directives.rs`).
