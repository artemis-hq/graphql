# Model-checked state machines

TLA+ specifications for the state machines in `artemis-server`.

- [`Build.tla`](Build.tla) models `ServerBuilder::build` (`src/builder/build.rs`).
  The build's state is one `Stage` (`src/lifecycle.rs`): `Loading`, then
  `Incomplete(federation)` (a source unreadable or with a syntax error, none
  added, or a conflicting `transformed_subgraph` input; terminal), `Plain` /
  `Subgraph` once every SDL source parsed, or `Linked` directly via
  `PreTransformed` when `ServerBuilder::transformed_subgraph` is supplied;
  a subgraph goes to `Linked` or `Unlinked` (terminal) through the
  federation transform; `Plain` and `Linked` end `Built` or `Rejected`.
  Once built, `wire_schema` / `try_wire_schema` callbacks run against the
  built schema (`WireSchema`) before held missing-registration diagnostics
  are finalized and before directive wirings (`Wire`) run. It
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
  Built-in directive lists are pinned by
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
  `handles_persisted_requests` and `has_federated_tracing` are queries
  on it (every route moves the request's `extensions` into the
  `ExecutionRequest`, so there is no `copies_extensions` to model). The persisted-operations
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
  5,366 distinct states, all 16 probes reached.
  `tests/persisted_and_cache/pipeline_states.rs` runs `RoutesAgree` on the real server: every
  persisted configuration, with and without the document cache, answers a
  script of 21 requests (every resolution, registrations, warm and cold
  manifest entries, depth rejections, a subscription) the same way on both
  routes and leaves the caches with the same statistics; and
  `Ctx::request_extensions` sees the same map on every route and entry
  point, with and without loaders. Regression tests for P-1 and P-3 live in
  `tests/persisted_and_cache/pipeline_states.rs` and
  `crates/artemis-opentelemetry/tests/suite/persisted_requests.rs`.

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
    on both slots. Only on a server-scope miss (loader not registered on
    `ServerBuilder`, or `loader_at` returning `None`) do `loader_of` /
    `named_loader_of` fall back to the request's own `RequestData` for an
    attached `Request::loader_registry` (which never enters `SCOPE_TLS` and is
    paired with `LoaderRegistryDispatcher` via `CompositeDispatcher.tla`).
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
  Regression tests for RS-1
  through RS-4 live in `context::scope_bug_tests` and
  `tests/core_features/request_scope_states.rs`.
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
  Regression tests live in `context::join_all_sum_tests` and
  `entity::join_all_tests`.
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
  scope at all. The model checks that no registry is built for extensions
  alone (`NoScopeWithoutLoaders`) and that `Ctx::request_extensions` sees
  the request's extensions in the subscribe resolver and in every event,
  with or without loaders (`ExtensionsVisible`). Its `ext` variable still
  models where they used to be stored (a `RequestScope` or a
  `RequestExtensions` data entry); since B11 neither holds them:
  `Ctx::request_extensions` reads `ResolveContext::extensions`, the
  `ExecutionRequest`'s own (hook-rewritten) map, which the subscribe
  resolver and every event execution borrow, so `ExtensionsVisible` holds
  by construction.
  106,508 distinct states. Regression tests live in
  `tests/streaming_and_lifecycle/subscription_states.rs`
  (`dropping_mid_wave_cancels_the_events_batch`).
- [`CompositeDispatcher.tla`](CompositeDispatcher.tla) models
  `CompositeDispatchFuture` (`src/composite.rs`), one wave over two
  dispatchers: the server's `RequestScope` and the one attached with
  `Request::dispatcher` / `Request::loader_registry`, or two attached ones.
  `composite_transition` (`Transition`) moves `BothPending` through
  `FirstPending` or `SecondPending` to `Done`; the active state is moved out
  before a child is polled, so a panic or a drop leaves `Done`, which owns no
  child, and polling `Done` traps. It checks `DoneOwnsNoFutures`,
  `SinglePendingMatchesPhase` and `NeverRepollsFinishedChild`; an undefined
  transition fails `TypeOK`. 5 distinct states, all 3 probes reached; no
  property violated. Regression tests live in `composite::tests` and
  `tests/core_features/composite_dispatcher.rs`.
- [`SdlIndex.tla`](SdlIndex.tla) models `SchemaIndex` root-operation
  resolution and type/extension kind handling (`src/sdl.rs`: `RootState`,
  `RootEvent`, `ExtRoot`, `ExplicitRoot`, `PrimaryRootSlot`, `RootSlot`,
  `PrimaryRoot`, `ResolvedRoot`, `RootLookup`, `SchemaIndexBuilder`,
  `entry_if_kind`) and its callers in `src/builder/verify.rs`. Root resolution
  used to be `explicit_roots: bool` + `roots: [Option<StrSpan>; 3]`, where
  `extend schema { mutation: CustomM }` flipped `explicit_roots = true` and
  suppressed the implicit `Query` default, explicit roots naming missing or
  non-Object types were exposed as valid roots, duplicate root bindings
  silently applied last-write-wins, and `add_extension` / `add_type` could
  leak fields or `implements` across kind mismatches. `RootState` is now a
  2-state machine (`Implicit { declared: [ExtRoot; 3] }`,
  `Explicit { declared: [ExplicitRoot; 3] }`) driven by `RootState::transition`
  (`schema { ... }` takes precedence over `extend schema { ... }` in every
  document order, matching `artemis-core`, and first-wins holds within each
  source) and consumed by `RootState::finish` to produce `[RootSlot; 3]`
  (`Unset`, `Valid(usize)`, `Missing(StrSpan)`, `NotObject { name, kind }`,
  `Duplicate { first: PrimaryRootSlot, duplicate: StrSpan }`), while
  `SchemaIndexBuilder` pre-scans `TypeDefinition` kinds into `def_kinds`
  before indexing definitions and extensions in document order via
  `entry_if_kind` (preserving document field order for matching extensions
  while rejecting mismatched extensions even when they precede the
  definition). It checks `ImplicitHasNoSchemaBinding`, `NoMissingRoot`,
  `ResolvedRootIsObject`, `MissingDeclaredRootClassified`,
  `NonObjectDeclaredRootClassified`, `NonObjectDefaultIsUnset`,
  `ExplicitSchemaIgnoresDefaults`, `ImplicitQueryPreserved`,
  `SchemaExtensionRootPreserved`, `SharedRootRecognizedForBothOps`,
  `DefinitionDecidesKind`, `NoMismatchedExtensionLeak`,
  `ExtensionOnlyTypeIsIndexed`, `DuplicateSchemaQueryFirstWins`,
  `DuplicateExtMutClassified`, and `RepeatedSchemaIgnored` (like
  `artemis-core`, roots of every `schema { ... }` after the first never bind).
  15,099 distinct states (depth 9), all 20 probes reached; no property
  violated. Pinned by
  `sdl::tests::root_state_transition_table_agrees_with_model`,
  `sdl::tests::root_state_classifies_every_non_object_kind`,
  `sdl::tests::sdl_index_duplicate_roots_keep_first_wins_and_record_duplicate`,
  `sdl::tests::sdl_index_order_independence_agrees_with_model`,
  `sdl::tests::sdl_index_definition_wins_over_earlier_mismatched_extension`,
  and `tests/core_features/sdl_index_states.rs`.

Historical pre-refactor models are preserved in git history. Regression tests
for the original `Build` violations live in
`tests/core_features/implicit_states.rs`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.11 -continue crates/artemis-server/spec/Build.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/BuildSubscriptions.cfg \
  crates/artemis-server/spec/Build.tla | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue \
  -config crates/artemis-server/spec/BuildWireSchema.cfg \
  crates/artemis-server/spec/Build.tla | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/RequestScope.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.22 -continue crates/artemis-server/spec/JoinAllFutures.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.22 -continue crates/artemis-server/spec/CompositeDispatcher.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/Pipeline.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-server/spec/SubscriptionScope.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.36 -continue crates/artemis-server/spec/SdlIndex.tla \
  | grep "violated" | sort | uniq -c
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all 13 probes in
`Build.cfg`, all 11 in `BuildSubscriptions.cfg`, all 8 in
`BuildWireSchema.cfg`, all 12 in `RequestScope.cfg`,
all 12 in `JoinAllFutures.cfg`, all 3 in `CompositeDispatcher.cfg`, all 16 in
`Pipeline.cfg`, all 8 in `SubscriptionScope.cfg` and all 20 in `SdlIndex.cfg`
must appear). Any other name in
the list is a bug in the code or in the model; drop the `grep` to see its
shortest counterexample trace. A temporal violation prints `Temporal property
... was violated`. `Build.tla` takes two to five minutes (145,152
distinct states: every combination of inputs including incremental-delivery
built-in directive wirings times seven build steps, with the subscription
registered correctly). `BuildSubscriptions.cfg` holds the entity and wiring
inputs to two and one cases and varies the subscription registration over
all five cases (60,480 distinct states, under a minute); every input at once
does not finish in 30 minutes. `BuildWireSchema.cfg` varies the
`transformed_subgraph` input and the `wire_schema` callback (149,184 distinct
states, under a minute). `RequestScope.tla` takes ~1 second (4,224
distinct states), `JoinAllFutures.tla` takes <1 second (332 distinct states),
`Pipeline.tla` seconds (5,366), `SubscriptionScope.tla` explores 106,508 in
about a minute and `SdlIndex.tla` explores 15,099 in ~60 seconds.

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
- `CompositeDispatcher.tla`: `composite_transition`, `CompositePhase`,
  `CompositeEvent`, `CompositeAction` or `CompositeDispatchFuture` in
  `src/composite.rs` change.
- `SdlIndex.tla`: `RootState`, `RootEvent`, `RootSlot`, `ResolvedRoot`,
  `RootLookup`, `SchemaIndexBuilder`, `entry_if_kind`, `add_type`,
  `add_extension`, `resolve_root`, `root`, or `is_root` in `src/sdl.rs`
  change; or `Verifier::resolve_target`, `check_root_target`, `check_field`,
  `check_field_kind`, `check_subscription_root`, or `check_required` in
  `src/builder/verify.rs` change how they interpret root slots.

## What they do not cover

- `Pipeline.tla` abstracts `artemis-core`'s persisted decision to the kind
  of answer it gives (it does not model hashes, manifest contents, APQ
  eviction or the order of checks inside `decide_parts`) and the caller's
  instrumentations to four cases. That the two routes give the same
  response and cache statistics for each concrete kind of request is
  checked by `tests/persisted_and_cache/pipeline_states.rs`, for the five persisted
  configurations and one script, not exhaustively. Whether a caller's
  hook supplies documents is what its `supplies_documents` says; the
  model trusts it (a hook that resolves requests without saying so gets
  `PERSISTED_QUERY_NOT_SUPPORTED` from the transports). Federated tracing on a server that is not a
  federation subgraph is accepted and works (a trace is returned when
  requested); the model does not distinguish it.

- `Build.tla` uses one registration of each schema-dependent kind over two
  sources. Duplicate registrations, the per-kind target checks (unknown
  field, wrong type kind, reserved fields, required resolvers, scalars) and
  diagnostic wording are covered by `tests/core_features/verification.rs`; the model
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
  the scope (`tests/streaming_and_lifecycle/subscription_plan_equivalence.rs`
  `source_loads_are_dispatched_on_both_paths`).
- `SubscriptionScope.tla` does not model a dispatcher attached to the request:
  `EventLoaders` hands the same one to every event, so its caches outlive an
  event by design (`NoCacheAcrossEvents` is about the server's own loaders).
  That events keep it even if it was not `is_active` when the subscribe step
  returned is checked by `tests/core_features/composite_dispatcher.rs`.
- `CompositeDispatcher.tla` covers one wave. Which children a wave includes
  (`CompositeDispatcher::dispatch` skips an idle one) is decided by a
  `has_pending` read of each; keys queued after it are left to the next wave
  of `artemis-core`'s `DispatchDriver`, as with a single dispatcher.
- `SdlIndex.tla` abstracts type kinds to `{"None", "Object", "NonObject"}`,
  models one `schema` definition (binding `Query`), one `extend schema`
  (binding `Mutation`), optional duplicate root extensions (`extend schema {
  query: DupQ }` alongside `schema { query: ... }`, or a second `extend schema
  { mutation: DupM }`), and one type extension (`extend ... Mutation`).
  Per-kind classification of all five non-Object `Kind` variants, built-in
  scalars (`String`, etc.), same-block duplicate roots, triple-binding
  sequences, duplicate `SchemaDef` events, duplicate mismatched
  `TypeDefinition`s, and the open-addressed hash table path (`> INDEX_THRESHOLD`
  types) are covered by unit tests in `src/sdl.rs` and integration tests in
  `tests/core_features/sdl_index_states.rs`.
- Not modelled because they hold no state: the error-mapping pipeline
  (`ErrorPolicy::map` is a pure fold over the cause chain: `FieldError` /
  `GraphQLError`, then mappers in registration order, per error from the
  outermost; the hook and then the fallback mapper run only for unmapped
  errors; the error's own extensions override the mapped ones; the
  `transform_field_error` hooks run last, in registration order; covered by `error::tests` and
  `tests/core_features/errors.rs`), scalar coercion (`FnScalar` maps errors through the
  same policy), and directive application (a fold: field-level applications
  wrap first, then object-level ones, in document order; covered by
  `tests/core_features/scalars_directives.rs`).
