# Model-checked state machines

This directory holds TLA+ specifications for the explicit state machines in
`artemis-core`.

- [`WrappedField.tla`](WrappedField.tla) models the field-wrapper onion chain,
  deferred `on_field_end` (`FieldLayerStep`, `DeferredFieldEnds`),
  `NextField::resolve` / `NextField::resolve_with_parent` dispatch
  (`src/instrumentation/`, `src/instrumentation/runners.rs`), wrapped
  object/list execution (`ObjectResult`, `ResultSlot`, `ListFieldPath`,
  `WrappedListPhase` in `src/executor/wrapped.rs`), and cooperative
  cancellation across wrapped fields, wrapped lists, and abstract lists
  (`src/executor/complete.rs`). `NextFieldDispatch(rem, cbs, maySusp)` is the
  exact 8-triple decision table of `next_field_dispatch`, pinned by
  `instrumentation::runners::tests::next_field_dispatch_agrees_with_spec_on_every_triple`;
  `WrappedListTransition(p, ev)` is the exact 36-pair transition table of
  `wrapped_list_transition`, pinned by
  `executor::wrapped::tests::wrapped_list_transition_agrees_with_spec_on_every_pair`.
  `FieldLayerStep::{Ready, Pending}` makes `(Ready, Some(DeferredFieldEnds))`
  unrepresentable, `ObjectResult::{Building, BuildingKeyed, Bubbled}` + `ResultSlot::{Active,
  Discarded}` replace the `DISCARDED_SLOT = usize::MAX` sentinel, and
  `ListFieldPath::{FirstSync, TailFlat}` replaces the `first_sync_path =
  usize::MAX` sentinel. It checks no leaked inner `on_field_start` on unpolled
  `NextField::resolve` futures (`NoUnpolledInnerStartLeak`), zero wrapper/hook/resolver
  work once cooperatively cancelled (`NoWorkWhenCancelled`), transition validity
  (`NoInvalidTransition`), outer/inner hook pairing (`OuterHooksPairedOnCompletion`,
  `InnerHooksMatchCallbacksWhenPolled`), synchronous completion on
  `EagerSyncLayer` (`EagerSyncEndsImmediately`), and lazy start on
  `LazyAsyncLayer`/`WithParent` (`LazyNeverStartsBeforePoll`). 175 distinct
  states (depth 10) with `MaxItems = 2`, `MaxFields = 2` (also checked at
  `MaxItems = 3`: 217 states, and `MaxFields = 3`: 217 states), all 15 probes
  reached. Regression tests live in `tests/hooks/wrapped_field_states.rs`.

- [`DispatchDriver.tla`](DispatchDriver.tla) models `DispatchDriver`,
  `ChainedDispatch`, and `JoinAll` (`src/dispatch.rs`) driven by an async
  runtime, concurrent sibling resolvers (mixing `DataLoader` waves and external
  I/O), a hostile `BatchDispatcher` (sync waves, async waves, chained follow-up
  waves, mixed empty + progressing passes, stalling 0-key waves, spurious
  wakeups), cooperative `Cancellation` across every timed entry point
  (`executor/mod.rs`, `incremental/publisher.rs`, and
  `subscription.rs:2260`), and caught-panic unwinding. `Transition(p, ev)` is
  the exact 28-pair transition table of `driver_transition`;
  `WaveTransition(p, ev)` is the exact 21-pair transition table of
  `wave_transition`.
  `ChainedStorage::{Primary, Chained, Done}` keeps the common unchained path
  allocation-free while making empty-active and done-with-futures states
  unrepresentable. It checks transition validity (`NoInvalidTransition`),
  frontier coalescing (`FrontierCoalesced`), no waves started after
  cancellation (`NoWaveStartedWhenCancelled`), no spurious `wake_by_ref()`
  yield after a progressing pass (`NoSpuriousYieldAfterProgress`), structural
  storage/phase alignment (`StoragePhaseConsistent`, `RemainingMatchesPending`),
  immediate disposal on caught unwind (`PanicLeavesDoneAndDisposed`), no lost
  wakeup (`NeverParkedWithoutWakeup`, with CD-1 accepted by design: when
  `cancelled = TRUE`, returning `Poll::Pending` hands off cleanly to the owning
  `TimeoutFuture`/`StreamTimeout` without aborting an in-flight batch into a
  live `LoadFuture`), and liveness (`EventuallyDone`). 2,211 distinct states
  (depth 25) with `Resolvers = {1, 2}`, `MaxEmptyWaves = 1`, all 9 probes
  reached. Regression tests live in `dispatch::tests` and
  `tests/limits_and_dispatch/chained_dispatch_states.rs`.
- [`DefaultCoercion.tla`](DefaultCoercion.tla) models the 3-state DFS
  topological default-value coercer (`DefaultCoercionState` +
  `resolve_input_field_default_by_idx` in `src/schema_builder/mod.rs`), verifying O(V + E)
  single-evaluation per field, exact circular-default rejection, and
  independence from unrelated `InputObject` definitions.
- [`FieldTiming.tla`](FieldTiming.tla) models one `FieldTimingInstrumentation`
  shared by concurrent executions (any interleaving of their hooks, plus
  cancellation). Each execution owns a session keyed by its `ExecutionId`;
  `Transition(p, ev)` is the exact table of `timing_transition` in
  `src/instrumentation/field_timing.rs` (8 `(TimingPhase, TimingEvent)` pairs).
  Regression tests live in `tests/hooks/field_timing_sessions.rs`.

- [`SubscriptionStream.tla`](SubscriptionStream.tla) models a subscription's
  response stream (`SourceEventMapper` wrapped in `ResponseStream`,
  `src/subscription.rs`) driven by an async runtime and a hostile
  environment: the producer queues up to `N` events then completes or fails;
  each event's execution finishes at once or later, and may panic; the source
  may await a load on the subscription's own dataloader before each event;
  the consumer polls when woken (or spuriously), abandons a pending `next()`
  (a lost `select!`), catches a panic and polls again, drops or closes the
  stream at any time. `Transition(p, e)` is `subscription_transition`
  (36 `(SubscriptionPhase, SubscriptionEvent)` pairs); every phase
  change of the model goes through it. It checks one response per source
  event in order (`InOrderExactlyOnce`), nothing lost at completion or error
  and the error response last and once (`NoneLost`), at most one event held
  by the stream (`AtMostOneEventHeld`: the source is not polled while an
  event executes), that a finished or dropped stream owns no source,
  execution, queued key or waker (`TerminalOwnsNothing`,
  `DroppedOwnsNothing`), that each event's execute hooks run once
  (`HooksBalanced`), fused polls (`FusedAfterTerminal`), that a poll that
  unwound leaves the stream finished (`UnwoundOwnsNothing`,
  `PollAfterPanicIsNone`), no response after the end
  (`NothingAfterTerminal`), and no lost wake-up: a pending `next()` is
  always answered (`NextResolves`). Since PR #34 a subscription whose
  selection is resolver-free and uninstrumented runs each event on a
  `CompiledSubPlan` inline in the poll that received it (`Inline` in the
  model: EventReceived and ResponseReady in one step, never pending, but
  able to panic); `InlineNeverExecuting` checks that `executing` is then
  never observable between polls, and every property above holds for both
  paths. The stream keeps the request's dispatcher only if
  `BatchDispatcher::is_active()` after the subscribe step, which the
  model's `srcLoads => hasDispatcher` still assumes (see the module
  comment). 4,632 distinct states with `N = 2` (also checked with `N = 3`:
  7,872). Regression tests live in `tests/subscriptions/subscription_states.rs`
  and `crates/artemis-server/tests/streaming_and_lifecycle/subscription_states.rs`.

- [`Publisher.tla`](Publisher.tla) models the incremental delivery
  publisher (`src/incremental/publisher.rs`): the graph of deferred
  fragments, deferred grouped field sets and streams, the payload loop
  (`publish`) and the consumer, under every order in which execution units
  finish, fail (null bubbling to a fragment's root, a stream item or
  source error) or are cancelled, and with the consumer dropping the stream
  at any point. The graph operations are recursive operators mirroring the
  Rust functions one to one; `RT(p, e)` is `record_transition`
  (`src/incremental/lifecycle.rs`). Six query shapes are chosen
  in `Init` (nested defers with the child listed first, sibling defers
  sharing a grouped field set, a stream inside two defers, a shared set at
  a deeper path, a stream inside a defer and a defer inside a stream, a
  stream orphaned by its parent's failure). It checks: every `pending` id
  announced once and before use (`AnnouncedOnce`, `AnnouncedBeforeUse`);
  one `completed` per id (`CompletedOnce`), for every announced id unless
  dropped (`EveryAnnouncedCompletes`); no `incremental` entry in a payload
  after its id's `completed` (`NoDataAfterCompleted`; in the same payload,
  shared data followed by a failure is allowed, as in graphql-js); every
  field delivered once (`DataOnce`, `NoGaps`); a parent before its children
  (`ParentFirst`); a failure reported on every fragment it hit
  (`FailureReported`); `hasNext: false` only on the last payload, which is
  not empty, and none after it (`HasNextLastOnly`, `EndedMeansLast`,
  `NoEmptyPayload`, `LastPayloadNotEmpty`); only live records run, and a
  cancelled or dropped one holds no task (`RunningAreLive`,
  `CancelledHoldsNothing`, `DroppedOwnsNothing`); no panic (`NoPanic`); and
  that the stream ends (`Terminates`). Re-derived for PR #42's inline
  paths (PR #43): `start_and_poll_task` starts a released unit and polls
  it once in the same poll, where resolver-free grouped field sets and
  synchronous stream batches finish without a future; the poll handles
  the running units' completions first, then the started ones in order,
  and an inline unit never enters `running`. That is the model's
  `StartAndPoll` (`ProbeFinishedWhenStarted` shows it happens).
  `Emitter::emit_with` changes the publisher phase and hands non-terminal
  (`hasNext: true`) payloads over under one lock (suspending on `YieldOnce`),
  while terminal payloads (`InitialComplete`, `LastPayload`) return from
  `publish`, close `OwnedRequestHooks` (`on_request_end`), and transition
  directly to `Completed` via `Emitter::finish_with` without `YieldOnce`
  (removing the `Draining` phase and `Taken` event): `IncrementalStream::poll_next`
  completes the publisher future and yields the terminal payload in the same
  poll, so dropping the stream right after `hasNext: false` (or an
  `InitialComplete` single payload) never fires `on_request_cancelled` or
  transitions to `Cancelled`. `PT(p, e)` is `publisher_transition`
  (30 `(PublisherPhase, PublisherEvent)` pairs; `record_transition` has 35
  `(RecordPhase, RecordEvent)` pairs);
  `PhaseAgrees`, `HookAgrees`, and `NoCancelAfterLastPayload` check the phase
  and `OwnedRequestHooks` against the loop (including a 7th `"single"`
  scenario for `InitialComplete` and `DropAfterDone` for dropping without
  polling `None`). The dense fragment table
  (`Vec<Option<Fragment>>` by discovery key, filled out of key order when
  a unit that recorded a fragment finishes after a later one) is keyed by
  name in the model and pinned by `tests/incremental/equivalence.rs`
  `fragments_recorded_out_of_key_order`. 77,092 distinct states (depth 55)
  with `MaxBatches = 2` (items per stream; 89,694 before `Draining` was
  removed), all 15 probes reached. Regression tests live in
  `tests/incremental/states.rs`.
- [`IncrementalDispatch.tla`](IncrementalDispatch.tla) models dataloader
  dispatch for incremental work: the `publish` loop, the request's
  `BatchDispatcher` driven by `DispatchDriver` (`drive(NextCompletions)`) and
  `ChainedDispatch::run` (top-of-loop resume path, including chained follow-up
  waves and cooperative `Cancellation`), a deferred grouped field set waiting
  on a load, and a stream whose next item may be ready at every poll, with a
  consumer that polls, holds a payload, or drops the stream. It checks that no
  wake-up is lost (`NoLostWakeup`), no wave starts once cancelled
  (`NoWaveStartedWhenCancelled`), and that the deferred load is dispatched and
  the unit delivered unless the stream is dropped or cancelled by timeout
  (`DeferredLoadResolves`). 733 distinct states (depth 27), all 7 probes
  reached. Regression tests live in
  `tests/limits_and_dispatch/dataloader_integration.rs`.

  Behaviour verified outside the models: `tests/incremental/states.rs::a_running_group_cancelled_by_failures_closes_its_hooks`
  (a running unit cancelled by failures has its future dropped at once and
  its execute hooks closed with `on_execute_cancelled`, exactly once per
  unit).

- [`HookClose.tla`](HookClose.tla) models the close half and ownership-handoff
  half of the wrapping hooks' pairing guarantee: one guard closing `N` open
  hooks in reverse order when the request finishes or is dropped, plus the
  streaming ownership handoff from `RequestHooks` -> `OwnedRequestHooks` ->
  `SourceEventMapper` / `IncrementalStream` across post-handoff user drops
  (unused `ExecutionRequest` fields), `BatchDispatcher::is_active` / inactive
  drop, and `Instrumentation::field_wrapper`, with any user step or close hook
  able to panic. Every guard (`RequestHooks`, `OwnedRequestHooks`,
  `ExecuteHooksRange`, `RequestStartGuard`, the `Respond` loops of
  `start_request_mut` / `start_request_ref`, the subscription's
  `finish_request` / `cancel_request` / `Subscription::drop`) goes through
  `close_transition` and `close_hooks` (`src/instrumentation/runners.rs`), and
  streaming handoffs go through `hook_owner_transition`, `RequestHookHandoff`,
  and `handoff_to_owned_hooks` (`src/stream_setup.rs`, `src/subscription.rs`,
  `src/incremental/mod.rs`). For `IncrementalStream`, `TransferToStream` moves
  the same `OwnedRequestHooks` into the publisher, so the Rust guard keeps
  closing as `OwnedGuard`. `Transition(p, ev)` is `close_transition` (16
  `(ClosePhase, CloseEvent)` pairs) and `OwnerTransition(o, ev)` is
  `hook_owner_transition` (12 `(HookOwnerPhase, HookOwnerEvent)` pairs, pinned
  by `instrumentation::runners::tests::hook_owner_transition_agrees_with_spec_on_every_pair`).
  It checks no invalid owner transitions (`NoInvalidOwnerTransition`), that
  open hooks are always owned by an armed RAII guard (`OpenAlwaysGuarded`),
  that each hook is closed at most once (`AtMostOneClose`) and, unless the
  process aborted on a double panic, exactly once (`ExactlyOneClose`), that a
  clean finish cancels nobody (`NoCancelOnCleanFinish`), that once a close
  panicked the rest are cancelled (`EndsThenCancels`) and that a guard's phase
  and owner end `Closed` (`ClosedWhenDone`). 108 distinct states (depth 11)
  with `N = 3`, `MaxPanics = 2`, all 8 probes reached. Regression tests live
  in `tests/hooks/hook_states.rs` and
  `tests/subscriptions/subscription_states.rs`.
- [`RequestEntry.tla`](RequestEntry.tla) models the start of a request on
  each entry path (`execute`, `execute_document`, `subscribe`,
  `execute_incremental`): two hooks, each with any phases, any outcome of
  `on_request_start` and optional request edits, then the branch chosen
  from the phases still active. `Branch(effective)` is `entry_branch`
  (`src/executor/mod.rs`). It
  checks that edits made in `on_request_start` (also by a hook that then
  returned `Skip`) reach the request that runs (`EditsApplied`), that a
  `Continue` hook is always closed by a guard (`ContinueIsGuarded`) and no
  guard is built without one (`GuardOnlyWhenActive`). 24,832 distinct
  states, all 4 probes reached. Regression tests live in
  `tests/hooks/hook_states.rs`.
- [`RequestInstrumentations.tla`](RequestInstrumentations.tla) models
  `ExecutionRequest`'s dual instrumentation storage (`pub instrumentations` and
  private `shared_instrumentations` in `src/executor/request.rs`) together with
  `PhaseMasks` bit-index alignment across every entry path (`execute`,
  `execute_document`, `subscribe` for both subscription and incremental
  operations, and `execute_incremental`) and `start_request_mut` /
  `start_request_ref` (`src/instrumentation/runners.rs`). `StorageTransition(p, ev)` is
  the exact transition table of `storage_transition`, pinned across all 24
  `(InstrumentationStoragePhase, InstrumentationStorageEvent)` pairs by
  `executor::tests::storage_transition_agrees_with_spec_on_every_pair`. It
  checks that no attached hook is ever dropped (`NoDroppedHooks`), no hook is
  ever invoked for an undeclared phase (`NoWrongSlotInvocation`), builder
  merges preserve canonical `[shared..., owned...]` order
  (`CanonicalOrderPreserved`), `subscribe`'s incremental path never passes
  non-zero `started` when `!has_active_request`
  (`NoStaleStartedWhenInactive`), panicking inside `start_request_mut` leaves
  `request`'s instrumentations intact (`StoragePreservedOnUnwind`), owned
  entries are never `Split` after entry (`NormalizedNeverSplit`), and the
  resolved slice locked in at entry equals registration order
  (`ResolvedEqualsExpected`). 2,028 distinct states, depth 7, all 12 probes
  reached. Regression tests live in `tests/hooks/request_instrumentations.rs`
  and `executor::tests`.
- [`ParseValidation.tla`](ParseValidation.tla) models parse-chain validation
  attribution (`ParseResult`, `ParseValidationState`, `ParseValidationPhase`,
  `ParseValidationEvent`, `ParseValidationAction`,
  `parse_validation_transition`, `NextParse::run`, and `run_parse_chain` in
  `src/instrumentation/`; `parse_request` and `prepare_operation_parts` in
  `src/executor/mod.rs`). `ValidationTransition(p, ev)` is the exact 12-row
  transition table of `parse_validation_transition`, pinned across every
  `(ParseValidationPhase, ParseValidationEvent)` pair by
  `instrumentation::context::tests::parse_validation_transition_agrees_with_spec_on_every_pair`.
  `ParseResult::{Parsed, Validated, Errors}` makes `(Err, validated: true)`
  unrepresentable at compile time, `NextParse::run` normalizes empty
  `ParseResult::Errors(vec![])` via `ParseResult::normalize_empty_errors`
  before `on_parse_end` and enclosing hooks observe it, and
  `ParseValidationState` carries `(by, Weak<ast::Document>)` only in its
  `Validated` variant (eliminating address-reuse ABA and detecting
  `Arc::make_mut` mutations on unique `Arc`s).
  It checks representation alignment (`StateMatchesPhase`,
  `ParseResultMatchesVariant`, `FinalFlagAgreesWithState`), built-in
  validation and fragment-cycle guard execution on unvalidated documents
  (`UnvalidatedRunsBuiltInValidation`, `UnvalidatedRunsCycleGuard`), absence of
  latched validation on `Errors` (`ErrorNeverLatchesValidated`), non-empty
  `Errors` after `NextParse::run` normalization (`ErrorResultAlwaysNonEmpty`),
  exact validator attribution across pass-through, swaps, downgrades, and error
  recovery (`AttributedValidatorExact`), and exact `needs_cached_validate`
  dispatch (`ValidationHookDispatchExact`). 534 distinct states, depth 9, all
  11 probes reached. Regression tests live in `tests/hooks/parse_validation.rs`.
- [`PersistedApq.tla`](PersistedApq.tla) models automatic persisted
  queries across requests: the APQ registry for one document, a
  `DocumentCache`, a caller's `DocumentOnly` validator, any instrumentation
  order (the server's and any order a caller of `artemis-core` may pass),
  any number of plain, registration and hash-only requests, and eviction of
  either cache at any time. It checks that the registry only holds a
  document that passed the built-in rules, the depth guard and every
  validator inner to `PersistedOperations` (`RegisteredIsValid`), that a
  hash-only request only runs a valid document (`HashOnlyServesValid`),
  and that a registration answered with data is found by the next
  hash-only request until evicted (`RegistrationSticks`). 197 distinct
  states, all 5 probes reached. Regression tests and fast-route vs hook-route
  agreement checks live in `tests/hooks/persisted_states.rs`.
- [`PersistedOperations.tla`](PersistedOperations.tla) models
  `PersistedOperations`'s explicit 5-variant `PersistedMode` enum, pure
  decision and lifecycle tables (`decide_request_plan`,
  `resolve_registration_plan`, `carried_decision_action`,
  `validate_stage_action`, `validate_commit_action`), `CarriedDecision` +
  `CarriedFingerprint` reuse across hostile outer `on_request_start`
  mutations, and deferred validation commit (`DeferredValidateCommits` in
  `src/persisted.rs` and `run_validate_chain` in
  `src/instrumentation/runners.rs`) across `TrustedRuntime::Manifest`
  `OnceLock` slots and bounded APQ caches. All five tables are mirrored
  row-for-row (80 + 20 + 8 + 12 + 6 = 126 rows), and `decide_request_plan`
  (80 rows) is exhaustively pinned by
  `persisted::state_machine_tests::decide_request_plan_agrees_with_spec_on_every_row`. It checks that `apq_not_supported` rejects
  `documentId` even when `query` is present
  (`NotSupportedRejectsDocIdWithQuery`), trusted manifest entries are never
  duplicated into APQ (`TrustedEntryNeverDuplicatedInApq`) and warm manifest
  registrations hit the manifest directly
  (`WarmManifestRegistrationHitsManifest`), manifest `OnceLock` slots and APQ
  entries are admitted only after the entire validate chain (including outer
  validators) and `max_depth` pass (`ManifestCacheOnlyWhenFullyValid`,
  `ApqOnlyWhenFullyValid`), `CarriedDecision` is never reused after outer hook
  mutations or by a different owner (`NoStaleCarriedDecision`), APQ cannot be
  poisoned under a mismatched hash (`NoApqCachePoisoning`), and strict
  allow-list mode never executes a query body (`AllowListRejectsQueryBody`).
  53,145 distinct states (depth 8) with `MaxRequests = 2`, all 9 probes
  reached. Regression tests live in `tests/hooks/persisted_states.rs`.
- [`DocumentCacheTable.tla`](DocumentCacheTable.tla) models `DocumentCache`
  (`ShardState`, `CacheStorage`, `ShardWriteGuard::commit_insert`,
  `sync_occupancy`, lock-free `DocumentCache::stats`, `notify_insert`, and
  `InsertNotifyGuard` in `src/cache.rs`) across two modes (`Table` and
  `StatsObserver`): the cache-level pre-shard gate (`CacheGate(m, fit)`, exact
  4-row table of `cache_insert_gate`), the explicit shard insert/update
  admission state machine (`InsertTransition(p, ev)`, exact 60-pair table of
  `insert_transition`), the two-step `on_evict` -> `on_insert` observer
  notification guard (`NotifyTransition(p, ev)`, exact 16-pair table of
  `notify_transition`, all three pinned by
  `cache::tests::notify_transition_agrees_with_spec_on_every_pair` and
  `cache::tests::cache_insert_gate_and_insert_transition_agree_with_spec_on_every_pair`),
  the open-addressing table that is also the CLOCK ring, its growth, cluster
  repair after a removal, single- and multi-victim CLOCK eviction (excluding
  a resident key during a weight-increasing update so it never self-evicts or
  gets lost on rejection), in-place update, TinyLFU admission (the sketch
  abstracted to any candidate frequency and ageing at any time), in-lock
  counters-before-occupancy release/acquire publication paired with lock-free
  `stats()` reads (`len` -> `bytes` -> `evictions` `Acquire`, then
  `insertions`), and strictly out-of-lock `DocumentCacheObserver` callbacks
  where `InsertNotifyGuard::drop` still invokes `on_insert` under
  `catch_unwind` if `on_evict` panics. It checks that every resident entry is
  reachable from its home slot (`Findable`), no key is resident twice
  (`NoDuplicates`), a probe always ends (`ProbingTerminates`), the table never
  grows past `2 * max_entries` (`NoSlotsBeyondCap`), `len` and `bytes` match
  the table (`LenAccurate`, `BytesAccurate`) and stay within the limits
  (`WithinBounds`), resident frequencies and the hand stay in range
  (`ResidentFreqPositive`, `HandInRing`), no transition hits `Invalid`
  (`NoInvalidTransition`), rejected updates preserve resident entries and
  occupancy (`RejectedUpdatePreservesResident`, `RejectedNeverSilentlyDrops`),
  disabled-cache rejection stats match the configured byte limit
  (`DisabledRejectionStatAccurate`), observer callbacks never run under a
  shard lock (`NoCallbackUnderLock`), secondary `on_insert` panics during
  `on_evict` unwind never double-panic abort (`NoDoublePanicAbort`), unlocked
  shards never expose stale counters (`PublishedMatchesWhenUnlocked`),
  lock-free `stats()` never observes `entries > insertions`,
  `evictions > insertions`, or post-eviction occupancy with `evictions == 0`
  (`NoTornEntriesGtInsertions`, `NoPostEvictionWithoutEvictCount`), and a
  panicking `on_evict` never drops `on_insert` or double-notifies
  (`NoSplitEvictInsertOnEvictPanic`, `NoDoubleInsertNotification`,
  `NotifyGuardTerminalWhenSettled`). 116,073 distinct states (depth 19) with
  three colliding keys (`Weights = {1, 2}`, `MaxEntries = 3`, `MaxBytes = 3`,
  `MaxFreq = 2`, `MaxStatsOps = 2`), all 18 probes reached; no violation.
  `StatsObserver` mode is one single-entry shard, one writer, one `stats()`
  call, and sequentially consistent steps; `remove` / `clear` racing `stats()`
  and the weak-memory `Release` / `Acquire` pairing itself are not modelled. The
  bound cannot tell a repair of only the first of several holes from the real
  one (or a weight-increasing resident update evicting two victims), so
  `cache::tests::multi_victim_eviction_keeps_every_resident_findable`,
  `cache::tests::resident_weight_increase_evicts_colder_victims_and_survives_cluster_relocation`,
  and `cache::tests::colliding_weight_varying_updates_never_lose_residents_on_rejection`
  check the same properties directly on `ShardState` (alongside the regression
  tests in `cache::tests`).
- [`LocalContextTree.tla`](LocalContextTree.tla) models `LocalContextUpdate`
  (`ExtendOne`, `ExtendMany`, `Replace`), `LocalContextTree` (`Scoped`,
  `List`), `ResolvedValue::with_update` / `replace_local` / `clear_local` /
  `wrap_update`, and `WithLocal::into_resolve_output` (`src/local_context.rs`,
  `artemis-server/src/local.rs`). `TransitionPlan(state, mode, updKind)` is
  the exact 24-row transition table of `tree_transition_plan`
  (`src/local_context.rs`), over all 24 `(TreeStateKind,
  TreeComposeMode, UpdateKind)` triples.
  `Option<LocalContextTree>` is modeled as a bimodule over the monoid
  `(Option<LocalContextUpdate>, compose_opt, None)`:
  `TreeComposeMode::OuterScope` is the left action (`eval(u · T, base, p) =
  eval(T, base.apply(u), p)`, used by `WithLocal::into_resolve_output` and
  `LocalContextTree::wrap` / `compose_outer`) and
  `TreeComposeMode::ApplyOnTop` is the right action (`eval(T · u, base, p) =
  eval(T, base, p).apply(u)`, used by `ResolvedValue::with_update` /
  `with_local` / `replace_local` / `clear_local`). It checks algebraic
  update laws (`UpdateAlgebraicLaws`, `UpdateComposeAssociative`),
  per-item clearing and replacement (`ClearLocalClearsItems`,
  `ReplaceLocalReplacesItems`), node- and item-level semantic agreement
  under arbitrary interleavings (`NodeSemanticsMatch`, `ItemSemanticsMatch`),
  and canonical representation (`TreeCanonical`: no empty or 1-entry
  `ExtendMany`, no empty or all-`None` `items`). 1,217 distinct states with
  `MaxSteps = 2` (18,967 at `MaxSteps = 3`), all 13 probes reached. Regression
  tests live in `tests/local_context/states.rs` and
  `crates/artemis-server/tests/core_features/local_context_states.rs`.
- [`StreamLocal.tla`](StreamLocal.tla) models `@stream` list splitting and
  batch continuation with `LocalContext` (`src/incremental/exec.rs`,
  `src/incremental/publisher.rs`). `SplitPlan(mode, prefix, tail)` is the exact
  12-row transition table of `stream_split_plan` and
  `BatchTransition(srcKind, ev)` is the exact 36-pair transition table of
  `stream_batch_transition` (`src/incremental/exec.rs`).
  `StreamRecord::source` is a non-optional `StreamSource` (`Empty | Sync |
  SyncScoped | Async`), and `BatchEnd::More(Box<StreamRecord>)` owns the live
  continuation so `Exhausted` and `Failed` drop the record and any `ItemStream`
  at the type level; `pull_sync_source`, `pull_async_ready`, and
  `finish_stream_batch` deduplicate batch extraction and error splitting across
  `start_stream_batch` (inline fast path) and `run_stream_batch_body`
  (compiled, delegated, and `item_spine` paths). It checks exact local-context
  equivalence with non-streamed `execute`
  (`DeliveredContextMatchesNonStreamed`), contiguous ordering
  (`DeliveredInOrderNoGaps`), `next_index` tracking
  (`NextIndexMatchesDelivered`), record/source ownership
  (`RecordOwnershipValid`, `NoInvalidBatchTransition`), terminal item count
  (`ExactTerminalCount`), and canonical representation
  (`CanonicalInitialLocals`, `CanonicalSyncSource`,
  `CanonicalBatchItemLocals`). 6,648 distinct states with `MaxItems = 2`, all 15
  probes reached. Regression tests live in `incremental::exec::tests` and
  `tests/local_context/stream.rs`.
- [`StreamBatchHandoff.tla`](StreamBatchHandoff.tla) models the single-owner
  handoff of `Box<StreamRecord>` and hook/response reconciliation across
  `run_execute_chain(...).await` in `run_stream_batch_instrumented`
  (`src/incremental/exec.rs`) and `Graph::stream_done`
  (`src/incremental/publisher.rs`). `HandoffTransition(p, ev)` is the exact
  66-pair transition table of `stream_batch_handoff_transition`, pinned by
  `incremental::exec::tests::stream_batch_handoff_transition_agrees_with_spec_on_every_pair`.
  A single `Mutex<StreamBatchHandoff>` (`Pending(Box<StreamRecord>) |
  Running(StreamSourceKind) | CompletedMore { record, records } |
  CompletedExhausted { stream_path, start_index, records } |
  CompletedFailed { stream_path, start_index, failed_at, records } | Collected`,
  with `Drop` driving `OuterDrop`) passes all non-dropped batch errors
  (including terminal `AsyncSourceError` and non-null item failures) through
  `ExecutionResponse::errors`, defers `record.next_index` advancement and
  `filter_reachable_records` re-filtering until post-hook `collect(response)`,
  and bundles delivered items, item errors, and reachable nested records into
  `StreamDone::delivered: Option<StreamDeliveredItems>` (whose `items` are
  `NonEmptyItems`) so empty-items delivery
  with dangling item errors or orphaned nested records is unrepresentable. It
  checks transition validity (`NoInvalidHandoffTransition`,
  `NoInvalidBatchTransition`), variant/payload alignment
  (`VariantPayloadMatchesPhase`), single-owner outer `StreamRecord` and nested
  `ItemStream` discipline (`RecordOwnershipExact`,
  `StreamDroppedWhenUnreachableOrAborted`), container-typed nested record
  reachability (`AllDeliveredRecordsReachable`, `DeliveredBundleConsistent`),
  zero dropped errors when `items` is empty (`NoDroppedErrors`), hook
  visibility of terminal batch errors (`HooksSeeTerminalErrors`), no failed body
  reported as a clean completion when hooks mask errors without paths
  (`MaskedFailureStillFails`), exact
  continuation `next_index` alignment (`NextIndexMatchesDelivered`), stream
  termination on non-list data (`NonListDataNeverContinues`), preservation of
  unmodified body outcomes (`UnmodifiedBodyPreservesOutcome`), and clean abort
  handling (`AbortedDeliversNoRecordsAndDropsSource`). 13,926 distinct states,
  depth 6, all 20 probes reached. Regression tests live in
  `tests/incremental/states.rs`.

- [`IncrementalExecuteHandoff.tla`](IncrementalExecuteHandoff.tla) models the
  single-owner handoff of `Vec<NewRecord>` and response/data reconciliation
  across `run_execute_chain(...).await` in `run_initial` and
  `run_group_instrumented` (`src/incremental/exec.rs`,
  `src/incremental/publisher.rs`). `HandoffTransition(p, ev)` is the exact
  28-pair transition table of `execute_handoff_transition`.
  `IncrementalExecuteHandoff` (`Pending | Running | Completed(Vec<NewRecord>) |
  Collected`, with `Drop` driving `OuterDrop`) replaces the raw
  `records_slot: Mutex<Vec<NewRecord>>` side-channel, `filter_reachable_records`
  / `record_reachable` re-filters records against the final `response.data`
  requiring `Value::Object` for `Fragment`/`Group` and `Value::List` for
  `Stream`, `collect_initial` clears the placeholder `response.incremental`
  marker placed for `on_execute_end`, and `GroupDone::data` is narrowed to
  `Option<OrderedMap<String, Value>>` so non-object settled group data is
  unrepresentable at the type level. It checks transition validity
  (`NoInvalidHandoffTransition`), variant/phase alignment
  (`VariantPayloadMatchesPhase`), no pending incremental work without Object
  initial data (`NoPendingWithoutObjectData`), exact `hasNext` alignment on
  initial responses (`InitialHasNextMatchesPending`), Object-only group
  settlement (`GroupSettleRequiresObjectData`), immediate dropping of
  unreachable/aborted `ItemStream`s (`StreamDroppedWhenUnreachableOrAborted`),
  container-typed record reachability (`AllDeliveredRecordsReachable`),
  preservation of unmodified body records (`UnmodifiedBodyPreservesRecords`),
  and empty records on short-circuit/cancel/unwind
  (`AbortedDeliversNoRecords`). 610 distinct states, depth 6, all 17 probes
  reached. Regression tests live in `tests/incremental/execute_handoff.rs`.

- [`SubscriptionEventLocal.tla`](SubscriptionEventLocal.tla) models the
  explicit per-event `LocalContext` routing state machine for subscriptions
  (`RootEventMode`, `EventTreeShape`, `EventLocalPlan`, `event_local_plan`,
  and `RoutedEventLocal::route` in `src/subscription.rs`, plus
  `RootFieldLocal::for_default_field` across all four depth-1 default-resolver
  sites in `src/executor/`: `AllDefault` / `AllDefaultWithTypename`,
  `HybridCustomAndDefault`, `execute_field_step`, and `WrappedFieldBase`).
  `RoutePlan(mode, shape)` is the exact 8-row transition table of
  `event_local_plan`, over every `(RootEventMode, EventTreeShape)` pair.
  It checks root-field instrumentation and `FieldWrapper` node-local
  consistency across `ScopedOnly` vs `ScopedList` (`RootHookSeesEventNodeLocal`,
  `RootWrapperOuterScopeConsistent`, `WrapperApplyOnTopAndClearExact`),
  absence of dead/unroutable `root_field_local` when a custom root field
  resolver is registered (`CustomResolverNoRootFieldLocal`), absence of
  `root_field_local` leaks to sibling or depth-2 same-name fields
  (`NoForeignRootFieldLeak`), canonical
  `root_field_local` representation (`RootFieldLocalCanonical`), exact child
  and list-item local contexts (`ChildAndItemsExact`), multi-event isolation
  (`NoCrossEventLeakage`), and zero extra `LocalContext` allocation on
  identity/list-only events (`NoUnusedAllocOnIdentity`). 1,034 distinct states
  with `MaxEvents = 2` (1,504 at `MaxEvents = 3`), all 11 probes reached.
  Regression tests live in `tests/local_context/subscription.rs`.
- [`ResolverRegistry.tla`](ResolverRegistry.tla) models `ResolverRegistry`
  field registration (`FieldEntry`, `FieldEntryKind`, `ResolverEntryEvent`,
  `resolver_entry_transition` in `src/resolver.rs`), per-request override
  precedence under `@stream` (`ResolvedLookup`, `resolve_stream_lookup` in
  `src/resolver.rs`, `TypeResolvers::resolve_for_stream` in `src/executor/path.rs`,
  and `incremental/exec.rs`), and `ServerBuilder::apply_wirings` wrapping a
  `ListStream` field (`crates/artemis-server/src/builder/`). Previously,
  `ResolverRegistry` stored `fields` and `list_streams` as two separate maps,
  and `incremental/exec.rs` looked up `list_stream` with
  `req.get_list_stream().or_else(|| schema.get_list_stream())` independently
  of `req.get_field()`. Both are now unified into a single
  `OrderedMap<String, OrderedMap<String, FieldEntry>>` map written exclusively
  through `insert_field_entry` (`EntryTransition`), with lookup routed through
  `resolve_stream_lookup` (`ResolveLookup`). Pinned to the code by
  `resolver::resolver_registry_state_tests::resolver_entry_transition_agrees_with_spec_on_every_pair`
  (all 3 × 2 pairs + live `ResolverRegistry` checks) and
  `resolve_stream_lookup_agrees_with_spec_on_every_triple` (all 3 × 3 × 2 = 18
  triples + live `TypeResolvers::resolve_for_stream` checks). 279 distinct
  states (`MaxSchemaSteps = 2`, `MaxReqSteps = 2`; 559 at bound 3), all 9
  probes reached. Regression tests live in
  `tests/incremental/resolver_registry.rs` and
  `crates/artemis-server/tests/core_features/implicit_states.rs`.
- [`CacheControl.tla`](CacheControl.tla) models `CacheControlInstrumentation`
  (`CacheControlPhase`, `CacheControlEvent`, `CacheControlAction`,
  `cache_control_transition`, `CacheControlSessions`, `HeaderMergePhase`,
  `HeaderMergeEvent`, `HeaderMergeAction`, `header_merge_transition`,
  `HeaderEmitAction`, `header_emit_decision`, `HintPhase`, `HintEvent`,
  `HintAction`, `hint_transition`, `HintEntry`, `record_dynamic_cache_hint`,
  and `record_entity_cache_hint_for` in `src/cache_control.rs`),
  execution-scoped `ResponseHeaderSink` `ExecutionId` routing
  (`src/headers.rs`, `src/resolver.rs`, `crates/artemis-federation/src/entity.rs`),
  and incremental execution unit signaling (`ExecutionInfo::is_incremental_followup`
  in `src/instrumentation/`, `run_initial_body` / `run_group_instrumented`
  / `run_stream_batch_instrumented` in `src/incremental/exec.rs`, and
  `PayloadBuilder::initial` in `src/incremental/wire.rs`). `SessionTransition`
  mirrors `cache_control_transition` across all 12 `(CacheControlPhase,
  CacheControlEvent)` pairs, `HeaderMergeTransition` mirrors
  `header_merge_transition` across all 6 `(HeaderMergePhase, HeaderMergeEvent)`
  pairs, `HeaderEmitDecision` mirrors `header_emit_decision` across all 12
  `(HeaderMergePhase, bool, bool)` triples, and `HintTransition` mirrors
  `hint_transition` across all 9 `(HintPhase, HintEvent)` pairs (pinned by
  `cache_control::tests::hint_transition_agrees_with_spec_on_every_pair`).
  Previously, `CacheControlState` stored one unkeyed `active: AtomicBool`
  (`Relaxed`) and one shared `Mutex<CacheControlTracker>` per request,
  `ResolveContext::set_cache_hint` and `record_entity_cache_hint` passed
  `exec_id = None` to `resolve_dynamic_target` (silently dropping security
  hints under concurrent overlap and contaminating an active query from an
  untracked execution sharing `RequestData`), post-`Applied` dynamic/entity
  writes mutated `entry.hint` without resetting `entry.usage` (dropped in
  `finish()`), `!has_custom_resolver` concrete/abstract fields recorded
  static policies eagerly or skipped `take_dynamic_hint` (breaking inner
  `FieldWrapper` overrides and emitting duplicate path hints), `run_initial`
  invoked `on_execute_end` before `PayloadBuilder::initial` set
  `response.incremental`, abstract `wrap_field` `.map(...)` wrote after
  `.await` without checking session liveness, and header merging inspected
  only `headers.get(...)` (entry 0). It checks per-`ExecutionId` session
  lifetime (`SessionIffRunning`), hint phase/payload alignment
  (`HintPhaseConsistent`), suppression of `Cache-Control` headers and
  `extensions.cacheControl` on incremental multi-payload initial and
  follow-up units (`NoHeaderOnIncrementalInitial`,
  `NoExtOnIncrementalUnits`), absence of cross-execution hint contamination
  (`NoForeignHints`, `UntrackedNeverContaminatesQuery`), preservation of
  security hints under concurrent overlap (`NoDroppedSecurityHint`),
  preservation of post-`Applied` outer-wrapper and entity hint writes
  (`PostApplyWriteNotLost`), inner `FieldWrapper` overrides on
  default-resolved fields without duplicate path hints
  (`InnerWrapperOverrideExact`, `NoDuplicatePathHints`), preservation of
  appended custom `Cache-Control` headers (`CustomHeaderNeverWiped`),
  restriction across all plugin-form entries (`MultiEntryRestrictsAll`),
  rejection of post-cancel abstract field completions
  (`NoPostCancelAbstractWrite`), and exact outcomes across single,
  `InitialComplete`, and concurrent query executions (`SingleResponseExact`,
  `InitialCompleteExact`, `ConcurrentQueriesExact`). 484 distinct states
  (depth 11), all 18 probes reached. Regression tests live in
  `cache_control::tests` and `tests/hooks/cache_control_states.rs`.
- [`ResponseHeaders.tla`](ResponseHeaders.tla) models `ResponseHeaders`,
  `ResponseHeaderSink`, and `ResponseHeadersHandle` (`HeaderValidity`,
  `HeaderWriteAction`, `header_entry_decision`, `SinkPhase`, `SinkEvent`,
  `SinkAction`, `sink_transition`, `SinkStorage` in `src/headers.rs`) together
  with `run_initial_body`'s header draining in `src/incremental/exec.rs`.
  `EntryDecision(op, valid)` mirrors `header_entry_decision` across all 4
  `(HeaderOp, HeaderValidity)` pairs and `SinkTransition(p, ev)` mirrors
  `sink_transition` across all 21 `(SinkPhase, SinkEvent)` pairs.
  It checks that invalid header names/values never enter `ResponseHeaders`
  (`NoInvalidEntriesStored`), an invalid `Set` never erases a prior valid
  header (`InvalidWriteNeverErasesValid`), draining or dropping a sink closes
  shared storage so outliving handles never accumulate orphaned headers
  (`NoOrphanedWritesAfterClose`, `ClosedStaysClosed`), `FinalPayload::InitialComplete`
  preserves resolver headers (`InitialCompletePreservesHeaders`) while
  multi-payload `InitialWithPending` drops them (`InitialPendingDropsHeaders`),
  invalid writes never allocate backing storage (`InvalidWriteDoesNotAllocate`),
  and backing storage matches `SinkPhase` (`StorageMatchesPhase`). 258 distinct
  states (depth 5) with `MaxOps = 2` (also checked with `MaxOps = 3`: 690
  distinct states, depth 6), all 9 probes reached. Regression tests live in
  `headers::tests` and `tests/hooks/response_headers_states.rs`.
- [`Timeout.tla`](Timeout.tla) models the three explicit cancellation, timeout,
  and built-in `std` timer lifecycles in `src/timeout.rs`: `CancelInner` +
  `CancelGuard` + `CancelledFuture` (`CancelPhase`, `CancelEvent`,
  `CancelAction`, `cancel_transition`), `TimeoutFuture` (`TimeoutPhase`,
  `TimeoutEvent`, `TimeoutAction`, `timeout_transition`, plus `CancelSlot` /
  `CancelHandoff`), and `StdSleep` + `StdTimerSlot` + `StdTimer`
  (`SleepPhase`, `SleepEvent`, `SleepAction`, `sleep_transition`).
  `CancelTransition` (6 pairs), `TimeoutTransition` (18 pairs), and
  `SleepTransition` (12 pairs) mirror those functions row by row. It checks
  monotonic `is_cancelled()` (`IsCancelledMonotonic`), that a disarmed guard
  never flips to cancelled after the old deadline (`DisarmedNotCancelled`),
  no lost deadline wakeup on `CancelledFuture` (`NoLostDeadlineWakeup`),
  bounded waiter storage with slot reuse and drop unregistration
  (`WaitersBoundedByLive`), unwind safety on `TimeoutFuture`
  (`PanicLeavesDoneAndDisposed`), no spurious cancel on normal `Ok(output)`
  (`NoCancelOnNormalOk`), preservation of cooperative timeout cancellation
  (`CooperativeTimeoutPreservesCancelled`), cancel-before-inner-drop ordering
  (`DropCancelsBeforeInnerDrop`), and zero leaked timer entries / wakers
  on `StdSleep` completion or drop (`ReadySleepHasNoEntry`,
  `DroppedSleepHasNoEntry`). 133 distinct states (depth 7) with
  `MaxWakerOps = 2` (also checked at `MaxWakerOps = 3`: 164 distinct states,
  depth 8), all 12 probes reached. Regression tests live in `timeout::tests`.
- [`TimerWorker.tla`](TimerWorker.tla) models the worker thread behind the
  built-in timer (`WorkerPhase`, `WorkerEvent`, `WorkerAction`,
  `worker_transition`, `StdTimer` in `src/timeout.rs`): the environment picks
  whether each spawn succeeds and which wakers panic. `WorkerTransition`
  (6 pairs) mirrors `worker_transition`, pinned by
  `timeout::tests::worker_transition_matches_the_spec_table`. It checks that the
  recorded phase never lies about the thread (`PhaseMatchesThread`), that a
  sleep which returned `Pending` has a live worker (`PendingHasWorker`), and
  that every armed sleep is woken unless dropped (`ArmedIsWoken`). 4,248 distinct states (depth 11)
  with three sleeps, all 4 probes reached. Two planted bugs must each violate
  `PendingHasWorker`: `TimerWorkerPlantUncaughtWake.cfg` (a panicking waker
  unwinds the worker) and `TimerWorkerPlantIgnoredSpawnErr.cfg` (a failed spawn
  is discarded). Run them with
  `npx --yes tla@0.0.11 -deadlock -config <cfg> TimerWorker.tla`.
- [`StreamTimeout.tla`](StreamTimeout.tla) models `IncrementalStream` +
  `StreamCancellation` (`Owned(StreamTimeout)`, `Inherited { cancel, waiter }`,
  and `None`) + `response_stream` (`src/incremental/lifecycle.rs`,
  `src/incremental/publisher.rs`, `src/incremental/mod.rs`) and the
  `CancelSlot` / `CancelHandoff` setup lifecycle (`execute_incremental_timed`
  and `subscribe_timed` in `src/incremental/mod.rs` and
  `src/subscription.rs`). `StreamTransition(p, ev)` mirrors `stream_transition`
  across all 24 `(StreamPhase, StreamEvent)` pairs, pinned by
  `incremental::lifecycle::tests::stream_transition_agrees_with_spec_on_every_pair`.
  It checks valid transitions (`NoInvalidTransition`), that `on_request_end`
  never pairs with a timeout error (`NoTimeoutAfterHookEnded`), that
  `PublisherPhase::Completed` always yields the real final payload (disarming
  owned `CancelGuard` while preserving inherited outer tokens,
  `CompletedMatchesPayloadAndHook`), that timeout responses pair with
  `on_request_cancelled` and `PublisherPhase::Cancelled`
  (`TimeoutPairsWithCancelHook`), that reaching `StreamPhase::Done` always
  leaves `Shared.phase` terminal (`StreamDoneMeansPublisherTerminal`), that
  `on_request_cancelled` pairs with a timeout, drop, or panic
  (`CancelHookMatchesTerminalReason`), that inherited streams never disarm or
  cancel an active outer token on normal completion, drop, or panic
  (`InheritedNeverDisarmsOuter`, `InheritedNormalOrDropNeverCancelsOuter`),
  that disarmed (before the stream started or while it is parked, even past the
  old deadline) or absent tokens never emit spurious timeouts
  (`NoTimeoutWhenDisarmedOrAbsent`), that panics end `Failed`
  (`PanicEndsFailedAndCancelled`), the accepted ST-2 wire contract
  (`TimeoutWireMatchesPhase`: `request_timeout_response()` before initial
  payload vs `incremental_timeout_response()` with `hasNext: false` and empty
  `completed` mid-stream), and setup cancel-before-drop / handoff ordering
  (`SetupTeardownSeesCancelled`, `SetupOkNeverCancels`). 300 distinct states
  (depth 8), all 19 probes reached. Regression tests live in
  `incremental::publisher::tests`, `incremental::lifecycle::tests`, and
  `tests/incremental/stream_timeout_states.rs`.
- [`TimedIncrementalCommit.tla`](TimedIncrementalCommit.tla) models the
  explicit timed incremental execution commit & cancellation lifecycles
  (`PublishCommitPhase`, `PublishCommitEvent`, `PublishCommitAction`,
  `publish_commit_transition` in `src/incremental/lifecycle.rs`;
  `ExecuteCommit` / `ExecuteOutcome` in `src/executor/timed.rs`;
  `run_execute_chain` in `src/instrumentation/runners.rs`; `NextExecute::run`
  with non-optional `&ExecuteCommit` in `src/instrumentation/next.rs`;
  `UnitOutcome` in `src/incremental/exec.rs`; `publish` / `PublishOutcome` in
  `src/incremental/publisher.rs`; and `response_stream` in
  `src/incremental/mod.rs`). `PublishCommitTransition(p, ev)` mirrors
  `publish_commit_transition` across all 28 `(PublishCommitPhase,
  PublishCommitEvent)` pairs, pinned by
  `incremental::lifecycle::tests::publish_commit_transition_agrees_with_spec_on_every_pair`.
  It checks valid transitions (`NoInvalidTransition`), hook closing
  (`HooksClosedWhenDone`), absence of execute/request and nested-execute
  split-brain on `InitialComplete` and `LastPayload` (`NoTerminalSplitBrain`,
  `NoNestedExecSplitBrain`, `NoTimeoutAfterTerminalExecEnd`), pre-start and
  pre-end cancellation enforcement (`NoExecStartWhenAlreadyCancelled`,
  `NoExecEndStartedWhileCancelled`), absence of post-deadline `hasNext: true`
  emissions (`NoPostDeadlineHasNextPayload`), exact timeout/completion hook
  pairing (`TimeoutPairsWithCancelHooks`, `CompletedPairsWithEndHooks`),
  cancellation when the suspended publisher is dropped by the client or by
  `IncrementalStream`'s timer (`PublisherDropped`,
  `DroppedPairsWithCancelHooks`), unwind cancellation on panic
  (`PanicEndsCancelled`), and temporal liveness/monotonicity
  (`EventuallyDone`, `TerminalCommittedLeadsToOkOrPanic`,
  `TerminalCommittedNeverReverts`). A drop while an outer `wrap_execute` still
  awaits after its inner layer committed ends the inner layer and cancels the
  outer one; only a drop or a panic can do that. 399 distinct states (depth
  17), all 16 probes reached. Regression tests live in
  `tests/incremental/stream_timeout_states.rs`.
- [`TimedExecute.tla`](TimedExecute.tla) models the explicit single-response
  execution and request/execute hook settlement lifecycle
  (`TimedExecutePhase`, `TimedExecuteEvent`, `TimedExecuteAction`,
  `timed_execute_transition`, `TimedEntryBudget`, `InheritedCancelKind`,
  `TimedEntryAction`, `timed_entry_decision`, `resolve_timed_entry`,
  `ExecuteCommit`, `ExecuteOutcome`, and `TimedExecuteTracker` in
  `src/executor/timed.rs`) across all four single-response entry points for
  owned timeouts (`TimeoutFuture` + `CancelGuard`, entered through
  `resolve_timed_entry`, clamping to any earlier active inherited deadline,
  aborting on already-cancelled inherited tokens, and ignoring disarmed outer
  tokens), inherited `Cancellation` (nested untimed calls carrying an outer
  `Cancellation` in `request.data`, active or already cancelled), and untimed
  requests without `Cancellation` (`execute` / `execute_timed` /
  `start_execute_instrumented` / `execute_instrumented` and `execute_document`
  / `execute_document_timed` / `execute_document_inner` /
  `start_execute_document_instrumented` / `execute_document_instrumented` in
  `src/executor/mod.rs`, `execute_incremental` / `execute_incremental_timed` /
  `execute_incremental_inner` / `execute_incremental_instrumented` in
  `src/incremental/mod.rs`, and `subscribe` / `subscribe_timed` /
  `subscribe_inner` / `subscribe_instrumented` in `src/subscription.rs`), plus
  `run_timed_stream_setup` / `start_stream_request` (`src/stream_setup.rs`),
  `run_request_start` (`src/instrumentation/runners.rs`),
  `execute_operation_with_phases_outcome` (`src/executor/mod.rs`), and nested
  `NextExecute::run` (`src/instrumentation/`). `TimedExecuteTransition(p, ev)`
  mirrors `timed_execute_transition` across all 35 `(TimedExecutePhase,
  TimedExecuteEvent)` pairs and `TimedEntryDecision(b, inh)` mirrors
  `timed_entry_decision` across all 10 `(TimedEntryBudget,
  InheritedCancelKind)` pairs, both pinned by `executor::timed::tests`.
  It checks valid transitions (`NoInvalidTransition`), hook closing
  (`HooksClosedWhenDone`), absence of execute/request and nested-execute
  split-brain (`NoSplitBrainHooks`, `NoNestedExecSplitBrain`,
  `NoTimeoutAfterExecEnded`, `NoTimeoutAfterNestedExecEnded`), cancellation
  enforcement at timed entry, pre-start, pre-parse, pre-prepare, pre-execute,
  body commit, and pre-`on_execute_end` (`NoTimedEntryWhenAlreadyCancelled`,
  `OwnedOverCancelledTimesOut`, `OwnedEntryBudgetPolicyExact`,
  `NoReqStartWhenAlreadyCancelled`, `NoParseWhenAlreadyCancelled`,
  `NoPrepareWhenAlreadyCancelled`, `NoExecStartWhenAlreadyCancelled`,
  `NoBodyCommitWhenCancelled`, `NoExecEndStartedWhileCancelled`), no
  `RequestAction::Respond` committed after cancellation
  (`NoReqRespondWhenCancelled`), consistent parse/prepare/subscription error
  timeout handling (`NoRequestErrorWhenCancelled`), no spurious timeouts when
  `Cancellation` is absent (`NoTimeoutWhenCancelAbsent`), exact
  timeout/non-timeout hook pairing and preservation of active inherited tokens
  on normal completion (`TimeoutPairsWithCancelHooks`,
  `NonTimeoutPairsWithEndHooks`), unwind cancellation on panic during
  `on_execute_end` (`PanicEndsCancelled`), and temporal liveness/monotonicity
  (`EventuallyDone`, `CommittedLeadsToOkOrPanic`, `CommittedNeverReverts`).
  3,014 distinct states (depth 9), all 28 probes reached. Regression tests live
  in `executor::timed::tests` and `tests/hooks/timed_execute_states.rs`.
- [`DetachedListWork.tla`](DetachedListWork.tla) models two-stage detached and
  mixed detached + boxed concurrent list / stream-item completion
  (`DetachedWorkShape`, `DetachedDispatchStrategy`,
  `detached_dispatch_strategy`, `DetachedStagePhase`, `DetachedStageEvent`,
  `DetachedStageAction`, `detached_stage_transition`,
  `finish_detached_item_object`, `run_single_detached_item`,
  `run_pure_detached_items`, `merge_detached_and_pending_in_index_order`,
  `finalize_list_mixed_detached`, and `finalize_list_detached` in
  `src/executor/complete.rs`; `PendingStreamItems::shape`,
  `complete_stream_items_inner`, and `await_stream_items_pending` in
  `src/executor/stream_items.rs`; `PendingObjectFields::push_detached` in
  `src/executor/fields.rs`; `ObjectResult` and `ResultSlot` in
  `src/executor/wrapped.rs`).
  `DispatchStrategy(sh)` is the exact 5-row table of
  `detached_dispatch_strategy`, pinned by
  `executor::complete::tests::detached_dispatch_strategy_agrees_with_spec_on_every_shape`;
  `StageTransition(p, ev)` is the exact 25-pair transition table of
  `detached_stage_transition`, pinned by
  `executor::complete::tests::detached_stage_transition_agrees_with_spec_on_every_pair`.
  It checks transition validity (`NoInvalidTransition`), list-index error
  ordering across `Complete` and `Stream` (`ErrorOrderMatchesListIndex`),
  Stage-2 `DataLoader` wave coalescing in mixed detached + pending mode
  (`MixedWavesCoalesced`), cooperative cancellation before Stage 2
  (`NoStage2WorkWhenCancelled`), `ResultSlot::Discarded` safety
  (`DiscardedSlotNeverWritten`), exact non-null bubbling and `first_failed`
  truncation (`OutcomeAndBubblingExact`), and liveness (`EventuallyTerminal`).
  940 distinct states (depth 5), all 13 probes reached. Regression tests live
  in `tests/incremental/stream_items_states.rs`.
- [`CollectListStream.tla`](CollectListStream.tla) models `CollectListStream`,
  `CollectStreamFuture`, `collect_with_cancellation`, and `drain_ready`
  (`CollectPhase`, `CollectEvent`, `CollectAction`, `collect_transition`,
  `CollectState`, `DrainOutcome` in `src/incremental/list_stream.rs`).
  `CollectTransition(p, ev)` is the exact 30-pair transition table of
  `collect_transition`, pinned by
  `incremental::list_stream::tests::collect_transition_agrees_with_spec_on_every_pair`.
  `CollectState::{AwaitingStream, Polling, Done}` replaces the hand-rolled
  `std::future::poll_fn` closure (and the double-boxed `async move` around
  `ListStreamFuture::Pending`), advancing via
  `std::mem::replace(&mut self.state, CollectState::Done)` so `setup_fut`,
  `ItemStream`, and `ResolvedListBuilder` drop immediately on `Ready(Ok)`,
  `Ready(Err)`, cooperative `Cancellation` (which resolves to a
  `REQUEST_TIMEOUT` field error in `Done`, avoiding hangs in nested executions
  without an enclosing `TimeoutFuture`), panic unwind, and `Drop`, while
  keeping zero future heap allocation on the sync fast path
  (a ready `ResolveFuture`). It checks transition validity
  (`NoInvalidTransition`), phase/resource ownership alignment
  (`PhaseMatchesResources`), immediate drop on `Ready(Ok/Err)` and cancellation
  (`StreamDroppedOnReady`, `BuilderClearedOnErr`), unwind and cancellation
  cleanup (`ResourcesDroppedOnPanic`, `ResourcesDroppedOnCancel`,
  `ResourcesDroppedOnDrop`), absence of dead-stream/dead-setup re-polls
  (`NeverRepollDeadResource`), cooperative cancellation
  (`NoPollAfterCancelled`), exact delivered item count (`ExactItemCountOnOk`),
  outcomes that match what the stream did (`OutcomeMatchesStream`), `Done` after
  every completion, cancellation, unwind, and drop (`TerminalIsDone`), and
  terminal monotonicity (`DoneIsTerminal`). 253 distinct states (depth 6)
  with `MaxItems = 2`, `MaxRepolls = 1` (also checked at `MaxItems = 3`: 327
  distinct states, depth 6), all 15 probes reached. Regression tests live in
  `incremental::list_stream::tests`.
- [`ObjectFieldStaging.tla`](ObjectFieldStaging.tla) models object field
  staging, detached-field ownership, `ObjectResult`/`ResultSlot` non-null
  bubbling, and the hybrid Phase-1 -> Phase-2 handoff (`FieldStep`,
  `BubbleState`, `ObjectBuilder`, `PendingFieldsPhase`, `PendingFieldsEvent`,
  `PendingFieldsAction`, `pending_fields_transition`, `PendingObjectFields`,
  `HybridQueuePhase`, `HybridQueueEvent`, `HybridQueueAction`,
  `hybrid_queue_transition`, `HybridCustomQueue`, `HybridExecPhase`,
  `HybridExecEvent`, `HybridExecAction`, `hybrid_exec_transition`,
  `phase2_checks_cancellation`, `borrowed_checks_cancellation`,
  `hybrid_borrowed_checks_cancellation`, `HybridPhase1`, `HybridPhase2`,
  `Phase1Errors`, `HybridStep`, `PendingListDetached`, `fill_pending_slots`,
  `finalize_pending_futures`, and `finalize_pending_object_results` in
  `src/executor/fields.rs`, reusing `ObjectResult` / `ResultSlot` from
  `src/executor/wrapped.rs` and feeding `finish_detached_item_object` /
  `PureDetachedFuture` in `src/executor/complete.rs` and
  `complete_stream_items_inner` / `delegate_field_step` in
  `src/executor/stream_items.rs`).
  `PendingFieldsTransition` (8 pairs), `HybridQueueTransition` (30 pairs), and
  `HybridExecTransition` (35 pairs) are pinned row-for-row by
  `executor::fields::staging_state_tests`. Embedding `PendingDetachedField`
  directly on `FieldStep::PendingDetached`, `PendingObjectFields::OneDetached`,
  and `HybridCustomQueue::{OneDetached, ManyWithDetached}` (alongside the
  inline compact slot `HybridCustomQueue::OneCompact`) eliminates all
  out-of-band `Option<PendingDetachedField>` slots and `.expect()` unwraps with
  zero extra heap allocations; `ObjectResult::{Building, BuildingKeyed, Bubbled}` +
  `ObjectBuilder::{Keyed, Pairs, Bubbled}` + `ResultSlot::{Active, Discarded}`
  remove `DISCARDED_SLOT = usize::MAX` from the codebase; `Phase1Errors` flushes
  undrained errors via `Drop` on early exit, cancellation, or unwind; and all
  borrowed and hybrid Phase-2 loops check `ctx.is_cancelled()` on entry and
  before every field that can run user code, non-`__typename` introspection, or
  a child selection (`phase2_checks_cancellation`,
  `borrowed_checks_cancellation`, `hybrid_borrowed_checks_cancellation`;
  staged outcomes and unhooked argument-free built-in leaves skip the clock
  read). It checks transition validity
  (`NoInvalidTransition`), absence of resolver, coercer, or child-selection work after cancellation
  (`NoPhase2WorkWhenCancelled`), zero lost Phase-1 errors across completion,
  cancellation, and unwind (`NoLostPhase1Errors`), `ResultSlot::Discarded`
  alignment without OOB writes (`DiscardedOnlyWhenBubbled`), zero map pushes
  after bubbling (`NoMapPushAfterBubble`), one map entry per scanned field
  while building (`MapLenMatchesScan`), structural phase/payload alignment
  (`PendingPhaseMatchesCount`, `QueuePhaseMatchesPayload`), and complete
  Phase-1 queue/error draining after Phase 2 (`QueueDrainedAfterPhase2`). 724
  distinct states (depth 9) with `MaxFields = 2` (also checked at
  `MaxFields = 3`: 1,719 distinct states, depth 11), all 12 probes reached.
  Regression tests live in `executor::fields::staging_state_tests` and
  `tests/regressions/object_field_staging.rs`.
- [`ResolveFuture.tla`](ResolveFuture.tla) models `ResolveFuture` and
  `ResolveStep` (`ResolveFutureState::{Ready, Pending, Done}`,
  `ResolveFuturePhase`, `ResolveFutureEvent`, `ResolveFutureAction`,
  `resolve_future_transition`, `Future::poll`, `into_step`, `map`, and `Drop`
  in `src/resolver.rs`). `Transition(p, ev)` is the exact 21-pair transition
  table of `resolve_future_transition`, pinned by
  `resolver::resolve_future_state_tests::resolve_future_transition_agrees_with_spec_on_every_pair`.
  Making `ResolveFuture` an opaque newtype over `ResolveFutureState` prevents
  resolvers from ever constructing `Done`, keeps `size_of::<ResolveFuture>() ==
  size_of::<ResolveStep>()` (zero discriminant bloat), provides zero-allocation
  sync/async branching via `into_step()`, and advances `Future::poll` through
  `std::mem::replace(..., Done)` so `Ready` never fabricates `Ok(Value::Null)`
  on re-poll and `Pending` drops its inner `BoxFuture` immediately on
  completion or caught unwind while trapping every subsequent `poll`, `map`,
  or `into_step`. It checks transition validity (`NoInvalidTransition`),
  phase/payload ownership alignment (`PhaseMatchesOwnership`), at-most-once
  delivery (`AtMostOneDelivery`), immediate inner-future drop on completion
  and panic (`InnerDroppedOnCompletion`, `InnerDroppedOnPanic`), absence of
  dead inner-future polls (`NeverPollDeadInner`), terminal `Done` alignment
  (`TerminalIsDone`), that a trapped by-value `map` or `into_step` consumes the
  future (`TrappedConsumerIsGone`), and terminal monotonicity
  (`DoneIsTerminal`). 165 distinct states (depth 8) with `MaxPendingPolls = 2`,
  `MaxMaps = 1`, `MaxHostileDoneOps = 2`, all 15 probes reached. Regression tests live in
  `resolver::resolve_future_state_tests`.

Historical pre-refactor models are preserved in git history.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.
Use `check.mjs` from the `fix-implicit-states` skill (which prints one shortest
trace per violation and verifies every `Probe*` invariant is reachable):

```bash
for spec in crates/artemis-core/spec/*.tla; do
  TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs "$PWD/$spec"
done
```

(`TLA_VERSION=0.0.11` avoids a `tla@0.0.22` typed-tier JIT crash on specs with
>16 state variables; `WrappedField.tla` also passes under `tla@0.0.21`.)
Or run any spec directly with `npx --yes tla@0.0.11 -continue <Spec>.tla`.
Invariants named `Probe*` are reachability probes and are *supposed* to be
reported as violated; any other invariant or temporal violation is a bug in the
code or in the model.

## Rerun when

- `NextFieldDispatch`, `next_field_dispatch`, `FieldLayerStep`,
  `DeferredFieldEnds`, `run_field_layer_split`, `run_field_layer_root`,
  `run_field_layer_eager`, or `run_field_layer_async` in
  `src/instrumentation/runners.rs`, `NextField::resolve` /
  `NextField::resolve_with_parent` / `DynFieldBase::is_always_sync` in
  `src/instrumentation/`, `WrappedListPhase` / `WrappedListEvent` /
  `WrappedListAction` / `wrapped_list_transition` / `ObjectResult` /
  `ResultSlot` / `ListFieldPath` / wrapped execution in
  `src/executor/wrapped.rs`, or `complete_abstract_list_step` in
  `src/executor/complete.rs` change (rerun `WrappedField.tla`,
  `instrumentation::runners::tests`, `executor::wrapped::tests`, and
  `tests/hooks/wrapped_field_states.rs`);
- `driver_transition`, `DriverStorage`, `DispatchDriver::poll`,
  `wave_transition`, `ChainedStorage`, `ChainedDispatch`, or `JoinAll` in
  `src/dispatch.rs`, or `DispatchDriver::with_cancellation` call sites in
  `src/executor/mod.rs`, `src/incremental/publisher.rs`, or
  `src/subscription.rs` change (rerun `DispatchDriver.tla`,
  `IncrementalDispatch.tla`, and `dispatch::tests`);
- `DefaultCoercionState`, `resolve_input_field_default_by_idx`, or
  `coerce_schema_defaults` in `src/schema_builder/mod.rs` changes;
- `timing_transition`, `TimingSessions`, or the `FieldTimingInstrumentation`
  hooks in `src/instrumentation/field_timing.rs` change, or `ExecuteHooks` /
  `ExecutionId` handling in `src/instrumentation/` or `src/executor/` changes (e.g. a new place that
  runs execute hooks);
- `subscription_transition`, `SubscriptionState`, `SourceEventMapper`,
  `SubscriptionRunner`, `NextEvent`, `PullEvent` or
  `ResponseStream::poll_next` in `src/subscription.rs` change, a phase or
  event is added, the source starts being polled while an event executes,
  the compiled plan stops completing an event within one poll, or
  `DispatchDriver` changes (rerun `DispatchDriver.tla` too).
- anything in `src/incremental/publisher.rs`, `src/incremental/mod.rs`
  (`response_stream` / `OwnedRequestHooks` close order), or
  `publisher_transition` / `PublisherPhase` / `record_transition` /
  `RecordPhase` in `src/incremental/lifecycle.rs` changes (rerun
  `Publisher.tla`, `HookClose.tla`,
  and `tests/incremental/states.rs`), the executor starts recording fragments,
  groups or streams in a different order (`Disc` in the model), or the loop's
  dispatch (`drive`, the top-of-loop wave) changes (rerun
  `IncrementalDispatch.tla`);
- `close_transition`, `close_hooks`, `close_request_hooks` or any hook
  guard in `src/instrumentation/runners.rs` / `src/subscription.rs` changes, or a
  new place starts or closes request or execute hooks (rerun
  `HookClose.tla`);
- `entry_branch`, `StartExecute*` or `RequestRefOverrides` in
  `src/executor/mod.rs` or `src/instrumentation/` change, or a new entry path or phase is added (rerun
  `RequestEntry.tla`);
- `InstrumentationStoragePhase`, `InstrumentationStorageEvent`,
  `InstrumentationStorageAction`, `storage_transition`,
  `normalize_instrumentations`, `resolve_instrumentations`,
  `split_for_request_start`, `take_owned_instrumentations`, or any entry point's
  `PhaseMasks` setup in `src/executor/`, `src/instrumentation/`,
  `src/subscription.rs`, or `src/incremental/mod.rs` changes (rerun
  `RequestInstrumentations.tla`,
  `executor::tests::storage_transition_agrees_with_spec_on_every_pair`, and
  `tests/hooks/request_instrumentations.rs`);
- `ParseResult`, `ParseValidationPhase`, `ParseValidationEvent`,
  `ParseValidationAction`, `parse_validation_transition`,
  `ParseValidationState`, `NextParse::run`, `run_parse_chain`,
  `needs_cached_validate`, or `parse_request` / `prepare_operation_parts` in
  `src/instrumentation/` or `src/executor/mod.rs` change (rerun
  `ParseValidation.tla`, `PersistedApq.tla`,
  `instrumentation::context::tests::parse_validation_transition_agrees_with_spec_on_every_pair`,
  and `tests/hooks/parse_validation.rs`);
- `PersistedOperations`' hooks, `validation_cacheability`,
  `needs_cached_validate` or `validated_by` change, or the server's
  instrumentation order changes (rerun `PersistedApq.tla`);
- `CacheStorage`, `cache_insert_gate`, `InsertPhase`, `InsertEvent`,
  `InsertAction`, `insert_transition`, `ShardState`, or `DocumentCache`
  insert/stats paths in `src/cache.rs` change (rerun `DocumentCacheTable.tla`
  and `cache::tests`).
- `tree_transition_plan`, `LocalContextUpdate`, `LocalContextTree`,
  `ResolvedValue::with_update` / `wrap_update` in `src/local_context.rs`, or
  `WithLocal::into_resolve_output` / `with_update` in
  `crates/artemis-server/src/local.rs` change (rerun `LocalContextTree.tla`,
  and `tests/local_context/states.rs`).
- `stream_split_plan`, `stream_batch_transition`, `split_sync_list`,
  `StreamSource`, `StreamRecord`, `BatchEnd`, `pull_sync_source`,
  `pull_async_ready`, `finish_stream_batch`, `start_stream_batch`,
  `run_stream_batch`, `run_stream_batch_body`, or `complete_list` in
  `src/incremental/exec.rs` (or `Graph::stream_done` in
  `src/incremental/publisher.rs`) change (rerun `StreamLocal.tla`,
  and `tests/local_context/stream.rs`).
- `StreamBodyEndKind`, `StreamResponseDataKind`, `StreamResponseErrorsKind`,
  `StreamBatchHandoffPhase`, `StreamBatchHandoffEvent`,
  `StreamBatchHandoffAction`, `stream_batch_handoff_transition`,
  `StreamBatchHandoff`, `StreamDeliveredItems`, `StreamDone`,
  `split_terminal_errors`, `run_stream_batch_body`, or
  `run_stream_batch_instrumented` in `src/incremental/exec.rs`,
  `Graph::stream_done` in `src/incremental/publisher.rs`, or
  `run_execute_chain` / `NextExecute::run` in `src/instrumentation/` change
  (rerun `StreamBatchHandoff.tla`, `StreamLocal.tla`, and
  `tests/incremental/states.rs`).
- `ExecuteUnitKind`, `ExecuteHandoffPhase`, `ExecuteResponseDataKind`,
  `ExecuteHandoffEvent`, `ExecuteHandoffAction`, `execute_handoff_transition`,
  `IncrementalExecuteHandoff`, `filter_reachable_records`, `record_reachable`,
  `run_initial`, `run_initial_body`, `run_group_instrumented`, or `GroupDone`
  in `src/incremental/exec.rs`, or `Graph::group_done` / `publish` initial
  emission in `src/incremental/publisher.rs` change (rerun
  `IncrementalExecuteHandoff.tla` and `tests/incremental/execute_handoff.rs`).
- `RootEventMode`, `EventTreeShape`, `EventLocalPlan`, `event_local_plan`,
  `RoutedEventLocal`, `Subscription::execute_event_direct`,
  `Subscription::execute_event_with_hooks`, or `SubscriptionRunner` in
  `src/subscription.rs` change, or `RootFieldLocal::for_default_field` / any
  depth-1 default-resolver site in `src/executor/` changes (rerun
  `SubscriptionEventLocal.tla`,
  and `tests/local_context/subscription.rs`).
- `FieldEntry`, `FieldEntryKind`, `ResolverEntryEvent`,
  `resolver_entry_transition`, `ResolvedLookup`, `resolve_stream_lookup`, or
  `ResolverRegistry::insert_field_entry` in `src/resolver.rs`,
  `TypeResolvers::resolve_for_stream` in `src/executor/path.rs`, `@stream` resolver
  lookup in `src/incremental/exec.rs`, or `apply_wirings` in
  `crates/artemis-server/src/builder/` change (rerun `ResolverRegistry.tla`,
  `resolver::resolver_registry_state_tests`,
  `tests/incremental/resolver_registry.rs`, and
  `crates/artemis-server/tests/core_features/implicit_states.rs`).
- `CacheControlPhase`, `CacheControlEvent`, `CacheControlAction`,
  `cache_control_transition`, `CacheControlSessions`, `HeaderMergePhase`,
  `HeaderMergeEvent`, `HeaderMergeAction`, `header_merge_transition`,
  `HeaderEmitAction`, `header_emit_decision`, `HintPhase`, `HintEvent`,
  `HintAction`, `hint_transition`, `HintEntry`, `record_dynamic_cache_hint`,
  `record_entity_cache_hint_for`, `record_concrete`, or
  `CacheControlInstrumentation` hooks in `src/cache_control.rs`,
  `ResponseHeaderSink::with_execution_id` in `src/headers.rs`,
  `ResolveContext::set_cache_hint` / `OwnedResolveContext::set_cache_hint` in
  `src/resolver.rs`, `EntityContext::set_cache_hint` in
  `crates/artemis-federation/src/entity.rs`,
  `ExecutionInfo::is_incremental_followup` in `src/instrumentation/`,
  `run_initial_body` / `run_group_instrumented` /
  `run_stream_batch_instrumented` in `src/incremental/exec.rs`, or
  `PayloadBuilder::initial` in `src/incremental/wire.rs` change (rerun
  `CacheControl.tla`, `cache_control::tests`, and
  `tests/hooks/cache_control_states.rs`).
- `HeaderValidity`, `HeaderWriteAction`, `header_entry_decision`, `SinkPhase`,
  `SinkEvent`, `SinkAction`, `sink_transition`, `SinkStorage`,
  `ResponseHeaders`, `ResponseHeaderSink`, or `ResponseHeadersHandle` in
  `src/headers.rs`, or `run_initial_body` header draining in
  `src/incremental/exec.rs` change (rerun `ResponseHeaders.tla`,
  `headers::tests`, and
  `tests/hooks/response_headers_states.rs`).
- `SleepPhase`, `SleepEvent`, `SleepAction`, `sleep_transition`, `StdSleep`,
  `CancelPhase`, `CancelEvent`, `CancelAction`,
  `cancel_transition`, `CancelInner`, `CancelledFuture`, `CancelGuard`,
  `CancelSlot`, `CancelHandoff`, `TimeoutPhase`, `TimeoutEvent`,
  `TimeoutAction`, `timeout_transition`, or `TimeoutFuture` in
  `src/timeout.rs` change (rerun `Timeout.tla` and `timeout::tests`).
- `WorkerPhase`, `WorkerEvent`, `WorkerAction`, `worker_transition`,
  `StdTimer`, or `StdTimerSlot::fire` in `src/timeout.rs` change, or the timer
  thread runs any new user code (rerun `TimerWorker.tla` and
  `timeout::tests`).
- `StreamPhase`, `StreamEvent`, `StreamAction`, `stream_transition` in
  `src/incremental/lifecycle.rs`, `StreamTimeout`, `StreamCancellation`, or
  `IncrementalStream` in `src/incremental/publisher.rs`,
  `execute_incremental_timed` / `response_stream` in `src/incremental/mod.rs`,
  or `subscribe_timed` in `src/subscription.rs` change (rerun
  `StreamTimeout.tla`, `Publisher.tla`, `incremental::lifecycle::tests`,
  `incremental::publisher::tests`, and
  `tests/incremental/stream_timeout_states.rs`).
- `PublishCommitPhase`, `PublishCommitEvent`, `PublishCommitAction`,
  `publish_commit_transition` in `src/incremental/lifecycle.rs`,
  `run_execute_chain` in `src/instrumentation/runners.rs`, `NextExecute::run`
  in `src/instrumentation/next.rs`, `ExecuteCommit` in `src/executor/timed.rs`,
  `UnitOutcome` / incremental unit runners in `src/incremental/exec.rs`,
  `publish` / `PublishOutcome` in `src/incremental/publisher.rs`, or
  `response_stream` in `src/incremental/mod.rs` change (rerun
  `TimedIncrementalCommit.tla`, `StreamTimeout.tla`, `TimedExecute.tla`,
  `incremental::lifecycle::tests`, and
  `tests/incremental/stream_timeout_states.rs`).
- `TimedExecutePhase`, `TimedExecuteEvent`, `TimedExecuteAction`,
  `timed_execute_transition`, `TimedEntryBudget`, `InheritedCancelKind`,
  `TimedEntryAction`, `timed_entry_decision`, `resolve_timed_entry`,
  `ExecuteCommit`, `ExecuteOutcome`, or `TimedExecuteTracker` in
  `src/executor/timed.rs`, `CancellationSnapshot` / `Cancellation::snapshot` in
  `src/timeout.rs`, `execute` /
  `execute_timed` / `start_execute_instrumented` / `execute_instrumented` /
  `execute_document_inner` / `start_execute_document_instrumented` /
  `execute_document_instrumented` / `execute_document_parts` /
  `execute_operation_with_phases_outcome` in `src/executor/mod.rs`,
  `start_stream_request` / `run_timed_stream_setup` in `src/stream_setup.rs`,
  `NextExecute::run` / `run_request_start` in `src/instrumentation/`,
  `execute_incremental_inner` / `execute_incremental_instrumented` in
  `src/incremental/mod.rs`, or `subscribe_inner` / `subscribe_instrumented` in
  `src/subscription.rs` change (rerun `TimedExecute.tla`,
  `executor::timed::tests`, and `tests/hooks/timed_execute_states.rs`).
- `DetachedWorkShape`, `DetachedDispatchStrategy`,
  `detached_dispatch_strategy`, `DetachedStagePhase`, `DetachedStageEvent`,
  `DetachedStageAction`, `detached_stage_transition`,
  `finish_detached_item_object`, `run_single_detached_item`,
  `run_pure_detached_items`, `merge_detached_and_pending_in_index_order`,
  `finalize_list_mixed_detached`, `finalize_list_detached`, or
  `finish_resolved_saved_async` in `src/executor/complete.rs`,
  `PendingStreamItems` / `complete_stream_items_inner` /
  `await_stream_items_pending` in `src/executor/stream_items.rs`,
  `PendingObjectFields` in `src/executor/fields.rs`, or `ObjectResult` /
  `ResultSlot` in `src/executor/wrapped.rs` change
  (rerun `DetachedListWork.tla`, `executor::complete::tests`, and
  `tests/incremental/stream_items_states.rs`).
- `PersistedMode`, `PersistedModeKind`, `decide_request_plan`,
  `resolve_registration_plan`, `carried_decision_action`,
  `validate_stage_action`, `validate_commit_action`, `CarriedDecision`,
  `CarriedFingerprint`, `DeferredValidateCommits`, or `PersistedOperations`
  hooks in `src/persisted.rs` or `run_validate_chain` in
  `src/instrumentation/runners.rs` change (rerun `PersistedOperations.tla`,
  `PersistedApq.tla`, `persisted::state_machine_tests`, and
  `tests/hooks/persisted_states.rs`).
- `CollectPhase`, `CollectEvent`, `CollectAction`, `collect_transition`,
  `CollectState`, `CollectStreamFuture`, `DrainOutcome`, `drain_ready`,
  `collect_with_cancellation`, or `CollectListStream::resolve` in
  `src/incremental/list_stream.rs` change (rerun `CollectListStream.tla` and
  `incremental::list_stream::tests`).
- `FieldStep`, `BubbleState`, `ObjectBuilder`, `PendingFieldsPhase`,
  `PendingFieldsEvent`, `PendingFieldsAction`, `pending_fields_transition`,
  `PendingObjectFields`, `HybridQueuePhase`, `HybridQueueEvent`,
  `HybridQueueAction`, `hybrid_queue_transition`, `HybridCustomQueue`,
  `HybridExecPhase`, `HybridExecEvent`, `HybridExecAction`,
  `hybrid_exec_transition`, `phase2_checks_cancellation`,
  `borrowed_checks_cancellation`, `hybrid_borrowed_checks_cancellation`,
  `HybridPhase1`, `HybridPhase2`, `Phase1Errors`, `HybridStep`,
  `PendingListDetached`, `fill_pending_slots`, `finalize_pending_futures`, or
  `finalize_pending_object_results` in `src/executor/fields.rs`, `ObjectResult`
  / `ResultSlot` in `src/executor/wrapped.rs`, or `finish_detached_item_object`
  in `src/executor/complete.rs` change (rerun `ObjectFieldStaging.tla`,
  `executor::fields::staging_state_tests`, and
  `tests/regressions/object_field_staging.rs`).
- `ResolveFuture`, `ResolveStep`, `ResolveFutureState`,
  `resolve_future_transition`, `Future::poll`, `into_step`, or `map` in
  `src/resolver.rs` change (rerun `ResolveFuture.tla` and
  `resolver::resolve_future_state_tests`).

## What they do not cover

- `DispatchDriver.tla` abstracts chained follow-up waves to a single
  primary + chained slot (`MaxEmptyWaves = 1`, `MaxLoopSteps = 4`,
  `Resolvers = {1, 2}`: 2,211 distinct states, depth 25) and relies on
  `Timeout.tla` / `StreamTimeout.tla` for the outer timeout abort when
  cancellation fires (CD-1). Multi-level chained waves and large fanouts are
  covered by `tests/limits_and_dispatch/chained_dispatch.rs`.
- `DefaultCoercion.tla` models single-dependency edges per field over 2 fields
  (`Fields = {1, 2}`, `MaxExtraInputs = 2`, also checked at 3 fields); scalar
  and enum coercion rules themselves are covered by Rust unit and conformance
  tests.
- `FieldTiming.tla` checks 2 executions (execution 1 resolving 2 fields) —
  49 distinct states — and was also checked with 3 executions (307 states).
  It assumes `ExecutionId`s are unique per execution (a process-wide atomic
  counter) and that hooks for one execution are serialized by the shared
  `Mutex`; it does not model `timings()` readers racing a publish.
- `SubscriptionStream.tla` abstracts an event's execution to "finishes now,
  later, or panics" (its own dataloader waves are `DispatchDriver.tla`'s, its
  scope `artemis-server`'s `SubscriptionScope.tla`) and the source's loads
  to one load before each event; the dispatch wave around the source is
  abstracted to "finishes in the same poll or later" (the driver's empty
  waves are `DispatchDriver.tla`'s). It models one subscription: separate
  subscriptions share nothing in `artemis-core` (each has its own
  `Subscription` and state). It assumes the consumer's executor polls a
  woken task eventually (fairness), not that it ever polls an idle one.
- `Publisher.tla` abstracts execution: a unit finishes, fails (null
  bubbling to its fragments' roots) or is cancelled, without modelling the
  fields inside it; each stream item is one batch (`MaxBatches = 2`, also
  checked with 3); the seven query shapes are chosen to exercise single-payload
  `InitialComplete`, nested, shared, streamed and orphaned records, not every
  document. Panics in resolvers or `on_request_end` are modelled in
  `HookClose.tla` (and covered by `tests/incremental/states.rs` and
  `tests/hooks/hook_states.rs`). Dataloader
  waves are `IncrementalDispatch.tla`'s, which models one deferred unit
  and one stream (one load each).
- `HookClose.tla` closes one guard with three hooks; nesting (request
  guard around execute guard) is the same machine twice and is covered by
  `tests/hooks/hook_states.rs`. It treats a panic inside a close hook while the
  thread already unwinds as an abort, as Rust does.
- `RequestEntry.tla` abstracts the six phases to three and two hooks.
- `RequestInstrumentations.tla` bounds the hook set to three hooks (`"S"`, `"O"`,
  `"X"`), three abstracted phases (`"R"`, `"V"`, `"E"`), and `Continue` / `Skip`
  outcomes on `"O"`; `> 64`-hook bitmask fallback (`slot_has_phase`) and
  `RequestAction::Respond` hook closing are covered by `HookClose.tla`,
  `tests/hooks/wrapping_hooks.rs`, and `tests/hooks/request_instrumentations.rs`.
- `ParseValidation.tla` models three parse-hook slots (`0..2`) plus the default
  parser and two distinct `Arc<ast::Document>` identities (`"docA"`, `"docB"`),
  and abstracts `Arc::as_ptr` / `Weak::as_ptr` identity equality (ABA
  prevention and `Arc::make_mut` re-allocation are covered by
  `instrumentation::context::tests::parse_validation_state_detects_drop_realloc_and_make_mut`
  and `tests/hooks/parse_validation.rs::outer_arc_make_mut_on_unique_validated_doc_reattributes_to_outer`).
- `PersistedApq.tla` models one document, one validator and three hook
  positions, not trusted-document manifests (covered by
  `PersistedOperations.tla` and `tests/hooks/persisted_states.rs`) or
  concurrent registrations (each is one `insert` under the store's lock).
- `PersistedOperations.tla` models two documents (`docA` in the trusted
  manifest, `docB` arbitrary), `MaxRequests = 2` sequential requests, one
  `OuterMutateRequest` step per pre-resolved request, and abstracts inner vs
  outer validators to boolean predicates (`env.innerOk`, `env.outerOk`,
  `env.shallow`). Multi-hook parse/validate cacheability ordering is covered
  by `PersistedApq.tla` and `ParseValidation.tla`, and exact fast-route vs
  hook-route equivalence across all 5 modes is covered by
  `tests/hooks/persisted_states.rs::server_route_and_hook_route_agree_on_every_request_shape`.
- `DocumentCacheTable.tla` is one shard with three keys (`Weights = {1, 2}`,
  `MaxEntries = 3`, `MaxBytes = 3`, `MaxFreq = 2`) plus empty-table
  disabled-cache checks; shard selection, the `get` read path's atomics, the
  real TinyLFU counters, and multi-victim resident weight-increasing updates
  are not modelled in TLA+ (covered by `cache::tests` and
  `crates/artemis-server/tests/persisted_and_cache/document_cache.rs`).
- `WrappedField.tla` bounds list length to `MaxItems = 2` and fields per object
  to `MaxFields = 2` (175 distinct states, depth 10; also checked at
  `MaxItems = 3` and `MaxFields = 3`: 217 states each), models one outer
  observer/wrapper layer and one inner observer layer, and follows the
  documented `on_field_start`/`on_field_end` contract (mid-flight future drops
  release per-field state via `Drop` without fabricating an `on_field_end`
  result). Per-field `on_field_end` completion timing across async siblings is
  covered by `tests/hooks/field_end_states.rs`, and full multi-layer onion
  ordering / `resolve_with_parent` hydration / cancellation integration is
  covered by `tests/hooks/wrapping_hooks.rs`, `tests/hooks/field_wrapper_parent.rs`,
  and `tests/hooks/wrapped_field_states.rs`.
- `LocalContextTree.tla` bounds the type universe to 2 concrete `TypeId`s
  (`"A"`, `"B"`), 2 list items at 1 level of list nesting, and `MaxSteps = 2`
  (also checked at `MaxSteps = 3`, 18,967 states); deeper 2D nested lists
  (`[[Item!]]`) and bimodule associativity are covered by
  `tests/local_context/states.rs::tree_bimodule_laws_and_canonicality_hold_on_nested_lists`.
- `StreamLocal.tla` bounds list length to `MaxItems = 2` (also checked at
  `MaxItems = 3`, 10,968 states) with 1 level of list nesting and abstracts
  item completion into `Ok` / `Bubble` (non-null error) / `SrcErr` across
  inline-eligible vs general execution; nested `[[Item!]!]!` lists,
  abstract `Interface` items, `@defer` inside `@stream`, `@stream` inside
  `@defer`, and exact payload equivalence across `execute`, fast paths, and
  `force_general` are covered by `tests/local_context/stream.rs`.
- `StreamBatchHandoff.tla` models one instrumented stream batch execution
  across `run_execute_chain` for all four `StreamSourceKind`s (`Empty`, `Sync`,
  `SyncScoped`, `Async`), nine representative `ExecutionResponse.data` shapes
  (non-list, empty list, pruned/wrong-typed nested fields, and extended item
  count), two nested record kinds (`SubObj`, `SubStream`), and three error kinds
  (`Item`, `Term`, `Unloc`), abstracting `run_stream_batch_body`'s internal suspension
  points into a single suspendable `BodyPending` step; it assumes
  `NextExecute::run` invokes the base closure at most once (enforced by Rust
  ownership via `NextExecute::run(self, ...)` and `FnExecuteBase(Option<F>)`),
  while multi-batch publisher handling, timed commit/cancellation, and
  execute-hook close pairing are covered by `Publisher.tla`,
  `TimedIncrementalCommit.tla`, `HookClose.tla`, and
  `tests/incremental/states.rs`.
- `IncrementalExecuteHandoff.tla` models one instrumented `run_initial` or
  `run_group_instrumented` unit across `run_execute_chain` with three
  representative record kinds (`RootObj`, `SubObj`, `SubStream`) and eight
  representative `ExecutionResponse.data` shapes (`None`, `Null`, `NonObject`,
  and five `Value::Object` pruning/type-mismatch shapes); it assumes
  `NextExecute::run` invokes the base closure at most once (enforced by Rust
  ownership), while multi-level fragment graphs, `CacheControl` header
  suppression on `on_execute_end`, and execute-hook close pairing are covered
  by `Publisher.tla`, `CacheControl.tla`, `HookClose.tla`, and
  `tests/incremental/execute_handoff.rs`.
- `SubscriptionEventLocal.tla` bounds the type universe to 2 concrete
  `TypeId`s (`"A"`, `"B"`), 2 list items at 1 level of list nesting, one
  wrapper layer, and `MaxEvents = 2` sequential events (also checked at
  `MaxEvents = 3`, 1,504 states); 2D nested lists (`[[Alpha!]!]!`), abstract
  interface lists (`[Node!]!`), aliased root fields, and `Compiled` vs
  `Dynamic` execution equivalence are covered by
  `tests/local_context/subscription.rs`. The model tracks only the
  `root_field_local` a sibling root field receives, not the operation-wide
  `env.local_context` it inherits: an event's node-level update is applied
  to `env.local_context` by design (so root hooks and wrappers see it), so
  under `validate(false)` with several root fields every sibling also sees
  it, as `ScopedOnly` events already did before routing was made explicit.
  Spec-valid subscriptions select exactly one root field.
- `ResolverRegistry.tla` models a single `(TypeName, FieldName)` coordinate
  (coordinates in `OrderedMap` are independent), two schema resolver ids per
  kind, `MaxSchemaSteps = 2`, and `MaxReqSteps = 2` (also checked at bound 3,
  559 states). It abstracts directive wiring to a single wrap step;
  multi-directive wrap order is covered by
  `crates/artemis-server/tests/core_features/scalars_directives.rs`.
- `CacheControl.tla` bounds concurrent units to 3 (`Units = {1, 2, 3}`),
  `maxAge` values to `{0, 10, 60}`, and existing resolver `Cache-Control`
  headers to five representative 0–2 entry shapes. Each dynamic scenario writes
  one post-`Applied` hint, stricter than the recorded policy, on one path, so
  repeated or looser late writes, per-item hints of abstract lists, the entity
  `restrict` merge (the model uses `replace`), and the deprecated untargeted
  `record_entity_cache_hint` (which only tightens active sessions) are covered
  by `cache_control::tests` and `tests/hooks/cache_control_states.rs`; full `@cacheControl`
  directive precedence, `_entities` concrete resolution, and HTTP transport
  integration are covered by `crates/artemis-server/tests/persisted_and_cache/cache_control.rs`
  and `crates/artemis-axum/tests/http/response_headers.rs`.
- `ResponseHeaders.tla` models a single header name (distinct header names are
  independent in `Vec<ResponseHeader>`), one `ResponseHeadersHandle` clone, and
  `MaxOps = 2` (also checked at `MaxOps = 3`: 690 distinct states, depth 6).
  Exact RFC 9110 `tchar` and visible-ASCII / SP / HTAB byte validation and
  multi-header case-insensitive merging are covered by `headers::tests`.
- `Timeout.tla` models one `CancelledFuture` per `CancelInner` (`MaxWakerOps = 2`,
  also checked at `MaxWakerOps = 3`: 164 distinct states, depth 8), one
  `TimeoutFuture`, and one `StdSleep` entry in the timer queue, served by a worker thread that is
  always alive (`TimerWorker.tla` checks that assumption); multi-waiter
  concurrency, lock ordering across threads, and real Tokio / `std` wall-clock
  scheduling are covered by `timeout::tests` and
  `crates/artemis-server/tests/streaming_and_lifecycle/timeout.rs`.
- `TimerWorker.tla`: three sleeps on one worker. Arming is one atomic step
  because the phase check, the spawn (with its one immediate retry, collapsed
  into a single result) and the insert share one critical section. It assumes
  `wake()` returns: a waker that blocks for ever still stalls the timer.
- `StreamTimeout.tla` abstracts `publish`'s internal graph (covered by
  `Publisher.tla`) to initial/subsequent/terminal payload emission and models
  one timed stream or setup handoff at a time; multi-transport HTTP / multipart
  / SSE / WebSocket timeout integration is covered by
  `crates/artemis-axum/tests/http/timeout.rs` and
  `crates/artemis-server/tests/streaming_and_lifecycle/timeout.rs`.
- `TimedIncrementalCommit.tla` bounds incremental delivery to `0..2` follow-up
  units (`InitialComplete`, `MultiOneFollowup`, `MultiTwoFollowups`) with up to
  two nested `ExecuteHooksRange` layers (`run_execute_chain` +
  `NextExecute::run`). Units run one after another; a sibling unit running or
  queued in the same pass appears only as the `deadSibling` flag of
  `PublishAfterFollowup` (its record was cancelled by the last live unit, so its
  timeout is ignored by `end_cancelled` in `publisher.rs`). It abstracts graph
  record lifecycles (covered by `Publisher.tla`), the `IncrementalStream` poll
  and timer mechanics behind `PublisherDropped` (covered by
  `StreamTimeout.tla`), and spine-loop cooperative cancellation inside
  `execute_fields_step` / `start_group_step` / `complete_delegated_items` /
  `complete_list` (covered by `tests/incremental/stream_timeout_states.rs`).
- `TimedExecute.tla` models one single-response request across all four
  entry points (owned timeout, inherited `Cancellation`, and absent
  `Cancellation`) with one outer `RequestHooks` layer and up to two nested
  `ExecuteHooksRange` layers (`execute_operation_with_phases_outcome` +
  `NextExecute::run`); multi-hook close unwinds are covered by `HookClose.tla`,
  `TimeoutFuture` / `CancelGuard` mechanics by `Timeout.tla`, and incremental
  streaming handoff after `StreamHandoff` by `StreamTimeout.tla`. It does not
  model request hooks that insert, replace, or remove `Cancellation` in
  `request.data` (later checks use whatever the hook left there; covered by
  `TE-13`), nor an early client-disconnect cancellation of an outer request
  *before* its clamped deadline when a nested timed request was spawned on a
  separate task (a nested timed request awaited inside the outer resolver is
  dropped immediately with the outer future, and a spawned one still times out
  no later than the clamped outer deadline).
- `DetachedListWork.tla` bounds the list to 2 items (`0, 1`) and abstracts
  per-item Stage 1 / Stage 2 outcomes to `OkSync`, `OkChildWave`, `ErrStage1`,
  and `PreBubbled` (`ObjectResult::Bubbled` / `ResultSlot::Discarded`), relying on
  `DispatchDriver.tla` for `JoinAll` and `DataLoader` driver mechanics and
  `Timeout.tla` / `StreamTimeout.tla` for outer timeout wrapping; real
  `DataLoader` wave batching, error paths, and `TimeoutFuture` cancellation
  races are covered by `tests/incremental/stream_items_states.rs`.
- `CollectListStream.tla` bounds the collected list to `MaxItems = 2` (also
  checked at `MaxItems = 3`, 327 distinct states) and `MaxRepolls = 1`;
  `ResolvedListBuilder` canonicality, `size_hint` reservation capping, real
  waker propagation across async setup and multi-pending polls, and nested
  `execute` cancellation without an enclosing `TimeoutFuture` are covered by
  `incremental::list_stream::tests`.
- `ObjectFieldStaging.tla` bounds object fields to `MaxFields = 2` (724
  distinct states, depth 9; also checked at `MaxFields = 3`: 1,719 distinct
  states, depth 11) and abstracts all four hybrid parent representations
  (owned `Value::Object`, uniquely-owned `SharedSlice`, shared `SharedSlice`,
  and `Value::Typed`) into one `hybrid_owned` site while delegating list-item
  Stage 1 / Stage 2 batching to `DetachedListWork.tla` and `JoinAll` /
  `DataLoader` wave scheduling to `DispatchDriver.tla`. Parent representation
  parity, stack-size bounds, `Phase1Errors::Drop` ordering, and cooperative
  cancellation under real `TimeoutFuture` are covered by
  `executor::fields::staging_state_tests` and
  `tests/regressions/object_field_staging.rs`.
- `ResolveFuture.tla` bounds repeated `Poll::Pending` yields to
  `MaxPendingPolls = 2`, `.map(...)` transforms to `MaxMaps = 1`, and hostile
  post-`Done` calls to `MaxHostileDoneOps = 2` (165 distinct states, depth 8).
  `Future::poll` parking the slot in `Done` while it polls the inner future is
  folded into one atomic step, since its exclusive borrow hides that window;
  real `BoxFuture` drop timing, `catch_unwind` stack unwinding, `map_value`
  local-context preservation, and `size_of::<ResolveFuture>() ==
  size_of::<ResolveStep>()` are verified by `resolver::resolve_future_state_tests`.
