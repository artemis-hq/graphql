# Model-checked state machines

This directory holds TLA+ specifications for the explicit state machines in
`artemis-core`.

- [`WrappedField.tla`](WrappedField.tla) models the field-wrapper onion chain,
  deferred `on_field_end` (`FieldLayerStep`, `DeferredFieldEnds`),
  `NextField::resolve` / `NextField::resolve_with_parent` dispatch
  (`src/instrumentation/mod.rs`, `src/instrumentation/runners.rs`), wrapped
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
  unrepresentable, `ObjectResult::{Building, Bubbled}` + `ResultSlot::{Active,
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
  reached. [`asis/WrappedFieldAsIs.tla`](asis/WrappedFieldAsIs.tla) (265
  distinct states, depth 10, all 4 probes reached) models the code before the
  refactor, kept as evidence; it violates:
  - `NoUnpolledInnerStartLeak` (WF-1): `NextField::resolve` eagerly ran
    `run_field_layer_split` before returning `ResolveFuture::Pending`, invoking
    inner `on_field_start` hooks and attaching `deferred.finish()` via `.map()`.
    If an outer `FieldWrapper` dropped that unpolled `ResolveFuture` and
    returned a fallback, inner `on_field_start` ran without a matching
    `on_field_end` while the field and request completed normally. Reproduced by
    `tests/hooks/wrapped_field_states.rs::wf1_next_field_resolve_dropped_unpolled_does_not_leak_inner_on_field_start`.
  - `NoWrappedListSyncWorkWhenCancelled` (WF-2): `execute_list_objects_wrapped`
    never checked `ctx.is_cancelled()` in its item or field loops, continuing to
    invoke `FieldWrapper`, `on_field_start`, and resolvers after timeout expiry.
    Reproduced by `tests/hooks/wrapped_field_states.rs::wf2_wrapped_list_sync_loop_stops_on_cooperative_cancellation`.
  - `NoWrappedListTailWorkWhenCancelled` (WF-3): `finish_wrapped_list_async_tail`
    never checked `ctx.is_cancelled()` in its tail item or field loops,
    continuing to invoke `FieldWrapper`, `on_field_start`, and resolvers for all
    remaining items after timeout expiry. Reproduced by
    `tests/hooks/wrapped_field_states.rs::wf3_wrapped_list_async_tail_stops_on_cooperative_cancellation`.
  - `NoWrappedSingleWorkWhenCancelled` and `NoAbstractListWorkWhenCancelled`
    (WF-4): `execute_field_wrapped` did not check `ctx.is_cancelled()` before
    entering `run_field_layer_root`, and `complete_abstract_list_step` omitted
    `ctx.is_cancelled()` in both its `Owned` and `Borrowed` list loops.
    Reproduced by `tests/hooks/wrapped_field_states.rs::wf4a_execute_field_wrapped_stops_on_cooperative_cancellation`,
    `wf4b_abstract_list_stops_on_cooperative_cancellation`, and
    `wf4b_abstract_list_borrowed_stops_on_cooperative_cancellation`.
  Fixed: `NextField::resolve` routes through `next_field_dispatch`, keeping
  `DirectBase`, `EagerLayer`, and `EagerSyncLayer` zero-allocation while
  deferring `LazyAsyncLayer` into `run_field_layer_async` (also eliminating the
  redundant `.map(...)` `Box::pin` in `NextField::resolve_with_parent`);
  `execute_list_objects_wrapped`, `finish_wrapped_list_async_tail`,
  `execute_compiled_fields_wrapped`, `execute_field_wrapped`, and
  `complete_abstract_list_step` check `ctx.is_cancelled()` cooperatively, and
  wrapped list execution drives `WrappedListPhase` through
  `wrapped_list_transition`.

- [`DispatchDriver.tla`](DispatchDriver.tla) models `DispatchDriver`,
  `ChainedDispatch`, and `JoinAll` (`src/dispatch.rs`) driven by an async
  runtime, concurrent sibling resolvers (mixing `DataLoader` waves and external
  I/O), a hostile `BatchDispatcher` (sync waves, async waves, chained follow-up
  waves, mixed empty + progressing passes, stalling 0-key waves, spurious
  wakeups), cooperative `Cancellation` across every timed entry point
  (`executor/mod.rs`, `incremental/publisher.rs`, and
  `subscription.rs:2260`), and caught-panic unwinding. `Transition(p, ev)` is
  the exact 28-pair transition table of `driver_transition`, pinned by
  `dispatch::tests::driver_transition_agrees_with_spec_on_every_pair`;
  `WaveTransition(p, ev)` is the exact 21-pair transition table of
  `wave_transition`, pinned by
  `dispatch::tests::wave_transition_agrees_with_spec_on_every_pair`.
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
  reached. [`asis/ChainedDispatchAsIs.tla`](asis/ChainedDispatchAsIs.tla) (456
  distinct states, depth 8, all 4 probes reached) models the code before the
  refactor, kept as evidence; it violates:
  - `NoPublisherWaveWhenCancelled` (CD-2): `publisher.rs` top-of-loop resume
    dispatch called `ChainedDispatch::run(d, cancellation)` without checking
    cancellation first, starting a primary wave after timeout while suppressing
    chained waves inside `poll_chained`. Reproduced by
    `dispatch::tests::cd2_chained_dispatch_run_does_not_start_primary_wave_when_already_cancelled`
    and `tests/regressions/implicit_states.rs::chained_dispatch_states::cd2_incremental_resume_path_does_not_start_wave_after_timeout`.
  - `NoSubSetupWaveWhenCancelled` (CD-3): `subscription.rs`
    `create_source_event_stream` constructed `DispatchDriver::new(fut, ...)`
    without `.with_cancellation(...)`, starting dataloader waves after
    subscription setup timed out. Reproduced by
    `chained_dispatch_states::cd3_subscription_setup_dispatch_driver_respects_cancellation_timeout`.
  - `NoSpuriousYieldAfterProgress` (CD-4): `ChainedDispatch::poll_chained`
    declared `saw_empty_wave` outside `loop`, latching it across
    `any_progressed` passes so newly queued chained keys on Pass 2 spuriously
    yielded via `wake_by_ref()`. Reproduced by
    `dispatch::tests::cd4_chained_dispatch_does_not_spuriously_yield_after_mixed_empty_and_progress_pass`.
  - `PanicLeavesDoneAndDisposed` (CD-5): `ChainedDispatch::poll_chained`,
    `DispatchDriver::poll`, and `JoinAll::poll_with` polled in place, leaving
    sibling waves / `inner` alive on caught unwinds instead of transitioning to
    `Done` and dropping them immediately. Reproduced by
    `dispatch::tests::cd5_chained_dispatch_caught_panic_transitions_to_done_and_drops_sibling_waves`
    and `cd5_dispatch_driver_caught_panic_transitions_to_done_and_drops_inner`.
  Fixed: `ChainedDispatch` uses `ChainedStorage` + `wave_transition` (clearing
  `AfterEmptyWave -> Polling` on `PassProgressed`), `ChainedDispatch::run` and
  `publish` guard on `Cancellation::is_cancelled`, `create_source_event_stream`
  passes `.with_cancellation(...)`, and `ChainedDispatch::poll_chained`,
  `DispatchDriver::poll`, and `JoinAll::poll_with` move active storage out
  before polling.
- [`DefaultCoercion.tla`](DefaultCoercion.tla) models the 3-state DFS
  topological default-value coercer (`DefaultCoercionState` +
  `resolve_input_field_default` in `src/schema_builder.rs`), verifying O(V + E)
  single-evaluation per field, exact circular-default rejection, and
  independence from unrelated `InputObject` definitions.
- [`FieldTiming.tla`](FieldTiming.tla) models one `FieldTimingInstrumentation`
  shared by concurrent executions (any interleaving of their hooks, plus
  cancellation). Each execution owns a session keyed by its `ExecutionId`;
  `Transition(p, ev)` is the exact table of `timing_transition` in
  `src/instrumentation.rs`, pinned on all 8 `(TimingPhase, TimingEvent)` pairs
  by `instrumentation::tests::timing_transition_agrees_with_spec_on_every_pair`.
  [`asis/FieldTimingAsIs.tla`](asis/FieldTimingAsIs.tla) is the model of the
  old single shared buffer, kept as evidence: it violates `NoForeignSamples`
  and `NoLostSamples` (reproduced by `tests/implicit_states.rs`
  `field_timing_sessions::*`).

- [`SubscriptionStream.tla`](SubscriptionStream.tla) models a subscription's
  response stream (`SourceEventMapper` wrapped in `ResponseStream`,
  `src/subscription.rs`) driven by an async runtime and a hostile
  environment: the producer queues up to `N` events then completes or fails;
  each event's execution finishes at once or later, and may panic; the source
  may await a load on the subscription's own dataloader before each event;
  the consumer polls when woken (or spuriously), abandons a pending `next()`
  (a lost `select!`), catches a panic and polls again, drops or closes the
  stream at any time. `Transition(p, e)` is `subscription_transition`, pinned
  on all 36 `(SubscriptionPhase, SubscriptionEvent)` pairs by
  `subscription::tests::transition_table_agrees_with_the_model`; every phase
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
  7,872).
  [`asis/SubscriptionStreamAsIs.tla`](asis/SubscriptionStreamAsIs.tla) is
  the model of the code before this pass (PR #32), kept as evidence. It
  violates (TLC reports the first violated invariant of each state, so a
  probe listed after them can show as unreached):
  - `NextResolves` (S-1): a source stream that awaits a load through a
    loader taken from the subscribe resolver's context (the subscription's
    own scope, `ExecutionRequest::dispatcher`) waited forever: that
    dispatcher was only driven during the subscribe step. Reproduced by
    `artemis-server`'s
    `tests/subscription_states.rs::a_source_awaiting_the_subscriptions_loader_is_dispatched`.
    Fixed by pulling from the source through a `DispatchDriver` with the
    request's dispatcher (`NextEvent`).
  - `UnwoundOwnsNothing` and `PollAfterPanicIsNone` (S-2): a panicking
    resolver (or source) left the stream `Executing` with a poisoned
    execution and its source alive; polling again panicked again.
    Reproduced by `tests/subscription_states.rs`
    (`a_panicking_event_leaves_the_stream_finished`,
    `a_panicking_source_leaves_the_stream_finished`). Fixed in
    `ResponseStream::poll_next`, which moves the inner stream out for the
    poll and only puts it back if the poll returned.

  With the source not loading through the subscription's loaders, the
  as-is model passes `NextResolves` and every other property but the two
  panic ones: the rest of the lifecycle (order, buffering, fusing,
  cancellation in every phase, wake-ups) was already right.

- [`Publisher.tla`](Publisher.tla) models the incremental delivery
  publisher (`src/incremental/publisher.rs`): the graph of deferred
  fragments, deferred grouped field sets and streams, the payload loop
  (`publish`) and the consumer, under every order in which execution units
  finish, fail (null bubbling to a fragment's root, a stream item or
  source error) or are cancelled, and with the consumer dropping the stream
  at any point. The graph operations are recursive operators mirroring the
  Rust functions one to one; `RT(p, e)` is `record_transition`
  (`src/incremental/lifecycle.rs`), pinned on every row by
  `lifecycle::tests::record_table_is_pinned`. Six query shapes are chosen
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
  transitions to `Cancelled`. `PT(p, e)` is `publisher_transition`, pinned
  row by row across all 30 `(PublisherPhase, PublisherEvent)` pairs by
  `incremental::lifecycle::tests::publisher_table_is_pinned` (alongside
  `record_table_is_pinned` across all 35 `(RecordPhase, RecordEvent)` pairs);
  `PhaseAgrees`, `HookAgrees`, and `NoCancelAfterLastPayload` check the phase
  and `OwnedRequestHooks` against the loop (including a 7th `"single"`
  scenario for `InitialComplete` and `DropAfterDone` for dropping without
  polling `None`). The dense fragment table
  (`Vec<Option<Fragment>>` by discovery key, filled out of key order when
  a unit that recorded a fragment finishes after a later one) is keyed by
  name in the model and pinned by `tests/incremental_equivalence.rs`
  `fragments_recorded_out_of_key_order`. 77,092 distinct states (depth 55)
  with `MaxBatches = 2` (items per stream; 89,694 before `Draining` was
  removed), all 15 probes reached.
  [`asis/PublisherHooksAsIs.tla`](asis/PublisherHooksAsIs.tla) (44 distinct
  states, depth 7) models the old `Draining` + `YieldOnce` handoff coupled
  with `OwnedRequestHooks` and panics, kept as evidence. It violates:
  - `NoCancelAfterLastPayload`, `HooksEndedWhenLastReceived`, and
    `CompletedPhaseAfterLastPayload` (PH-1): both `InitialComplete` and
    `LastPayload` transitioned `phase` to `Draining` and suspended on
    `YieldOnce(false)` before `out.transition(Taken)` and
    `owned_hooks.finish(None)`. A consumer stopping on `hasNext: false` /
    `payload.is_last()` and dropping `ResponseStream` without polling again
    for `None` dropped the live `publisher` future, firing
    `on_request_cancelled` instead of `on_request_end` and transitioning
    `Draining --Cancel--> Cancelled`. Reproduced by
    `tests/incremental_states.rs::dropping_stream_after_initial_complete_runs_on_request_end`,
    `dropping_stream_after_last_payload_runs_on_request_end`, and
    `early_drop_cancels_and_extra_poll_after_last_payload_is_none`.
  - `PanicEndsFailed` (PH-2): `out.transition(Taken)` moved `phase` to
    `Completed` before `owned_hooks.finish(None)`, so a panic inside
    `on_request_end` left `phase = Completed` instead of `Failed` (masking
    `ProbePanicInRequestEnd`).
  Fixed: `publish` returns `FinalPayload::{InitialComplete, LastPayload}`,
  `response_stream` closes `owned_hooks.finish(None)` before calling
  `out.finish_with(final_payload)` (which transitions directly to `Completed`
  without `YieldOnce`), and `IncrementalStream::drop` updates `shared.phase`
  (with `Completed | Cancelled | Failed` absorbing both `Cancel` and `Panic`)
  before dropping `self.publisher`.
  [`asis/PublisherAsIs.cfg`](asis/PublisherAsIs.cfg) runs `Publisher.tla`
  with `Fixes = FALSE` (PR #39's graph logic). It violates:
  - `NoPanic` (I-1): a fragment failing in the poll that released it
    cancelled one of its grouped field sets after the loop had queued it to
    start; `task_future` panicked on the missing record. Reproduced by
    `tests/incremental_states.rs::a_group_cancelled_in_the_poll_that_started_it_is_not_run`.
    Fixed: the loop only starts tasks whose record is still live.
  - `EveryAnnouncedCompletes` (I-2): a stream found in a set shared by two
    fragments was announced when one completed; the other then failed and
    `cancel_descendants` cancelled the announced stream, which never got
    its `completed` (the response ended with it pending). Reproduced by
    `an_announced_stream_outlives_the_failure_of_a_sibling_parent`. Fixed:
    only streams not yet announced are cancelled with a parent.
  - `NoDataAfterCompleted` (I-3): shared data went under the id of the
    deepest fragment even when that fragment had already completed with
    errors. Reproduced by
    `shared_data_is_not_delivered_under_a_completed_fragment`. Fixed: the
    best id is a fragment still executing (graphql-js
    `_getBestIdAndSubPath` skips released records).
  - `ParentFirst` (I-4): a nested fragment whose fields come before its
    parent's in the selection was attached before the parent's grouped
    field set was linked, so it was promoted to the root: announced with
    its parent and delivered before it, and not cancelled with it.
    Reproduced by `a_nested_fragment_listed_first_still_waits_for_its_parent`
    and `a_nested_fragment_listed_first_is_cancelled_with_its_parent`.
    Fixed: `add_records` links every grouped field set before attaching
    any fragment.
  - `FailureReported` (I-5): a fragment that failed before it was announced
    vanished; graphql-js announces it when its parent completes and
    completes it with the errors ("Announces a nested fragment before
    completing its shared failure"). Reproduced by
    `a_fragment_that_failed_before_it_was_announced_reports_the_failure`.
    Fixed with `RecordPhase::Failed` (`Pending --Fail--> Failed
    --Release--> Errored`).
  The probe `ProbeNestedAnnouncedLater` is unreachable as is (I-4: the
  nested fragment was never announced after its parent).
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
  reached.
  [`asis/IncrementalDispatchAsIs.cfg`](asis/IncrementalDispatchAsIs.cfg)
  (`Fixes = FALSE`, 352 states) violates `DeferredLoadResolves` (I-6): a
  stream with a ready item resumes in every iteration, so the units are
  never all pending at once and the driver never starts the wave; the
  deferred load starves as long as the stream produces. Reproduced by
  `tests/dataloader_integration.rs::a_ready_stream_does_not_starve_a_deferred_load`.
  Fixed: before resuming streams, the loop checks `Cancellation` (exiting
  cleanly if cancelled, CD-2) and runs `ChainedDispatch::run(d, cancellation)`
  if units are running and keys are queued.

  Behaviour verified outside the models: `tests/incremental_states.rs::a_running_group_cancelled_by_failures_closes_its_hooks`
  (a running unit cancelled by failures has its future dropped at once and
  its execute hooks closed with `on_execute_cancelled`, exactly once per
  unit).

- [`HookClose.tla`](HookClose.tla) models the close half of the wrapping
  hooks' pairing guarantee: one guard closing `N` open hooks in reverse
  order when the request finishes or is dropped, with any hook call able to
  panic. Every guard (`RequestHooks`, `OwnedRequestHooks`,
  `ExecuteHooksRange`, `RequestStartGuard`, the `Respond` loops of
  `start_request_mut` / `start_request_ref`, the subscription's
  `finish_request` / `cancel_request`) now goes through `close_transition`
  and `close_hooks` (`src/instrumentation.rs`). `Transition(p, ev)` is
  `close_transition`, pinned on all 16 `(ClosePhase, CloseEvent)` pairs by
  `instrumentation::tests::close_transition_agrees_with_spec_on_every_pair`.
  It checks that each hook is closed at most once (`AtMostOneClose`) and,
  unless the process aborted on a double panic, exactly once
  (`ExactlyOneClose`), that a clean finish cancels nobody
  (`NoCancelOnCleanFinish`), that once a close panicked the rest are
  cancelled (`EndsThenCancels`) and that a guard ends `Closed`
  (`ClosedWhenDone`). 40 distinct states with `N = 3`, `MaxPanics = 2`,
  all 4 probes reached. The as-is models are evidence (H-1):
  [`asis/HookCloseAsIsBorrowed.cfg`](asis/HookCloseAsIsBorrowed.cfg)
  (`RequestHooks` before the fix, 46 states) violates `AtMostOneClose`
  and `ExactlyOneClose`: a panicking `on_request_end` dropped the guard,
  whose `Drop` called `on_request_cancelled` on hooks that had already
  ended. [`asis/HookCloseAsIsDisarmed.cfg`](asis/HookCloseAsIsDisarmed.cfg)
  (the other guards, 25 states) violates `ExactlyOneClose`: they disarmed
  before the loop, so a panic left the remaining hooks unclosed, and a
  panicking `on_*_cancelled` during `Drop` did the same. Reproduced by
  `tests/hook_states.rs` (`a_panicking_on_request_end_*`,
  `a_panicking_on_execute_end_still_closes_outer_execute_hooks`,
  `a_panicking_on_request_cancelled_still_cancels_outer_hooks`). Fixed:
  each close hook runs under `catch_unwind`, a panic turns the remaining
  closes into cancels, and the first payload is resumed once every hook is
  closed. (`ProbeUnwoundEnding` is unreachable in the as-is models: the old
  code never continued after a panic.)
- [`RequestEntry.tla`](RequestEntry.tla) models the start of a request on
  each entry path (`execute`, `execute_document`, `subscribe`,
  `execute_incremental`): two hooks, each with any phases, any outcome of
  `on_request_start` and optional request edits, then the branch chosen
  from the phases still active. `Branch(effective)` is `entry_branch`
  (`src/executor.rs`), pinned on all 64 sets of active phases by
  `executor::tests::entry_branch_agrees_with_spec_on_every_phase_set`. It
  checks that edits made in `on_request_start` (also by a hook that then
  returned `Skip`) reach the request that runs (`EditsApplied`), that a
  `Continue` hook is always closed by a guard (`ContinueIsGuarded`) and no
  guard is built without one (`GuardOnlyWhenActive`). 24,832 distinct
  states, all 4 probes reached.
  [`asis/RequestEntryAsIs.cfg`](asis/RequestEntryAsIs.cfg) violates
  `EditsApplied` (H-2): on `execute_document`, which borrows the request
  and keeps edits in `RequestRefOverrides`, the `Uninstrumented` and
  `ParseValidateOnly` branches dropped them (variables, operation name,
  extensions, data set before a `Skip`). Reproduced by
  `tests/hook_states.rs::request_edits_before_skip_apply_on_execute_document*`.
  Fixed: both branches carry the overrides into `execute_document`.
- [`RequestInstrumentations.tla`](RequestInstrumentations.tla) models
  `ExecutionRequest`'s dual instrumentation storage (`pub instrumentations` and
  private `shared_instrumentations` in `src/executor.rs`) together with
  `PhaseMasks` bit-index alignment across every entry path (`execute`,
  `execute_document`, `subscribe` for both subscription and incremental
  operations, and `execute_incremental`) and `start_request_mut` /
  `start_request_ref` (`src/instrumentation.rs`). `StorageTransition(p, ev)` is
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
  reached. [`asis/RequestInstrumentationsAsIs.tla`](asis/RequestInstrumentationsAsIs.tla)
  (2,046 distinct states) is the model of the old code, kept as evidence; it
  violates `NoDroppedHooks` (direct push to `req.instrumentations` after
  `with_shared_instrumentations` caused `effective_instrumentations()` to drop
  all shared hooks on all four entries), `NoWrongSlotInvocation` (`start_request_mut`,
  `subscribe`, and `execute_incremental` merged `[shared..., owned...]` via
  `take_owned_instrumentations()` after `PhaseMasks` had been computed against
  `owned` only, shifting bit indices onto the wrong hook slots),
  `CanonicalOrderPreserved` (`with_instrumentation` and
  `with_shared_instrumentations` appended `shared` after existing `owned`),
  `NoStaleStartedWhenInactive` (`subscription.rs` passed raw `started` to
  `incremental::response_stream` when all `REQUEST` hooks returned `Skip`), and
  `StoragePreservedOnUnwind` (`start_request_mut` moved instrumentations out and
  skipped `restore_owned_instrumentations` on panic unwind). Reproduced by
  `tests/implicit_states.rs::request_instrumentations::*` and
  `executor::tests::start_request_mut_preserves_instrumentations_on_unwind`.
  Fixed: owned entries call `normalize_instrumentations()` before
  `PhaseMasks::from_slice`, `execute_document` calls `resolve_instrumentations()`
  once (zero allocation unless `Split`), builders merge `[shared..., owned...]`,
  `start_request_mut` borrows disjoint fields in place via
  `split_for_request_start` (removing `restore_owned_instrumentations`), and
  `subscribe_instrumented` gates `started` on `has_active_request`.
- [`ParseValidation.tla`](ParseValidation.tla) models parse-chain validation
  attribution (`ParseValidationState`, `ParseValidationPhase`,
  `ParseValidationEvent`, `ParseValidationAction`,
  `parse_validation_transition`, `NextParse::run`, and `run_parse_chain` in
  `src/instrumentation.rs`; `parse_request` and `prepare_operation_parts` in
  `src/executor.rs`). `ValidationTransition(p, ev)` is the exact 12-row
  transition table of `parse_validation_transition`, pinned across all 12
  `(ParseValidationPhase, ParseValidationEvent)` pairs by
  `instrumentation::tests::parse_validation_transition_agrees_with_spec_on_every_pair`.
  `ParseValidationState` carries `(by, Weak<ast::Document>)` only in its
  `Validated` variant (eliminating address-reuse ABA and detecting
  `Arc::make_mut` mutations on unique `Arc`s). It checks representation
  alignment (`StateMatchesPhase`, `FinalFlagAgreesWithState`), built-in
  validation and fragment-cycle guard execution on unvalidated documents
  (`UnvalidatedRunsBuiltInValidation`, `UnvalidatedRunsCycleGuard`), absence of
  latched validation on `Err` (`ErrorNeverLatchesValidated`), exact validator
  attribution across pass-through, swaps, downgrades, and error recovery
  (`AttributedValidatorExact`), and exact `needs_cached_validate` dispatch
  (`ValidationHookDispatchExact`). 438 distinct states, depth 9, all 9 probes
  reached. [`asis/ParseValidationAsIs.tla`](asis/ParseValidationAsIs.tla)
  (378 distinct states) models the old `Cell<Option<usize>>` one-way latch,
  kept as evidence; it violates:
  - `UnvalidatedRunsBuiltInValidation` and `UnvalidatedRunsCycleGuard` (PV-1):
    an outer `wrap_parse` hook delegating to an inner `ParseResult::validated`
    hook and then downgrading/replacing the result with `ParseResult::parsed`
    (`validated: false`) left `validated_by = Some(inner)` latched, skipping
    both built-in GraphQL validation (under `validate: true`) and
    `fragment_cycles::cycle_through_field` (under `validate: false`).
  - `AttributedValidatorExact` and `ValidationHookDispatchExact` (PV-2):
    an outer `wrap_parse` swapping inner's `validated(doc_a)` for
    `validated(doc_b)` (or a 3-layer downgrade/error followed by outer
    re-validation) kept `validated_by` pinned to `inner`, causing the outer
    supplier to run its own `wrap_validate` and skipping the inner hook's
    `PerRequest` `wrap_validate`.
  - `ErrorNeverLatchesValidated` (PV-3): returning
    `ParseResult { result: Err(...), validated: true }` latched `validated_by`
    to the failing hook without checking `result.is_ok()`, bypassing validation
    or mis-attributing `validated_by` when an enclosing hook recovered from the
    error.
  Reproduced by `tests/implicit_states.rs::parse_validation::*`. Fixed:
  `NextParse` threads `Cell<ParseValidationState>` driven exclusively by
  `parse_validation_transition`, clearing attribution on `Unvalidated`/`Error`,
  preserving inner attribution on same-`Arc` pass-through, and re-attributing
  to the returning hook on new or replaced validated documents.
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
  states, all 5 probes reached.
  [`asis/PersistedApqAsIs.cfg`](asis/PersistedApqAsIs.cfg)
  (`PersistedOperations::validation_cacheability() == DocumentOnly`, 209
  states) violates `RegistrationSticks` (H-3): with a `DocumentCache`
  outer to `PersistedOperations` and the source already cached, the
  registration was served from the cache, `PersistedOperations`'
  `wrap_validate` was skipped and the hash was never registered, so every
  hash-only request answered `PersistedQueryNotFound`. Reproduced by
  `tests/persisted_states.rs::apq_registers_when_an_outer_document_cache_serves_the_registration`.
  Fixed: `PersistedOperations` reports `PerRequest`, so its validate hook
  runs on every cache hit. The security properties held in both versions.
  The server's single-lookup route (`__resolve_for_server`) and the hook
  route are checked to agree exhaustively by
  `persisted_states::server_route_and_hook_route_agree_on_every_request_shape`
  (5 configurations, warm and cold, every request shape), not by a model.
- [`PersistedOperations.tla`](PersistedOperations.tla) models
  `PersistedOperations`'s explicit 5-variant `PersistedMode` enum, pure
  decision and lifecycle tables (`decide_request_plan`,
  `resolve_registration_plan`, `carried_decision_action`,
  `validate_stage_action`, `validate_commit_action`), `CarriedDecision` +
  `CarriedFingerprint` reuse across hostile outer `on_request_start`
  mutations, and deferred validation commit (`DeferredValidateCommits` in
  `src/persisted.rs` and `run_validate_chain` in
  `src/instrumentation/runners.rs`) across `TrustedRuntime::Manifest`
  `OnceLock` slots and bounded APQ caches. Every table is mirrored row-for-row
  and exhaustively pinned by `persisted::state_machine_tests::*` (80 + 20 + 8
  + 12 + 6 = 126 rows). It checks that `apq_not_supported` rejects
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
  reached.
  [`asis/PersistedOperationsAsIs.tla`](asis/PersistedOperationsAsIs.tla)
  (34,972 distinct states, depth 9, all 6 probes reached) models the old
  4-field struct (`trusted`, `allow_arbitrary`, `apq`,
  `explicit_not_supported`; 24 representable combinations for 5 valid modes)
  and direct `wrap_validate` admission, kept as evidence; it violates:
  - `NotSupportedRejectsDocIdWithQuery` (PO-1): `explicit_not_supported`
    guarded on `!matches!(pq_ext, Absent) || (!has_query && doc_id.is_some())`,
    silently ignoring `documentId` and executing `query` when both were sent.
    Reproduced by `tests/hooks/persisted_states.rs::po1_apq_not_supported_rejects_query_with_document_id`.
  - `TrustedEntryNeverDuplicatedInApq` (PO-2): `trusted_and_apq` registrations
    skipped `trusted`, re-parsing warm manifest entries, leaving cold manifest
    slots cold, and duplicating entries into the evictable APQ cache.
    Reproduced by `tests/hooks/persisted_states.rs::po2_trusted_and_apq_registration_uses_trusted_manifest_without_apq_duplication`.
  - `ManifestCacheOnlyWhenFullyValid` (PO-3): `wrap_validate` latched the
    permanent manifest `OnceLock` (and inserted into APQ) as soon as
    `next.run(ctx)` passed, before outer validators ran; an outer validator
    rejection left `OnceLock` permanently latched. Reproduced by
    `tests/hooks/persisted_states.rs::po3_outer_validator_rejection_does_not_latch_manifest_or_admit_apq`.
  - `NoStaleCarriedDecision` and `NoApqCachePoisoning` (PO-4): `decide_request`
    blindly consumed a `CarriedDecision` even after an outer
    `on_request_start` hook mutated `query`, `document_id`, or `extensions`,
    enabling APQ cache poisoning and allow-list bypass. Reproduced by
    `tests/hooks/persisted_states.rs::po4_carried_decision_invalidated_when_outer_hook_mutates_request`.
  Fixed: `PersistedMode` makes illegal combinations unrepresentable, all five
  decisions go through pure `const fn` tables, `CarriedDecision` captures a
  `CarriedFingerprint` and monotonic `owner_id`, and `wrap_validate` stages
  commits into `DeferredValidateCommits` flushed by `run_validate_chain` only
  when `result.is_ok()`.
- [`DocumentCacheTable.tla`](DocumentCacheTable.tla) models one shard of
  `DocumentCache` (`ShardState` + `CacheStorage`, `src/cache.rs`): the
  cache-level pre-shard gate (`CacheGate(mode, fit)`, exact 4-row table of
  `cache_insert_gate`, pinned by
  `cache::tests::cache_insert_gate_agrees_with_spec_on_every_pair`), the
  explicit shard insert/update admission state machine
  (`InsertTransition(p, ev)`, exact 60-pair table of `insert_transition`,
  pinned by `cache::tests::insert_transition_agrees_with_spec_on_every_pair`),
  the open-addressing table that is also the CLOCK ring, its growth, cluster
  repair after a removal, single- and multi-victim CLOCK eviction (excluding
  a resident key during a weight-increasing update so it never self-evicts or
  gets lost on rejection), in-place update, and TinyLFU admission (the sketch
  abstracted to any candidate frequency and ageing at any time), with any
  insert, oversized insert, disabled-cache insert, lookup, removal, or clear
  in any order, and zero hidden TLA+ rollback. It checks that every resident
  entry is reachable from its home slot (`Findable`), no key is resident twice
  (`NoDuplicates`), a probe always ends (`ProbingTerminates`), the table never
  grows past `2 * max_entries` (`NoSlotsBeyondCap`), `len` and `bytes` match
  the table (`LenAccurate`, `BytesAccurate`) and stay within the limits
  (`WithinBounds`), resident frequencies and the hand stay in range
  (`ResidentFreqPositive`, `HandInRing`), no transition hits `Invalid`
  (`NoInvalidTransition`), rejected updates preserve resident entries and
  occupancy (`RejectedUpdatePreservesResident`, `RejectedNeverSilentlyDrops`),
  and disabled-cache rejection stats match the configured byte limit
  (`DisabledRejectionStatAccurate`). 115,669 distinct states (depth 19) with
  three colliding keys (`Weights = {1, 2}`, `MaxEntries = 3`, `MaxBytes = 3`,
  `MaxFreq = 2`), all 13 probes reached; no violation. The bound cannot tell a
  repair of only the first of several holes from the real one (or a
  weight-increasing resident update evicting two victims), so
  `cache::tests::multi_victim_eviction_keeps_every_resident_findable`,
  `cache::tests::resident_weight_increase_evicts_colder_victims_and_survives_cluster_relocation`,
  and `cache::tests::colliding_weight_varying_updates_never_lose_residents_on_rejection`
  check the same properties directly on `ShardState`.
  [`asis/DocumentCacheUpdateAsIs.tla`](asis/DocumentCacheUpdateAsIs.tla)
  (2,625 distinct states, depth 12) models the old `insert_inner` and
  `disabled_rejected` behavior without TLA+ rollback, kept as evidence; it
  violates:
  - `RejectedOneShotPreservesResident` (DC-1a, 32 violating states) and
    `RejectedSweepPreservesResident` (DC-1b, 8 violating states): when a
    resident key was re-inserted with a larger weight that did not fit in
    place, `ShardState::insert_inner` unconditionally called
    `self.remove_at(slot_idx)` before consulting `TinyLfuFilter` or
    `evict_for_admission`, permanently deleting the resident entry (with
    `evictions == 0` and shrunken `len`/`bytes`) whenever admission returned
    `RejectedByAdmission` (masking `RejectedNeverSilentlyDrops`,
    `ProbeUpdateRejectedOneShot`, and `ProbeUpdateRejectedCold`). The earlier
    `DocumentCacheTable.tla` missed this because `Admit` used `UNCHANGED
    <<slots, len, bytes>>` on rejection, silently rolling back the removal.
    Reproduced by
    `cache::tests::dc1a_rejected_one_shot_weight_increase_preserves_resident_entry`
    and
    `cache::tests::dc1b_rejected_sweep_weight_increase_preserves_hot_resident_entry`.
  - `DisabledRejectionStatAccurate` (DC-2, 1,220 violating states): a
    zero-capacity cache (`max_entries == 0` or `max_cacheable_bytes == 0`)
    incremented a single `disabled_rejected` counter that `stats()` always
    reported in `rejected_too_large`, misclassifying within-byte-limit inserts
    on `max_entries == 0` caches and zero-weight inserts on `max_bytes == 0` /
    `max_document_bytes == 0` caches (masking `ProbeDisabledWithinLimit`).
    Reproduced by
    `cache::tests::dc2_disabled_cache_separates_too_large_from_admission_rejection`.
  Fixed: `CacheStorage::{Disabled, Enabled}` + `cache_insert_gate` preserve
  `max_cacheable_bytes` and separate `rejected_too_large` from
  `rejected_by_admission`; `ShardState::insert_inner` runs through
  `insert_transition` and keeps any resident entry intact in `slots` (excluding
  its slot in `evict_for_admission`), re-locating and updating it in place
  only after eviction succeeds.
- [`LocalContextTree.tla`](LocalContextTree.tla) models `LocalContextUpdate`
  (`ExtendOne`, `ExtendMany`, `Replace`), `LocalContextTree` (`Scoped`,
  `List`), `ResolvedValue::with_update` / `replace_local` / `clear_local` /
  `wrap_update`, and `WithLocal::into_resolve_output` (`src/local_context.rs`,
  `artemis-server/src/local.rs`). `TransitionPlan(state, mode, updKind)` is
  the exact 24-row transition table of `tree_transition_plan`
  (`src/local_context.rs`), pinned across all 24 `(TreeStateKind,
  TreeComposeMode, UpdateKind)` triples by
  `local_context::tests::tree_transition_plan_agrees_with_spec_on_every_triple`.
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
  `MaxSteps = 2` (18,967 at `MaxSteps = 3`), all 13 probes reached.
  [`asis/LocalContextTreeAsIs.tla`](asis/LocalContextTreeAsIs.tla) models
  the code before the fix (PR #71, 1,418 distinct states). It violates:
  - `ClearLocalClearsItems` (LC-1) and `ReplaceLocalReplacesItems` (LC-2):
    calling `ResolvedValue::clear_local()` or `replace_local()` on a list
    with per-item context (e.g., from a `FieldWrapper`) kept `items`
    intact, leaking item-level context past the clear/replace. Reproduced by
    `tests/local_context_states.rs::clear_local_on_list_clears_per_item_context`
    and `replace_local_on_list_replaces_per_item_context`. Fixed: `ApplyOnTop`
    with `Replace` drops `items`.
  - `ItemSemanticsMatch` (LC-3): calling `ResolvedValue::with_local()` on a
    list with per-item context left conflicting item keys shadowing the
    wrapper and let item-level `clear_local()` wipe out the wrapper's
    update. Reproduced by
    `tests/local_context_states.rs::with_local_on_list_overrides_item_key_and_applies_on_top_of_item_clear`.
    Fixed: `ApplyOnTop` with `Extend` pushes the extension into items
    (`PushExtend`), removing overridden item keys and re-applying the
    extension on top of item `Replace` nodes.
  - `NodeSemanticsMatch` (LC-4): `WithLocal<T>::into_resolve_output` and
    `LocalContextTree::wrap` inverted shadowing and `clear`/`replace`
    precedence between `WithLocal<WithLocal<T>>` (outer won) and
    `WithLocal<Vec<WithLocal<T>>>` (inner won), and violated the left-action
    law `wrap(u1, wrap(u2, T)) == wrap(compose(u1, u2), T)`. Reproduced by
    `tests/local_context_states.rs::wrap_obeys_outer_wraps_inner_precedence_and_action_law`
    and `artemis-server`'s
    `tests/local_context_states.rs::nested_with_local_matches_list_with_local_precedence_and_clear_semantics`.
    Fixed: `OuterScope` composes `compose(outer, inner)` and
    `WithLocal::into_resolve_output` calls `ResolvedValue::wrap_update`.
  - `TreeCanonical` (LC-5): empty and 1-entry `ExtendMany` survived
    `and_with_arc`, `compose`, `ResolvedValue::with_update`,
    `WithLocal::with_update`, and `LocalContextTree::list`, and all-`None`
    `items` survived `wrap`. Reproduced by
    `tests/local_context_states.rs::canonical_update_and_tree_representation`
    and `artemis-server`'s
    `tests/local_context_states.rs::with_local_empty_with_noop_update_stays_none`.
    Fixed: canonicalization collapses empty `ExtendMany` to `None`, 1-entry
    `ExtendMany` to `ExtendOne`, and empty/all-`None` `items` to `None`.
- [`StreamLocal.tla`](StreamLocal.tla) models `@stream` list splitting and
  batch continuation with `LocalContext` (`src/incremental/exec.rs`,
  `src/incremental/publisher.rs`). `SplitPlan(mode, prefix, tail)` is the exact
  12-row transition table of `stream_split_plan` and
  `BatchTransition(srcKind, ev)` is the exact 36-pair transition table of
  `stream_batch_transition` (`src/incremental/exec.rs`), pinned on every row
  by `incremental::exec::tests::stream_split_plan_agrees_with_spec_on_every_triple`
  and `incremental::exec::tests::stream_batch_transition_agrees_with_spec_on_every_pair`.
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
  probes reached.
  [`asis/StreamLocalAsIs.tla`](asis/StreamLocalAsIs.tla) models the code before
  the refactor (12,916 distinct states, all 12 probes reached). It violates:
  - `CanonicalInitialLocals` (SL-1): `complete_list` kept raw `per_item` when
    `items.len() < initial_count` (even when empty, all-`None`, longer than
    `items.len()` with only out-of-bounds `Some`, or holding no-op
    `LocalContextTree`s), and retained no-op trees on both sync streaming
    prefixes and `Resolved::Stream`. Reproduced by
    `incremental::exec::tests::canonical_initial_locals_drops_oob_and_noop_entries`.
    Fixed: `canonicalize_item_locals` truncates to slice length, canonicalizes
    entries, and collapses all-`None` slices to `None`.
  - `CanonicalSyncSource` (SL-2): `complete_list` always boxed tail items into
    `Vec<ResolvedValue>` and built `StreamSource::SyncScoped` whenever
    `per_item` was `Some`, even when `items.len() == initial_count` (empty
    tail), `per_item.len() <= initial_count` (shorter `per_item`), or every
    tail slot was `None` / no-op. Reproduced by
    `incremental::exec::tests::canonical_sync_source_uses_empty_or_sync_when_tail_has_no_locals`.
    Fixed: `stream_split_plan` selects `StreamSource::Empty` for empty tails,
    `StreamSource::Sync(Vec<Value>)` when the tail has no canonical per-item
    trees, and `StreamSource::SyncScoped { values, locals }` (without
    `ResolvedValue` re-boxing) only when the tail has real per-item context.
  - `CanonicalBatchItemLocals` (SL-3): `split_resolved_items`,
    `start_stream_batch`, and `run_stream_batch_body` kept non-canonical no-op
    `LocalContextTree`s as `Some(vec![Some(noop)])`. Reproduced by
    `incremental::exec::tests::canonical_batch_item_locals_drops_noop_async_item_tree`.
    Fixed: `canonicalize_single_item_local` canonicalizes async item trees on
    extraction and `SyncScoped` stores pre-canonicalized `locals`.
- [`StreamBatchHandoff.tla`](StreamBatchHandoff.tla) models the single-owner
  handoff of `Box<StreamRecord>` and `(BatchEnd, Vec<NewRecord>)` across
  `run_execute_chain(...).await` in `run_stream_batch_instrumented`
  (`src/incremental/exec.rs`). `HandoffTransition(p, ev)` is the exact 16-pair
  transition table of `stream_batch_handoff_transition`, pinned on every row by
  `incremental::exec::tests::stream_batch_handoff_transition_agrees_with_spec_on_every_pair`.
  A single `Mutex<StreamBatchHandoff>` (`Pending(Box<StreamRecord>) |
  Running(StreamSourceKind) | Completed { end, records } | Collected`, with
  `Drop` driving `OuterDrop`) replaces the two separate `record_in` / `out_slot`
  mutexes, making `(Some(record), Some(output))` unrepresentable and handling
  mid-flight cancellation / caught unwinds explicitly via
  `StreamBatchEvent::WrapCancelled`. It checks transition validity
  (`NoInvalidHandoffTransition`, `NoInvalidBatchTransition`), variant/payload
  alignment (`VariantPayloadMatchesPhase`), single-owner `StreamRecord` /
  `ItemStream` discipline across every `.await` and drop point
  (`RecordOwnershipExact`), preservation of completed `(end, records)`
  (`CompletedPreservesEndAndRecords`), and clean exhaustion on abort
  (`AbortedEndsExhausted`). 106 distinct states, depth 5, all 12 probes reached.
  [`asis/StreamBatchHandoffAsIs.tla`](asis/StreamBatchHandoffAsIs.tla) models
  the old dual `record_in` / `out_slot` mutexes, kept as evidence (106 distinct
  states, depth 5); it violates `NoPanic` (SBH-1, 6 violating states): if an
  async `wrap_execute` hook polls `next.run(ctx)` past `record_in.take()` while
  `run_stream_batch_body` suspends (on an async `ItemStream` or an async child
  resolver for `Sync`, `SyncScoped`, or `Async`) and then cancels/drops the
  inner future or catches an unwind and returns a fallback `ExecutionResponse`,
  the post-`await` collector saw `(record_in: None, out_slot: None)` and
  panicked (`"stream record still present after short-circuit"`), masking
  `ProbeCancelAsyncBody`, `ProbeCancelSyncBody`, and `ProbeCaughtUnwind`.
  Reproduced by `tests/incremental_states.rs::wrap_execute_cancelling_pending_async_stream_batch_does_not_panic`,
  `wrap_execute_cancelling_pending_sync_stream_batch_does_not_panic`, and
  `wrap_execute_catching_panic_in_stream_batch_does_not_panic`. Fixed:
  `StreamBatchHandoff` tracks `Running(StreamSourceKind)` once `take_record()`
  moves `StreamRecord` into the body future, and `collect()` transitions
  `Running` through `StreamBatchEvent::WrapCancelled -> FinishExhausted`
  without panicking.

- [`IncrementalExecuteHandoff.tla`](IncrementalExecuteHandoff.tla) models the
  single-owner handoff of `Vec<NewRecord>` and response/data reconciliation
  across `run_execute_chain(...).await` in `run_initial` and
  `run_group_instrumented` (`src/incremental/exec.rs`,
  `src/incremental/publisher.rs`). `HandoffTransition(p, ev)` is the exact
  28-pair transition table of `execute_handoff_transition`, pinned row-for-row
  by `incremental::exec::tests::execute_handoff_transition_agrees_with_spec_on_every_pair`.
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
  reached.
  [`asis/IncrementalExecuteHandoffAsIs.tla`](asis/IncrementalExecuteHandoffAsIs.tla)
  models the old `records_slot: Mutex<Vec<NewRecord>>` side-channel and raw
  `GroupDone::data: Option<Value>`, kept as evidence (658 distinct states,
  depth 6); it violates:
  - `NoPendingWithoutObjectData` (IEH-1/IEH-2): `run_initial` forwarded stale
    `records_slot` entries without re-filtering against `response.data` (or
    clearing `response.incremental`), emitting `pending` + `hasNext: true` with
    `data: None` / `data: null` / non-object `data` and running orphaned
    deferred/streamed work.
  - `AllDeliveredRecordsReachable` and `StreamDroppedWhenUnreachableOrAborted`
    (IEH-3/IEH-5): pruning a subtree (`null`, key removal, or wrong JSON value
    type) in `wrap_execute` for `run_initial` or `run_group_instrumented` left
    unreachable `Fragment`/`Group`/`Stream` records active and leaked live
    `ItemStream`s into `Publisher`.
  - `GroupSettleRequiresObjectData` (IEH-4, masking `ProbeGroupNullData` in
    as-is): `run_group_instrumented` passed `Some(Value::Null)` or non-object
    `response.data` straight to `Graph::group_done`, settling the deferred
    fragment with invalid `incremental[].data: null` instead of failing it.
  Reproduced by `tests/incremental/execute_handoff.rs::*`.

- [`SubscriptionEventLocal.tla`](SubscriptionEventLocal.tla) models the
  explicit per-event `LocalContext` routing state machine for subscriptions
  (`RootEventMode`, `EventTreeShape`, `EventLocalPlan`, `event_local_plan`,
  and `RoutedEventLocal::route` in `src/subscription.rs`, plus
  `RootFieldLocal::for_default_field` across all four depth-1 default-resolver
  sites in `src/executor.rs`: `AllDefault` / `AllDefaultWithTypename`,
  `HybridCustomAndDefault`, `execute_field_step`, and `WrappedFieldBase`).
  `RoutePlan(mode, shape)` is the exact 8-row transition table of
  `event_local_plan`, pinned on all 8 `(RootEventMode, EventTreeShape)` pairs
  by `subscription::tests::event_local_plan_agrees_with_spec_on_every_pair`.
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
  [`asis/SubscriptionEventLocalAsIs.tla`](asis/SubscriptionEventLocalAsIs.tla)
  models the code before this pass (stacked on commit `fdc7eec`, 1,034
  distinct states). It violates:
  - `RootHookSeesEventNodeLocal` (SEL-1) and `RootWrapperOuterScopeConsistent`
    (SEL-2): under `event_is_value == true`, `Subscription::event_local`
    applied node updates into `env.local_context` only for `Scoped { items:
    None }`, leaving `Scoped { update, items: Some(_) }` (including
    non-canonical all-`None` items) inside `root_field_local` with
    `env.local_context` left at `Subscription::local_context`. Root-field
    `on_field_start`, `on_field_end`, and `FieldWrapper::wrap_field` therefore
    missed the event's node-level update/clear, and `rv.wrap_update(W)`
    (`OuterScope`) reversed shadowing order between `ScopedOnly` and
    `ScopedList`. Reproduced by
    `tests/local_context_subscription.rs::root_field_hooks_and_wrapper_see_event_node_local_for_scoped_list`
    and `root_field_wrapper_outer_scope_is_consistent_between_scoped_only_and_scoped_list`.
    Fixed: `RoutedEventLocal::route` canonicalizes `event_tree` first and
    always applies node-level updates to `env.local_context`, forwarding only
    canonical `LocalContextTree::List` items in `root_field_local`.
  - `CustomResolverNoRootFieldLocal` (SEL-3) and `NoForeignRootFieldLeak`
    (SEL-4): when `event_is_value == false`, `event_local` populated
    `root_field_local` with `List(items)` even though custom root field
    resolvers never read it; and all four `executor.rs` default-resolver
    checks tested only `field_depth() == 1` (or `path.len() == 1`) without
    checking root-field identity, leaking `root_field_local` to sibling
    default-resolved root fields (e.g., under `validate(false)` in
    `HybridCustomAndDefault`, `execute_field_step`, and `WrappedFieldBase`).
    Reproduced by
    `tests/local_context_subscription.rs::custom_root_resolver_does_not_leak_event_item_locals_to_sibling_default_field`
    and `direct_root_field_does_not_leak_item_locals_to_wrapped_sibling_default_field`.
    Fixed: `event_local_plan` never populates `root_field_local` under
    `RootEventMode::CustomRootResolver`, and `RootFieldLocal::for_default_field`
    enforces both `field_name == root_field` and `field_depth == 1`.
  - `RootFieldLocalCanonical` (SEL-5): non-canonical `LocalContextTree` values
    constructed via `ResolvedValue::with_tree` (empty `ExtendMany`, all-`None`
    `List`, or `Scoped` with all-`None` `items`) were not canonicalized before
    routing. Fixed: `RoutedEventLocal::route` canonicalizes via
    `LocalContextTree::canonicalize` before dispatching on `event_local_plan`.
- [`ResolverRegistry.tla`](ResolverRegistry.tla) models `ResolverRegistry`
  field registration (`FieldEntry`, `FieldEntryKind`, `ResolverEntryEvent`,
  `resolver_entry_transition` in `src/resolver.rs`), per-request override
  precedence under `@stream` (`ResolvedLookup`, `resolve_stream_lookup` in
  `src/resolver.rs`, `TypeResolvers::resolve_for_stream` in `src/executor.rs`,
  and `incremental/exec.rs`), and `ServerBuilder::apply_wirings` wrapping a
  `ListStream` field (`crates/artemis-server/src/builder.rs`). Previously,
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
  probes reached.
  [`asis/ResolverRegistryAsIs.tla`](asis/ResolverRegistryAsIs.tla) models the
  dual-map code before this pass (481 distinct states, all 5 probes reached)
  and reports:
  - `MapsInSync` and `SameRegistryOverrideEffective` (RR-1): calling
    `register_list_stream` then `register_field` on the same registry updated
    `fields` while leaving the stale `ListStreamResolver` in `list_streams`, so
    plain queries ran the new field resolver while `@stream` ran the stale
    stream resolver. Reproduced by
    `tests/implicit_states.rs::resolver_registry::same_registry_field_override_clears_stale_list_stream`.
  - `RequestOverridePrecedence` (RR-2): overriding a schema `ListStream` field
    via per-request `ExecutionRequest::with_resolvers` + `register_field` left
    `req.get_list_stream()` as `None`, causing `@stream` to fall through to the
    schema's `ListStreamResolver` (silently ignoring the per-request override
    and skipping `FieldWrapper` hooks). Reproduced by
    `tests/implicit_states.rs::resolver_registry::per_request_field_override_takes_precedence_under_stream`.
  - `DirectiveWiringNotBypassed` (RR-3): `ServerBuilder::apply_wirings`
    wrapped the field's `CollectListStream` via `registry.register_field(...)`,
    which left the unwrapped `ListStreamResolver` in `list_streams`, allowing
    `@stream` queries to bypass directive wirings (including authorization
    guards and result transforms). Reproduced by
    `crates/artemis-server/tests/implicit_states.rs::directive_wiring_on_list_stream_is_not_bypassed_under_stream`.
- [`CacheControl.tla`](CacheControl.tla) models `CacheControlInstrumentation`
  (`CacheControlPhase`, `CacheControlEvent`, `CacheControlAction`,
  `cache_control_transition`, `CacheControlSessions`, `HeaderMergePhase`,
  `HeaderMergeEvent`, `HeaderMergeAction`, `header_merge_transition`,
  `HeaderEmitAction`, `header_emit_decision` in `src/cache_control.rs`) and
  incremental execution unit signaling (`ExecutionInfo::is_incremental_followup`
  in `src/instrumentation/mod.rs`, `run_initial_body` / `run_group_instrumented`
  / `run_stream_batch_instrumented` in `src/incremental/exec.rs`, and
  `PayloadBuilder::initial` in `src/incremental/wire.rs`). `SessionTransition`
  is pinned across all 12 `(CacheControlPhase, CacheControlEvent)` pairs by
  `cache_control::tests::cache_control_transition_agrees_with_spec_on_every_pair`,
  `HeaderMergeTransition` across all 6 `(HeaderMergePhase, HeaderMergeEvent)`
  pairs by `header_merge_transition_agrees_with_spec_on_every_pair`, and
  `HeaderEmitDecision` across all 12 `(HeaderMergePhase, bool, bool)` triples by
  `header_emit_decision_agrees_with_spec_on_every_triple`. Previously,
  `CacheControlState` stored one unkeyed `active: AtomicBool` (`Relaxed`) and
  one shared `Mutex<CacheControlTracker>` per request, `run_initial` invoked
  `on_execute_end` before `PayloadBuilder::initial` set `response.incremental`,
  abstract `wrap_field` `.map(...)` wrote after `.await` without checking
  session liveness, and header merging inspected only `headers.get(...)` (entry
  0). It checks per-`ExecutionId` session lifetime (`SessionIffRunning`),
  suppression of `Cache-Control` headers and `extensions.cacheControl` on
  incremental multi-payload initial and follow-up units
  (`NoHeaderOnIncrementalInitial`, `NoExtOnIncrementalUnits`), absence of
  cross-execution hint contamination (`NoForeignHints`), preservation of
  appended custom `Cache-Control` headers (`CustomHeaderNeverWiped`),
  restriction across all plugin-form entries (`MultiEntryRestrictsAll`),
  rejection of post-cancel abstract field completions
  (`NoPostCancelAbstractWrite`), and exact outcomes across single,
  `InitialComplete`, and concurrent query executions (`SingleResponseExact`,
  `InitialCompleteExact`, `ConcurrentQueriesExact`). 333 distinct states
  (depth 11), all 11 probes reached.
  [`asis/CacheControlAsIs.tla`](asis/CacheControlAsIs.tla) (397 distinct
  states, depth 12) models the old code, kept as evidence; it violates:
  - `NoHeaderOnIncrementalInitial` and `NoExtOnIncrementalUnits` (CC-1/CC-2):
    `run_initial_body` returned `response.incremental = None` before
    `on_execute_end` ran (and `run_group_instrumented` /
    `run_stream_batch_instrumented` also saw `incremental = None`), making
    `cache_control.rs:773` dead and emitting `Cache-Control` headers from
    initial fields alone while ignoring `PRIVATE` / `maxAge: 0` deferred
    fields (masking `NoExtOnIncrementalUnits` and `ProbeIncrementalEnded`).
    Reproduced by
    `tests/regressions/implicit_states.rs::cache_control_states::incremental_defer_suppresses_cache_control_header_and_extensions`.
  - `NoForeignHints` (CC-3): concurrent incremental units and overlapping
    executions sharing one unkeyed `CacheControlState` clobbered each other's
    `active` flag, `overall_max_age`, `overall_scope`, and `hints`. Reproduced
    by `cache_control_states::concurrent_incremental_units_do_not_emit_or_corrupt_cache_control`
    and `cache_control::tests::concurrent_executions_and_late_abstract_wrap_field_are_isolated`.
  - `CustomHeaderNeverWiped` (CC-4) and `MultiEntryRestrictsAll` (CC-5):
    `response.headers.get("cache-control")` checked only entry 0, wiping an
    appended `no-store` or ignoring a stricter appended `max-age=0, private` /
    `max-age=10, private`. Reproduced by
    `cache_control_states::multi_entry_cache_control_header_preserves_custom_and_restricts_all_entries`.
  - `NoPostCancelAbstractWrite` (CC-6): abstract `wrap_field` `.map(...)`
    wrote into `state.tracker()` after `.await` without checking whether the
    `ExecutionId` session was still recording. Reproduced by
    `cache_control::tests::concurrent_executions_and_late_abstract_wrap_field_are_isolated`.
  Fixed: `CacheControlState` keys sessions by `ExecutionId` under one `Mutex`
  driven by `cache_control_transition`, `on_execute_end` folds all
  `get_all("cache-control")` entries via `header_merge_transition` and
  `header_emit_decision`, `ExecutionInfo::is_incremental_followup()` skips
  follow-up units at start time, and `run_initial_body` marks pending
  incremental responses before `on_execute_end`.
- [`ResponseHeaders.tla`](ResponseHeaders.tla) models `ResponseHeaders`,
  `ResponseHeaderSink`, and `ResponseHeadersHandle` (`HeaderValidity`,
  `HeaderWriteAction`, `header_entry_decision`, `SinkPhase`, `SinkEvent`,
  `SinkAction`, `sink_transition`, `SinkStorage` in `src/headers.rs`) together
  with `run_initial_body`'s header draining in `src/incremental/exec.rs`.
  `EntryDecision(op, valid)` is pinned on all 4 `(HeaderOp, HeaderValidity)`
  pairs by `headers::tests::header_entry_decision_agrees_with_spec_on_every_pair`
  and `SinkTransition(p, ev)` is pinned on all 21 `(SinkPhase, SinkEvent)`
  pairs by `headers::tests::sink_transition_agrees_with_spec_on_every_pair`.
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
  distinct states, depth 6), all 9 probes reached.
  [`asis/ResponseHeadersAsIs.tla`](asis/ResponseHeadersAsIs.tla) (271 distinct
  states, depth 5) models the old code, kept as evidence; it violates:
  - `InvalidWriteNeverErasesValid`, `NoInvalidEntriesStored`, and
    `InvalidWriteDoesNotAllocate` (RH-1/RH-2): `ResponseHeaders::insert` called
    `vec.retain(...)` without checking RFC 9110 header name/value validity, so
    an invalid `Set` (e.g. CRLF injection) erased a prior valid `Cache-Control:
    no-store` before `artemis-axum` later skipped the invalid entry, and
    invalid writes allocated backing storage. Reproduced by
    `tests/regressions/implicit_states.rs::response_headers_states::invalid_set_header_does_not_erase_prior_valid_header`
    and `headers::tests::invalid_writes_do_not_allocate_and_boundary_validation_matches_rfc9110`.
  - `NoOrphanedWritesAfterClose` (RH-3): `ResponseHeaderSink::into_headers`
    fell back to `std::mem::take` when a `ResponseHeadersHandle` outlived the
    sink (and `Drop` left shared storage open), allowing late handle writes to
    allocate unobserved headers. Reproduced by
    `headers::tests::handle_writes_after_into_headers_or_drop_do_not_leave_orphaned_headers`.
  - `InitialCompletePreservesHeaders` (RH-4, masking
    `ProbeInitialCompleteDrained`): `run_initial_body` discarded
    `unit.ctx.response_headers`, dropping resolver headers even on
    `FinalPayload::InitialComplete` and hiding `Cache-Control: no-store` from
    `CacheControlInstrumentation::on_execute_end`. Reproduced by
    `response_headers_states::incremental_initial_complete_preserves_resolver_headers_and_no_store`.
  Fixed: `ResponseHeaders::insert`/`append` validate RFC 9110 `tchar` names and
  visible ASCII + SP/HTAB values before mutating or allocating,
  `ResponseHeaderSink` stores `SinkStorage::{Open, Closed}` and closes on both
  `into_headers` and `Drop`, and `run_initial_body` drains
  `unit.ctx.response_headers` into `ExecutionResponse::headers` when no
  incremental work is pending.
- [`Timeout.tla`](Timeout.tla) models the three explicit cancellation, timeout,
  and built-in `std` timer lifecycles in `src/timeout.rs`: `CancelInner` +
  `CancelGuard` + `CancelledFuture` (`CancelPhase`, `CancelEvent`,
  `CancelAction`, `cancel_transition`), `TimeoutFuture` (`TimeoutPhase`,
  `TimeoutEvent`, `TimeoutAction`, `timeout_transition`, plus `CancelSlot` /
  `CancelHandoff`), and `StdSleep` + `StdTimerSlot` + `StdTimerState`
  (`SleepPhase`, `SleepEvent`, `SleepAction`, `sleep_transition`).
  `CancelTransition` (6 pairs), `TimeoutTransition` (18 pairs), and
  `SleepTransition` (12 pairs) are pinned row by row by
  `timeout::tests::cancel_transition_agrees_with_spec_on_every_pair`,
  `timeout::tests::timeout_transition_agrees_with_spec_on_every_pair`, and
  `timeout::tests::sleep_transition_agrees_with_spec_on_every_pair`. It checks
  monotonic `is_cancelled()` (`IsCancelledMonotonic`), that a disarmed guard
  never flips to cancelled after the old deadline (`DisarmedNotCancelled`),
  no lost deadline wakeup on `CancelledFuture` (`NoLostDeadlineWakeup`),
  bounded waiter storage with slot reuse and drop unregistration
  (`WaitersBoundedByLive`), unwind safety on `TimeoutFuture`
  (`PanicLeavesDoneAndDisposed`), no spurious cancel on normal `Ok(output)`
  (`NoCancelOnNormalOk`), preservation of cooperative timeout cancellation
  (`CooperativeTimeoutPreservesCancelled`), cancel-before-inner-drop ordering
  (`DropCancelsBeforeInnerDrop`), and zero leaked `STD_TIMER.entries` / wakers
  on `StdSleep` completion or drop (`ReadySleepHasNoEntry`,
  `DroppedSleepHasNoEntry`). 133 distinct states (depth 7) with
  `MaxWakerOps = 2` (also checked at `MaxWakerOps = 3`: 164 distinct states,
  depth 8), all 12 probes reached.
  [`asis/TimeoutAsIs.tla`](asis/TimeoutAsIs.tla) (182 distinct states, depth 8,
  all 5 probes reached) models the old code, kept as evidence; it violates:
  - `DisarmedNotCancelled` and `NoLostDeadlineWakeup` (TO-1): `CancelInner`
    only tracked `cancelled: AtomicBool`, so `CancelGuard::disarm()` did not
    prevent `is_cancelled()` from flipping to `true` after `deadline`, and
    `CancelledFuture` parked in `waiters` with no timer and hung permanently
    when `deadline` passed without `cancel()`. Reproduced by
    `timeout::tests::disarmed_cancel_guard_stays_not_cancelled_after_deadline`
    and `timeout::tests::cancelled_future_wakes_when_deadline_expires_while_armed`.
  - `WaitersBoundedByLive` (TO-2): `CancelInner::waiters` (`Vec<Waker>`) had
    no `Drop` unregistration and pushed a duplicate entry on re-poll with a
    distinct waker. Reproduced by
    `timeout::tests::cancelled_future_unregisters_on_drop_and_reuses_slot_on_repoll`.
  - `PanicLeavesDoneAndDisposed`, `NoCancelOnNormalOk`, and
    `DropCancelsBeforeInnerDrop` (TO-3): `TimeoutFuture::poll` left `state =
    Running` on caught unwind, checked `guard.is_cancelled()` on `Poll::Ready`
    and called `guard.cancel()` while returning `Ok(output)`, and declared
    `inner` before `cancel` in `TimeoutState::Running` so `Drop` dropped
    `inner` before cancelling. Reproduced by
    `timeout::tests::timeout_future_caught_panic_transitions_to_done_and_cancels`,
    `timeout::tests::timeout_future_ready_as_deadline_elapses_disarms_without_cancelling`,
    and `timeout::tests::timeout_future_drop_cancels_before_dropping_inner`.
  - `DroppedSleepHasNoEntry` and `ReadySleepHasNoEntry` (TO-4):
    `StdSleep::poll` set `slot.fired = true` on `Instant::now() >= deadline`,
    causing `StdSleep::drop` to skip `entries.remove(...)` and leave a dead
    entry in `STD_TIMER.entries`, and the post-registration recheck returned
    `Ready` without cleaning up `entries` or `slot.waker`. Reproduced by
    `timeout::tests::std_sleep_cleans_up_timer_entry_when_polled_expired_before_timer_thread`.
  Fixed: `CancelInner` uses an atomic 3-state `CancelPhase::{Active, Disarmed,
  Cancelled}` with a `WaiterSlab` unregistered on `CancelledFuture::drop` and
  a lazy `StdSleep` when `deadline` is set; `TimeoutFuture` replaces `state`
  with `Done` before polling, drops `cancel` before `inner` on abort/drop/unwind,
  and calls `cancel.disarm()` on `Poll::Ready`; `StdSleep` uses `SleepPhase`
  (`Unregistered | Armed | Done`) with `slot.fired` written exclusively by
  `std_timer_loop` after popping from `entries`.
- [`StreamTimeout.tla`](StreamTimeout.tla) models `IncrementalStream` +
  `StreamTimeout` + `response_stream` (`src/incremental/lifecycle.rs`,
  `src/incremental/publisher.rs`, `src/incremental/mod.rs`) and the
  `CancelSlot` / `CancelHandoff` setup lifecycle (`execute_incremental_timed`
  and `subscribe_timed` in `src/incremental/mod.rs` and
  `src/subscription.rs`). `StreamTransition(p, ev)` mirrors `stream_transition`
  across all 24 `(StreamPhase, StreamEvent)` pairs, pinned by
  `incremental::lifecycle::tests::stream_table_is_pinned`. It checks valid
  transitions (`NoInvalidTransition`), that `on_request_end` never pairs with
  a timeout error (`NoTimeoutAfterHookEnded`), that `PublisherPhase::Completed`
  always yields the real final payload with `CancelPhase::Disarmed`
  (`CompletedMatchesPayloadAndHook`), that timeout responses pair with
  `on_request_cancelled` and `PublisherPhase::Cancelled`
  (`TimeoutPairsWithCancelHook`), that panics end `Failed` + `Cancelled`
  (`PanicEndsFailedAndCancelled`), the accepted ST-2 wire contract
  (`TimeoutWireMatchesPhase`: `request_timeout_response()` before initial
  payload vs `incremental_timeout_response()` with `hasNext: false` and empty
  `completed` mid-stream), and setup cancel-before-drop / handoff ordering
  (`SetupTeardownSeesCancelled`, `SetupOkNeverCancels`). 83 distinct states
  (depth 6), all 10 probes reached.
  [`asis/StreamTimeoutAsIs.tla`](asis/StreamTimeoutAsIs.tla) (87 distinct
  states, depth 7, all 6 probes reached) models the old code, kept as evidence;
  it violates:
  - `NoTimeoutAfterHookEnded` (ST-1, masking `CompletedMatchesPayloadAndHook`
    and `TimeoutPairsWithCancelHook`): when wall-clock crossed `budget.deadline`
    during `owned_hooks.finish(None)` (`on_request_end`),
    `IncrementalStream::poll_next` saw `t.cancel.is_cancelled() == true` after
    `out.finish_with(final_payload)`, called `abort_timed_out()`, discarded
    `shared.payload`, and emitted a timeout response after `on_request_end` had
    already succeeded. Reproduced by
    `tests/regressions/implicit_states.rs::stream_timeout_states::st1_deadline_expiring_during_on_request_end_preserves_initial_complete_payload`
    and `st1_deadline_expiring_during_on_request_end_preserves_last_deferred_payload`.
  - `SetupTeardownSeesCancelled` and `SetupOkNeverCancels` (ST-3):
    `execute_incremental_timed` and `subscribe_timed` kept `cancel_slot`
    outside `TimeoutFuture::new(setup, ...)`, dropping `setup` (in-flight
    resolvers and `RequestHooks::drop`) before calling `cancel_slot.cancel()`
    so `cancel.is_cancelled()` returned `false` during teardown under paused
    time, and cancelling on fallback `Ok` if deadline passed during
    `on_request_end`. Reproduced by
    `stream_timeout_states::st3_execute_incremental_setup_timeout_cancels_before_dropping_resolver_and_hooks`
    and `st3_subscribe_setup_timeout_cancels_before_dropping_resolver_and_hooks`.
  Fixed: `IncrementalStream` tracks `IncrementalStreamState::{Active { phase,
  timeout, publisher }, Done}` driven by `stream_transition`, delivers the
  terminal payload and disarms cancellation whenever `out.finish_with` already
  deposited `shared.payload`, drops `timeout` before `publisher` on abort,
  drop, or unwind, and `execute_incremental_timed` / `subscribe_timed` pass
  `(CancelSlot, CancelHandoff)` into `TimeoutFuture::with_cancel_slot`.
- [`TimedExecute.tla`](TimedExecute.tla) models the explicit timed
  single-response execution and request/execute hook settlement lifecycle
  (`TimedExecutePhase`, `TimedExecuteEvent`, `TimedExecuteAction`,
  `timed_execute_transition`, `ExecuteCommit`, `ExecuteOutcome`, and
  `TimedExecuteTracker` in `src/executor/timed.rs`) across all four timed
  single-response entry points (`execute_timed` / `execute_inner` /
  `execute_instrumented` and `execute_document_timed` / `execute_document_inner`
  / `execute_document_instrumented` in `src/executor/mod.rs`,
  `execute_incremental_timed` / `execute_incremental_inner` /
  `execute_incremental_instrumented` in `src/incremental/mod.rs`, and
  `subscribe_timed` / `subscribe_inner` / `subscribe_instrumented` in
  `src/subscription.rs`), plus `execute_operation_with_phases_outcome`
  (`src/executor/mod.rs`) and nested `NextExecute::run`
  (`src/instrumentation/mod.rs`). `TimedExecuteTransition(p, ev)` mirrors
  `timed_execute_transition` across all 35 `(TimedExecutePhase,
  TimedExecuteEvent)` pairs, pinned by
  `executor::timed::tests::timed_execute_transition_agrees_with_spec_on_every_pair`.
  It checks valid transitions (`NoInvalidTransition`), hook closing
  (`HooksClosedWhenDone`), absence of execute/request and nested-execute
  split-brain (`NoSplitBrainHooks`, `NoNestedExecSplitBrain`,
  `NoTimeoutAfterExecEnded`, `NoTimeoutAfterNestedExecEnded`), no
  `on_execute_end` started while already cancelled
  (`NoExecEndStartedWhileCancelled`), pre-prepare and pre-execute cancellation
  enforcement (`NoPrepareWhenAlreadyCancelled`, `NoExecStartWhenAlreadyCancelled`),
  consistent parse/prepare error timeout handling (`NoRequestErrorWhenCancelled`),
  exact timeout/non-timeout hook pairing (`TimeoutPairsWithCancelHooks`,
  `NonTimeoutPairsWithEndHooks`), unwind cancellation on panic during
  `on_execute_end` (`PanicEndsCancelled`), and temporal liveness/monotonicity
  (`EventuallyDone`, `CommittedLeadsToOkOrPanic`, `CommittedNeverReverts`).
  400 distinct states (depth 7), all 13 probes reached.
  [`asis/TimedExecuteAsIs.tla`](asis/TimedExecuteAsIs.tla) (420 distinct states,
  depth 7, all 5 probes reached) models the old code, kept as evidence; it
  violates:
  - `NoSplitBrainHooks` and `NoTimeoutAfterExecEnded` (TE-1): when wall-clock
    crossed `budget.deadline` during `guard.finish(&mut resp)` (`on_execute_end`)
    inside `execute_operation_with_phases`, all four outer callers
    (`execute_instrumented`, `execute_document_instrumented`,
    `execute_incremental_instrumented`, `subscribe_instrumented`) re-checked
    `cancel.is_cancelled()` (now `true`), triggered cancel, dropped
    `request_hooks` (`on_request_cancelled`), and returned
    `request_timeout_response()` even though `on_execute_end` had already
    completed. Reproduced by
    `tests/regressions/implicit_states.rs::timed_execute_states::te1_deadline_expiring_during_on_execute_end_preserves_response_on_all_four_entries`.
  - `NoExecEndStartedWhileCancelled` (TE-2): `ExecuteAction::Respond` in
    `execute_operation_with_phases` (and `NextExecute::run`) skipped checking
    `cancel.is_cancelled()` and called `guard.finish(&mut resp)` unconditionally,
    which also tripped TE-1 in the outer caller. Reproduced by
    `timed_execute_states::te2_wrap_execute_respond_after_deadline_cancels_hooks_and_times_out`
    and `te6_nested_wrap_execute_agrees_on_commit_and_cancel`.
  - `NoPrepareWhenAlreadyCancelled` (TE-3): `execute_document_*`,
    `execute_incremental_*`, and `subscribe_*` lacked pre-prepare cancellation
    checks before `prepare_operation` / `prepare_operation_parts`. Reproduced by
    `timed_execute_states::te3_pre_prepare_cancellation_skips_validation_across_all_entries`.
  - `NoExecStartWhenAlreadyCancelled` (TE-4): none of the four entries checked
    cancellation after `prepare_operation` before entering `ExecuteHooksRange`
    (`on_execute_start`). Reproduced by
    `timed_execute_states::te4_pre_execute_cancellation_after_slow_validate_skips_on_execute_start`.
  - `NoRequestErrorWhenCancelled` (TE-5): `execute_inner`,
    `execute_document_inner`, `start_execute_document_instrumented` (`!REQUEST`),
    `execute_incremental_*`, and `subscribe_*` returned parse/prepare errors
    (and ran `on_request_end`) without checking `cancel.is_cancelled()`,
    disagreeing with `execute_instrumented` and `execute_document_instrumented`.
    Reproduced by
    `timed_execute_states::te5_parse_and_prepare_errors_after_deadline_return_timeout_consistently`.
  Fixed: `TimedExecuteTracker` drives `timed_execute_transition` across parse,
  prepare, and execute settlement on all four entries (leaving the untimed
  `execute` fast path untouched), `execute_operation_with_phases_outcome` and
  `NextExecute::run` share a stack-allocated `ExecuteCommit` gate across
  `Respond`, `Future`, and body exits and return `ExecuteOutcome::{Committed,
  TimedOut}` so outer callers never re-check cancellation after commit while
  keeping `CancelGuard` armed across `on_execute_end` so panics still cancel.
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
  `src/executor/stream_items.rs`; `PendingObjectFields::record_detached_from_slots`
  and `DISCARDED_SLOT` in `src/executor/fields.rs`).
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
  (`NoStage2WorkWhenCancelled`), `DISCARDED_SLOT` safety
  (`DiscardedSlotNeverWritten`), exact non-null bubbling and `first_failed`
  truncation (`OutcomeAndBubblingExact`), and liveness (`EventuallyTerminal`).
  940 distinct states (depth 5), all 13 probes reached.
  [`asis/DetachedListWorkAsIs.tla`](asis/DetachedListWorkAsIs.tla) (936
  distinct states, depth 6, all 8 probes reached) models the code before the
  refactor, kept as evidence; it violates:
  - `ErrorOrderMatchesListIndex` (DL-1a) and `MixedWavesCoalesced` (DL-1b):
    `PendingStreamItems::ManyDetached` (`stream_items.rs:761-847`) polled
    `det_join` and `pen_join` separately in a `poll_fn` and waited for BOTH to
    finish before calling `complete_detached_field_step` and spawning
    `child_futs` for detached items, emitting pending item 1's error before
    detached item 0's error and splitting Stage-2 `DataLoader` loads into two
    waves instead of coalescing them. Reproduced by
    `tests/incremental/stream_items_states.rs::many_detached_mixed_stream_error_order_matches_execute`
    and `many_detached_mixed_stream_coalesces_stage2_dataloader_waves`.
  - `NoStage2WorkWhenCancelled` (DL-2): neither `finalize_list_detached`
    (`complete.rs:1999-2051`), `finalize_list_mixed_detached`
    (`complete.rs:1941-1948`), nor `await_stream_items_pending`
    (`stream_items.rs:719-727, 805-874`) checked `ctx.is_cancelled()` between
    Stage 1 (`detached_futs`) and Stage 2 (`complete_detached_field_step` +
    `child_futs`), nor did `finish_resolved_saved_async` after closing field
    hooks. Reproduced by
    `tests/incremental/stream_items_states.rs::finalize_list_detached_checks_cancellation_before_stage2`,
    `finalize_list_mixed_detached_checks_cancellation_before_stage2`, and
    `await_stream_items_pending_checks_cancellation_before_stage2`.
  Fixed: both `complete.rs` and `stream_items.rs` route through
  `detached_dispatch_strategy`, `detached_stage_transition`,
  `run_single_detached_item`, `run_pure_detached_items`, and
  `merge_detached_and_pending_in_index_order` (preserving zero-allocation fast
  paths for sync/single/pure-detached batches), check `ctx.is_cancelled()` at
  every Stage 1 -> Stage 2 and Stage 2 -> child boundary (and in
  `finish_resolved_saved_async` after hook closing), and guard `DISCARDED_SLOT`
  centrally via `finish_detached_item_object`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.11 -continue crates/artemis-core/spec/DispatchDriver.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-core/spec/DefaultCoercion.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-core/spec/FieldTiming.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-core/spec/SubscriptionStream.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.11 -continue crates/artemis-core/spec/asis/SubscriptionStreamAsIs.tla \
  | grep "violated" | sort | uniq -c
```

The incremental delivery models print every violating state under
`-continue` (the as-is publisher run prints gigabytes); run them through
the `fix-implicit-states` checker, which prints one shortest trace per
property and REACHABLE/UNREACHABLE per probe (it needs an absolute
`-config` path):

```bash
for m in Publisher.cfg asis/PublisherAsIs.cfg IncrementalDispatch.cfg asis/IncrementalDispatchAsIs.cfg; do
  TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
    "$PWD/crates/artemis-core/spec/$(basename ${m%.cfg} | sed 's/AsIs$//').tla" \
    -config "$PWD/crates/artemis-core/spec/$m"
done
```

or, with `npx` alone, `npx --yes tla@0.0.11 -config "$PWD/crates/artemis-core/spec/Publisher.cfg" crates/artemis-core/spec/Publisher.tla`
(stops at the first violation). Expected: `Publisher.cfg` and `IncrementalDispatch.cfg` pass with every probe
reached; `PublisherAsIs.cfg` violates `NoPanic`, `EveryAnnouncedCompletes`,
`NoDataAfterCompleted`, `ParentFirst` and `FailureReported` (and leaves
`ProbeNestedAnnouncedLater` unreached); `IncrementalDispatchAsIs.cfg`
violates `DeferredLoadResolves`; `asis/PublisherHooksAsIs.tla` violates
`HooksEndedWhenLastReceived`, `NoCancelAfterLastPayload`, and
`PanicEndsFailed` (masking `ProbePanicInRequestEnd`).

The models added for PRs #50 to #59 run the same way:

```bash
cd crates/artemis-core/spec
for m in HookClose.cfg asis/HookCloseAsIsBorrowed.cfg asis/HookCloseAsIsDisarmed.cfg \
         RequestEntry.cfg asis/RequestEntryAsIs.cfg \
         PersistedApq.cfg asis/PersistedApqAsIs.cfg DocumentCacheTable.cfg; do
  TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
    "$PWD/$(basename ${m%.cfg} | sed -E 's/AsIs.*$//').tla" -config "$PWD/$m"
done
```

Expected: `HookClose.cfg`, `RequestEntry.cfg`, `PersistedApq.cfg` and
`DocumentCacheTable.cfg` pass with every probe reached;
`HookCloseAsIsBorrowed.cfg` violates `ExactlyOneClose` and
`AtMostOneClose`, `HookCloseAsIsDisarmed.cfg` violates `ExactlyOneClose`
(both leave `ProbeUnwoundEnding` unreached), `RequestEntryAsIs.cfg`
violates `EditsApplied` (masking `ProbeParseValidate`) and
`PersistedApqAsIs.cfg` violates `RegistrationSticks`.

The `DocumentCacheTable` update/admission as-is model runs the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/DocumentCacheTable.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/DocumentCacheUpdateAsIs.tla"
```

Expected: `DocumentCacheTable.tla` passes with all 13 probes reached;
`asis/DocumentCacheUpdateAsIs.tla` violates `DisabledRejectionStatAccurate`
(masking `ProbeDisabledWithinLimit`), `RejectedOneShotPreservesResident`
(masking `RejectedNeverSilentlyDrops` and `ProbeUpdateRejectedOneShot`), and
`RejectedSweepPreservesResident` (masking `ProbeUpdateRejectedCold`).

The `LocalContextTree` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/LocalContextTree.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/LocalContextTreeAsIs.tla"
```

Expected: `LocalContextTree.tla` passes with all 13 probes reached;
`asis/LocalContextTreeAsIs.tla` violates `ClearLocalClearsItems`,
`ReplaceLocalReplacesItems`, `NodeSemanticsMatch`, `ItemSemanticsMatch`, and
`TreeCanonical` (masking `ProbeRvClearOnList` and `ProbeRvReplaceOnList`).

The `StreamLocal` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/StreamLocal.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/StreamLocalAsIs.tla"
```

Expected: `StreamLocal.tla` passes with all 15 probes reached;
`asis/StreamLocalAsIs.tla` violates `CanonicalInitialLocals`,
`CanonicalSyncSource`, and `CanonicalBatchItemLocals` with all 12 probes
reached.

The `StreamBatchHandoff` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/StreamBatchHandoff.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/StreamBatchHandoffAsIs.tla"
```

Expected: `StreamBatchHandoff.tla` passes with all 12 probes reached;
`asis/StreamBatchHandoffAsIs.tla` violates `NoPanic` (masking
`ProbeCancelAsyncBody`, `ProbeCancelSyncBody`, and `ProbeCaughtUnwind`).

The `SubscriptionEventLocal` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/SubscriptionEventLocal.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/SubscriptionEventLocalAsIs.tla"
```

Expected: `SubscriptionEventLocal.tla` passes with all 11 probes reached;
`asis/SubscriptionEventLocalAsIs.tla` violates `CustomResolverNoRootFieldLocal`,
`RootHookSeesEventNodeLocal`, `RootFieldLocalCanonical`,
`NoForeignRootFieldLeak`, and `RootWrapperOuterScopeConsistent` (masking
`ProbeDirectScopedList` and `ProbeCustomScopedList`).

The `RequestInstrumentations` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/RequestInstrumentations.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/RequestInstrumentationsAsIs.tla"
```

Expected: `RequestInstrumentations.tla` passes with all 12 probes reached;
`asis/RequestInstrumentationsAsIs.tla` violates `CanonicalOrderPreserved`,
`StoragePreservedOnUnwind` (masking `ProbeUnwound`), `NoWrongSlotInvocation`,
`NoStaleStartedWhenInactive`, and `NoDroppedHooks`.

The `ParseValidation` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/ParseValidation.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/ParseValidationAsIs.tla"
```

Expected: `ParseValidation.tla` passes with all 9 probes reached;
`asis/ParseValidationAsIs.tla` violates `ErrorNeverLatchesValidated`,
`UnvalidatedRunsCycleGuard`, `AttributedValidatorExact` (masking
`ValidationHookDispatchExact`), and `UnvalidatedRunsBuiltInValidation` with
all 5 probes reached.

The `ResolverRegistry` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/ResolverRegistry.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/ResolverRegistryAsIs.tla"
```

Expected: `ResolverRegistry.tla` passes with all 9 probes reached;
`asis/ResolverRegistryAsIs.tla` violates `MapsInSync`,
`SameRegistryOverrideEffective`, `RequestOverridePrecedence`, and
`DirectiveWiringNotBypassed` with all 5 probes reached.

The `CacheControl` and `ResponseHeaders` models run the same way:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/CacheControl.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/CacheControlAsIs.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/ResponseHeaders.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/ResponseHeadersAsIs.tla"
```

Expected: `CacheControl.tla` passes with all 11 probes reached;
`asis/CacheControlAsIs.tla` violates `NoHeaderOnIncrementalInitial` (masking
`NoExtOnIncrementalUnits` and `ProbeIncrementalEnded`), `NoForeignHints`,
`NoPostCancelAbstractWrite`, `CustomHeaderNeverWiped`, and
`MultiEntryRestrictsAll`. `ResponseHeaders.tla` passes with all 9 probes
reached; `asis/ResponseHeadersAsIs.tla` violates `InvalidWriteNeverErasesValid`,
`NoInvalidEntriesStored`, `InvalidWriteDoesNotAllocate`,
`NoOrphanedWritesAfterClose`, and `InitialCompletePreservesHeaders` (masking
`ProbeInitialCompleteDrained`).

The `Timeout` and `StreamTimeout` models run with `TLA_VERSION=0.0.11` (avoiding
a `tla@0.0.22` typed-tier JIT `ReferenceError: v0 is not defined` crash on specs
with >16 state variables):

```bash
TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/Timeout.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/TimeoutAsIs.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/StreamTimeout.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/StreamTimeoutAsIs.tla"
```

Expected: `Timeout.tla` passes with all 12 probes reached; `asis/TimeoutAsIs.tla`
violates `DisarmedNotCancelled`, `NoLostDeadlineWakeup`, `WaitersBoundedByLive`,
`PanicLeavesDoneAndDisposed`, `NoCancelOnNormalOk`, `DropCancelsBeforeInnerDrop`,
`DroppedSleepHasNoEntry`, and `ReadySleepHasNoEntry` with all 5 probes reached.
`StreamTimeout.tla` passes with all 10 probes reached; `asis/StreamTimeoutAsIs.tla`
violates `NoTimeoutAfterHookEnded` (masking `CompletedMatchesPayloadAndHook` and
`TimeoutPairsWithCancelHook`), `SetupTeardownSeesCancelled`, and
`SetupOkNeverCancels` with all 6 probes reached.

The `DispatchDriver` and `ChainedDispatch` models run with `TLA_VERSION=0.0.11`:

```bash
TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/DispatchDriver.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/ChainedDispatchAsIs.tla"
```

Expected: `DispatchDriver.tla` passes with all 9 probes reached;
`asis/ChainedDispatchAsIs.tla` violates `NoPublisherWaveWhenCancelled`,
`NoSubSetupWaveWhenCancelled`, `NoSpuriousYieldAfterProgress`, and
`PanicLeavesDoneAndDisposed` with all 4 probes reached.

The `TimedExecute` models run with `TLA_VERSION=0.0.11`:

```bash
TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/TimedExecute.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/TimedExecuteAsIs.tla"
```

Expected: `TimedExecute.tla` passes with all 13 probes reached;
`asis/TimedExecuteAsIs.tla` violates `NoRequestErrorWhenCancelled`,
`NoPrepareWhenAlreadyCancelled`, `NoExecStartWhenAlreadyCancelled`,
`NoExecEndStartedWhileCancelled`, `NoSplitBrainHooks`, and
`NoTimeoutAfterExecEnded` with all 5 probes reached.

The `IncrementalExecuteHandoff` models run with `TLA_VERSION=0.0.11`:

```bash
TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/IncrementalExecuteHandoff.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/IncrementalExecuteHandoffAsIs.tla"
```

Expected: `IncrementalExecuteHandoff.tla` passes with all 17 probes reached;
`asis/IncrementalExecuteHandoffAsIs.tla` violates
`GroupSettleRequiresObjectData` (masking `ProbeGroupNullData`),
`NoPendingWithoutObjectData`, `StreamDroppedWhenUnreachableOrAborted`, and
`AllDeliveredRecordsReachable`.

The `DetachedListWork` models run with `TLA_VERSION=0.0.11`:

```bash
TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/DetachedListWork.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/DetachedListWorkAsIs.tla"
```

Expected: `DetachedListWork.tla` passes with all 13 probes reached;
`asis/DetachedListWorkAsIs.tla` violates `NoStage2WorkWhenCancelled`,
`ErrorOrderMatchesListIndex`, and `MixedWavesCoalesced` with all 8 probes
reached.

The `PersistedOperations` models run with `check.mjs`:

```bash
node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/PersistedOperations.tla"

node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/PersistedOperationsAsIs.tla"
```

Expected: `PersistedOperations.tla` passes with all 9 probes reached;
`asis/PersistedOperationsAsIs.tla` violates
`NotSupportedRejectsDocIdWithQuery`, `TrustedEntryNeverDuplicatedInApq`,
`ManifestCacheOnlyWhenFullyValid`, `NoStaleCarriedDecision`, and
`NoApqCachePoisoning` with all 6 probes reached.

The `WrappedField` models run with `TLA_VERSION=0.0.21`:

```bash
TLA_VERSION=0.0.21 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/WrappedField.tla"

TLA_VERSION=0.0.21 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-core/spec/asis/WrappedFieldAsIs.tla"
```

Expected: `WrappedField.tla` passes with all 15 probes reached;
`asis/WrappedFieldAsIs.tla` violates `NoUnpolledInnerStartLeak`,
`NoWrappedListSyncWorkWhenCancelled`, `NoWrappedListTailWorkWhenCancelled`,
`NoWrappedSingleWorkWhenCancelled`, and `NoAbstractListWorkWhenCancelled` with
all 4 probes reached.

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all 9 probes in
`DispatchDriver.cfg`, all 4 probes in `DefaultCoercion.cfg`, all 4 probes
in `FieldTiming.cfg` and all 14 probes in `SubscriptionStream.cfg` must
appear). `asis/SubscriptionStreamAsIs.tla` is expected to list
`UnwoundOwnsNothing`, `PollAfterPanicIsNone` and the temporal
`NextResolves`.
Any other name in the list is a bug in the code or in the model; drop the
`grep` to see its shortest counterexample trace.

## Rerun when

- `NextFieldDispatch`, `next_field_dispatch`, `FieldLayerStep`,
  `DeferredFieldEnds`, `run_field_layer_split`, `run_field_layer_root`,
  `run_field_layer_eager`, or `run_field_layer_async` in
  `src/instrumentation/runners.rs`, `NextField::resolve` /
  `NextField::resolve_with_parent` / `DynFieldBase::is_always_sync` in
  `src/instrumentation/mod.rs`, `WrappedListPhase` / `WrappedListEvent` /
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
- `DefaultCoercionState`, `resolve_input_field_default`, or
  `coerce_schema_defaults` in `src/schema_builder.rs` changes;
- `timing_transition`, `TimingSessions`, or the `FieldTimingInstrumentation`
  hooks in `src/instrumentation.rs` change, or `ExecuteHooks` /
  `ExecutionId` handling in `src/executor.rs` changes (e.g. a new place that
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
  `incremental::lifecycle::tests::publisher_table_is_pinned`, and
  `tests/incremental_states.rs`), the executor starts recording fragments,
  groups or streams in a different order (`Disc` in the model), or the loop's
  dispatch (`drive`, the top-of-loop wave) changes (rerun
  `IncrementalDispatch.tla`);
- `close_transition`, `close_hooks`, `close_request_hooks` or any hook
  guard in `src/instrumentation.rs` / `src/subscription.rs` changes, or a
  new place starts or closes request or execute hooks (rerun
  `HookClose.tla`);
- `entry_branch`, `StartExecute*` or `RequestRefOverrides` in
  `src/executor.rs` change, or a new entry path or phase is added (rerun
  `RequestEntry.tla`);
- `InstrumentationStoragePhase`, `InstrumentationStorageEvent`,
  `InstrumentationStorageAction`, `storage_transition`,
  `normalize_instrumentations`, `resolve_instrumentations`,
  `split_for_request_start`, `take_owned_instrumentations`, or any entry point's
  `PhaseMasks` setup in `src/executor.rs`, `src/instrumentation.rs`,
  `src/subscription.rs`, or `src/incremental/mod.rs` changes (rerun
  `RequestInstrumentations.tla`,
  `executor::tests::storage_transition_agrees_with_spec_on_every_pair`, and
  `tests/implicit_states.rs::request_instrumentations`);
- `ParseValidationPhase`, `ParseValidationEvent`, `ParseValidationAction`,
  `parse_validation_transition`, `ParseValidationState`, `NextParse::run`,
  `run_parse_chain`, `needs_cached_validate`, or `parse_request` /
  `prepare_operation_parts` in `src/instrumentation.rs` or `src/executor.rs`
  change (rerun `ParseValidation.tla`, `PersistedApq.tla`,
  `instrumentation::tests::parse_validation_transition_agrees_with_spec_on_every_pair`,
  and `tests/implicit_states.rs::parse_validation`);
- `PersistedOperations`' hooks, `validation_cacheability`,
  `needs_cached_validate` or `validated_by` change, or the server's
  instrumentation order changes (rerun `PersistedApq.tla`);
- `CacheStorage`, `cache_insert_gate`, `InsertPhase`, `InsertEvent`,
  `InsertAction`, `insert_transition`, `ShardState`, or `DocumentCache`
  insert/stats paths in `src/cache.rs` change (rerun `DocumentCacheTable.tla`,
  `cache::tests::cache_insert_gate_agrees_with_spec_on_every_pair`,
  `cache::tests::insert_transition_agrees_with_spec_on_every_pair`, and
  `cache::tests`).
- `tree_transition_plan`, `LocalContextUpdate`, `LocalContextTree`,
  `ResolvedValue::with_update` / `wrap_update` in `src/local_context.rs`, or
  `WithLocal::into_resolve_output` / `with_update` in
  `crates/artemis-server/src/local.rs` change (rerun `LocalContextTree.tla`,
  `local_context::tests::tree_transition_plan_agrees_with_spec_on_every_triple`,
  and `tests/local_context_states.rs`).
- `stream_split_plan`, `stream_batch_transition`, `split_sync_list`,
  `StreamSource`, `StreamRecord`, `BatchEnd`, `pull_sync_source`,
  `pull_async_ready`, `finish_stream_batch`, `start_stream_batch`,
  `run_stream_batch`, `run_stream_batch_body`, or `complete_list` in
  `src/incremental/exec.rs` (or `Graph::stream_done` in
  `src/incremental/publisher.rs`) change (rerun `StreamLocal.tla`,
  `incremental::exec::tests::stream_split_plan_agrees_with_spec_on_every_triple`,
  `incremental::exec::tests::stream_batch_transition_agrees_with_spec_on_every_pair`,
  and `tests/local_context_stream.rs`).
- `StreamBatchHandoffPhase`, `StreamBatchHandoffEvent`,
  `StreamBatchHandoffAction`, `stream_batch_handoff_transition`,
  `StreamBatchHandoff`, or `run_stream_batch_instrumented` in
  `src/incremental/exec.rs` (or `run_execute_chain` / `NextExecute::run` in
  `src/instrumentation.rs`) change (rerun `StreamBatchHandoff.tla`,
  `StreamLocal.tla`,
  `incremental::exec::tests::stream_batch_handoff_transition_agrees_with_spec_on_every_pair`,
  `incremental::exec::tests::stream_batch_transition_agrees_with_spec_on_every_pair`,
  and `tests/incremental_states.rs`).
- `ExecuteUnitKind`, `ExecuteHandoffPhase`, `ExecuteResponseDataKind`,
  `ExecuteHandoffEvent`, `ExecuteHandoffAction`, `execute_handoff_transition`,
  `IncrementalExecuteHandoff`, `filter_reachable_records`, `record_reachable`,
  `run_initial`, `run_initial_body`, `run_group_instrumented`, or `GroupDone`
  in `src/incremental/exec.rs`, or `Graph::group_done` / `publish` initial
  emission in `src/incremental/publisher.rs` change (rerun
  `IncrementalExecuteHandoff.tla`,
  `incremental::exec::tests::execute_handoff_transition_agrees_with_spec_on_every_pair`,
  and `tests/incremental/execute_handoff.rs`).
- `RootEventMode`, `EventTreeShape`, `EventLocalPlan`, `event_local_plan`,
  `RoutedEventLocal`, `Subscription::execute_event_direct`,
  `Subscription::execute_event_with_hooks`, or `SubscriptionRunner` in
  `src/subscription.rs` change, or `RootFieldLocal::for_default_field` / any
  depth-1 default-resolver site in `src/executor.rs` changes (rerun
  `SubscriptionEventLocal.tla`,
  `subscription::tests::event_local_plan_agrees_with_spec_on_every_pair`, and
  `tests/local_context_subscription.rs`).
- `FieldEntry`, `FieldEntryKind`, `ResolverEntryEvent`,
  `resolver_entry_transition`, `ResolvedLookup`, `resolve_stream_lookup`, or
  `ResolverRegistry::insert_field_entry` in `src/resolver.rs`,
  `TypeResolvers::resolve_for_stream` in `src/executor.rs`, `@stream` resolver
  lookup in `src/incremental/exec.rs`, or `apply_wirings` in
  `crates/artemis-server/src/builder.rs` change (rerun `ResolverRegistry.tla`,
  `resolver::resolver_registry_state_tests`,
  `tests/implicit_states.rs::resolver_registry`, and
  `crates/artemis-server/tests/implicit_states.rs`).
- `CacheControlPhase`, `CacheControlEvent`, `CacheControlAction`,
  `cache_control_transition`, `CacheControlSessions`, `HeaderMergePhase`,
  `HeaderMergeEvent`, `HeaderMergeAction`, `header_merge_transition`,
  `HeaderEmitAction`, `header_emit_decision`, or `CacheControlInstrumentation`
  hooks in `src/cache_control.rs`, `ExecutionInfo::is_incremental_followup` in
  `src/instrumentation/mod.rs`, `run_initial_body` / `run_group_instrumented` /
  `run_stream_batch_instrumented` in `src/incremental/exec.rs`, or
  `PayloadBuilder::initial` in `src/incremental/wire.rs` change (rerun
  `CacheControl.tla`, `cache_control::tests`, and
  `tests/regressions/implicit_states.rs::cache_control_states`).
- `HeaderValidity`, `HeaderWriteAction`, `header_entry_decision`, `SinkPhase`,
  `SinkEvent`, `SinkAction`, `sink_transition`, `SinkStorage`,
  `ResponseHeaders`, `ResponseHeaderSink`, or `ResponseHeadersHandle` in
  `src/headers.rs`, or `run_initial_body` header draining in
  `src/incremental/exec.rs` change (rerun `ResponseHeaders.tla`,
  `headers::tests`, and
  `tests/regressions/implicit_states.rs::response_headers_states`).
- `SleepPhase`, `SleepEvent`, `SleepAction`, `sleep_transition`, `StdSleep`,
  `std_timer_loop`, `CancelPhase`, `CancelEvent`, `CancelAction`,
  `cancel_transition`, `CancelInner`, `CancelledFuture`, `CancelGuard`,
  `CancelSlot`, `CancelHandoff`, `TimeoutPhase`, `TimeoutEvent`,
  `TimeoutAction`, `timeout_transition`, or `TimeoutFuture` in
  `src/timeout.rs` change (rerun `Timeout.tla` and `timeout::tests`).
- `StreamPhase`, `StreamEvent`, `StreamAction`, `stream_transition` in
  `src/incremental/lifecycle.rs`, `StreamTimeout` or `IncrementalStream` in
  `src/incremental/publisher.rs`, `execute_incremental_timed` /
  `response_stream` in `src/incremental/mod.rs`, or `subscribe_timed` in
  `src/subscription.rs` change (rerun `StreamTimeout.tla`, `Publisher.tla`,
  `incremental::lifecycle::tests::stream_table_is_pinned`, and
  `tests/regressions/implicit_states.rs::stream_timeout_states`).
- `TimedExecutePhase`, `TimedExecuteEvent`, `TimedExecuteAction`,
  `timed_execute_transition`, `ExecuteCommit`, `ExecuteOutcome`, or
  `TimedExecuteTracker` in `src/executor/timed.rs`, `execute_inner` /
  `execute_instrumented` / `execute_document_inner` /
  `execute_document_instrumented` / `execute_document_parts` /
  `execute_operation_with_phases_outcome` in `src/executor/mod.rs`,
  `NextExecute::run` in `src/instrumentation/mod.rs`,
  `execute_incremental_inner` / `execute_incremental_instrumented` in
  `src/incremental/mod.rs`, or `subscribe_inner` / `subscribe_instrumented` in
  `src/subscription.rs` change (rerun `TimedExecute.tla`,
  `executor::timed::tests::timed_execute_transition_agrees_with_spec_on_every_pair`,
  and `tests/regressions/implicit_states.rs::timed_execute_states`).
- `DetachedWorkShape`, `DetachedDispatchStrategy`,
  `detached_dispatch_strategy`, `DetachedStagePhase`, `DetachedStageEvent`,
  `DetachedStageAction`, `detached_stage_transition`,
  `finish_detached_item_object`, `run_single_detached_item`,
  `run_pure_detached_items`, `merge_detached_and_pending_in_index_order`,
  `finalize_list_mixed_detached`, `finalize_list_detached`, or
  `finish_resolved_saved_async` in `src/executor/complete.rs`,
  `PendingStreamItems` / `complete_stream_items_inner` /
  `await_stream_items_pending` in `src/executor/stream_items.rs`, or
  `PendingObjectFields` / `DISCARDED_SLOT` in `src/executor/fields.rs` change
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
  `HookClose.tla` and `asis/PublisherHooksAsIs.tla` (and covered by
  `tests/incremental_states.rs` and `tests/hook_states.rs`). Dataloader
  waves are `IncrementalDispatch.tla`'s, which models one deferred unit
  and one stream (one load each).
- `HookClose.tla` closes one guard with three hooks; nesting (request
  guard around execute guard) is the same machine twice and is covered by
  `tests/hook_states.rs`. It treats a panic inside a close hook while the
  thread already unwinds as an abort, as Rust does.
- `RequestEntry.tla` abstracts the six phases to three and two hooks; the
  pinning test covers all 64 real phase sets.
- `RequestInstrumentations.tla` bounds the hook set to three hooks (`"S"`, `"O"`,
  `"X"`), three abstracted phases (`"R"`, `"V"`, `"E"`), and `Continue` / `Skip`
  outcomes on `"O"`; `> 64`-hook bitmask fallback (`slot_has_phase`) and
  `RequestAction::Respond` hook closing are covered by `HookClose.tla`,
  `tests/wrapping_hooks.rs`, and `tests/implicit_states.rs`.
- `ParseValidation.tla` models three parse-hook slots (`0..2`) plus the default
  parser and two distinct `Arc<ast::Document>` identities (`"docA"`, `"docB"`),
  and abstracts `Arc::as_ptr` / `Weak::as_ptr` identity equality (ABA
  prevention and `Arc::make_mut` re-allocation are covered by
  `instrumentation::tests::parse_validation_state_detects_drop_realloc_and_make_mut`
  and `tests/implicit_states.rs::parse_validation::outer_arc_make_mut_on_unique_validated_doc_reattributes_to_outer`).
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
  `tests/local_context_states.rs::tree_bimodule_laws_and_canonicality_hold_on_nested_lists`.
- `StreamLocal.tla` bounds list length to `MaxItems = 2` (also checked at
  `MaxItems = 3`, 10,968 states) with 1 level of list nesting and abstracts
  item completion into `Ok` / `Bubble` (non-null error) / `SrcErr` across
  inline-eligible vs general execution; nested `[[Item!]!]!` lists,
  abstract `Interface` items, `@defer` inside `@stream`, `@stream` inside
  `@defer`, and exact payload equivalence across `execute`, fast paths, and
  `force_general` are covered by `tests/local_context_stream.rs`.
- `StreamBatchHandoff.tla` models one instrumented stream batch execution
  across `run_execute_chain` for all four `StreamSourceKind`s (`Empty`, `Sync`,
  `SyncScoped`, `Async`) and abstracts `run_stream_batch_body`'s internal
  suspension points (async `ItemStream` and async child resolvers) into a
  single suspendable `BodyPending` step and `done.records` into a boolean
  presence flag; it assumes `NextExecute::run` invokes the base closure at most
  once (enforced by Rust ownership via `NextExecute::run(self, ...)` and
  `FnExecuteBase(Option<F>)`), while multi-batch publisher handling and
  execute-hook close pairing are covered by `Publisher.tla`, `HookClose.tla`,
  and `tests/incremental_states.rs`.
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
  `tests/local_context_subscription.rs`. The model tracks only the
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
  `crates/artemis-server/tests/scalars_directives.rs`.
- `CacheControl.tla` bounds concurrent units to 3 (`Units = {1, 2, 3}`),
  `maxAge` values to `{0, 10, 60}`, and existing resolver `Cache-Control`
  headers to five representative 0–2 entry shapes; full `@cacheControl`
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
  `TimeoutFuture`, and one `StdSleep` entry in `STD_TIMER.entries`; multi-waiter
  concurrency, lock ordering across threads, and real Tokio / `std` wall-clock
  scheduling are covered by `timeout::tests` and
  `crates/artemis-server/tests/streaming_and_lifecycle/timeout.rs`.
- `StreamTimeout.tla` abstracts `publish`'s internal graph (covered by
  `Publisher.tla`) to initial/subsequent/terminal payload emission and models
  one timed stream or setup handoff at a time; multi-transport HTTP / multipart
  / SSE / WebSocket timeout integration is covered by
  `crates/artemis-axum/tests/http/timeout.rs` and
  `crates/artemis-server/tests/streaming_and_lifecycle/timeout.rs`.
- `TimedExecute.tla` models one single-response request across all four timed
  entry points with one outer `RequestHooks` layer and up to two nested
  `ExecuteHooksRange` layers (`execute_operation_with_phases_outcome` +
  `NextExecute::run`); multi-hook close unwinds are covered by `HookClose.tla`,
  `TimeoutFuture` / `CancelGuard` mechanics by `Timeout.tla`, and incremental
  streaming handoff after `StreamHandoff` by `StreamTimeout.tla`.
- `DetachedListWork.tla` bounds the list to 2 items (`0, 1`) and abstracts
  per-item Stage 1 / Stage 2 outcomes to `OkSync`, `OkChildWave`, `ErrStage1`,
  and `PreBubbled` (`meta.bubbled = TRUE` / `DISCARDED_SLOT`), relying on
  `DispatchDriver.tla` for `JoinAll` and `DataLoader` driver mechanics and
  `Timeout.tla` / `StreamTimeout.tla` for outer timeout wrapping; real
  `DataLoader` wave batching, error paths, and `TimeoutFuture` cancellation
  races are covered by `tests/incremental/stream_items_states.rs`.
