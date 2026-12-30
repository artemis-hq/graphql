# Model-checked state machines

TLA+ specifications for the state machines in `artemis-federation`.

- [`LinkResolution.tla`](LinkResolution.tla) models `@link` resolution:
  `Links::collect` in `src/link.rs` and `FederationSpec::from_links` in
  `src/spec.rs`. A schema is abstracted to up to 3 schema-level directive
  applications, each a `(name, url kind, as:)` triple. The bootstrap pass
  names the link directive after the `as:` of the first application that
  links the link spec (default `link`). The collection pass sends every
  application through one table, `link::classify_application` (`Classify`):
  an application named like the link directive is a link; an application of
  the link or federation spec under any other name is an error
  (`INVALID_LINK_DIRECTIVE_USAGE`); anything else is the user's own directive.
  Several federation links are merged by `link::merge_federation_links`;
  each federation application carries an abstract `compat` bit (whether it
  merges: same major version, `as:`, `for:`, non-conflicting imports).
  The outcome is a `Linkage` (`V1`, `V2 { version, link }`) or an error.
  It checks that no link-spec or federation application is dropped silently
  (`NoIgnoredSpecLink`), that the link directive's name is the link spec's
  namespace (`LinkNameMatchesNamespace`), that federation links are merged
  only when every one is compatible (`MergeOnlyCompatible`), and that
  resolution finishes.
- [`Entities.tla`](Entities.tla) models one `Query._entities` call
  (`EntitiesResolver::resolve_reps` in `src/entity.rs`) over 3 representations
  of an object entity `A`, an entity interface `I` (implemented by `C`), or a
  representation that fails routing, with hostile entity resolvers and
  hostile mid-`.await` cancellation: a batch may fail, return the wrong number
  of results, return per item `null`, an error, a non-object, an object without
  `__typename`, an object of a possible type, or an object of another entity
  type (`X`), or fall back mid-batch from `resolve_entity_sync` after settling
  a prefix of items; and the caller may drop a pending `ResolveFuture`
  mid-`.await`. Routing builds `Batches::Empty | One | Many` with
  `BatchIndices::Contiguous | Sparse` and buffers routing errors in
  `routing_errors` (`deferredErrs`). Each batch steps through one explicit
  dispatch table `entity::dispatch_step(DispatchState, DispatchEvent)`
  (`DispatchTable`: `Init -> SyncPerItem -> Ready | TryBatchSync -> Ready |
  Pending -> Ready`), so `is_sync_per_item` resolvers always attempt
  `resolve_entity_sync` first (including in mixed sync+async requests) and
  fall back safely on `Err(rep)` at any item position. Neither `group_batches`,
  `AppendSlots`, nor `DispatchSlots` holds `&ResolveContext`, so all routing
  and sync-per-item errors stay buffered until settlement. Pending batches are
  joined by `JoinOne` (for `Batches::One`) or `JoinBatches` (for
  `Batches::Many`, tracking typed `JoinEntry::Batch(BatchSlot)` and
  `JoinEntry::DeferredErrors` entries without dummy fields). `Dispatched`
  collects a multi-batch request in dispatch order: it stays
  `AllReady(Vec<FinishedBatch>)` until the first batch goes async and only then
  becomes `Pending(Vec<JoinEntry>)`, so a fully synchronous request settles
  without a future and `settle_finished_batch`
  is exhaustive without `unreachable!()`. Once committed, `IndexedSlots`
  flushes buffered errors and settles each slot exactly once through
  `entity::settle(EntityKind, SlotEvent) -> SlotOutcome` (`SlotTable`).
  It checks that no error hits `ResolveContext` before settlement
  (`NoErrorsBeforeSettle`), that dropping a pending `ResolveFuture` mid-`.await`
  leaks zero errors (`NoLeakedErrorsOnCancel`), that no buffered errors remain
  in terminal states (`DeferredClearedOnTerminal`), that every slot ends as
  exactly one of entity / `null` / `null` with one error, that an entity always
  has a possible type of its representation's type (`ResultTypeMatches`), that
  a sync-per-item prefix survives a fallback batch failure
  (`SyncPrefixPreservedOnBatchFailure`), that slots settle only after every
  batch is `Ready`, that `AppendSlots` is used only for full-contiguous single
  batches (`AppendOnlyWhenFullContiguousOne`), that `JoinOne` is used only for
  single batches (`JoinOneOnlyForOne`), that `BatchIndices::Contiguous` matches
  prefix routing (`IndicesKindAccurate`), and that the call finishes
  (`Settled \/ Cancelled`). 88,047 distinct states.
- [`TraceLifecycle.tla`](TraceLifecycle.tla) models one request's Apollo
  federated trace (`ftv1`, `src/tracing/mod.rs` and `src/tracing/lifecycle.rs`)
  from `on_request_start` to `on_request_end` / `on_request_cancelled`, for a
  query, an incremental (`@defer` / `@stream`) request and a subscription,
  across all four `FieldFilterPolicy` modes (`All`, `CustomOnly`,
  `PredicateAll`, `PredicateCustomOnly`), with request errors, source errors,
  cancellation, an instrumentation registered outside ftv1 that answers
  `wrap_subscribe` itself (`outer`), and, with `Hostile`, core breaking its
  contract (a second end, a field hook after the end, unpaired/duplicate
  `on_field_end`, a foreign `field_state` token, concurrent `Subscribed` /
  `SubscriptionField` / `Respond` / `EndStream` / `Cancel` transitions during
  `on_field_start`, panics inside `should_trace_field`, or a poisoned
  `TraceTree` mutex). `TraceState` holds one `TracePhase` (`Recording`,
  `Streaming`, `Finished`) in an `AtomicU8` updated with `Ordering::Release`
  under `Mutex<TraceTree>` (or atomically via `compare_exchange_weak(AcqRel,
  Acquire)` on poison) and read lock-free with `Ordering::Acquire`. Every hook routes
  through three pure tables in `lifecycle.rs`: `decide_field_start`
  (`DecideFieldStart`), `classify_field_end` (`ClassifyFieldEnd`), and
  `transition` (`Step`), pinned row-by-row by
  `tracing::lifecycle::tests::decision_and_transition_tables_match_spec`.
  `on_field_start` is modeled as its exact two-step protocol: lock-free
  `Acquire` pre-check -> out-of-lock `should_trace_field` evaluation (which
  may panic without poisoning `Mutex<TraceTree>`) -> locked commit via
  `step_locked(FieldStart)`. It checks that a trace is emitted at most once
  and only on a single response (`EmitAtMostOnce`,
  `EmitOnlyOnSingleResponses`), that no subscription event and nothing after
  the end is recorded (`NoEventRecording`, `NoRecordingAfterEnd`,
  `EventStageNeverRecording`), that once `Streaming` or `Finished` is
  published no newly started `on_field_start` invokes `should_trace_field`
  (`NoNewPredicateAfterNonRecording`), that an in-flight `on_field_start`
  raced by a concurrent transition or poison records zero nodes and returns
  no `TracedField` token (`NoCommitAfterNonRecording`,
  `NoTokenAfterNonRecording`), that a predicate panic never poisons
  `Mutex<TraceTree>` (`PredicatePanicNeverPoisons`), that unstarted/duplicate
  `on_field_end` never mutates a node (`NoUnstartedFieldEnd`,
  `NoDoubleFieldEnd`), that `should_trace_field` never runs on skipped
  trivial fields or subscriptions (`PredicateSkipsTrivial`,
  `PredicateSkipsSubscriptions`), that a poisoned mutex fails closed
  (`PoisonedNeverEmits`), that a closed request's trace is `Finished` and
  stays so, and that it is always released (`Releases`). 7,408 distinct
  states, `MaxEvents = 2`. Pinned by
  `tracing::lifecycle::tests::decision_and_transition_tables_match_spec`,
  `tracing::tests::concurrent_transition_during_field_predicate_discards_without_deadlock_or_token`,
  `tracing::tests::predicate_panic_leaves_trace_tree_unpoisoned_and_subsequent_fields_record`,
  `tracing::tests::duplicate_field_start_returns_no_token_and_cannot_end_the_span`,
  and `tracing::tests::poisoned_mutex_during_predicate_and_concurrent_callers_fail_closed`.
- [`TraceTree.tla`](TraceTree.tla) models the trace tree (`TraceTree` in
  `src/tracing/mod.rs` + `SpanState` in `src/tracing/proto.rs`) under the
  field events core delivers for `{ a l { x y } }` over a list of two items,
  with selective field filtering on `a` and `l`, lazy bare intermediate
  container nodes, `record_error` on skipped or traced fields, wide-parent
  `index_children` population before `mark_indexed()`, and hostile
  unpaired/duplicate `end_field` calls and mid-index panics. It checks that
  every traced field's end lands on its own `SpanState::Started` node once
  via lookup-only `find_node` (`EndOnItsNode`, `EndNeverCreates`), that bare
  container/error nodes are never timed (`NoBareNodeTimed`) and never left
  dangling without a child or error (`NoDanglingBareNode`), that no emitted
  field node lacks an end (`EmittedFieldsEnded`), that list index nodes carry
  no field data (`IndexNodesNeverStarted`), that a child's arena index
  exceeds its parent's (`ChildAfterParent`), and that wide-parent indexing
  never exposes missing entries (`NoDuplicateIndexedChild`). 61,954 distinct
  states. Pinned by `tracing::tests::end_field_matches_every_interleaving`,
  `tracing::tests::unpaired_end_field_does_not_create_or_time_bare_nodes`,
  `tracing::tests::duplicate_end_field_does_not_overwrite_end_time`,
  `tracing::tests::start_field_upgrades_bare_and_ignores_duplicate_or_non_field_paths`,
  `tracing::tests::ensure_node_agrees_with_a_map_in_every_lookup_mode` (the
  child lookup's linear, sequential-index and indexed modes), and
  `tracing::tests::field_cache_collisions_keep_names_and_types_apart` (the
  32-slot, 2-way set-associative metadata cache).
- [`TraceEncoder.tla`](TraceEncoder.tla) models `encode_trace`
  (`src/tracing/proto.rs`) over every tree of 8 arena nodes: pass 1's
  reverse scan accumulating each node's encoded length bottom-up into its
  parent (`nodes[parent].encoded_len += contrib`, then computing `root_len`
  and resetting `nodes[0].encoded_len = 0`), and pass 2's pre-order emission
  taking and clearing `node.encoded_len` (`std::mem::take`) with its
  pending-sibling stack split into an inline array (64 slots in the code, 1
  in the model) and an overflow `Vec`. It checks that pass 1 never accumulates
  into a parent that was already finalized (`NoStaleRead`), enters pass 2
  with every not-yet-emitted node's length right (`LengthsRight`), resets
  every node's `encoded_len` back to 0 so `encode_trace` is re-entrant
  (`CleanAfterEncode`), emits exactly the pre-order (`EmitsPreOrder`), and
  holds overflow entries only while the inline array is full. 86,554 distinct
  states. [`TraceEncoderUnordered.cfg`](TraceEncoderUnordered.cfg) drops the
  assumption that a child's index exceeds its parent's and the checker shows
  pass 1 accumulating into already-finalized parents (`NoStaleRead`,
  `LengthsRight`): the assumption holds because `TraceTree::push_child` only
  appends, which `TraceTree.tla` checks (`ChildAfterParent`); the types do
  not enforce it.
  `tests/federation/ftv1.rs::traces_deeper_than_the_inline_encoder_stack_round_trip`
  crosses the 64-slot boundary with real traces, and
  `tracing::proto::tests::encode_trace_is_reentrant_on_same_nodes` verifies
  re-entrant encoding.
- [`SubgraphBuilder.tla`](SubgraphBuilder.tla) models `SubgraphBuilder`'s
  schema-source state machine (`SchemaSource`, `transition_schema_source`, and
  `SchemaSource::resolve` in `src/subgraph.rs`) across arbitrary sequences of
  up to `MaxCalls = 4` calls to `add_sdl` (valid or syntax-error), `add_ast`,
  and `add_transformed`, followed by `build()`. `SchemaSource` replaces the
  coupled `(docs, diagnostics, transformed)` fields with 7 mutually exclusive
  variants (`Empty`, `Raw`, `ParseFailed`, `Transformed`,
  `DuplicateTransformed`, `MixedWithSdl`, `DuplicateAndMixedWithSdl`) so
  unused ASTs and overwritten `TransformedSubgraph`s are never retained and
  illegal combinations cannot be constructed. It checks that calling
  `add_transformed` more than once never silently drops the first subgraph
  (`DuplicateTransformedFails`, `DuplicateTransformedReported`), that combining
  `add_transformed` with `add_sdl` / `add_ast` always reports
  `ConflictingSchemaSource` (`MixedSourceReported`), that every `add_sdl` parse
  error is preserved regardless of call order (`AllParseErrorsPreserved`), that
  no document is lost while every call adds one (`AllDocsPreserved`), that
  single `add_transformed` and clean raw SDL builds succeed without spurious
  diagnostics (`SingleTransformedSucceeds`, `CleanRawSdlSucceeds`,
  `NoSpuriousConflictDiagnostics`), that payloads only live on their owning
  variants (`DocsOnlyInRaw`, `ParseErrorsOnlyInErrorStates`,
  `TransformedOnlyInTransformed`), and that the build finishes. 70 distinct
  states. Pinned row-by-row to Rust by
  `subgraph::tests::schema_source_transition_table_matches_spec`, with
  regression tests in `tests/federation/implicit_states.rs`.
- [`TransformRoots.tla`](TransformRoots.tla) models `TransformedSubgraph`'s
  query-root resolution state machine (`QueryRootState`, `QueryRootEvent`,
  `QueryRootState::transition`, `QueryRootState::finish`, `first_query_root`,
  and `scan_definitions` in `src/transform.rs`) across every interleaving of a
  first `schema { ... }` block (absent, without `query:`, with one `query:`, or
  with duplicate `query:` entries), an optional repeated `schema { ... }` block
  (with or without `query:`), and up to two `extend schema { query: ... }`
  bindings. `Transition(s, curBound, ev, evName)` is the exact 15-row
  transition table of `QueryRootState::transition` and `Finish(s, curBound)` is
  `QueryRootState::finish`, pinned row-for-row by
  `transform::tests::query_root_transition_agrees_with_spec_on_every_pair`,
  `transform::tests::query_root_finish_agrees_with_spec`, and
  `transform::tests::first_query_root_picks_first_query_and_skips_other_ops`.
  Replacing the last-write-wins `query_type: Option<&str>` with
  `QueryRootState` (`BeforeSchemaUnbound`, `BeforeSchemaFromExt`,
  `AfterSchemaUnbound`, `AfterSchemaFromExt`, `AfterSchemaFromSchema`) aligns
  subgraph transformation with `artemis-core` and PR #270: the first
  `schema { ... }` takes precedence over `extend schema { ... }` in every
  document order, first-wins applies within each source, repeated
  `schema { ... }` blocks after the first are skipped (even when the first
  omitted `query:`), and unbound states default to `"Query"`. It checks
  payload/state alignment (`PayloadMatchesState`), locked `schema` precedence
  (`SchemaBindingLocked`), that repeated `schema` blocks and duplicate `query:`
  entries never bind (`RepeatSchemaNeverBinds`, `SecondExtNeverBinds`), exact
  order-independent agreement with `artemis-core` wherever core resolves a
  query root (`ResultMatchesCore`; after an explicit `schema { ... }` with no
  `query:` binding anywhere, core reports `Query root type must be provided.`
  while the transform defaults to `"Query"`), and
  complete scanning before `finish()` (`FinishedOnlyWhenEmpty`). 243 distinct
  states (depth 6), all 9 probes reached. Regression tests live in
  `tests/federation/implicit_states.rs`.

Historical pre-refactor models are preserved in git history. Regression tests
covering the original violations live in `tests/federation/implicit_states.rs`,
`tests/federation/ftv1.rs`, and the `tracing` unit tests.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.37 -continue crates/artemis-federation/spec/LinkResolution.tla \
  | grep "violated" | sort | uniq -c

npx --yes tla@0.0.37 -continue crates/artemis-federation/spec/Entities.tla \
  | grep "violated" | sort | uniq -c

for m in TraceLifecycle TraceTree TraceEncoder SubgraphBuilder TransformRoots; do
  npx --yes tla@0.0.37 -continue crates/artemis-federation/spec/$m.tla \
    | grep "violated" | sort | uniq -c
done

# Expected to report NoStaleRead and LengthsRight (see above).
npx --yes tla@0.0.37 -continue \
  -config crates/artemis-federation/spec/TraceEncoderUnordered.cfg \
  crates/artemis-federation/spec/TraceEncoder.tla | grep "violated" | sort | uniq -c
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all 6 probes in
`LinkResolution.cfg`, all 18 in `Entities.cfg`, all 18 in
`TraceLifecycle.cfg`, all 10 in `TraceTree.cfg`, all 4 in
`TraceEncoder.cfg`, all 10 in `SubgraphBuilder.cfg`, and all 9 in
`TransformRoots.cfg` must appear).
Any other name in the list is a bug in the code or in the model; drop the
`grep` to see its shortest counterexample trace.

## Rerun when

- `Links::collect`, `classify_application`, `bootstrap_name`, `UrlKind`,
  `split_link_url` or `Link::from_directive` in `src/link.rs` change, or
  `FederationSpec::from_links` / `Linkage` in `src/spec.rs` change, or the
  transform starts using links before checking for diagnostics;
- `EntitiesResolver::resolve_reps`, `group_batches`, `resolve_one_batch`,
  `resolve_many_batches`, `dispatch_step`, `dispatch_batch`, `settle`,
  `BatchEntity::classify`, `AppendSlots`, `DispatchSlots`, `IndexedSlots`,
  `Dispatched`, `JoinOne`, `JoinBatches`, `JoinEntry`, or `FinishedBatch` in `src/entity.rs` change, a new `DispatchState`, `DispatchEvent`,
  `SlotEvent`, or `SlotOutcome` is added, or `_Entity` gains members that are
  not object entities;
- `lifecycle::transition`, `decide_field_start`, `classify_field_end`,
  `FieldFilterPolicy`, `TraceState::step` / `step_locked` or any
  `FederatedTracingInstrumentation` hook in `src/tracing/` changes, the
  instrumentation starts using another phase or filtering option, or core
  changes when it calls `on_request_end` / `on_request_cancelled`,
  `wrap_subscribe` or the field hooks (for example field hooks during
  subscribe, or `on_field_end` after children complete);
- `TraceTree::start_field`, `end_field`, `record_error`, `ensure_node`,
  `ensure_child`, `ensure_field_child_id`, `find_node`, `find_child`,
  `push_child`, `index_children`, `node_matches_path`, `resolve_field_meta`,
  or `TraceNode`'s `SpanState` change;
- `encode_trace`'s passes change, or anything starts creating or reordering
  arena nodes other than `push_child`;
- `SchemaSource`, `SchemaSourceEvent`, `transition_schema_source`,
  `SchemaSource::resolve`, or `SubgraphBuilder::{add_sdl, add_ast,
  add_transformed, build}` in `src/subgraph.rs` change, or a new schema-input
  method is added to `SubgraphBuilder`;
- `QueryRootState`, `QueryRootEvent`, `QueryRootState::transition`,
  `QueryRootState::finish`, `first_query_root`, or `scan_definitions` in
  `src/transform.rs` change, or `artemis-core` changes how `schema { ... }` /
  `extend schema { ... }` root bindings are resolved.

## What they do not cover

- `LinkResolution.tla` checks every sequence of up to 3 applications
  (15,620 distinct states) over two names and two aliases. URL parsing,
  `Link::from_directive` argument errors, import validation and version
  ranges are covered by unit tests, not by the model; the model treats a
  collected link as well-formed.
- `Entities.tla` checks 3 representations and 2 entity types (88,047 distinct
  states, counting every representation mix, routing shape, dispatch path,
  partial sync-per-item prefix fallback, deferred error buffering, join mode,
  mid-`.await` cancellation, and resolver answer). It does not model exact
  multi-batch error emission order (covered by
  `tests/federation/implicit_states.rs`), the executor's own completion of
  `_Entity` values (sub-selection errors, null bubbling inside an entity), or
  resolver panics.
- `TraceLifecycle.tla` checks 7,408 distinct states (`MaxEvents = 2`,
  `Hostile = TRUE`) across all 4 `FieldFilterPolicy` modes, `isCustom`,
  `predResult`, `outer`, and `active`, including the two-step lock-free
  pre-check -> out-of-lock `should_trace_field` -> locked commit window,
  concurrent phase transitions, predicate panics, and mutex poison before
  `phase` publication. It abstracts field execution to one representative
  operation or event field; multi-field order and tree layout are
  `TraceTree.tla`'s. It takes core's word that field hooks do not run
  during `CreateSourceEventStream` (checked by reading `subscription.rs`,
  not by a model).
- `TraceTree.tla` checks one query shape (5 fields, 2 list items, 2 levels,
  selective filtering on `a` and `l`, up to 1 error, and up to 1 hostile
  end/index-panic step; 61,954 distinct states). Wide parents (16 or more
  children, where the lookup map is built), the string table, and the
  32-slot, 2-way set-associative cache (`FIELD_CACHE_SIZE`) are covered by the unit
  tests named above, not by the model. Times are abstract, so it says
  nothing about timing accuracy (see `docs/known-limitations.md` for a core
  issue that delays `on_field_end`).
- `TraceEncoder.tla` checks trees of 8 nodes with a 1-slot inline stack and
  abstracts encoded lengths to subtree sizes; varint widths and the byte
  layout are covered by the decoder tests in `tests/federation/ftv1.rs`.
- `SubgraphBuilder.tla` checks all call sequences up to `MaxCalls = 4`
  (70 distinct states) across valid SDL/AST, invalid SDL, and pre-transformed
  inputs. SDL parsing, federation transformation (`TransformedSubgraph`),
  entity resolver validation, and downstream `SchemaBuilder` checks are
  abstracted away and covered by `LinkResolution.tla` and the Rust test suite.
- `TransformRoots.tla` checks every interleaving of up to two `schema { ... }`
  blocks and up to two `extend schema { query: ... }` bindings (243 distinct
  states, depth 6). Mutation/subscription root operations, reserved-field
  diagnostics (`_service` / `_entities`), synthetic query type emission, and
  downstream `artemis-core` duplicate-root diagnostics are covered by
  `transform::tests` and `tests/federation/implicit_states.rs`.
- The core `ErrorSink` (`artemis-core/src/error.rs`) is not modeled: it has
  one state that accepts writes (shared by reference through
  `ResolveContext<'a>` and guarded by a `Mutex`), and `into_errors(self)`
  consumes it, so the borrow checker rules out a write after the executor
  reads the errors. The executor's own lifecycle is covered by
  `artemis-core/spec`.
