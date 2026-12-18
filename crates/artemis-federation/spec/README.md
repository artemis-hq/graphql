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
  Pinned by `link::tests::classify_application_agrees_with_the_model` (all
  6 rows) and `link::tests::bootstrap_and_url_kind_agree_with_the_model`
  (the abstraction of a real application to the model's triple).
- [`Entities.tla`](Entities.tla) models one `Query._entities` call
  (`EntitiesResolver::resolve_reps` in `src/entity.rs`) over 3 representations
  of an object entity `A`, an entity interface `I` (implemented by `C`), or a
  representation that fails routing, with hostile entity resolvers: a batch
  may fail, return the wrong number of results, or return per item `null`,
  an error, a non-object, an object without `__typename`, an object of a
  possible type, or an object of another entity type (`X`). Routing builds
  `Batches::Empty | One | Many` with `BatchIndices::Contiguous | Sparse`.
  Each batch steps through one explicit dispatch table
  `entity::dispatch_step(DispatchState, DispatchEvent)` (`DispatchTable`:
  `Init -> SyncPerItem -> Ready | TryBatchSync -> Ready | Pending -> Ready`),
  so `is_sync_per_item` resolvers always attempt `resolve_entity_sync` first
  (including in mixed sync+async requests) and fall back safely on `Err(rep)`.
  Pending batches are joined by `JoinOne` (for `Batches::One`) or
  `JoinBatches::start` (for `Batches::Many`, deriving `remaining` directly
  from the `Pending` slots and returning `JoinStart::AllReady` when zero).
  `AppendSlots` (for single full-contiguous sync-per-item batches, converting
  to `IndexedSlots` on fallback) and `IndexedSlots` share `BatchEntity::settle_value`
  and settle each batched slot exactly once through
  `entity::settle(EntityKind, SlotEvent) -> SlotOutcome` (`SlotTable`).
  It checks that every slot ends as exactly one of entity / `null` /
  `null` with one error, that an entity always has a possible type of its
  representation's type (`ResultTypeMatches`), that slots settle only after
  every batch is `Ready`, that `remaining` counts `Pending` batches, that
  `AppendSlots` is used only for full-contiguous single batches
  (`AppendOnlyWhenFullContiguousOne`), that `JoinOne` is used only for single
  batches (`JoinOneOnlyForOne`), that `BatchIndices::Contiguous` matches
  prefix routing (`IndicesKindAccurate`), and that the call finishes. 20,325
  distinct states. Pinned by `entity::tests::dispatch_agrees_with_the_model`
  (all 35 `(DispatchState, DispatchEvent)` pairs) and
  `entity::tests::settle_agrees_with_the_model` (all 16
  `(EntityKind, SlotEvent)` pairs).
- [`TraceLifecycle.tla`](TraceLifecycle.tla) models one request's Apollo
  federated trace (`ftv1`, `src/tracing/mod.rs` and `src/tracing/lifecycle.rs`)
  from `on_request_start` to `on_request_end` / `on_request_cancelled`, for a
  query, an incremental (`@defer` / `@stream`) request and a subscription,
  across all four `FieldFilterPolicy` modes (`All`, `CustomOnly`,
  `PredicateAll`, `PredicateCustomOnly`), with request errors, source errors,
  cancellation, an instrumentation registered outside ftv1 that answers
  `wrap_subscribe` itself (`outer`), and, with `Hostile`, core breaking its
  contract (a second end, a field hook after the end, unpaired/duplicate
  `on_field_end`, a foreign `field_state` token, or a poisoned `TraceTree`
  mutex). `TraceState` holds one `TracePhase` (`Recording`, `Streaming`,
  `Finished`) and every hook routes through three pure tables in
  `lifecycle.rs`: `decide_field_start` (`DecideFieldStart`),
  `classify_field_end` (`ClassifyFieldEnd`), and `transition` (`Step`).
  It checks that a trace is emitted at most once and only on a single
  response (`EmitAtMostOnce`, `EmitOnlyOnSingleResponses`), that no
  subscription event and nothing after the end is recorded
  (`NoEventRecording`, `NoRecordingAfterEnd`), that unstarted/duplicate
  `on_field_end` never mutates a node (`NoUnstartedFieldEnd`,
  `NoDoubleFieldEnd`), that `should_trace_field` never runs on skipped
  trivial fields or subscriptions (`PredicateSkipsTrivial`,
  `PredicateSkipsSubscriptions`), that a poisoned mutex fails closed
  (`PoisonedNeverEmits`), that a closed request's trace is `Finished` and
  stays so, and that it is always released (`Releases`). 4,838 distinct
  states, `MaxEvents = 2`. Pinned by
  `tracing::lifecycle::tests::transition_agrees_with_the_model` (all 3 x 9 =
  27 pairs),
  `tracing::lifecycle::tests::decide_field_start_agrees_with_the_model` (all
  48 rows), and
  `tracing::lifecycle::tests::classify_field_end_agrees_with_the_model` (all
  16 rows).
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
  64-slot direct-mapped metadata cache).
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
  `tests/ftv1.rs::traces_deeper_than_the_inline_encoder_stack_round_trip`
  crosses the 64-slot boundary with real traces, and
  `tracing::proto::tests::encode_trace_is_reentrant_on_same_nodes` verifies
  re-entrant encoding.
- [`asis/LinkResolutionAsIs.tla`](asis/LinkResolutionAsIs.tla),
  [`asis/EntitiesAsIs.tla`](asis/EntitiesAsIs.tla),
  [`asis/EntitiesDispatchAsIs.tla`](asis/EntitiesDispatchAsIs.tla),
  [`asis/SlotsJoinAsIs.tla`](asis/SlotsJoinAsIs.tla),
  [`asis/TraceLifecycleAsIs.tla`](asis/TraceLifecycleAsIs.tla),
  [`asis/TraceFilteringAsIs.tla`](asis/TraceFilteringAsIs.tla),
  [`asis/TraceTreeAsIs.tla`](asis/TraceTreeAsIs.tla), and
  [`asis/TraceEncoderAsIs.tla`](asis/TraceEncoderAsIs.tla) model the
  code before these machines were made explicit, kept as evidence. They
  report:
  - `NoIgnoredSpecLink` (L-1): an application of the federation spec under a
    name other than the link directive was skipped without a diagnostic, so
    `@lk(url: ".../link/v1.0", as: "lk") @link(url: ".../federation/v2.3", ...)`
    or a lone `@lk(url: ".../federation/v2.3", ...)` built as a federation v1
    subgraph (its imports and renames ignored, so `@primaryKey` keys were not
    keys).
  - `LinkNameMatchesNamespace` (L-2): the link directive took the name of the
    application that linked the link spec, ignoring its `as:`, so
    `@link(url: ".../link/v1.0", as: "lk")` kept `@link` (and then skipped a
    federation link written `@lk`), and `@lk(url: ".../link/v1.0")` produced
    `directive @lk(..., for: link__Purpose)`.
  - `ResultTypeMatches` (E-1): a batch result was slotted back without
    checking its `__typename`, so a representation of `P` could resolve to a
    `U` (or a representation of an entity interface to a non-implementation)
    with no error.
  - `NoDispatchPanic` (D-1, `asis/EntitiesDispatchAsIs.tla`): a custom
    `EntityResolver` returning `is_sync_per_item() == true` while
    `resolve_entity_sync` returned `Err(rep)` panicked at
    `.expect("is_sync_per_item resolver must return Ok")` instead of falling
    back to `resolve_entities_sync` / `resolve_entities`.
  - `SyncPerItemConsistent` (D-2, `asis/EntitiesDispatchAsIs.tla`): a custom
    `EntityResolver` implementing `is_sync_per_item() == true` and
    `resolve_entity_sync -> Ok` (with default `resolve_entities_sync -> Err`)
    was silently bypassed in mixed sync+async `resolve_many_batches` and
    dispatched asynchronously via `resolve_entities`.
  - `NoSlotOobPanic` and `NoSlotCorrupt` (S-1/S-2, `asis/SlotsJoinAsIs.tla`):
    `Slots` exposed both pre-sized indexed writes (`Slots::new` +
    `settle_item`) and append writes (`Slots::with_capacity` + `push_item`) on
    one type with no mode or index guard, allowing OOB panics, response
    length corruption, or error-index misalignment.
  - `NoJoinUnderflow`, `NoUnfinishedReady`, and `JoinNoStall` (J-1/J-2,
    `asis/SlotsJoinAsIs.tla`): `JoinBatches::new` accepted an
    externally-computed `remaining` counter; under-counting caused underflow
    or `Poll::Ready` with a still-`Pending` slot (`unreachable!`), while
    over-counting stalled in `Poll::Pending` forever.
  - `LengthsRight` (TE-1, `asis/TraceEncoderAsIs.tla`): `encode_trace`
    mutated `TraceNode.encoded_len` bottom-up assuming a hidden
    `encoded_len == 0` one-shot precondition (`debug_assert!` only), so a
    second encode on the same `nodes` slice panicked in debug builds and
    silently corrupted lengths in release builds.

  - `EmitOnlyOnSingleResponses` and `NoEventRecording` (T-1, with
    `Hostile = FALSE`): ftv1 learned that a subscription stream started
    only from its own `wrap_subscribe`. When an instrumentation registered
    before it answered `wrap_subscribe` without calling the inner layers,
    every event's fields were recorded into the request's trace, and a
    source error after the first event was answered with an `ftv1` trace of
    those events.
  - `EmitAtMostOnce` and `NoRecordingAfterEnd` (TL-2, TL-3, latent, only
    with `Hostile = TRUE`): `on_request_end` did not mark the trace done, so
    a second end would record the response errors again and emit a second
    trace, and field hooks after the end still recorded. Core's
    `RequestHooks` / `OwnedRequestHooks` close a request exactly once, so
    this is unreachable today; the types do not rule it out.
  - `NoUnstartedFieldEnd` and `NoDoubleFieldEnd` (TF-1, TF-2,
    `asis/TraceFilteringAsIs.tla`, with `Hostile = TRUE`): when
    `should_trace_field` was `None`, `on_field_start` returned no token and
    `on_field_end` recomputed `include_trivial_fields || has_custom_resolver`
    and called `TraceTree::end_field` -> `ensure_node`, so an unpaired
    `on_field_end` created a dangling bare node (`parent_type = ""`,
    `start_time = 0`, `end_time = end_ns`) or stamped `end_time` onto an
    existing bare container node, and a duplicate `on_field_end` overwrote
    `end_time`. When `should_trace_field` was `Some`, `field_state.is_some()`
    also accepted foreign `Box<dyn Any + Send>` tokens without checking
    `is::<TracedField>()`.
  - `NoBareNodeTimed`, `EndOnItsNode`, and `NoDuplicateIndexedChild`
    (TF-1, TF-2, TT-1, `asis/TraceTreeAsIs.tla`, with `Hostile = TRUE`):
    `TraceTree::end_field` called `ensure_node` without checking node span
    state, and `TraceTree::index_children` called `parent.mark_indexed()`
    before populating `child_index`, while `TraceState::step_locked` used
    `PoisonError::into_inner`, exposing torn state after a panic.

  L-1, L-2, E-1, D-1, and D-2 are reproduced by `tests/implicit_states.rs`,
  TE-1 by `tracing::proto::tests::encode_trace_is_reentrant_on_same_nodes`,
  T-1 by
  `tests/ftv1.rs::subscription_answered_by_an_outer_instrumentation_gets_no_trace`,
  TL-2 / TL-3 by `tracing::tests::step_emits_once_and_records_nothing_after_the_end`,
  and TF-1 / TF-2 / TT-1 by
  `tracing::tests::unpaired_end_field_does_not_create_or_time_bare_nodes`,
  `tracing::tests::duplicate_end_field_does_not_overwrite_end_time`, and
  `tracing::tests::poisoned_trace_tree_fails_closed_without_emitting`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.15 -continue crates/artemis-federation/spec/LinkResolution.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.15 -continue crates/artemis-federation/spec/Entities.tla \
  | grep "is violated" | sort | uniq -c

for m in TraceLifecycle TraceTree TraceEncoder; do
  npx --yes tla@0.0.15 -continue crates/artemis-federation/spec/$m.tla \
    | grep "is violated" | sort | uniq -c
done

# Expected to report NoStaleRead and LengthsRight (see above).
npx --yes tla@0.0.15 -continue \
  -config crates/artemis-federation/spec/TraceEncoderUnordered.cfg \
  crates/artemis-federation/spec/TraceEncoder.tla | grep "is violated" | sort | uniq -c
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all 6 probes in
`LinkResolution.cfg`, all 13 in `Entities.cfg`, all 13 in
`TraceLifecycle.cfg`, all 10 in `TraceTree.cfg` and all 4 in
`TraceEncoder.cfg` must appear).
Any other name in the list is a bug in the code or in the model; drop the
`grep` to see its shortest counterexample trace. The `asis/` models are
expected to list `NoIgnoredSpecLink` and `LinkNameMatchesNamespace`
(`LinkResolutionAsIs.tla`), `ResultTypeMatches` (`EntitiesAsIs.tla`),
`NoDispatchPanic` and `SyncPerItemConsistent` (`EntitiesDispatchAsIs.tla`),
`NoSlotOobPanic`, `NoSlotCorrupt`, `NoJoinUnderflow`, `NoUnfinishedReady`,
and `JoinNoStall` (`SlotsJoinAsIs.tla`), `LengthsRight`
(`TraceEncoderAsIs.tla`), `EmitOnlyOnSingleResponses`, `EmitAtMostOnce`,
`NoEventRecording`, and `NoRecordingAfterEnd` (`TraceLifecycleAsIs.tla`; set
`Hostile = FALSE` in its `.cfg` to see the two that need no contract breach),
`NoUnstartedFieldEnd` and `NoDoubleFieldEnd` (`TraceFilteringAsIs.tla`), and
`NoBareNodeTimed`, `NoDuplicateIndexedChild`, and `EndOnItsNode`
(`TraceTreeAsIs.tla`).

## Rerun when

- `Links::collect`, `classify_application`, `bootstrap_name`, `UrlKind`,
  `split_link_url` or `Link::from_directive` in `src/link.rs` change, or
  `FederationSpec::from_links` / `Linkage` in `src/spec.rs` change, or the
  transform starts using links before checking for diagnostics;
- `EntitiesResolver::resolve_reps`, `group_batches`, `resolve_one_batch`,
  `resolve_many_batches`, `dispatch_step`, `dispatch_batch_into_pending`,
  `settle`, `BatchEntity::classify`, `AppendSlots`, `IndexedSlots`, `JoinOne`,
  or `JoinBatches` in `src/entity.rs` change, a new `DispatchState`,
  `DispatchEvent`, `SlotEvent`, or `SlotOutcome` is added, or `_Entity` gains
  members that are not object entities;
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
  arena nodes other than `push_child`.

## What they do not cover

- `LinkResolution.tla` checks every sequence of up to 3 applications
  (15,620 distinct states) over two names and two aliases. URL parsing,
  `Link::from_directive` argument errors, import validation and version
  ranges are covered by unit tests, not by the model; the model treats a
  collected link as well-formed.
- `Entities.tla` checks 3 representations and 2 entity types (20,325 distinct
  states, counting every representation mix, routing shape, dispatch path,
  fallback, join mode, and resolver answer). It does not model partial
  per-item fallback mid-batch splitting one batch into two `PendingBatch`
  entries (covered by `tests/implicit_states.rs`), the executor's own
  completion of `_Entity` values (sub-selection errors, null bubbling inside
  an entity), resolver panics, or cancellation of the `_entities` future.
- `TraceLifecycle.tla` checks 4,838 distinct states (`MaxEvents = 2`,
  `Hostile = TRUE`) across all 4 `FieldFilterPolicy` modes, `isCustom`,
  `predResult`, `outer`, and `active`. It abstracts field execution to one
  representative operation or event field; multi-field order and tree layout
  are `TraceTree.tla`'s. It takes core's word that field hooks do not run
  during `CreateSourceEventStream` (checked by reading `subscription.rs`,
  not by a model).
- `TraceTree.tla` checks one query shape (5 fields, 2 list items, 2 levels,
  selective filtering on `a` and `l`, up to 1 error, and up to 1 hostile
  end/index-panic step; 61,954 distinct states). Wide parents (16 or more
  children, where the lookup map is built), the string table, and the
  64-slot direct-mapped cache (`FIELD_CACHE_SIZE`) are covered by the unit
  tests named above, not by the model. Times are abstract, so it says
  nothing about timing accuracy (see `docs/known-limitations.md` for a core
  issue that delays `on_field_end`).
- `TraceEncoder.tla` checks trees of 8 nodes with a 1-slot inline stack and
  abstracts encoded lengths to subtree sizes; varint widths and the byte
  layout are covered by the decoder tests in `tests/ftv1.rs`.
- The core `ErrorSink` (`artemis-core/src/error.rs`) is not modeled: it has
  one state that accepts writes (shared by reference through
  `ResolveContext<'a>` and guarded by a `Mutex`), and `into_errors(self)`
  consumes it, so the borrow checker rules out a write after the executor
  reads the errors. The executor's own lifecycle is covered by
  `artemis-core/spec`.
