# Model-checked state machines

TLA+ specifications for the state machines in `artemis-macros-impl`
(and the runtime half of `#[entity]` on an `async fn` in
`artemis-server`). A proc macro is mostly a pure transformation; what is
modelled here is the state it does keep: folds over attribute arguments
and parameters, the per-process schema caches, the error accumulator
that decides what an expansion emits, and the join of async entity
lookups.

- [`AttrArgs.tla`](AttrArgs.tla): attribute-argument parsing, five
  decision tables over every argument list of a bounded alphabet.
  `entity_fn` (`decide_entity_fn` in `src/forms.rs`: `#[entity]` on a
  function/method: `T`, `T, batch`, or empty / `batch` with a default type;
  rejects `from_representation`, `loader`, `loader_name`, `key`),
  `entity_item` (`decide_entity_item`: declarative `#[entity]` on an impl
  block or unit struct: `T, key = ..., loader = L` or `T, from_representation`;
  rejects `batch`), `entity_key` (`decide_entity_key`: `#[entity_key(T, loader = L)]`),
  naming (`decide_stream`, then `decide_naming`: `#[query]` /
  `#[mutation]` / `#[subscription]` (one rule: `RootField`),
  `#[resolver(T)]` / `(T.field)` / `("field")` (with default type) and the
  parameter attributes `#[arg]` / `#[field]` / `#[loader]` / `#[parent]`, over
  every positional list of up to two of a string, `T`, `T.f` and the `stream`
  keyword: `#[query]`, `#[mutation]` and `#[resolver]` take `stream`, a
  list-stream resolver, split off first); and the derive options
  (`default` / `default = e` / `skip` / `name` on an input field, two enum
  variants with one GraphQL name). Keys given twice and `name = "..."` on
  naming attributes are rejected by `Args::check` (`src/args.rs`). Rules:
  `batch`, `from_representation`, and `stream` are never type names
  (`BatchIsNeverAType`, `FromRepIsNeverAType`, `StreamIsNeverAType`), every
  option given is honoured or the attribute rejected (`BatchHonoured`,
  `FromRepHonoured`, `ItemLoaderRequiresKey`, `LoaderNameHonoured`,
  `FnRejectsLoaderAndKey`, `KeyRequiresLoader`, `StreamHonoured`), only the
  markers that take `stream` stream (`StreamOnlyWhereItStreams`), no
  `name = "..."` key on naming attributes (`NoNameKey`), no key is given twice,
  no two variants share a name.
- [`Params.tla`](Params.tla): parameter classification (`role` in
  `src/func.rs`), site admission (`Site::admits`, including `&Representation`
  on `Site::EntityKey`), move/borrow tracking (`Uses::take`), registration
  constraints (`plan_registration` in `src/item/`), and receiver
  classification (`decide_receiver` in `src/func.rs`, replacing dual
  `receiver` + `parent_receiver` booleans with the 3-way `Receiver` enum:
  `None | SelfArc | Parent`), one row per site (resolver, subscribe resolver,
  list-stream resolver, single, batch and dataloader-backed entity) x
  sync/async x two parameters, plus a receiver table over site x
  `ReceiverMode` (`free_fn | self_arc | parent`) x `has_receiver` x
  `is_shared_ref`. Rules: every parameter of an accepted function gets an
  argument (`EveryParamSupplied`), every accepted receiver is supplied by its
  container and site (`EveryReceiverSupplied`: `#[object(complex)]` entity
  methods and `#[entity_key]` reject `&self`, complex field/stream resolvers
  use `Receiver::Parent`), a moved `Ctx` / `Representation` is used by no
  other parameter (`MovedAtMostOnce`), no accepted parameter of an `async fn`
  borrows from the request context (`NoBorrowInAsync`), wrapped `LocalContext`
  forms under `#[local]` are never silently treated as a nested `Role::Local`
  lookup (`LocalContextNotNestedInLocal`), and `LocalContext` /
  `&LocalContext` behave identically with or without `#[local]` at every site
  (`LocalContextHelperMatchesBare`), `ContextData` / `&ContextData` behave
  identically with or without `#[data]` (`ContextDataHelperMatchesBare`),
  wrapped `ContextData` forms under `#[data]` are rejected
  (`ContextDataNotWrappedUnderData`), `#[extract]` parameters are always
  owned (`ExtractIsOwned`: extraction runs before the call or the `async`
  future, so `Role::Extract` never borrows), and `#[rep]` is only accepted in
  entity sites and always produces owned values (`TypedRepOnlyInEntity`,
  `TypedRepIsOwned`). Pinned by
  `func::tests::classification_agrees_with_the_model` (6 x 2 x 9 x 18),
  `func::tests::pairs_agree_with_the_model` (every pairwise row through the
  real `parse`), and `func::tests::receiver_decision_table_agrees_with_the_model`
  (all 72 receiver rows through both `decide_receiver` and `func::parse`).
- [`ObjectAttrs.tla`](ObjectAttrs.tla): `#[object]` container & method
  attribute classification (`ContainerMode`, `ModeFlag`, `decide_container`,
  `decide_method`, `prepare_method`, and `ParamMetaTable` indexed by
  `Param::input_idx` in `src/code_first/object.rs`), 3-way `Receiver`
  consistency (`needs_arc_this` vs `emit_closure_arg`), mutually exclusive
  `ArgDefault` (`default` vs `default_sdl` in `src/meta.rs`,
  `src/code_first/object.rs`, `src/derive/interface.rs`), `InputObject`
  `FieldDefault` (`default` / `default = <expr>` / `default_sdl` + `skip`
  key-span tracking in `src/derive/input_object.rs`), and internal
  deprecation tracking in `Directives::add_rust_deprecated` + site-specific
  `DirectiveMask` (`OBJECT`, `SUBSCRIPTION`, `FIELD`, `INPUT_VALUE`, `UNION`,
  `INTERFACE`). Rules: conflicting `#[object]` mode flags transition to
  order-independent `ContainerMode::Conflict` without mode-specific secondary
  errors (`ContainerModeOrderIndependent`), `desc` is never silently dropped
  on `complex`/`extends` (`DescNotSilentlyDropped`), `#[object(subscription)]`
  rejects `implements`, `#[entity]`, and federation entity directives
  (`SubscriptionRejectsEntity`, `SubscriptionRejectsImplements`,
  `SubscriptionRejectsDisallowedDir`), duplicate keys and invalid directives
  are rejected (`NoDuplicateContainerKey`, `NoInvalidContainerDirective`),
  every helper attribute is stripped on all paths (`AllHelpersStripped`),
  `local_errors` are never dropped on `skip` (`LocalErrorsNotDropped`),
  `stream` on a subscription is rejected rather than silently dropped
  (`StreamNotSilentlyDropped`), `ParamMetaTable` indexes by `Param::input_idx`
  so leading `&self` or dropped invalid parameters never shift or drop
  parameter `#[graphql(...)]` diagnostics (`ParamMetaExactAttribution`),
  `Arc::clone(&__artemis_this)` is never emitted without a binding
  (`ArcCloneHasBinding`, `ComplexNeverSelfArc`, `ComplexEntityNoSelf`,
  `ParentOnlyOnComplexField`), `default` and `default_sdl` are mutually
  exclusive (`DefaultAndDefaultSdlMutuallyExclusive`,
  `InputDefaultMutuallyExclusive`), `InputObject` runtime and SDL defaults
  never diverge (`InputRuntimeAndSdlDefaultsAgree`), `skip` + `default`
  reports on the `default` key span (`InputSkipRejectsDefaultOnKeySpan`),
  and at most one `@deprecated` directive is added (`AtMostOneDeprecation`).
  Pinned by `derive::tests::input_object_field_default_table_agrees_with_model`
  (32 rows), `code_first::object::tests::container_mode_table_agrees_with_model`
  (80 rows + flag commutativity), and
  `func::tests::receiver_decision_table_agrees_with_the_model` (72 rows),
  alongside `code_first::object::tests`, `meta::tests`, and
  `crates/artemis-code-first/tests/ui/implicit_states.rs`.
- [`SchemaIndex.tla`](SchemaIndex.tla): root-operation resolution during
  `SchemaIndex` construction (`RootState`, `RootEvent`, `ExtRoot`,
  `ExplicitRoot`, `PrimaryRootSlot`, `RootSlot`, `PrimaryRoot`, `ResolvedRoot`,
  `SchemaIndexBuilder` in `src/sdl.rs`, and `resolve_sdl_field` in
  `src/item/sdl.rs`). Models the explicit 2-state machine
  (`Implicit { declared: [ExtRoot; 3] }` / `Explicit { declared: [ExplicitRoot; 3] }`;
  the model's `Resolved` is the slots returned by `RootState::finish`, which
  consumes the state) across arbitrary SDL definition orderings (`schema { ... }`,
  `extend schema { ... }`, duplicate `extend schema` bindings for `Query` or
  `Mutation`, default `Query`/`Mutation`/`Subscription` types as absent,
  `Object`, or non-`Object`, custom `Object` targets, missing targets,
  non-`Object` explicit targets, and a matching or mismatched `extend ...
  Mutation`, buffered until `finish`) and the 5-variant resolved slot
  (`Unset | Valid(idx) | Missing(name) | NotObject { name, kind } |
  Duplicate { first: PrimaryRootSlot, duplicate }`). Rules: `Implicit` never
  holds a schema binding (`ImplicitHasNoSchemaBinding`), every root returned by
  `SchemaIndex::root` / `subscription_root` exists in `by_name`
  (`NoMissingRootPanic`, eliminating the `resolve_sdl_field` `.expect(...)`
  panic) and has `Kind::Object` (`ResolvedRootIsObject`); missing or
  non-`Object` explicit bindings are classified as `Missing` / `NotObject` (or
  `Duplicate { first: Missing | NotObject, .. }`,
  `MissingDeclaredRootClassified`, `NonObjectDeclaredRootClassified`);
  non-`Object` default-named types stay `Unset` (`NonObjectDefaultIsUnset`);
  explicit `schema { ... }` suppresses default root names
  (`ExplicitSchemaIgnoresDefaults`); `extend schema` without `schema { ... }`
  preserves implicit `Query` and does not let default `Mutation` overwrite it
  (`ImplicitQueryPreserved`, `SchemaExtensionRootPreserved`); a shared
  root type is recognized for both operations
  (`SharedRootRecognizedForBothOps`); a definition decides its type's kind
  even after an extension of another kind (`DefinitionDecidesKind`); a type
  that is only extended is still indexed (`ExtensionOnlyTypeIsIndexed`); and
  duplicate root bindings keep first-wins with `schema` taking precedence over
  `extend schema` in every document order (`DuplicateSchemaQueryFirstWins`,
  `DuplicateExtMutClassified`); and, like `artemis-core`, roots of every
  `schema { ... }` after the first never bind (`RepeatedSchemaIgnored`).
  Pinned by
  `sdl::tests::root_state_transition_table_agrees_with_model`,
  `sdl::tests::schema_index_duplicate_roots_keep_first_wins_and_record_duplicate`,
  `sdl::tests::schema_index_order_independence_agrees_with_model`,
  `sdl::tests::schema_index_definition_wins_over_earlier_mismatched_extension`,
  `sdl::tests::schema_index_ignores_roots_of_a_repeated_schema_definition`,
  `item::sdl::tests::resolve_sdl_field_*`, and
  `item::sdl::tests::unresolved_root_diagnostics_say_why`.
- [`SchemaSource.tla`](SchemaSource.tla): where a macro gets its schema
  and how long it believes it. `decide_source` (`src/sdl.rs`) over the
  origin (`schema = ..` or `[package.metadata.artemis]`),
  `CARGO_MANIFEST_DIR` and what Cargo.toml says; the per-process caches
  of the Cargo.toml config and of parsed SDL (both stamped with mtime and
  size); and `Loaded::tracking`, the `include_str!`s that are all Cargo
  learns about the macro's inputs. The environment edits Cargo.toml's
  metadata and the SDL files and runs `cargo build` (a fresh process, only
  when Cargo thinks the crate is dirty) and IDE expansions (a long-lived
  proc-macro server keeping its caches). Rules: an explicit schema is
  never skipped (`ExplicitNeverIgnored`), right after a build the crate
  was checked against the files on disk (`CargoUpToDate`), and so was the
  IDE's expansion (`IdeUpToDate`).
- [`MacroSdlCache.tla`](MacroSdlCache.tla): concurrency and filesystem
  staleness lifecycle of the two process-global proc-macro caches in
  `src/sdl.rs` (`CONFIG` / `crate_schema_with` and `CACHE` /
  `load_cached_with`), driven by three pure `const fn` tables
  (`check_cached_hit`, `verify_read_stamp`, `transition_slot`), an explicit
  `SlotState<S, V>` (`Empty | Ready { stamp, value }`) paired with monotonic
  slot generations (`CacheTable`), `Option<FileStamp>` (requiring both
  `metadata()` and `Metadata::modified()`, eliminating the `(None, 0)`
  sentinel), post-read stamp verification, bounded entry eviction
  (`MAX_CACHE_ENTRIES = 256` with `absent_gen`), and mutex poison recovery
  via `PoisonError::into_inner`. Models two concurrent worker threads, up to
  two filesystem edits (valid edit, invalid edit, deletion), up to three
  invocations, transient `metadata()` failures, and mutex poisoning. Rules:
  `NoStaleOverwrite` (a slower worker never overwrites a newer cached
  version), `CacheStampMatchesContent` (every `Ready` slot's stamp matches
  the content version it was parsed from), `NoSentinelStampCached` (an
  unavailable stamp is never cached), `EmptySlotHasNoPayload`,
  `NoFalseHitOnMissingOrUnreadable` (missing/unreadable files never get a
  hit), and `NoStaleEntryRetainedOnError` (errors evict the observed stale
  `Ready` slot without clobbering newer concurrent commits). Covered by the
  concurrency/TOCTOU/sentinel/error/poison/eviction tests in `sdl::tests`.
- [`Expansion.tla`](Expansion.tla): what one invocation reports and emits
  when something is wrong, per kind (free function, `#[resolvers]` method,
  the six unified derives in `src/derive/*.rs`, and code-first `#[object]`
  method) and set of problems (arguments that do not parse, an
  unknown key, a wrong target, a wrong parameter or field, a schema that
  cannot load, a mismatch with the SDL, a stream-returning function returning
  nothing), for each marker (field, subscribe and list-stream resolver).
  Rules: every independent problem is
  reported in the same build, nothing is invented from arguments that did
  not parse, the emitted item has no parameter attributes left, and the
  `register_*` function / `Registration` impl / (placeholder) `FromValue`
  and `IntoValue` (including `Box<Self>`) impls are always emitted, so the
  macro's errors are the only ones. The one exception is an `#[object]` whose
  container is itself wrong (`containerErr`: arguments that do not parse,
  conflicting mode flags, or an unnamed self type): the promised traits are
  unknown, so no placeholder is guessed (`ContainerErrorsReported`,
  `ObjectFallbackIffContainerKnown`). A second table, `StreamHint`, is the
  diagnostic of a field resolver (no `stream`) returning `impl Stream`
  (PR #37's M-1, `decide_stream_hint` in `src/item/`), by what its field
  is: a list field is told to add `stream`, a field of the subscription
  root gets only the SDL check's error pointing to `#[subscription]`, any
  other field that it returns one value, and an unknown field (no schema,
  or no such field) both ways; with no target (arguments that do not
  parse) it says nothing (`NoSpuriousTargetError`). Rules: the hint never
  points the wrong way (`HintAddStreamOnlyForLists`,
  `HintOneValueOnlyForSingles`, `HintSpecificWhenKnown`) and adds no second
  error (`HintOneErrorOnSubscriptionRoot`). A third table, `derive_recovery`,
  covers the unified derive sub-lifecycles across `src/derive/*.rs`: `Scalar`
  coercer pairing (`decide_scalar_coercer`) and unconditional built-in scalar
  rejection without early returns (`DeriveBuiltinScalarAlwaysRejected`,
  `DeriveScalarCoercerPairingAlwaysReported`), `SimpleObject` / `InputObject`
  non-named field recovery into `load_schema_source` / `sdl_type`
  (`DeriveSchemaErrAlwaysReported`, `DeriveContainerSdlAlwaysReported`),
  `Interface` nested `field(...)` / `arg(...)` error recovery and duplicate
  name detection (`DeriveInterfaceLaterAttrNotDropped`,
  `DeriveInterfaceDuplicatesRejected`), `fallback()` `Box<Self>` parity
  (`DeriveFallbackMatchesBoxImpls`), and `#[graphql(unchecked)]` consistency
  across `SimpleObject`, `InputObject`, `Union`, and `Interface`
  (`DeriveUncheckedDoesNotRequireGraphQLType`). A fourth table, `attr_slot`,
  models the 3-state `AttrSlot<T>` (`Unset | Valid(T) | Invalid`,
  `src/meta.rs`) used by derive `schema = ...` (`SchemaAttrState`),
  `rename_all = ...` (derives and `#[object]`), and `Interface` `field(...)` /
  `arg(...)` `ty` / `name` / `desc` (plus `#[object]` method `ty`): invalid
  explicit `schema` never falls back to `[package.metadata.artemis]`
  (`AttrSlotInvalidNeverFallsBackToCrate`), duplicate keys after an invalid
  first occurrence are always reported without overwriting
  (`AttrSlotDuplicateAlwaysReported`, `AttrSlotInvalidNotOverwritten`), and
  syntactically invalid `ty = "..."` never emits a spurious `requires ty`
  error (`AttrSlotInterfaceInvalidTyNoSpuriousMissing`). Pinned by
  `meta::tests::attr_slot_transition_table_agrees_with_model` (6 rows),
  `derive::tests::scalar_expansion_table_agrees_with_model` (32 rows),
  `derive::tests::interface_meta_recovery_table_agrees_with_model` (16 rows),
  and the unit tests in `derive::tests` and `code_first::object::tests`.
- [`InputFields.tla`](InputFields.tla): `check::input`, whether a Rust
  type can receive an argument or input field, against what reaches it at
  run time (after artemis-core's coercion fills SDL defaults). Unchanged;
  16 rows.
- [`EntityJoin.tla`](EntityJoin.tla): `ServerBuilder::entity_fn_async`
  (`EntityAsyncFn` + `JoinAll`, `crates/artemis-server/src/entity.rs`):
  three per-representation futures, each maybe awaiting a dataloader key
  and maybe failing, polled by the executor, with dispatch waves and a
  dropped request. Rules: results come back in representation order, each
  its own (`InOrder`), all keys share one wave (`OneWave`), a complete
  batch took every slot, and the batch completes (`Completes`, under
  fairness of polling and dispatch). It found no bug; the code was not
  changed. `crates/artemis-server/tests/core_features/registration.rs`
  `async_entities_run_concurrently_and_share_one_batch` covers order, a
  failing lookup and the single wave at run time.

Historical pre-refactor models are preserved in git history. Regression tests
covering the original violations live in `sdl::tests`, `derive::tests`,
`crates/artemis-schema-first/tests/ui/implicit_states.rs`, and
`crates/artemis-code-first/tests/ui/implicit_states.rs`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched
by `npx`.

```bash
for spec in AttrArgs Params ObjectAttrs SchemaIndex SchemaSource MacroSdlCache Expansion InputFields EntityJoin; do
  npx --yes tla@0.0.37 -continue crates/artemis-macros-impl/spec/$spec.tla \
    | grep -E "is violated|was violated" | sort | uniq -c
done
```

Invariants named `Probe*` are reachability probes and are *supposed* to
be listed: each proves the model reaches that situation (all probes in
each `.cfg` must appear). Any other name is a bug in the code or in the
model; drop the `grep` to see its shortest counterexample. A temporal
violation prints `Temporal property ... was violated`. Sizes: AttrArgs
3,224 rows, Params 248,904, ObjectAttrs 3,641, SchemaIndex 15,099 states,
SchemaSource 6,611 states (3 edits), MacroSdlCache 42,635 states (2 workers,
2 edits, 3 calls), Expansion 1,710, InputFields 16, EntityJoin 416; each runs
in seconds.

## Rerun when

- `AttrArgs.tla`: `decide_entity_fn` / `decide_entity_item` /
  `decide_entity_key` / `decide_stream` / `decide_naming` (`src/forms.rs`),
  `split_stream` / `target` (`src/item/`) or `Args::check` / `Args::name`
  (`src/args.rs`) change; a marker or parameter attribute gains an argument; a
  derive gains a field or variant option.
- `Params.tla`: `role`, `context`, `loader`, `batch_input`,
  `Site::admits`, `Use` / `Uses`, `Receiver` / `ReceiverMode` /
  `decide_receiver` (`src/func.rs`) change; a site or role is added; a
  generated closure (`body`, `entity_loader_closure`) changes which roles it
  passes or how it passes the context or representation; `Ctx` or
  `Representation` become `Copy` (or `EntityCtx` stops being).
- `ObjectAttrs.tla`: `ContainerMode`, `decide_container`, `decide_method`,
  `prepare_method`, `ParamMetaTable` (`src/code_first/object.rs`),
  `ArgDefault`, `DirectiveMask`, or `Directives::add_rust_deprecated`
  (`src/meta.rs`), `FieldDefault`
  (`src/derive/input_object.rs`), or `Union` / `Interface`
  (`src/derive/{union,interface}.rs`) change.
- `SchemaIndex.tla`: `RootState`, `RootEvent`, `RootSlot`, `ResolvedRoot`,
  `resolve_declared_slot`, `resolve_default_slot`, `SchemaIndexBuilder`
  (including `entry_if_kind` and when extensions are merged),
  `SchemaIndex::resolve_root` / `root` / `subscription_root` (`src/sdl.rs`),
  or `resolve_root_field` / `resolve_sdl_field` (`src/item/sdl.rs`) change.
- `SchemaSource.tla`: `decide_source`, `crate_schema`, `load_cached` or
  `Loaded::tracking` (`src/sdl.rs`) change; a new schema origin is
  added; Cargo starts or stops fingerprinting `[package.metadata]`.
- `MacroSdlCache.tla`: `FileStamp`, `file_stamp`, `regular_file_stamp`,
  `check_cached_hit`, `verify_read_stamp`, `transition_slot`, `CacheTable`,
  `lock_cache`, `crate_schema_with`, or `load_cached_with` (`src/sdl.rs`)
  change.
- `Expansion.tla`: `function` / `resolvers` / `plan_registration`
  (`src/item/`), `decide_stream_hint` / `misplaced_stream`, `AttrSlot`
  (`src/meta.rs`), `emit_object_fallback` (`src/code_first/object.rs`), or
  any unified derive
  (`src/derive/{simple_object,input_object,enumeration,scalar,union,interface,attrs}.rs`)
  changes how errors short-circuit, emit fallbacks, or handle `unchecked`.
- `InputFields.tla`: `check::input` or `input_field` /
  `input_field_or_else` / `FromValue::absent` change, or artemis-core's
  input coercion stops filling defaults.
- `EntityJoin.tla`: `EntityAsyncFn` / `JoinAll` change, or the executor's
  dispatch condition does (rerun `artemis-core`'s `DispatchDriver.tla`).

## What they do not cover

- Bounds: two parameters per function (a conflict needs two), argument
  lists of up to three positional items, three edits in `SchemaSource`,
  two concurrent workers / two edits / three invocations in `MacroSdlCache`,
  three representations in `EntityJoin`.
- rustc's own type errors on a role's extraction (`#[arg] x: Ctx<'_>`:
  no `FromValue`; `#[local] x: &mut T`: `&T` vs `&mut T`) are spanned on
  the parameter's type and not modelled in `Params.tla`.
- `SchemaSource.tla` assumes every edit changes a file's (mtime, size)
  stamp, the assumption Cargo's own fingerprints make; an edit that keeps
  both is invisible to a long-lived process's cache, as it is to Cargo. A
  file *added* to a schema directory is not tracked (a directory cannot be
  `include_str!`ed and `proc_macro::tracked_path` is unstable): the
  macros see it when something tracked changes, and the server's startup
  verification sees it at once.
- An error in the schema itself (unreadable, invalid SDL) is reported by
  every invocation that uses it, not once per crate. That is deliberate:
  an expansion must depend only on its input and the files it reads (an
  IDE re-expands single items, and a "reported already" flag would hide
  the error there).
- Accepted, not fixed (`InputFields.tla`, `AcceptedNullGap`): a nullable
  argument or input field with a default (SDL or `#[graphql(default)]`)
  may be received as a non-`Option` `T`; an explicit `null` is then a
  `BAD_USER_INPUT` field error at run time. This is the documented rule
  ("a non-`Option` for a nullable argument *without a default*" is the
  compile error).
- Not state machines, so not modelled: `Registration` composition (a fold
  over the builder: tuples in order, nested tuples depth first, `Option`
  applies or not; the same registrations applied twice register
  everything twice, which `build` reports as `DUPLICATE_*`, pinned by
  `crates/artemis-server/tests/core_features/registration.rs`
  `a_registration_applied_twice_is_a_duplicate`);
  the SDL type-shape checks (`check::output` / `base`: recursive functions of
  the SDL and Rust types); and code generation for a given set of roles.
