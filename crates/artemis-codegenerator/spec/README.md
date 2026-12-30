# Model-checked state machines

TLA+ specifications for the decisions and lifecycles of
`artemis-codegenerator`. A code generator is mostly a pure transformation
(SDL in, Rust out); what is modelled here is where it keeps state or makes
a decision that another component must agree with: which fields need
resolvers (the server checks the same thing at startup), how type names are
chosen when renames and generated names collide, what each configuration
option does to each kind of type, and how the output file is replaced while
other builds read it.

- [`ModelBuild.tla`](ModelBuild.tla): `Model::build` federation detection and
  root-operation resolution (`src/model.rs`: `FederationMode`, `RootState`,
  `RootEvent`, `RootEffect`, `ExtRoot`, `ExplicitRoot`, `RootSlot`,
  `detect_federation`, `Model::build`). Upfront federation detection classifies
  every document into `Plain`, `V1` (`@key` / `@extends`), or `V2` (`@link`)
  before any type is merged; root resolution is a 2-state machine
  (`Implicit { declared: [ExtRoot; 3] }`,
  `Explicit { declared: [ExplicitRoot; 3] }`; consumed by `RootState::finish`
  to return `[RootSlot<Sym>; 3]`) where `schema { ... }` enters `Explicit` and
  always takes precedence over `extend schema { ... }` in every document order
  (matching `artemis-core`), first-wins holds within each source, every
  duplicate binding emits `RootEffect::Duplicate` (`"Must provide only one {}
  type in schema."`), and `finish` fills only `Unbound` slots when `Implicit`;
  `Model::roots` is the single source of truth for root operations. Rules:
  `Implicit` never holds a schema binding (`ImplicitHasNoSchemaBinding`),
  federation built-in types (`_Any`, `_Service`, ...) are never added in a
  federated subgraph regardless of definition order
  (`FederationTypesAlwaysSkipped`), `extend schema { mutation: ... }` never
  drops implicit `Query` (`ImplicitQueryPreserved`) nor is overwritten by
  default `type Mutation` (`SchemaExtensionRootPreserved`), explicit `schema`
  ignores default names (`ExplicitSchemaIgnoresDefaults`), a shared root type
  is recognized for both operations (`SharedRootRecognizedForBothOps`),
  `_service` is stripped from `Query` (`ServiceFieldStripped`), `@external` is
  never true outside federation (`ExternalOnlyInFederation`), duplicate root
  bindings keep first-wins with `schema` taking precedence over `extend schema`
  and emit diagnostics (`DuplicateQuerySchemaWins`, `DuplicateMutExtReported`,
  `NoSpuriousDupDiag`), and every `schema { ... }` after the first is reported
  (`"Must provide only one schema definition."`) without binding its roots
  (`RepeatedSchemaReported`, `NoSpuriousSchemaDiag`). Pinned by
  `model::tests::model_build_agrees_with_the_model_across_all_orders`,
  `model::tests::model_build_duplicate_roots_keep_first_wins_and_diagnose`, and
  `tests/suite/implicit_states.rs`.
- [`Classification.tla`](Classification.tla): per field, what the
  generator emits and which builder call the generated registration makes,
  against what `artemis-server`'s startup verification requires with the
  default `ResolverRequirements` (`check_required`, `is_external`). One row
  per field: its parent (no root, the query, mutation or subscription
  root), arguments, the `@external` directive, whether the schema is a
  federation subgraph, the configured mode (`resolver`, `resolver_async`,
  `property`, `list_stream`, `list_stream_async` or none), the type's shape (`T!`, `T`, `[T!]!`, `[T]`) and
  whether it closes a by-value cycle. Rules: the registration satisfies
  every requirement (`RequiredIsRegistered`), every configured mode is
  honoured or rejected, async exactly when configured, a list-stream option
  is honoured exactly on a list field outside the subscription root and
  rejected elsewhere (`StreamAccepted`, `StreamOnlyConfigured`), one registration
  per field, struct fields only below a parent, and a field is boxed
  exactly when it closes a by-value cycle. The decision is
  `src/classify.rs`; pinned by `tests/suite/requirements.rs` (all 768 rows generated,
  their registrations made on a real `ServerBuilder`, which must build;
  method or struct field, sync or async, stream or value, and return type
  checked per row; a list stream registers `list_stream` / `list_stream_async`,
  and a rejected one is a single diagnostic located in the SDL).
  A subscription field's optional per-event step
  (`Config::subscription_event`) does not change its role: it adds a
  `subscription_event` registration next to the subscribe resolver, which
  `tests/suite/requirements.rs` replays too (`event_steps_pass_the_server_startup_check`:
  the server accepts the pair and refuses an event step alone).
- [`Naming.tla`](Naming.tla): Rust type names (`decide_type_names`,
  `src/naming.rs`). Three types, each with one of two generated names (two
  can collide after case conversion) and a rename (none, another type's
  name, a suffixed name, a fresh name, a reserved name, a keyword), claimed
  in every order. Rules: whether the configuration is accepted and every
  chosen name do not depend on the order (`OrderIndependent`), an accepted
  rename is the type's name, a type that is not renamed gets a suffix only
  for colliding with another generated name (`NoSilentSuffixFromRename`),
  names are distinct and never keywords or reserved. 2,744 rows.
- [`Options.tla`](Options.tla): two sections:
  1. Each `Config` option (`scalar`, `map_type`, `rename_type`, a field mode,
     `extra_field`, `type_attribute`, `subscription_event`, `list_stream`,
     `field_type`, `arg_type`, with duplicate settings for `extra_field` /
     `field_type` / `arg_type` and `propertyArg` for `arg_type` on a
     `Config::property` field) on each kind of type (missing, built-in scalar,
     custom scalar, enum, input, mapped input, interface, union, object, mapped
     object property field, mapped object resolved field, root with and without
     a struct, subscription root). Rules: no option is accepted and dropped
     (`NoOptionIgnored`), and an option given twice replaces the earlier setting
     (`LaterReplacesEarlier`). Covered by `tests/suite/implicit_states.rs`
     `config_options_reject_invalid_targets` and
     `config_options_later_replaces_earlier`, which render representative rows
     (not all 188) (`subscription_event` has an effect only on a
     subscription root field, `list_stream` only on a list field of an object
     that is not the subscription root, `field_type` on unmapped input objects,
     non-mapped objects, roots, and mapped-object resolver/entity-key fields,
     and `arg_type` on object resolver methods).
  2. The `Generator` output-target state machine (`src/generator.rs`:
     `OutputTarget`, `OutputTargetEvent`, `OutputTarget::transition`,
     `OutputTarget::resolve`) over up to
     `MaxSteps = 3` `out_file` / `write_to` builder calls (25 states). Rules:
     the state always matches the call history in every order
     (`OutputTargetMatchesHistory`), repeating `out_file` or `write_to` replaces
     the earlier target (`OutputTargetLaterReplacesEarlier`), `Both` always
     yields a configuration error (`OutputTargetOutcomeConsistent`), and `Both`
     is absorbing so a later call cannot clear the conflict
     (`OutputTargetBothIsAbsorbing`). Pinned by
     `generator::tests::repeated_out_file_replaces_earlier_target` and
     `output_target_conflict_is_order_independent_and_absorbing` in
     `tests/suite/implicit_states.rs`.
- [`Output.tla`](Output.tla): one build-script run (`generate`,
  `src/output.rs`): generate, print `cargo:rerun-if-changed`, compare with
  the file, write a temporary file of this process, rename it over the
  file. The environment runs two builds at once on one `write_to` path
  (cargo and rust-analyzer), lets rustc read the file at any moment, kills
  a run at any step and fails writes. Rules: readers only ever see a whole
  output (`ReadersSeeWhole`), at rest the file is a whole output
  (`WholeAtRest`), every run that ended printed its rerun lines, unchanged
  content is not rewritten (`NoChurn`), successful runs leave their output,
  and only a killed run leaves a temporary file. Covered by the
  `write_to` tests in `tests/suite/generator.rs` and `tests/suite/implicit_states.rs`.

Historical pre-refactor models are preserved in git history. Regression tests
covering the original violations live in `tests/suite/implicit_states.rs`,
`tests/suite/requirements.rs`, and `tests/suite/behaviour.rs`.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by
`npx`.

```bash
cd crates/artemis-codegenerator/spec
for spec in ModelBuild Classification Naming Options Output; do
  echo "== $spec"
  npx --yes tla@0.0.37 -continue $spec.tla | grep -E "is violated" | sort | uniq -c
done
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (every probe in each
model's `.cfg` must appear). Any other name is a bug in the code or
in the model; drop the `grep` to see its shortest counterexample. Sizes:
ModelBuild 1,843 states, Classification 1,536 rows, Naming 2,744, Options 213
(188 `Config` rows + 25 `OutputTarget` states), Output 1,044 states with two
runs; each runs in seconds.

## Limits

- Output: two concurrent runs and one reader, each write cut in two
  halves. `rename` is assumed atomic, as POSIX and Windows' `MoveFileEx`
  make it for a file in the same directory; power loss (no `fsync`) is not
  modelled. A run killed between writing and renaming its temporary file
  leaves `.{file}.{pid}.tmp` next to the output.
- Naming: three types, two generated names, suffixes up to 4; the
  generated names of argument structs, keys and traits (claimed after
  every schema type, so they take suffixes, never the schema's names) are
  not in the model.
- Classification: the default `ResolverRequirements`; a server configured
  with fewer requirements accepts a superset. Entity resolvers (one per
  type with a resolvable `@key`, on both sides) are checked by
  `tests/suite/requirements.rs` only through the federated rows.

## Rerun when

- `ModelBuild.tla`: `detect_federation`, `RootState::transition`,
  `Builder::add_document`, `Builder::entry`, `Builder::finish`, or
  `Model::is_root` / `is_root_op` (`src/model.rs`) change.
- `Classification.tla`: `classify` (`src/classify.rs`), how `model.rs`
  sets `external` or the roots, the `properties` loop in `plan/emit_plan.rs`, or
  `artemis-server`'s `check_required` / `ResolverRequirements` or its
  list-stream verification (`NotAListField`) change.
- `Naming.tla`: `decide_type_names`, `Namer::claim`, the reserved names in
  `name_types`, or the keyword list change.
- `Options.tla`: a `Config` option is added, `validate_config` /
  `check_attribute_targets` / `check_field_type_targets` changes what it
  accepts, or `OutputTarget::{transition, resolve}` /
  `Generator::{out_file, write_to, run}` (`src/generator.rs`) changes.
- `Output.tla`: `write_if_changed` / `advance` (`src/output.rs`) or the
  order of printing and writing in `Generator::generate` change.
