# Model-checked state machines

TLA+ specifications for the state machines in `artemis-code-first`.

- [`TypeRegistration.tla`](TypeRegistration.tla) models the per-type
  registration, augmentation, and finalization lifecycle in
  `crates/artemis-server/src/schema/registry.rs`: `TypeRegistry::types: HashMap<String, TypeEntry>` (which
  replaces the separate `seen`, `object_indices`, and `pending_augmentations`
  tables) and every writer (`begin_type`, `register_object`, `augment_object`,
  `add_interface_impl`, `register_input_object`, `register_enum`,
  `register_union`, `register_interface`, `register_scalar`,
  `register_object_extension`, `add_definition`, and `into_parts`). Each type
  name is in one of six explicit phases (`Absent`, `Seen`, `PendingUnseen`,
  `PendingSeen`, `DefinedObject`, `DefinedNonObject`), and every transition
  routes through the pure table `registry::type_transition`. Federation
  directive imports on queued augmentations are deferred until the augmentation
  is actually emitted (merged into a `DefinedObject` or flushed as
  `extend type` at `into_parts()`). It checks: every defined type reports
  `has_type == true` (`HasTypeMatchesDefined`), at most one `TypeDefinition`
  per name is emitted (`AtMostOneTypeDef`), applied augmentations are never
  overwritten (`AugmentationsNeverOverwritten`), pending augmentations for
  non-conflicting types are preserved on finalization
  (`AugmentationsPreserved`), no phantom `@link` import is emitted for an
  unemitted directive (`NoPhantomFederationImport`), structural coherence
  between phase and data (`PhaseCoherent`), and monotonicity of `seen` and
  defined phases (`SeenMonotonic`, `DefinedSticky`). Pinned to the code by
  `registry::tests::type_transition_agrees_with_spec` (all 30 `(phase, event)`
  pairs) and `registry::tests::type_registry_conforms_to_spec` (all 2,801
  sequences of up to 4 real `TypeRegistry` operations).
- [`SchemaEmission.tla`](SchemaEmission.tla) models the schema-level emission
  lifecycle in `crates/artemis-server/src/schema/registry.rs`: `FederationLinkMode` (`Auto`,
  `Explicit(version)`, `Suppressed`, replacing separate `federation` and
  `suppress_federation_link` fields) driven by `federation_link_transition` and
  `federation_link_emission`, and root operation emission (`query_type`,
  `mutation_type`, `subscription_type` combined with registered default root
  objects `"Query"`, `"Mutation"`, `"Subscription"`) driven by
  `schema_root_emission`. It checks: explicit `set_federation(v)` always emits
  `@link` at `v` (`ExplicitFederationHonored`), explicit
  `disable_federation_link()` suppresses `@link` (`DisableFederationHonored`),
  `Auto` emits v2.3 iff federation imports exist (`AutoFederationHonored`),
  `schema { ... }` is emitted iff at least one root has a custom name
  (`SchemaDefIffCustomRoot`), and whenever `schema { ... }` is emitted every
  registered default root object is preserved alongside custom roots
  (`SchemaDefPreservesRegisteredRoots`). Pinned to the code by
  `registry::tests::federation_link_agrees_with_spec` and
  `registry::tests::schema_root_emission_agrees_with_spec` (all 216
  `(RootSlot^3 x bool^3)` combinations against both the pure function and real
  `TypeRegistry::into_parts`).

Historical pre-refactor models (which surfaced R-1 through R-4 and S-1 through
S-2) are preserved in git history. Regression tests for R-1 through R-4 and
S-1 through S-2 are in `tests/core/implicit_states.rs`.

## Run them

Needs Node only. The checker (`tla`, a TLC reimplementation) is fetched by
`npx`. Using `check.mjs` from the `fix-implicit-states` skill prints one
shortest trace per violation and fails on any unreachable probe; plain `npx`
works the same way:

```bash
cd crates/artemis-code-first/spec
for spec in TypeRegistration SchemaEmission; do
  npx --yes tla@0.0.12 -continue $spec.tla | grep "is violated" | sort | uniq -c
done
```

The invariants named `Probe*` are reachability probes and are *supposed* to be
listed. All seven probes in `TypeRegistration.cfg` and all five in
`SchemaEmission.cfg` must appear. Any other invariant listed is a bug in the
code or in the model.

Bounds and state counts:

- `TypeRegistration.tla`: `MaxSteps = 4` (264 distinct states, depth 6; also
  checked at `MaxSteps = 5`, 458 distinct states, with the same result).
- `SchemaEmission.tla`: `MaxSteps = 3` (860 distinct states, depth 5; also
  checked at `MaxSteps = 4`, 2,642 distinct states, with the same result).

## Rerun when

- `TypePhase`, `TypeEvent`, `TypeEffect`, `type_transition`, or `TypeEntry` in
  `crates/artemis-server/src/schema/registry.rs` changes;
- a new `TypeRegistry` registration, augmentation, or definition-insertion
  method is added, or `add_definition` / `into_parts` changes how it touches
  `types`, `definitions`, or `federation_imports`;
- `FederationLinkMode`, `federation_link_transition`,
  `federation_link_emission`, `RootSlot`, or `schema_root_emission` changes, or
  a new schema-level emission flag is added to `TypeRegistry`.

## What it does not cover

- Multi-type interactions beyond independent per-type entries and the three
  GraphQL root names (`Query`, `Mutation`, `Subscription`). Each type name's
  `TypeEntry` is independent in `TypeRegistry::types`.
- Field-level or directive-level duplicate checking within a single object or
  across multiple `extend type` blocks (validated downstream by
  `artemis-core`'s schema builder).
- Empty `augment_object` calls (no fields, directives, or implements): the
  runtime returns early before invoking `type_transition`, covered directly by
  `tests/core/implicit_states.rs::empty_augmentation_is_a_noop`.
- Raw `ast::Definition::Schema` or `ast::Definition::SchemaExtension` nodes
  pushed via `add_definition`: `add_definition` tracks `ast::Definition::Type`
  variants in `types` and passes schema/directive/extension definitions
  straight through to `definitions`.
- Deferred `ServerBuilder` closures in `registrations`: append-only queue
  forwarded untouched out of `into_parts()`.
