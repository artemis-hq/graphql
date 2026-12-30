# Changelog

All notable changes to the Artemis crates are listed here. Every crate in
the workspace shares one version. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.3.0] - 2026-12-30

### Added

- `artemis-dataloader`, `artemis-server`: per-key partial-failure loaders
  (`TryBatchLoader`, `TryPositionalBatchLoader`, `TryLoader`, `TryPositional`,
  `DataLoader::from_try` / `from_try_positional`, `ServerBuilder::loader_try*`,
  `Ctx::loader_try` / `loader_try_named`, `EntityCtx::loader_try` /
  `loader_try_named`, `RequestCtx::loader_try` / `loader_try_named`, with
  per-key error isolation in `entity_loader`), zero-overhead batch lifecycle
  observation (`LoaderObserver`, `BatchStartEvent`, `BatchEndEvent`,
  `LoaderContext::loader_observer`, `ServerBuilder::loader_observer` /
  `loader_observer_factory`), and per-loader `default_config()` defaults on the
  loader traits. (#280, #281)
- `artemis-core`, `artemis-server`, `artemis-axum`: per-request document cache
  status (`document_cache_hit() -> Option<bool>` on `ExecutionInfo`,
  `ExecuteContext`, and `RequestEndContext`), fluent optional instrumentation
  hooks (`ServerBuilder::optional_instrumentation`,
  `optional_outer_instrumentation`), and opt-in single-response JSON
  serialization timing (`ResponseSerializeMetrics`,
  `GraphQL::on_response_serialized`, `and_on_response_serialized`) with zero
  clock overhead when unregistered.
- `artemis-server`, `artemis-schema-first`, `artemis-code-first`,
  `artemis-macros-impl`: unified `RequestCtx` trait, `FromRequestCtx`
  extractor (with `Option<T>` blanket impl, `from_request_ctx_opt`, and
  `impl_from_request_ctx!` bridge macro for `FromCtx` / `FromEntityCtx`),
  `EntityCtx::schema`, and two-tier `#[extract]` dispatch across resolvers,
  streams, subscriptions, and entity resolvers.
- `artemis-server`: customizable unmapped internal error policy
  (`ServerBuilder::fallback_error_mapper`, `FallbackErrorMapper`,
  `UnmappedErrorContext`) and post-mapping error hooks
  (`ServerBuilder::transform_field_error`, `FieldErrorTransformer`,
  `ErrorOrigin`) covering field, scalar, entity, subscription, and incremental
  errors.
- `artemis-server`, `artemis-schema-first`, `artemis-code-first`: typed
  `@key` representation extraction (`FromRepresentation`,
  `RepresentationExt`, `#[derive(Representation)]`, `#[rep]` parameters, and
  the `entity_typed*` / `entity_batch_typed*` / `entity_loader*_typed`
  registration methods). (#279)
- `artemis-core`, `artemis-server`: custom scalar input errors keep their
  `extensions` through input coercion and validation. (#283)

### Changed

- `artemis-core`, `artemis-server`: refactored `ParseResult` into a
  three-variant enum (`ParseResult::{Parsed, Validated, Errors}`) with
  `errors(&self) -> &[GraphQLError]` (normalizing empty `Errors` to a generic
  `"parse failed"` error), and made `ResolveFuture` an explicit state machine
  with a terminal `Done` state, `ResolveStep::{Ready, Pending}` / `into_step()`,
  and `ResolveFuture::{ok, err}` helpers. *(Breaking for callers accessing
  `ParseResult` struct fields or matching `ResolveFuture` directly.)*
- `artemis-parser`, `artemis-core`, `artemis-dataloader`, `artemis-federation`,
  `artemis-server`, `artemis-axum`: runtime optimization pass across the stack,
  plus smaller detached object-field staging types, outlined cold paths, and
  gated borrowed-loop cancellation in `artemis-core`.

### Fixed

- `artemis-server`, `artemis-macros-impl`, `artemis-codegenerator`: modeled
  root operation resolution as explicit TLA+-verified state machines
  (`spec/SdlIndex.tla`, `spec/SchemaIndex.tla`, `spec/ModelBuild.tla`),
  enforcing first-wins duplicate root operation bindings, preserving implicit
  defaults under `extend schema`, ignoring repeated `schema` definitions, and
  rejecting missing or non-object root types.
- `artemis-core`: bounded `DocumentCache` `TinyLfuFilter` and shard table
  sizing against huge-config overflow, and hardened lock-free stats publication
  and observer unwind handling (`spec/DocumentCacheTable.tla`).
- `artemis-core`: handled inherited `Cancellation` expiry on incremental
  streams, clamped nested deadlines, unified non-timed `execute()` inherited
  cancellation with `TimedExecute`, and made timed incremental commit and
  cancellation explicit (`spec/TimedExecute.tla`, `spec/StreamTimeout.tla`,
  `spec/TimedIncrementalCommit.tla`).
- `artemis-core`: replaced implicit state machines across `CollectListStream`
  (`spec/CollectListStream.tla`), `StreamBatchHandoff`
  (`spec/StreamBatchHandoff.tla`), streaming `RequestHooks` handoff
  (`spec/HookClose.tla`), object field staging and detached ownership
  (`spec/ObjectFieldStaging.tla`), and dynamic/entity `@cacheControl` hints
  (`spec/CacheControl.tla`).
- `artemis-axum`: registered WebSocket shutdown guards before the `101` upgrade
  (requiring `hyper >= 1.13.1`) and model-checked drain
  (`spec/ShutdownDrain.tla`); woke and dropped `ConnWake` task wakers outside
  the mutex (`spec/ConnWake.tla`); enforced mid-chain clamped deadlines and
  terminal `ContextAsyncFuture::Done` on context hook chains
  (`spec/ContextHookChain.tla`).
- `artemis-dataloader`: made `run_with_dispatch` (`spec/RunDriver.tla`),
  `LoadManyFuture` / `LoadFuture` completion-before-drain
  (`spec/LoadManyFuture.tla`), and `BatchTable` / `MultiGroupState`
  (`spec/BatchTable.tla`) explicit and TLA+-verified.
- `artemis-federation`: deferred entity sync-fallback errors and typed
  `JoinBatches` output (`spec/Entities.tla`); modeled `SubgraphBuilder` schema
  sources explicitly; hardened `TraceState` ordering and field-predicate
  windows (`spec/TraceLifecycle.tla`).
- `artemis-opentelemetry`, `artemis-codegenerator`, `artemis-macros-impl`:
  eliminated implicit states in OpenTelemetry `TL_CACHE` /
  `ParentContextSource` / `SharedSpanGuard` (`spec/SpanLifecycle.tla`),
  `artemis-codegenerator` `Planner` / `OutputTarget` (`spec/Options.tla`), and
  proc-macro derive / `#[object]` attribute slots (`spec/Expansion.tla`,
  `spec/ObjectAttrs.tla`).
- `artemis-axum`, `artemis-parser`: hardened the WebSocket init-hook and
  operation state machines and made enum matching exhaustive. (#278)
- `artemis-federation`: aligned query root binding with `artemis-core`. (#274)
- `artemis-server`, `artemis-macros-impl`, `artemis-codegenerator`: preserved
  internal errors (`Error::is_internal()`) across input conversion wrappers
  (`Ctx::arg`, `DirectiveSite::arg`, `input_field*`, `representation_field*`,
  declarative compound `#[entity]` / `#[entity_key]`, and generated codegen
  key/input helpers). (#282)
- `artemis-dataloader`: dropped evicted user keys outside the state lock in
  `clear` and `prime_overwrite` so panicking or re-entrant `Drop` impls cannot
  leave stale duplicate tracking or deadlock. (#287)
- `artemis-macros-impl`, `artemis-codegenerator`: fixed Federation `@link`
  drift and reported entity types whose `@key` directives are all
  `resolvable: false` accurately. (#286)

## [0.2.0] - 2026-12-29

### Added

- `artemis-core`, `artemis-server`, `artemis-federation`,
  `artemis-codegenerator`, `artemis-test`: ref-counted string leaf variant
  `Value::SharedStr(Arc<str>)` (plus `ObjectField::SharedStr(&'a Arc<str>)`,
  `Value::shared_str`, `From<Arc<str>>`, `Value::into_string`, and
  `FromValue` / `IntoValue` / `AsFieldValue` / `TakeFieldValue` /
  `GraphQLType` / `InputType` / `OutputType` impls for `Arc<str>`), keeping
  `size_of::<Value>()` at 32 bytes while eliminating per-field string
  allocations on shared-string resolver paths. *(Breaking for exhaustive
  `match` expressions on `artemis_core::Value` and `artemis_core::ObjectField`.)*
- `artemis-core`, `artemis-server`: `DetachedCoreFieldResolver` trait (with
  blanket `Arc<T>` impl), `DetachedCoreFieldResolverAdapter`, `ResolveFuture`
  re-export in `artemis-server`, and `detached_resolver_impl` registration
  helpers on `ResolverRegistry`, `SchemaBuilder`, `ServerBuilder`, and
  `SchemaWiringContext` so stateful async resolvers can hit the executor's
  detached borrowed fast path.
- `artemis-server`: schema-aware requirement predicates
  (`RequirementContext`, `ignore_field_with_schema`,
  `ignore_entity_with_schema` on `Requirements` and `FilteredRequirements`)
  and `SchemaWiringContext::ignore_field` / `SchemaWiringContext::ignore_entity`
  for suppressing startup requirements from within `wire_schema`.
- `artemis-core`, `artemis-server`: `ServerBuilder::outer_instrumentation`
  for placing caller instrumentations outermost around `federated_tracing`,
  `persisted_operations`, and `document_cache`, plus
  `ParseResult::is_validated` for observing validated document-cache hits.
- `artemis-core`: parent-aware `FieldWrapper::wraps_parent(&self, _parent: &Value) -> bool`
  predicate so lazy-hydration and parent-conditional wrappers can skip
  per-field wrapping overhead on already-hydrated objects and lists.
- `artemis-dataloader`: `PositionalBatchLoader`, `Positional<L>`,
  `DataLoader::from_positional` / `from_positional_with_config` for
  zero-`HashMap`, zero-hashing positional batch settlement, and runtime-agnostic
  `DataLoader::run_with_dispatch` / `LoaderRegistry::run_with_dispatch` helpers.

### Fixed

- `artemis-core`, `artemis-federation`, `artemis-server`: tracked directive
  provenance (`DirectiveScope::{Base, TypeExtension, FieldExtension}`) on
  `Schema` so `Requirements::ignore_tag` scopes `@tag` directives on
  field-bearing `extend type` / `extend interface` blocks (including orphan
  Federation v2 extensions) strictly to fields and `@key`s declared in that
  extension instead of hiding sibling extensions or base-type fields.

## [0.1.0] - 2026-12-28

First `0.1.0` release of the Artemis GraphQL stack on crates.io (`MIT OR Apache-2.0`).

### Added

- `artemis-federation`, `artemis-server`: `ServerBuilder::wire_schema` hook
  and `SubgraphBuilder::transformed_subgraph` input for composing custom
  schema wiring around federated subgraph transformation.
- `artemis-core`, `artemis-federation`, `artemis-server`: fallback
  `default_type_resolver` registration and zero-allocation
  `TypeResolver::resolve_type_cow` for interface and union resolution.
- `artemis-core`, `artemis-server`: `SyncFieldResolver` trait and
  `sync_resolver` registration helpers for non-allocating synchronous field
  resolvers.
- `artemis-federation`: opt-in validation for nested `@external` `@requires`
  field paths.
- `artemis-core`: `TypedObject` parent downcast helpers on `ResolveContext`
  and `OwnedResolveContext`.
- `artemis-server`: fallback to `Request::loader_registry` during `Ctx` and
  `EntityCtx` dataloader lookups.

### Changed

- `artemis-axum`, `artemis-opentelemetry`: post-refactor performance
  optimization pass — eliminated hot-path shutdown, boxing, and decode
  overhead in `artemis-axum`, and routed non-recording/unsampled spans through
  `RequestMode::PropagateSpan` with cached field paths in
  `artemis-opentelemetry`.
- `artemis-parser`, `artemis-core`, `artemis-federation`: runtime-dispatched
  AVX2 acceleration on `x86_64` for parser lexer/printer/span byte scanners,
  JSON string decoding and escape scanning, and `ftv1` base64 chunk encoding,
  with portable 64-bit SWAR/scalar fallbacks for short inputs and non-AVX2
  targets.
- Updated workspace formatting, Clippy lints, `Arc` `type_name` diagnostic
  detection, and `trybuild` UI snapshots for Rust `1.101.0` (while keeping
  MSRV `1.88`), and bumped the `graphql-tla` conformance pin to `f9a1971`.

## [0.1.0-rc.1] - 2026-12-23

### Added

- `artemis-server`, `artemis-axum`: request-context-aware dataloader
  factories (`LoaderContext`, `ServerBuilder::loader_with_context`) and
  composable `BatchDispatcher` chains (`CompositeDispatcher`,
  `ServerBuilder::and_dispatcher` / `with_dispatcher`, verified by
  `spec/CompositeDispatcher.tla`).
- `artemis-federation`, `artemis-server`: default and multi-type
  `EntityResolver` registration (`SubgraphBuilder::default_entity_resolver`,
  `ServerBuilder::entity_resolver_for_types`, `default_entity_resolver`) and
  `FilteredRequirements` (`ignore_type`, tag/predicate filtering) for
  selective startup verification.
- `artemis-core`, `artemis-federation`, `artemis-server`:
  `SchemaValidationOptions` with `allow_implementer_deprecation` for opting in
  to deprecated implementer fields on non-deprecated interface fields.
- `artemis-parser`, `artemis-core`: `artemis_parser::parse_field_set` and
  schema/directive inspection helpers (`directives_named`,
  `applied_directives_named`, `TypeRef::is_list`).

### Changed

- `artemis-core`, `artemis-server`: relaxed `TypedObject::type_name` from
  `&'static str` to `&str` and unified `T` / `Arc<T>` context lookups across
  `RequestData`, `LocalContext`, `Ctx`, and `EntityCtx` (preserving layering
  order across composition and removal).
- `artemis-parser`, `artemis-dataloader`, `artemis-core`, `artemis-federation`,
  `artemis-server`: post-refactor performance optimization pass across the
  stack — 8-byte SWAR block-string/comment/line-terminator scanning and
  streaming triple-quote printing in `artemis-parser`; zero-copy `SharedSlice`
  subscription projection, zero-copy `JoinAllOutputs` draining, smaller
  `OwnedResolveContext` (200 B -> 160 B), and memoized introspection plans in
  `artemis-core`; single-copy `Server::execute` future (`4,200 B -> 2,248 B`)
  and synchronous `EntityFn` batch fast path in `artemis-server`; 2-way
  pointer-keyed `ftv1` field metadata cache in `artemis-federation`; and
  zero-redundant-branch `PendingQueue` fast path in `artemis-dataloader`.

### Fixed

- `artemis-core`: advanced detached list and `@stream` items individually on
  Stage-1 completion via an explicit SoA `PureDetachedFuture` state machine,
  fixing `@stream` error-order parity between the fast path and general
  incremental executor while reducing detached-list heap bytes.
- `artemis-codegenerator`: validated GraphQL `InputObjectDefaultValueHasCycle`
  during `Model::build` with a 3-state DFS, reporting a `CodegenError`
  diagnostic with SDL source location and cycle chain instead of overflowing
  the stack on cyclic input object defaults.
- `artemis-federation`: allowed nested `@requires` traversal through
  composite `@key` paths during field-set validation.
- `artemis-core`, `artemis-dataloader`: hardened the built-in `std` timer
  worker as an explicit state machine (`spec/TimerWorker.tla`) and dropped
  displaced `StdSleep` and batch waiter wakers outside locks
  (`spec/WakerDrop.tla`) to prevent deadlocks and unwound timer threads.

## [0.1.0-beta.1] - 2026-12-21

### Added

- `artemis-axum`, `artemis-core`, `artemis-federation`, `artemis-server`:
  awaitable `Shutdown` stream drain (`Shutdown::active_streams`,
  `Shutdown::is_drained`, `Shutdown::wait_drained`, and
  `Shutdown::trigger_and_wait`) backed by a single lock-free `AtomicUsize`
  state machine tracking active SSE, multipart, and WebSocket streams; live
  per-request `extensions` exposed directly on `ResolveContext`,
  `OwnedResolveContext`, `EntityContext`, `Ctx::request_extensions`, and
  `EntityCtx::request_extensions` without per-request cloning.
- `artemis-core`, `artemis-federation`, `artemis-server`: canonical
  deterministic SDL export via `Schema::to_sdl()` and `Server::sdl()`;
  automatic Federation 2 directive `@link` importing via
  `Link::import_used_federation_directives`, `collect_applied_directives`, and
  `auto_import_federation_directives`; and `ServerBuilder::default_sdl` /
  `ServerBuilder::default_sdl_named` for supplying default scalar and directive
  definitions that merge cleanly with user SDL.
- `artemis-core`, `artemis-server`, `artemis-macros-impl`: first-class
  introspection toggle (`ServerBuilder::introspection(bool)` and
  `Server::introspection()`, rejecting `__schema` / `__type` with
  `INTROSPECTION_DISABLED` while keeping `__typename` available) and
  structural TOML parsing for multi-line `[package.metadata.artemis]` macro
  `schema` paths.
- `artemis-core`, `artemis-federation`, `artemis-server`: dynamic per-resolver
  cache control hints via `CacheHint` and `.set_cache_hint(...)` on
  `ResolveContext`, `OwnedResolveContext`, `EntityContext`, `Ctx`, and
  `EntityCtx` (plus `record_entity_cache_hint`), overriding static
  `@cacheControl` policies per field, list item, and entity batch.
- `artemis-core`, `artemis-server`, `artemis-schema-first`,
  `artemis-code-first`, `artemis-macros-impl`: ergonomic `#[derive(Scalar)]`
  options (`coercer`, `custom`, `output_only`), the single-trait `CustomScalar`
  interface, built-in `JsonCoercer`, and optional
  `artemis_core::Value <-> serde_json::Value` interop (`JsonConversionError`,
  `Value::from_json_ref`, and `From`/`TryFrom` conversions) gated behind the
  `serde-json` feature.
- `artemis-core`: lock-free `DocumentCache::stats()` occupancy and counter
  snapshots plus `DocumentCacheObserver` (`DocumentCache::with_observer`,
  `with_shared_observer`, and `with_config_and_observer`) with panic-safe
  occupancy tracking.
- `artemis-core`: `ExecutionInfo::resolved_operation_name()` and
  `RequestOutcome` (`RequestEndContext::outcome()`,
  `RequestEndContext::operation_name()`, `RequestEndContext::operation_type()`,
  and matching getters on `RequestCancelContext`).
- `artemis-axum`: composable `GraphQL::and_context` and
  `GraphQL::and_on_response` hook chains for layering multiple context and
  response hooks without replacing earlier ones.
- `artemis-server`: conditional scalar registration
  (`ServerBuilder::scalar_if_declared` and `scalar_impl_if_declared`),
  `FederationVersion::V2_11`, and canonical-path file deduplication in
  `sdl_path` / `sdl_paths`.
- `artemis-opentelemetry`: custom span attribute hooks
  (`OpenTelemetryOptions::request_attributes`, `response_attributes`, and
  `field_attributes`, with `RequestAttributesFn`, `ResponseAttributesFn`, and
  `FieldAttributesFn`).

### Fixed

- `artemis-core`: collapsed wrapped-field sibling timing state machines into
  single data-bearing enums (`SiblingEnd<T>`, `PendingFieldEnds<T>`,
  `ResolvesAndCompsState`) and verified per-field `ftv1` and OpenTelemetry
  sibling timing deterministically.
- `artemis-dataloader`: cleared Rust 1.88 (MSRV) dead-code warnings in
  `slot.rs`.

## [0.1.0-alpha.4] - 2026-12-19

### Changed

- Workspace state-machine enforcement, modularization, and packaging hygiene:
  replaced wildcard enum catch-alls in transition functions with nested
  single-enum `match` expressions under `#[deny(clippy::wildcard_enum_match_arm)]`,
  modularized monolithic modules across `artemis-core`, `artemis-server`, and
  `artemis-macros-impl`, deduplicated derive helpers and stream setup paths,
  compacted `DirectiveMask` to a `u16` bitmask, pruned tautological mirror
  unit tests while consolidating integration test harnesses, cleaned up
  historical `spec/asis/` models and crate packaging excludes, and added
  `AGENTS.md` explicit state-machine guidelines.

### Fixed

- `artemis-core`: made `TimedExecute`, `DocumentCache` insert/update
  admission, incremental `wrap_execute` handoff, `PersistedOperations`
  mode/carried-decision/validation-commit, detached list/stream-item, and
  field-wrapper onion-chain/wrapped-list lifecycles explicit and
  TLA+-verified; fixed `CancelInner` to drop waiter wakers outside the mutex
  and preserve slots across unwinds; recovered cleanly from lock poisoning;
  and fixed `core`/`allocs` benchmark startup panics by declaring applied
  Federation v2 directives.
- `artemis-axum`: made the per-connection/per-body framing slab buffer
  (`FrameBuf`) state machine explicit across WebSocket, SSE, and multipart
  transports to guard mid-serialization panics; clamped inherited
  `Server::timeout` on SSE subscription events via an explicit `TimeoutPolicy`
  so context hooks can tighten but never loosen event timeouts.
- `artemis-dataloader`: made `LoaderState`'s pending queue an explicit,
  unwind-safe state machine (`PendingQueue` + `PendingTx` rollback guard)
  verified by TLA+.
- `artemis-opentelemetry`: made parent context resolution
  (`ParentContextSource` / `ExtractDecision`) and `TracedRequest` RAII span
  ownership (`SharedSpanGuard`) explicit and TLA+-verified — preserving
  ambient `is_telemetry_suppressed()` and baggage/custom context values while
  guaranteeing unclosed spans are ended once with `graphql.cancelled = true`.
- `artemis-server`: made `JoinAllSum` and `JoinAll` futures explicit,
  TLA+-verified state machines.
- `artemis-macros-impl`: made the proc-macro `CONFIG` and `CACHE` SDL caches
  an explicit, TLA+-verified state machine.

## [0.1.0-alpha.3] - 2026-12-18

### Added

- `artemis-federation`, `artemis-server`: expose borrowed `_entities` AST
  fields (`field_node`, `field_nodes`, `operation`, and `fragments`, matching
  `ResolveContext`) on `EntityContext` and matching getters on `EntityCtx`.
- `artemis-core`, `artemis-federation`, `artemis-server`: lazy,
  zero-allocation `SelectionSetLookahead` and `SelectedField` helpers
  supporting `@skip`/`@include`, recursive named and inline fragment
  expansion with cycle guards, duplicate field merging, schema-aware
  interface/union narrowing, `contains` (with `*`/`?`/`**` globs),
  `contains_any_of`, `contains_for_type`, `immediate_fields`, and
  `immediate_fields_for_type`, wired via `.selection_set()` onto
  `ResolveContext`, `OwnedResolveContext`, `EntityContext`, `Ctx`, and
  `EntityCtx`.
- `artemis-federation`, `artemis-server`: selective field filtering for
  `ftv1` federated tracing via `FederatedTracingOptions::include_trivial_fields`
  and `FederatedTracingOptions::should_trace_field` (`ShouldTraceFieldFn`),
  skipping trivial or filtered fields with zero `TraceTree` mutations on
  success while preserving errors at exact response paths and subscription
  state transitions.
- `artemis-core`: `NextField::resolve_with_parent` for `FieldWrapper`
  implementations to asynchronously construct or hydrate an owned `Value` and
  pass it as `ctx.resolve.parent` to downstream wrappers, field hooks, and
  resolvers (including `@defer` spine fields), plus moving owned parent
  properties without deep cloning via `OrderedMap::take_owned`.
- `artemis-server`, `artemis-core`: `ARGUMENT_DEFINITION` support in
  `DirectiveWiring` (`DirectiveTarget::ArgumentDefinition`,
  `DirectiveSite::argument`, `Type.field(arg:)` coordinates, and
  deterministic `Object -> Argument -> Field -> FieldResolver` entry order),
  plus `ResolveContext::with_arguments` for argument rewriting.
- `artemis-core`: public `ComplexityConfig`, `compute_query_complexity`, and
  `compute_document_complexity` for scoring query complexity outside
  validation. With coerced variables, `first`/`last`/`limit: $n` resolve to
  the actual value and `@skip`/`@include` are evaluated, so a
  `wrap_execute` instrumentation can warn on (or reject) expensive queries
  per request. `MaxComplexityInstrumentation` delegates to the same scorer
  and gains `with_config` / `config`. `ExecutionInfo::operation` exposes the
  operation selected for execution.
- `artemis-server`, `artemis-core`, `artemis-axum`: `ServerBuilder::parse_options`
  and `Server::parse_options` (re-exporting `ParseOptions`,
  `DEFAULT_PARSE_OPTIONS`, `DEFAULT_MAX_TOKENS`, `DEFAULT_MAX_COMMENTS`, and
  `DEFAULT_MAX_SOURCE_LENGTH` from `artemis-server`) and
  `ParseContext::parse_options`, enforcing configured parse limits across
  `execute`, `prepare_persisted_execute`, `subscribe`, `execute_incremental`,
  `DocumentCache` misses, and `artemis-axum`'s GET mutation pre-scan.

### Changed

- Workspace dependencies and packaging: trimmed published default feature
  sets (`artemis-axum` enables only `tokio` `["sync", "time"]` with
  unconditional `TokioTimer`; `artemis-test`'s `ws` feature enables only
  `tokio` `["rt"]`; `artemis-server` enables only `futures-util` `["std"]`),
  removed dead proc-macro definitions in `artemis-code-first-macros`, and
  modularized `artemis-core`, `artemis-server`, and `artemis-macros-impl`
  internals.

### Fixed

- `artemis-dataloader`, `artemis-core`: support chained (`LoaderA -> LoaderB`)
  and re-entrant (`LoaderA -> LoaderA`) dataloader dispatch waves across
  `LoaderRegistry::dispatch_all`, `DataLoader::dispatch`, `DispatchDriver`,
  and incremental resume paths without deadlocking; honor `Cancellation`
  across chained dispatch, incremental resume, and subscription setup; make
  wave-loop state transitions explicit, panic-safe, and TLA+ model-checked.
- `artemis-macros-impl`: reject conflicting `default` and `default_sdl` on
  `InputObject` fields, unconditionally reject built-in GraphQL scalar names
  in `#[derive(Scalar)]`, report duplicate field/argument names and
  accumulate nested attribute errors in `#[derive(Interface)]`, emit
  `Box<Self>` fallback impls on macro error recovery, and omit `GraphQLType`
  bounds on `#[graphql(unchecked)]` `Union`/`Interface` variants.
- `artemis-federation`: make `ftv1` selective field filtering and `TraceTree`
  span states explicit (`Bare | Started | Ended`), preventing duplicate
  `on_field_end` overwrites, bare-node timing, torn `index_children` state,
  and unsafe mutex-poison recovery; fix order-sensitive `@interfaceObject` +
  `extend type @key` schema collection.
- `artemis-axum`: preserve `GraphQL::timeout` and `Server::timeout` request
  budgets across context hooks so hooks can tighten but never drop or loosen
  deadlines; route context-hook timeouts through the HTTP/SSE lifecycle
  (`504 application/graphql-response+json`); guard thread-local
  `RESPONSE_BUF` with an RAII `SlabGuard` so caught panics never corrupt
  subsequent responses or retain oversized buffers.
- `artemis-core`: prevent `CacheControlInstrumentation` from leaking public
  `Cache-Control` headers or extensions on incremental `@defer`/`@stream`
  responses, isolate concurrent executions by `ExecutionId`, preserve
  stricter/custom multi-entry `Cache-Control` directives (such as `no-store`),
  validate RFC 9110 header names and values before mutating `ResponseHeaders`,
  close shared `ResponseHeaderSink` storage when dropped or consumed, and
  preserve resolver headers on `InitialComplete`.
- `artemis-server`: make `RequestScope` TLS, owner binding, and recycling an
  explicit TLA+-verified state machine — fixing a `recycle_scope` TOCTOU race
  with `Arc::get_mut`, preventing cross-server TLS bleed/poisoning via
  per-server `ServerId` tagging and bounds checks, guaranteeing execution
  future drop before scope recycling, and using `try_with` with `InData`
  fallback so TLS teardown never panics.
- `artemis-core`: make `TimeoutFuture`, `Cancellation`, `StdSleep`, and
  `IncrementalStream` timeout lifecycles explicit and TLA+-verified — fixing
  disarmed-guard cancellation checks, waking `CancelledFuture` on deadline
  expiry, replacing unbounded `Waker` retention with a reusable `WaiterSlab`,
  pruning cancelled `StdSleep` entries, preserving already-completed final
  incremental payloads on deadline race, and cancelling before dropping timed
  setup futures.

## [0.1.0-alpha.2] - 2026-12-17

### Added

- `artemis-core`, `artemis-federation`, `artemis-server`, `artemis-axum`:
  outbound HTTP response header propagation via transport-agnostic
  `ResponseHeaders`, `ResponseHeader`, `HeaderOp` (`Set` / `Append`),
  `ResponseHeaderSink`, and `ResponseHeadersHandle` (lazy, zero-allocation
  when unused), wired into `ResolveContext`, `OwnedResolveContext`,
  `EntityContext`, `Ctx`, `EntityCtx`, and `ExecutionResponse::headers`.
  `artemis-axum` applies `response.headers` on `GraphQL` and
  `GraphQLResponse` while protecting transport invariants (`Content-Type`,
  `Allow`, `Content-Length`, `Content-Encoding`, `Transfer-Encoding`, and
  persisted-operation error `Cache-Control`), and adds `GraphQL::on_response`
  for direct response customization on single-response HTTP paths.
- `artemis-core`, `artemis-server`: built-in Apollo `@cacheControl`
  instrumentation (`CacheControlInstrumentation`, `CacheControlOptions`,
  `CacheControlScope`, `CachePolicy`, `CACHE_CONTROL_DIRECTIVE_SDL`, and
  `ServerBuilder::cache_control`) computing `Cache-Control` headers and
  optional `extensions.cacheControl` hints per Apollo cache-control rules
  (including `inheritMaxAge`, interfaces/unions, Federation `_entities`, and
  resolver `Cache-Control` merging).
- `artemis-server`, `artemis-schema-first`, `artemis-macros-impl`:
  compile-time SDL type and direction checking for user-defined Rust types
  and custom scalars (`GraphQLType::SDL_TYPE_NAME`, `SdlOutput`, `SdlInput`,
  `SdlStreamOutput`, `SdlTypeKind`, and `const` assertions across
  `#[resolvers]`, `#[query]`, `#[mutation]`, `#[subscription]`,
  `#[resolver]`, `#[entity]`, `#[entity_key]`, `SimpleObject`, and
  `InputObject` when `schema = ...` or `[package.metadata.artemis] schema`
  is active), with `#[graphql(unchecked)]` opt-out.
- `artemis-schema-first`, `artemis-code-first`, `artemis-macros-impl`:
  unified `#[derive(Union)]` and `#[derive(Interface)]` exported from
  `artemis-schema-first` and re-exported identically from
  `artemis-code-first`, with compile-time SDL member and implementor
  verification.
- `artemis-federation`, `artemis-server`: multi-SDL Federation `v2.x`
  `@link` merging and deduplication (`merge_federation_links`,
  `merge_federation_links_in_documents`, `Link::to_directive`,
  `LinkPurpose::as_str`), automatically emitting a single Rover-composable
  `@link` directive in `_service { sdl }`.
- `artemis-federation`, `artemis-server`, `artemis-test`: dependency-free
  public `ftv1` trace decoder (`decode_ftv1`, `decode_ftv1_bytes`,
  `Ftv1Trace`, `Ftv1Node`, `Ftv1NodeId`, `Ftv1Timestamp`, `Ftv1Error`,
  `Ftv1Location`, `Ftv1DecodeError`) and `TestResponse::ftv1_trace` /
  `TestResponse::try_ftv1_trace` helpers.
- `artemis-server`, `artemis-schema-first`, `artemis-code-first`,
  `artemis-macros-impl`: synchronous pre-future resolver extractors
  (`FromCtx`, `FromEntityCtx`, owned `ContextData`, and `#[extract]`
  parameter support, including `Result` error propagation and `Option<T>`
  extraction via `from_ctx_opt` / `from_entity_ctx_opt`).
- `artemis-server`, `artemis-macros-impl`: `Ctx::data_arc_opt` and
  `EntityCtx::data_arc_opt` (emitted automatically for
  `#[data] x: Option<Arc<T>>`), plus targeted diagnostics when looking up
  `Arc<T>` directly instead of `T`.
- `artemis-core`: bitwise `BitOr`, `BitOrAssign`, `BitAnd`, and
  `BitAndAssign` implementations on `InstrumentationPhases`.

### Changed

- `artemis-federation`: removed the now-unused
  `DiagnosticCode::DuplicateFederationLink` variant following multi-SDL
  `@link` merging.
- Workspace packaging: lockstep `cargo publish --workspace` release workflow
  and CI packaging verification across all 13 publishable crates.

## [0.1.0-alpha.1] - 2026-12-16

First alpha prerelease on crates.io (`MIT OR Apache-2.0`).

### Added

- `artemis-parser`: a dependency-free lexer, parser, AST and printer for
  executable documents and SDL, with error recovery and configurable
  limits.
- `artemis-dataloader`: a runtime-agnostic DataLoader with batching,
  deduplication, caching, priming and clearing, explicit dispatch and a
  per-request registry.
- `artemis-core`: schema building from SDL, validation, introspection, a
  runtime-agnostic executor with executor-driven dataloader dispatch,
  subscriptions, opt-in `@defer` / `@stream`, a built-in default execution
  depth guard (`DEFAULT_MAX_DEPTH = 50`, configurable/disableable via
  `ExecutionRequest::max_depth`), a bounded sharded parse & validation cache
  (`DocumentCache` with TinyLFU doorkeeper + Count-Min Sketch + CLOCK eviction,
  source and SHA-256 keys), persisted operations (`PersistedOperations` with
  Automatic Persisted Queries, trusted `OperationManifest` / `OperationStore`
  backends, strict allow-list mode, `documentId` support, and a dependency-free
  FIPS 180-4 SHA-256 implementation), extensible instrumentation (wrapping,
  replacing and short-circuiting request, parse, validate, subscribe, execute
  and field resolution phases, per-request state, `RequestAction::Skip`, phase
  narrowing via `InstrumentationPhases`, `FieldWrapper::wraps_field`,
  `ValidationCacheability` for safe validation reuse, onion composition, depth
  and complexity limits, field timing), and a serde-free JSON codec.
- `artemis-federation`: Apollo Federation 2 subgraphs: `@link`, the
  federation directives, `_service`, `_entities` with per-type routing, and
  opt-in Apollo federated inline tracing (`ftv1` via
  `FederatedTracingInstrumentation` with a hand-written protobuf + base64
  encoder and zero cost when the `apollo-federation-include-trace: ftv1` header
  is absent).
- `artemis-server`: the schema-first framework, with resolver, entity,
  scalar, directive, dataloader and error-mapper registration checked at
  build time, `ServerBuilder::max_depth` (default `Some(DEFAULT_MAX_DEPTH)`),
  a default-on parse & validation `DocumentCache` (configurable/disableable
  via `ServerBuilder::document_cache` / `document_cache_arc`, inspectable via
  `Server::document_cache`), opt-in persisted operations
  (`ServerBuilder::automatic_persisted_queries`,
  `ServerBuilder::trusted_operations`, `ServerBuilder::persisted_operations`),
  `ServerBuilder::federated_tracing`, and `list_stream` async list fields.
- `artemis-schema-first` and `artemis-macros-impl`: `#[resolvers]` and the
  related attributes, plus the unified `SimpleObject`, `InputObject`, `Enum`
  and `Scalar` derives, with optional compile-time checks against the SDL.
- `artemis-code-first` and `artemis-code-first-macros`: code-first schema
  construction (`#[object]`, `Union`, `Interface`, re-exported unified
  derives, and runtime `Schema` / `TypeRegistry`) targeting `artemis-server`.
- `artemis-codegenerator`: `build.rs` generation of types, borrowed parent
  views, resolver traits and registration from SDL.
- `artemis-axum`: GraphQL over HTTP (including APQ and GraphQL-over-HTTP
  Appendix A `documentId` over POST and GET, `200 OK` + `no-cache` for APQ
  negotiation errors, and `405` for persisted mutations over GET), SSE (on by
  default), WebSocket (`graphql-transport-ws`, feature `ws`, including
  persisted/APQ subscriptions), `multipart/mixed` incremental delivery,
  `ftv1` federated tracing header translation (automatic on `GraphQL` when
  enabled on the server, plus `federated_trace_request`), and an optional
  GraphiQL page.
- `artemis-opentelemetry`: optional OpenTelemetry tracing instrumentation
  (API crate only) emitting request, parse, validate, execute, subscribe,
  per-event subscription, and opt-in configurable field spans following the
  OpenTelemetry GraphQL semantic conventions, with W3C `traceparent`
  propagation and resolver context helpers.
- `artemis-test`: in-process requests and assertions with typed
  extraction, federation helpers, deterministic stream collection, an
  incremental payload merge, a dependency-free `block_on`, and in-process
  HTTP, SSE, multipart and WebSocket clients that check the protocols they
  read (features `http`, `ws`).
- Guides under `docs/`, compiled as doc tests, and a README per crate.
- Package metadata for publishing (`MIT OR Apache-2.0`), a documentation
  build and a 1.88 MSRV check in CI.
- `artemis-core`: `Instrumentation::supplies_documents()` (default
  `false`) says whether an instrumentation can supply the document of a
  request that carries no `query`. `PersistedOperations` returns `true`
  when it resolves APQ hashes or trusted ids.
- `artemis-core`: `OperationTypes` (a set of `QUERY`, `MUTATION`,
  `SUBSCRIPTION`), `ExecutionRequest::allowed_operations` (default
  `OperationTypes::ALL`) and `OPERATION_NOT_ALLOWED_CODE`. A request whose
  selected operation is not allowed is refused before validation with a
  request error (no `data`, `extensions.code` `OPERATION_NOT_ALLOWED`), on
  every entry point and whatever supplied the document. `artemis-server`:
  `Request::allowed_operations`, and both re-exported.

### Changed

- **`artemis-axum`: no mutation over GET or HEAD, decided at execution.**
  GET and HEAD requests (the `GraphQL` service, also after the context
  hook, and the `GraphQLRequest` extractor, `into_parts` included) carry
  `Request::allowed_operations` without mutations. A mutation the
  transport could not see when it decoded the request (an APQ hash
  registered by a concurrent request, a custom `OperationStore` entry that
  changed, a custom `REQUEST`-phase resolver) is refused by the server and
  answered as the decode-time check answers one: `405`, `Allow: POST`, the
  same body. A refused APQ registration registers nothing. Subscriptions
  over GET (SSE) still stream. Any response without `data` whose errors
  carry `OPERATION_NOT_ALLOWED` is answered `405 Allow: POST`, also for a
  POST whose restriction a handler set itself.
- **`Server::handles_persisted_requests` follows
  `Instrumentation::supplies_documents`.** It is `true` exactly when some
  installed instrumentation supplies documents (APQ or a trusted store, or
  a caller's instrumentation that overrides `supplies_documents()`). A
  `REQUEST` hook that only observes, such as `artemis-opentelemetry`'s, no
  longer makes it `true`, so a hash-only request to such a server gets
  `PERSISTED_QUERY_NOT_SUPPORTED` instead of a syntax error. **A custom
  instrumentation that resolves requests without `query` text must now
  override `supplies_documents()` to return `true`**, or `artemis-axum`
  answers those requests `PERSISTED_QUERY_NOT_SUPPORTED` before they reach
  it. `persisted_operations(PersistedOperations::apq_not_supported())`
  alone now reports `false` (the transport gives the same answer it did).

- **Default parse & validation document cache.** `Server` now enables a
  bounded, sharded `DocumentCache` by default (`1,024` entries, `4 MiB` total
  source bytes, `64 KiB` max document size), skipping lexing/parsing and
  built-in validation on repeated documents across queries, mutations,
  subscriptions, and `@defer`/`@stream` requests. Custom `Instrumentation`
  implementations default to `ValidationCacheability::PerRequest` so
  request-dependent validation hooks still run on cache hits; pure
  document-only validators (`MaxDepthInstrumentation`,
  `MaxComplexityInstrumentation`, or custom rules opting into
  `ValidationCacheability::DocumentOnly`) are skipped on hits. Configure or
  disable via `ServerBuilder::document_cache` / `document_cache_arc`.
- **Default execution depth limit (`DEFAULT_MAX_DEPTH = 50`).** Operations
  deeper than 50 nested fields (expanding fragments iteratively) are now
  rejected by default before execution as normal GraphQL request errors across
  `execute`, `execute_document`, `subscribe`, and `execute_incremental`
  (including unvalidated requests), without installing any `Instrumentation`.
  Configure or disable the guard with `ExecutionRequest::max_depth`
  (`artemis-core`) or `ServerBuilder::max_depth` (`artemis-server`). When
  combined with `MaxDepthInstrumentation`, both limits apply (the stricter
  limit wins).
- **`artemis-axum`: persisted requests (fixes to #53, found by
  `spec/HttpRequest.tla`).** An empty `query` (`{"query":""}`, `?query=`)
  without `documentId` or `extensions.persistedQuery` is executed again (a
  syntax error, `400`) instead of being answered
  `200 PERSISTED_QUERY_NOT_SUPPORTED`, over HTTP, the `GraphQLRequest`
  extractor and WebSocket. `GraphQLRequest::execute` refuses a GET (or
  HEAD) naming a persisted mutation with `405` and `Allow: POST`, as
  `GraphQL` does (it executed it). Over WebSocket, the context hook now
  runs before the `PERSISTED_QUERY_NOT_SUPPORTED` answer, as over HTTP.
  `GraphQLResponse` has a private field, so it can no longer be built with
  a struct literal outside the crate (use `GraphQLResponse::new`).

- **`ftv1` traces follow one explicit lifecycle.** A traced request is
  `Recording`, `Streaming` (subscriptions) or `Finished`, decided by one
  table (`artemis-federation/spec/TraceLifecycle.tla`). Behaviour changes:
  a subscription whose `wrap_subscribe` was answered by an instrumentation
  registered before `FederatedTracingInstrumentation` no longer records
  its events into the trace, and a source error response after the first
  event no longer carries `extensions.ftv1`; a trace is emitted at most
  once even if `on_request_end` were called again, and nothing is recorded
  after it; `on_request_cancelled` now finishes the trace.
- **`ftv1` errors from `transform_errors` are placed at their transformed
  path.** An error whose transform changed its `path` used to be attached
  to the node of its original path while its `json` carried the new one.

### Fixed

- `artemis-server`: `Server::handles_persisted_requests` no longer counts
  federated tracing as an instrumentation that can resolve a request
  without `query` text. A server with `federated_tracing` and no persisted
  operations now gets `PERSISTED_QUERY_NOT_SUPPORTED` from `artemis-axum`
  for a hash-only APQ or `documentId` request, as one without tracing
  does, instead of a syntax error (`spec/Pipeline.tla`, P-1).
- `artemis-opentelemetry`: `W3cTraceContextPropagator` (and so
  `extract_context` / `extract_http_context` when no global propagator
  extracts one) rejects a `traceparent` whose trace-id, parent-id, version
  or flags field has the wrong length or a sign (for example
  `00-abc-def-01`, which it used to accept as a valid parent).
- `artemis-opentelemetry`: a span whose work is abandoned is now always
  ended with `graphql.cancelled = true`: a field span whose resolver (or an
  inner field wrapper or instrumentation) panics synchronously, a field
  future dropped before its first poll (a sibling panicked), and the
  `graphql.parse` / `graphql.validate` span when an inner hook panics. They
  used to be dropped without `end()`, exported by `opentelemetry_sdk` as
  successes or leaked by other tracers.
- `artemis-opentelemetry`: when the tracer cannot produce a valid span (a
  shut-down provider, suppressed telemetry, a custom tracer returning
  invalid spans) and the request carries a valid parent or suppression,
  resolvers now see that parent context as current, so
  `current_context`, `current_span_context` and `inject_current_context`
  continue the caller's trace, and `RequestTraceContext` holds the same
  context. A shut-down tracer used to leave resolvers with no span while
  `RequestTraceContext` held the parent, and a suppressed parent's span was
  hidden behind an empty span.
- `artemis-core`: a panicking `on_request_end`, `on_request_cancelled` or
  `on_execute_end` hook no longer breaks the "exactly one of end and
  cancelled after every start" guarantee for the other instrumentations.
  Before, a panic in one hook's `on_request_end` cancelled the hooks that
  had already ended (`execute`, `execute_document`), and a panic in any close
  hook on the other paths (execute hooks, subscription and incremental
  streams, a `RequestAction::Respond`, a dropped future) left the outer
  hooks with no close at all. Now every hook is closed once: the hooks after
  a panicking end hook get their cancelled hook, and the first panic is
  re-raised once all of them ran (`spec/HookClose.tla`).
- `artemis-core`: on `execute_document`, request edits made by an
  `on_request_start` hook that then returned `RequestAction::Skip`
  (variables, operation name, extensions, data, `validate`) were dropped
  when no hook stayed active or only parse and validate hooks did. They now
  apply on every branch, as on `execute`, `subscribe` and
  `execute_incremental` (`spec/RequestEntry.tla`).
- `artemis-core`: `PersistedOperations` now declares
  `ValidationCacheability::PerRequest`. With a `DocumentCache` placed
  before it in the instrumentation list, a registration (`query` +
  `sha256Hash`) served by the cache skipped its validate hook, so the
  document was never registered (and a trusted manifest entry never cached)
  and every hash-only request answered `PersistedQueryNotFound`. The order
  `artemis-server` uses (persisted operations first) was not affected
  (`spec/PersistedApq.tla`).
- `artemis-core`: with a `FieldWrapper` installed (for example
  OpenTelemetry field spans), `on_field_end` for an async field ran only
  after all its async siblings had finished, so a 1 ms field was reported
  with its slowest sibling's duration. Each field's end hooks now run in
  the poll where that field completes, as without a wrapper.
- `artemis-core`, `artemis-server`: a request that needs the full pipeline
  (an APQ registration, or a persisted id plus a query) looked the hash or
  id up in the `OperationStore` twice, once in the server's fast route and
  again in `on_request_start`. The decision made by the first lookup is now
  carried to the hook, so a custom store sees one `get` per request.

### Known limitations

See [docs/known-limitations.md](docs/known-limitations.md).

[Unreleased]: https://github.com/artemis-hq/graphql/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/artemis-hq/graphql/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/artemis-hq/graphql/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/artemis-hq/graphql/compare/v0.1.0-rc.1...v0.1.0
[0.1.0-rc.1]: https://github.com/artemis-hq/graphql/compare/v0.1.0-beta.1...v0.1.0-rc.1
[0.1.0-beta.1]: https://github.com/artemis-hq/graphql/compare/v0.1.0-alpha.4...v0.1.0-beta.1
[0.1.0-alpha.4]: https://github.com/artemis-hq/graphql/compare/v0.1.0-alpha.3...v0.1.0-alpha.4
[0.1.0-alpha.3]: https://github.com/artemis-hq/graphql/compare/v0.1.0-alpha.2...v0.1.0-alpha.3
[0.1.0-alpha.2]: https://github.com/artemis-hq/graphql/compare/v0.1.0-alpha.1...v0.1.0-alpha.2
[0.1.0-alpha.1]: https://github.com/artemis-hq/graphql/releases/tag/v0.1.0-alpha.1
