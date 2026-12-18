# Artemis: plan

A Rust implementation of GraphQL focused on federation subgraphs. The goal is a
schema-first stack that plays the role graphql-java, java-dataloader,
federation-jvm and DGS play on the JVM.

We build every layer ourselves rather than forking or depending on existing
parser and dataloader crates.

## Decisions

- **The `artemis` name.** `artemis`, `artemis-codegen`, and `artemis-build` are
  taken on crates.io by an abandoned GraphQL client (last published March 2021).
  Artemis keeps the `artemis-` prefix across its published crates and names
  codegen `artemis-codegenerator`.
- **Licence.** Dual-licensed `MIT OR Apache-2.0`.
- **Async runtime.** Core and dataloader stay runtime-agnostic; the
  transport/server layer (`artemis-axum`) uses tokio.

## Crates

| Crate | Role | JVM analog |
|---|---|---|
| `artemis-parser` | Lexer, parser, AST, printer | graphql-java `language` package |
| `artemis-core` | Schema types, validation, execution, introspection | graphql-java |
| `artemis-dataloader` | Batching and caching | java-dataloader |
| `artemis-federation` | Subgraph spec: `_service`, `_entities`, federation directives | federation-jvm |
| `artemis-server` | Schema-first framework: SDL plus resolver registration | DGS / Spring GraphQL |
| `artemis-macros-impl` | Shared `proc_macro2` expansion logic for Artemis proc-macro crates | — |
| `artemis-schema-first` | Schema-first proc macros for resolvers, entities and the six unified derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`) | DGS annotations |
| `artemis-code-first` | Code-first schema construction (`Schema`, `SchemaBuilder`, `#[object]`, and re-exported unified derives) | async-graphql / GraphQL Kotlin |
| `artemis-code-first-macros` | Code-first proc macro (`#[object]`) | — |
| `artemis-codegenerator` | `build.rs` codegen from SDL to Rust types and resolver traits | DGS codegen |
| `artemis-axum` | HTTP, SSE, WebSocket, and multipart transport | Spring MVC / WebFlux layer |
| `artemis-opentelemetry` | Optional OpenTelemetry tracing instrumentation (API crate only) | Micrometer / OTel GraphQL instrumentation |
| `artemis-test` | In-process test helpers, assertions, federation, streams, and HTTP/SSE/WS clients | DGS test utilities |

### Dependency graph

```
artemis-parser
    ├── artemis-macros-impl (proc_macro2 expansion logic)
    │       ├── artemis-schema-first (proc macros targeting artemis-server)
    │       └── artemis-code-first-macros (proc macros targeting artemis-code-first)
    └── artemis-core ──────────────┐
            ├── artemis-federation │
            │       └── artemis-server ── artemis-axum
            │               ├── artemis-dataloader
            │               └── artemis-code-first (uses artemis-schema-first, artemis-code-first-macros)
            ├── artemis-opentelemetry (also uses artemis-parser, opentelemetry API)
            └── artemis-codegenerator (also uses artemis-parser)
```

`artemis-dataloader` has no dependency on the other crates, so it can be used
on its own. `artemis-core` exposes the dispatch hooks the dataloader needs.

## Repository layout

A single Cargo workspace:

```
Cargo.toml            # workspace, shared lints, profiling profile, dependency versions
crates/
  artemis-parser/     # runtime, macro, codegen, and test crates include benches/
  artemis-core/
  artemis-dataloader/
  artemis-federation/
  artemis-server/
  artemis-macros-impl/
  artemis-schema-first/
  artemis-code-first/
  artemis-code-first-macros/
  artemis-codegenerator/
  artemis-axum/
  artemis-opentelemetry/
  artemis-test/
bench/                # internal (publish = false) shared corpora, profiling helpers, cross-crate suites
conformance/
  graphql-tla/        # external GraphQL spec conformance adapter
docs/                 # guides compiled as doc tests
examples/
  subgraph/           # a federated subgraph (runtime API), used as the end-to-end test
  subgraph-macros/    # same subgraph via artemis-schema-first
  subgraph-codegen/   # same subgraph via artemis-codegenerator
  subgraph-code-first/ # same subgraph via artemis-code-first
```

## Crate scope

### artemis-parser

- Lexer and recursive-descent parser for executable documents and SDL, tracking
  the current GraphQL spec draft (descriptions, `repeatable`, `@oneOf`,
  schema extensions, variable directives).
- AST with source spans on every node.
- Printer that round-trips SDL and queries.
- Errors carry line and column, and the parser recovers enough to report more
  than one error per document.
- No dependencies beyond the standard library if practical.

### artemis-core

- Type system: schema, objects, interfaces, unions, enums, input objects,
  scalars and directives, built from SDL or programmatically.
- Schema validation and all spec validation rules for executable documents.
- Execution: field collection, variable and argument coercion, async resolvers,
  null propagation, error paths, serial execution for mutations.
- Introspection.
- Subscriptions as streams.
- Instrumentation hooks (tracing, field timing, complexity and depth limits).
- A dynamic resolver interface (the graphql-java `DataFetcher` equivalent) that
  the server crate and macros target.
- Incremental delivery (`@defer` and `@stream`).

### artemis-dataloader

- Standalone, runtime-agnostic crate with no dependency on the other `artemis-*`
  crates.
- Per-request loaders with batching, caching and deduplication.
- Batch function trait returning results keyed by input key.
- Configurable max batch size and cache behaviour, including priming and
  clearing.
- Explicit `dispatch()` / `dispatch_all()` API (no timer-based batching), so
  callers — or `artemis-core`'s executor when the current level of resolvers has
  yielded — control when batches fire.
- Loader registry scoped to a request.

### artemis-federation

- Federation v2 subgraph support: `@link` handling and the federation directive
  definitions (`@key`, `@shareable`, `@external`, `@requires`, `@provides`,
  `@override`, `@inaccessible`, `@tag`, `@interfaceObject`, `@composeDirective`).
- Schema transformation that adds `_Service`, `_Entity`, `_Any`, `FieldSet`,
  `_service` and `_entities`.
- Entity resolver registry: representations are routed by `__typename` and
  batched per type.
- `_service { sdl }` output that composition accepts.
- Out of scope: composition and query planning, which belong to the router.

### artemis-server

- Load SDL files, register resolvers against type and field names, and fail at
  startup when a resolver has no matching field or a required one is missing.
- Request context and dependency injection for resolvers.
- Dataloader registration and per-request wiring.
- Entity resolver registration that feeds `artemis-federation`.
- Custom scalars and directive wiring.
- Error mapping from Rust errors to GraphQL errors with extensions.

### artemis-schema-first

- `#[resolver]`-style attributes that generate registration code and argument
  extraction.
- `#[entity]` for federation reference resolvers.
- Derives for output objects (`SimpleObject`), input objects, enums, scalars,
  unions and interfaces.
- Compile-time checks against the SDL where the schema path is known.

### artemis-codegenerator

- `build.rs` API that reads SDL and generates Rust types for objects, inputs,
  enums, interfaces and unions.
- Generated resolver traits so that a missing or mistyped resolver is a compile
  error.
- Type mapping configuration for custom scalars and existing Rust types.
- Later: typed client-side query builders for tests.

### artemis-axum

- GraphQL-over-HTTP: POST and GET, `application/graphql-response+json`.
- Subscriptions over WebSocket (`graphql-transport-ws`) and SSE.
- Multipart incremental delivery (`multipart/mixed`) for `@defer` and `@stream`.
- A GraphiQL or sandbox page behind a feature flag.

## Performance and profiling harness

Every runtime, macro, codegen, and test crate ships with its own latency and
profiling harness under `benches/`
(using `[dev-dependencies]` only, so runtime dependency boundaries like a
dependency-free `artemis-parser` and standalone `artemis-dataloader` stay
intact). A shared internal `bench/` crate (`publish = false`) provides common
corpora (small, medium, and large SDL schemas; query suites; federation entity
batches), allocation counters, and percentile-reporting helpers.

### Harness stack and hill-climbing loop

- **Wall-clock latency and baselines.** `criterion` benches in each crate with
  saved baselines (`--save-baseline` / `--baseline`) so every optimization
  change can be measured directly against `main` or the prior iteration.
- **Tail latency distributions.** `hdrhistogram`-backed load harnesses for
  concurrent/async layers (`artemis-dataloader`, `artemis-server`,
  `artemis-axum`) reporting p50, p95, p99, and p99.9 latency rather than
  averages alone.
- **Allocation tracking.** A deterministic allocation-counting mode (e.g.
  `dhat` or a lightweight counting global allocator) reporting alloc count,
  bytes allocated per op, and peak live heap — deterministic signals make
  hill-climbing fast even on noisy developer machines.
- **CPU profiling.** A workspace `[profile.profiling]` (inherits `release`,
  `debug = true`, `strip = false`) so any benchmark can be run in profile mode
  (`--profile-time` or a tight-loop target) directly under `samply`,
  Instruments, `perf`, or `cargo-flamegraph`.
- **Workflow.** Each optimization pass follows the same loop: record a named
  baseline, capture a CPU + allocation profile on the target crate's harness,
  make one focused change, and re-run the harness to confirm latency/allocation
  wins with no regressions across the other workloads.

### Per-crate harnesses

| Crate | Workloads | Primary metrics |
|---|---|---|
| `artemis-parser` | Lexing, parsing executable docs (small, deep/fragment-heavy, introspection, error recovery), parsing small/medium/large SDLs, AST printing/round-trip | Latency (ns–µs), throughput (MB/s), allocs & bytes per document |
| `artemis-core` | Schema build & validation, document validation (valid & invalid), query execution (wide/deep fan-out, list-heavy, introspection, null propagation/errors), sync vs async resolvers, instrumentation off vs on | Per-phase latency (validate / collect / execute / serialize), allocs per resolved field |
| `artemis-dataloader` | `load` / `load_many` enqueue, unique vs high-duplication keys, cache hit vs miss, `max_batch_size` splitting, `dispatch()` / `dispatch_all()` across 10–10k keys and nested levels | Per-key overhead (ns/key), dispatch latency & p99, allocs per key/batch |
| `artemis-federation` | Subgraph schema transformation, `_service { sdl }` output, `_entities` routing & `_Any` coercion across 1–1k representations (single-type and mixed-type batches, `@requires` resolution) | Startup transform time, per-entity routing latency (µs), allocs per representation |
| `artemis-server` | Startup SDL load & resolver verification; per-request execution with context, DI, dataloader scoping, dynamic resolver dispatch, custom scalars, and error mapping | Framework latency & allocation delta vs raw `artemis-core` (abstraction tax), p50/p99 |
| `artemis-schema-first` | Direct macro-expansion benches over representative token streams (resolvers, entities, derives) + `cargo build --timings`; runtime execution of macro-generated code vs hand-written `artemis-server` registrations | Macro expansion latency (µs–ms); runtime overhead delta vs hand-written API |
| `artemis-codegenerator` | SDL-to-Rust code generation across small, medium, and large schemas; runtime execution through generated resolver traits/types vs dynamic `artemis-server` | Build-time generation latency & memory; runtime overhead delta vs dynamic API |
| `artemis-axum` | In-process `tower::Service` calls and loopback HTTP concurrency tests: POST JSON, GET query params, `application/graphql-response+json` encoding, error responses, WS/SSE frame throughput, and multipart incremental delivery | Latency percentiles (p50/p95/p99/p99.9), req/s, transport/JSON delta vs `artemis-server` |
| `artemis-opentelemetry` | Query execution uninstrumented vs OpenTelemetry spans (`FieldSpans::Off`, `Resolvers`, `All`) with no-op SDK provider | Latency (µs) and allocs/field delta vs uninstrumented execution |
| `artemis-test` | In-process `Tester` / `HttpTester` / `WsClient` harness overhead vs direct `artemis-server` and `artemis-axum` | Harness latency, allocs/op, and tail latency |

## Milestones

1. **Workspace and dataloader.** Workspace scaffolding, CI, `[profile.profiling]`,
   shared `bench/` scaffolding, and standalone `artemis-dataloader` with
   batching, deduplication, caching, priming/clearing, explicit dispatch, and
   its latency/profiling harness.
2. **Parser.** `artemis-parser` with executable documents, SDL and the printer.
   Tested against a conformance corpus and round-trip tests, with its
   lex/parse/print latency and allocation harness.
3. **Core execution.** Type system, schema building from SDL, validation,
   query and mutation execution, introspection and executor-driven dispatch
   hooks for `artemis-dataloader`. Tested by porting cases from the graphql-js
   reference test suite, with per-phase execution/validation benchmarks.
4. **Federation.** Subgraph schema transformation, `_service` and `_entities`.
   Verified with Apollo's subgraph compatibility tests, composed with a real
   router, and covered by its `_entities`/transform latency harness.
5. **Server and HTTP.** `artemis-server` with runtime resolver registration and
   `artemis-axum`, each with harnesses tracking abstraction and transport
   overhead. The `examples/subgraph` service runs end to end.
6. **Macros and codegen.** `artemis-schema-first` and `artemis-codegenerator` on top of the
   runtime API, so the framework is usable without them, with compile-time /
   expansion and generated-code overhead benchmarks.
7. **Subscriptions and incremental delivery.** Streams in core, WebSocket and
   SSE in the transport, then `@defer` and `@stream`, extending the core and
   axum harnesses for streaming frame latency and throughput.
8. **Polish.** `artemis-test`, documentation, first publish.

## Principles

- Schema-first: the SDL is the source of truth, and Rust code is checked
  against it.
- The runtime API comes before the macros. Macros and codegen only generate
  calls a user could write by hand.
- Core stays free of HTTP and framework concerns.
- Spec compliance is tested, not assumed: each layer has an external
  conformance suite it must pass.
- Performance is measured continuously: every crate lands with a latency and
  profiling harness in its milestone so we hill-climb on real baselines and
  profiles rather than optimizing blind.
