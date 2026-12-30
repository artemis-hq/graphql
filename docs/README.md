# Artemis guides

Start with [getting started](getting-started.md). Every Rust code block in
these guides is compiled and run as a doc test of the unpublished
`artemis-docs` crate (`cargo test -p artemis-docs --doc`).

## Start here

- [Getting started](getting-started.md): a subgraph from SDL to HTTP.
- [Choosing an authoring style](#choosing-an-authoring-style): comparing the
  four ways to write a subgraph, plus hybrid setups.
- [Schema-first resolvers](resolvers.md): the runtime API, macros and code
  generation.
- [Code-first schemas](code-first.md): defining types and resolvers in Rust,
  and hybrid SDL + code-first subgraphs.

## Building a subgraph

- [HTTP, context and auth](http-and-context.md): context hooks, auth guards,
  response headers, `@cacheControl`, GraphiQL, and graceful shutdown.
- [Dataloaders](dataloaders.md): batching and caching per request.
- [Federation](federation.md): entities, `_service`, and what was and was
  not verified.
- [Errors](errors.md): public and internal errors, mapping and masking.
- [Scalars and directives](scalars-and-directives.md): built-in scalar mapping,
  custom scalars, and directive wirings.
- [Subscriptions](subscriptions.md): streams, WebSocket and SSE.
- [`@defer` and `@stream`](incremental-delivery.md): incremental delivery
  in process and over multipart HTTP.

## Production and operations

- [Instrumentation and limits](limits.md): depth and complexity limits,
  transport limits, custom instrumentation.
- [Document cache](document-cache.md): built-in parse and validation caching,
  memory bounds, eviction, and request-dependent validation rules.
- [Persisted operations and APQ](persisted-operations.md): Automatic Persisted
  Queries, trusted operation stores, allow-list mode, and manifest formats.
- [OpenTelemetry tracing](opentelemetry.md): spans, semantic conventions,
  opt-in field spans, and W3C `traceparent` context propagation.
- [Testing with `artemis-test`](testing.md).

## Internals and verification

- [Performance and profiling](performance.md).
- [Model-checked state machines](specs.md): the TLA+ specs and how to
  re-run them.
- [Known limitations and what is unverified](known-limitations.md).

## Choosing an authoring style

All four styles generate the same `ServerBuilder` registrations and share
one set of six data-type derives (`SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union`, `Interface`).

| Style | Source of truth | When mistakes surface | Build cost | Async borrowing rules | Best fit |
|---|---|---|---|---|---|
| Runtime API (`artemis-server`) | SDL | Startup (`ServerBuilder::build`) | Lowest (no proc macros or `build.rs` when using `Value`; optional derives for typed structs) | Detached closures extract from `ctx` before `async move` (fastest path); named `*_async_fn` can borrow `&Ctx<'_>` across `.await` at higher allocation/latency cost | Dynamic schemas, thin glue, minimal compile-time dependencies, or maximum control |
| Schema-first macros (`artemis-schema-first`) | SDL | Compile time (with `[package.metadata.artemis] schema`) and startup | Proc-macro compile time | `async fn` returns a `'static` future: `#[parent] p: &T` works in `async fn`, while context/data must be owned (`Arc<T>`, `T`, `ContextData`, or `#[extract]`) | Schema-first teams who want concise resolvers checked against SDL without a `build.rs` step |
| Code generation (`artemis-codegenerator`) | SDL | Compile time (generated traits and structs) and startup | `build.rs` codegen + generated code compile time (no proc macros unless binding `SimpleObject` via `Config::map_type`) | Plain `async fn` trait methods borrow `&self`, `&Ctx<'_>`, and `parent: &T` across `.await` with unboxed RPITIT futures and streams | Large SDL-first subgraphs where missing or mistyped resolvers must fail to compile via trait bounds |
| Code-first (`artemis-code-first`) | Rust types and `#[object]` impls (`.to_sdl()` exports SDL) | Compile time (Rust types) and startup | Proc-macro compile time (or none with `default-features = false` and `TypeRegistry` / `SchemaBuilder::configure`) | Same as `artemis-schema-first`: `'static` futures, `#[parent] p: &T`, owned/extracted context | Rust-first teams defining schema and resolvers together without maintaining `.graphql` files |

**Hybrid subgraphs:** because every style registers into the same
`ServerBuilder` and shares the six derives, you can mix them in one server —
for example loading legacy `.graphql` SDL with `artemis-schema-first`
resolvers while extending types in `artemis-code-first` via
`SchemaBuilder::external_type::<T>()` and `#[object(extends, name = "...")]`.
See [code-first schemas](code-first.md#hybrid-subgraphs-sdl--code-first) and
[examples](../examples/README.md).
