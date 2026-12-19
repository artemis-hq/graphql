# Artemis

Artemis is a Rust GraphQL stack for building federation subgraphs. It
supports **schema-first** (SDL as the source of truth, with runtime
registration, macros or code generation), **code-first** (deriving the
schema and resolvers in Rust with `artemis-code-first`), and **hybrid**
subgraphs that combine both on the same `ServerBuilder`. Every layer is
written in this repository: the parser, the executor, the dataloader,
federation, the server framework and the axum transport. It plays the role
that graphql-java, java-dataloader, federation-jvm and DGS play on the JVM.

> **Status:** alpha prerelease (`0.1.0-alpha.4` on crates.io).
> The API can still change before `0.1.0`. See
> [known limitations and what is unverified](docs/known-limitations.md)
> before relying on it.

## Crates

| Crate | What it does |
|---|---|
| [`artemis-parser`](crates/artemis-parser) | Dependency-free lexer, parser, AST and printer for executable documents and SDL |
| [`artemis-core`](crates/artemis-core) | Type system, schema building from SDL, validation, introspection, execution, subscriptions, `@defer`/`@stream` |
| [`artemis-dataloader`](crates/artemis-dataloader) | Runtime-agnostic batching and caching with explicit dispatch (std only) |
| [`artemis-federation`](crates/artemis-federation) | Apollo Federation 2 subgraph support: `@link`, the federation directives, `_service` and `_entities` |
| [`artemis-server`](crates/artemis-server) | The shared server runtime: schema loading, resolver registration with startup checks, context, per-request dataloaders, entities, scalars, directives and error mapping |
| [`artemis-schema-first`](crates/artemis-schema-first) | Schema-first proc macros (`#[resolvers]`, `#[entity]`) and the six unified data-type derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`), checked against the SDL at compile time |
| [`artemis-code-first`](crates/artemis-code-first) | Code-first schema construction: `#[object]`, re-exports of the six unified derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`), and runtime `Schema` / `TypeRegistry` |
| [`artemis-code-first-macros`](crates/artemis-code-first-macros) | Code-first proc macro (`#[object]`); a lockstep implementation detail re-exported by `artemis-code-first` |
| [`artemis-macros-impl`](crates/artemis-macros-impl) | Shared proc-macro expansion logic (a lockstep implementation detail of `artemis-schema-first` and `artemis-code-first-macros`) |
| [`artemis-codegenerator`](crates/artemis-codegenerator) | `build.rs` code generation: Rust types and resolver traits from SDL |
| [`artemis-axum`](crates/artemis-axum) | Transports on axum: GraphQL over HTTP, SSE, WebSocket (`graphql-transport-ws`), multipart incremental delivery |
| [`artemis-opentelemetry`](crates/artemis-opentelemetry) | Optional OpenTelemetry tracing instrumentation (API crate only): request/phase/subscription/field spans and W3C `traceparent` propagation |
| [`artemis-test`](crates/artemis-test) | Test helpers: in-process requests and assertions, federation, streams, HTTP/SSE/WebSocket clients |

The unpublished `bench/` crate holds the shared benchmark corpora and
helpers, `docs/` compiles the guides, and `examples/` holds the same
federated subgraph written four ways.

### Dependency graph

```text
artemis-parser
├── artemis-macros-impl (proc_macro2 expansion logic)
│   ├── artemis-schema-first (proc macros targeting artemis-server)
│   └── artemis-code-first-macros (proc macros targeting artemis-code-first)
└── artemis-core
    ├── artemis-federation
    │   └── artemis-server (also uses artemis-dataloader)
    │       ├── artemis-axum
    │       ├── artemis-code-first (also uses artemis-schema-first, artemis-code-first-macros)
    │       └── artemis-test (also uses artemis-axum with `http` or `ws`)
    ├── artemis-opentelemetry (also uses the opentelemetry API)
    └── artemis-codegenerator

artemis-dataloader (standalone)
```

Each crate depends on the one it is nested under. `artemis-dataloader` has no
dependency on the other crates, so it can be used on its own. `artemis-core`
exposes the dispatch hooks the dataloader needs.

## Quick start

Add the Artemis crates from crates.io:

```toml
[dependencies]
artemis-server = "0.1.0-alpha.4"
artemis-schema-first = "0.1.0-alpha.4"
artemis-axum = "0.1.0-alpha.4"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }

[dev-dependencies]
artemis-test = "0.1.0-alpha.4"
```

A schema, a typed domain struct, its resolver, and a test:

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::Server;
use artemis_test::Tester;

#[derive(SimpleObject)]
struct Book {
    id: String,
    title: String,
}

fn server() -> Server {
    Server::builder()
        .sdl(r#"
            type Query { book(id: ID!): Book }
            type Book { id: ID! title: String! }
        "#)
        .query("book", |ctx| {
            let id: String = ctx.arg("id")?;
            Ok((id == "1").then(|| Book { id, title: "Dune".into() }))
        })
        .build()
        .expect("every registration matches the schema")
}

Tester::new(server())
    .execute_blocking(r#"{ book(id: "1") { title } }"#)
    .assert_ok()
    .assert_data(r#"{"book":{"title":"Dune"}}"#);
```

Served over HTTP:

```rust,no_run
# fn server() -> artemis_server::Server { unimplemented!() }
use artemis_axum::GraphQL;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let app = axum::Router::new().route_service("/graphql", GraphQL::new(server()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4000").await?;
    axum::serve(listener, app).await
}
```

Then [getting started](docs/getting-started.md) goes further.
`examples/subgraph` is a complete federated service
(`cargo run -p artemis-example-subgraph`).

## Four ways to write a subgraph

All four generate the same `ServerBuilder` calls and share **one set of six data-type derives** (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface` — canonically exported by `artemis-schema-first` and re-exported by `artemis-code-first`). A type that derives `SimpleObject` (or `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`) once emits both value conversions and `artemis_server::schema` metadata, so it can be returned from runtime closures and `#[resolvers]` functions, bound in codegen with `Config::map_type`, and registered directly in a `artemis_code_first::Schema` without duplicating structs. `examples/subgraph`, `examples/subgraph-macros`, `examples/subgraph-codegen` and `examples/subgraph-code-first` all share the same domain types and dataloaders from `examples/subgraph`, and their tests check that all four answer every request identically.

1. **The runtime API.** Closures registered with `ServerBuilder` (`query`,
   `resolver`, `entity_loader`, …), returning typed `SimpleObject` structs
   (or dynamic `Value`s) and reading typed parents via `ctx.parent::<T>()`.
   Checked against the SDL at startup.
2. **Schema-first macros (`artemis-schema-first`).** `#[resolvers]` on an
   `impl` block with typed arguments and typed parents (`#[parent] p: &T`),
   plus the six unified derives (`SimpleObject`, `InputObject`, `Enum`,
   `Scalar`, `Union`, `Interface`). Checked at compile time when
   `[package.metadata.artemis] schema` points at the SDL.
3. **Code generation (`artemis-codegenerator`).** `build.rs` generates
   types and one resolver trait per type from SDL (or binds existing
   `SimpleObject` domain structs via `Config::map_type`), so a missing or
   mistyped resolver does not compile.
4. **Code-first (`artemis-code-first`).** Define objects (`#[object]`),
   federation directives and resolvers in Rust alongside the six unified
   derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
   `Interface`), emitting AST and registrations for `ServerBuilder`, with
   `.to_sdl()` export, `#[object(extends)]` and `.external_type::<T>()`
   for hybrid subgraphs.

See [schema-first resolvers](docs/resolvers.md) and
[code-first schemas](docs/code-first.md).

## Feature flags

| Crate | Feature | Default | Adds |
|---|---|---|---|
| `artemis-code-first` | `macros` | **on** | re-exports `#[object]` and the six unified derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`) |
| `artemis-axum` | `sse` | **on** | GraphQL over SSE on the `GraphQL` service (adds the SSE response body and keep-alive loop; `TokioTimer` is always available) |
| `artemis-axum` | `ws` | off | `artemis_axum::ws`: `graphql-transport-ws` (adds axum's WebSocket stack) |
| `artemis-axum` | `graphiql` | off | a GraphiQL page for browsers (loaded from a CDN) |
| `artemis-opentelemetry` | `http` | **on** | `extract_from_headers` / `extract_from_header_map` helpers for `http::HeaderMap` |
| `artemis-test` | `http` | off | `artemis_test::http`: in-process HTTP, SSE and multipart |
| `artemis-test` | `ws` | off | `artemis_test::ws`: an in-memory WebSocket client (implies `http`) |

Incremental delivery (`@defer` / `@stream`) is a runtime option,
`ServerBuilder::incremental_delivery(true)`, and is off by default.
`multipart/mixed` responses are a runtime option too
(`GraphQL::multipart`, on by default).

`artemis-parser`, `artemis-dataloader` and `artemis-core` do not depend on
an async runtime. `artemis-core` depends only on `artemis-parser` and
`futures-core`.

## Minimum supported Rust version

The minimum supported Rust version is **1.88**. CI checks that every
target and feature compiles with it
(`cargo +1.88 check --workspace --all-targets --all-features`, warnings
allowed: 1.88 reports two dead-code warnings later compilers do not), and
runs the lints and tests on the latest stable (1.100 when this was
written). The compile-fail UI snapshots are recorded with the latest
stable and run only there.

## Documentation

- [The guides](docs/README.md): getting started, resolvers, dataloaders,
  federation, errors, scalars and directives, subscriptions, `@defer` /
  `@stream`, limits, testing, performance, and the TLA+ specs. Every Rust
  block in them is compiled and run (`cargo test -p artemis-docs --doc`).
- The crate docs: `cargo doc --no-deps --all-features --open`.
- [Known limitations and what is unverified](docs/known-limitations.md).
- [CHANGELOG](CHANGELOG.md) and [RELEASING](RELEASING.md).

## Development

```bash
cargo test --workspace            # unit, integration and doc tests
cargo clippy --workspace --all-targets
cargo check --workspace --benches --profile profiling
```

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) is the full list of
checks, including the feature combinations and the `graphql-tla` conformance
suite (`./conformance/graphql-tla/run.sh`). The concurrency-heavy state
machines are model-checked with TLA+; see [specs](docs/specs.md).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at
your option.
