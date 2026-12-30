# Artemis examples

All four examples implement the same federated inventory subgraph (`Product`
entity keyed by `sku`, dataloaders for `Product` and `Warehouse`, custom
`DateTime` scalar, mapped `InventoryError`, header and WebSocket
`connection_init` `Viewer` auth, `stockChanged` subscription over SSE and
WebSocket, and `@defer` / `@stream` incremental delivery). They share the
domain store, types, dataloaders, and HTTP routes from `examples/subgraph`
and differ only in how `Server` is built.

| Example | Authoring style | Default port | Run |
|---|---|---|---|
| [`subgraph`](subgraph) | Runtime `ServerBuilder` API | `4001` | `cargo run -p artemis-example-subgraph` (add `--features graphiql` for GraphiQL) |
| [`subgraph-macros`](subgraph-macros) | `artemis-schema-first` (`#[resolvers]`, compile-time SDL checks) | `4002` | `cargo run -p artemis-example-subgraph-macros` |
| [`subgraph-codegen`](subgraph-codegen) | `artemis-codegenerator` (`build.rs` generated traits and types) | `4003` | `cargo run -p artemis-example-subgraph-codegen` |
| [`subgraph-code-first`](subgraph-code-first) | `artemis-code-first` (`#[object]` and `Schema`) | `4004` | `cargo run -p artemis-example-subgraph-code-first` |

Set `PORT` to override the listen port. Each service exposes GraphQL over
HTTP and SSE at `/graphql`, GraphQL over WebSocket at `/graphql/ws`, and a
liveness check at `/health`.

## Equivalence tests

`examples/subgraph/tests/` boots the runtime subgraph on a loopback port and
tests HTTP, SSE, WebSocket, and streaming end to end.
`subgraph-macros/tests/equivalence.rs`, `subgraph-codegen/tests/equivalence.rs`,
and `subgraph-code-first/tests/equivalence.rs` run the same requests against
their subgraph and `examples/subgraph` and assert that all four answer
identically:

```bash
cargo test -p artemis-example-subgraph \
           -p artemis-example-subgraph-macros \
           -p artemis-example-subgraph-codegen \
           -p artemis-example-subgraph-code-first
```

See [choosing an authoring style](../docs/README.md#choosing-an-authoring-style)
for a comparison of the four styles.
