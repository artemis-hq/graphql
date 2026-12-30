# artemis-codegenerator

`build.rs` code generation for `artemis-server`: Rust types, a resolver
trait per type (a missing or mistyped resolver does not compile) and
one-call registration from GraphQL SDL.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[schema-first resolvers guide](https://github.com/artemis-hq/graphql/blob/main/docs/resolvers.md)
and `examples/subgraph-codegen`.

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.
