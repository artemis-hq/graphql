# artemis-schema-first

Schema-first proc macros and the six unified data-type derives for
`artemis-server`: `#[resolvers]` and friends register functions with typed
arguments and parents, and the `SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union` and `Interface` derives (re-exported identically by
`artemis-code-first`) implement both value conversions and
`artemis_server::schema` metadata. Given the schema path, they check names
and types against the SDL at compile time.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[schema-first resolvers guide](https://github.com/artemis-hq/graphql/blob/main/docs/resolvers.md)
and `examples/subgraph-macros`.

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
