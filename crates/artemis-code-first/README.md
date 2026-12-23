# artemis-code-first

Code-first GraphQL schema construction for Artemis. Define objects,
inputs, enums, unions, interfaces, custom scalars, federation entities,
subscriptions and resolvers in Rust, and register them into
`artemis-server`'s `ServerBuilder` — standalone or mixed with SDL files
and `artemis-schema-first` in a hybrid subgraph.

Like every layer of Artemis, the runtime API (`GraphQLType`, `OutputType`,
`InputType`, `TypeRegistry`, `Schema`, with shared schema metadata
living in `artemis_server::schema`) comes first: under the default `macros`
feature, this crate re-exports `#[object]` alongside all six unified derives
(`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union` and `Interface`)
from `artemis-schema-first`.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[code-first guide](https://github.com/artemis-hq/graphql/blob/main/docs/code-first.md)
and `examples/subgraph-code-first`.

Artemis is in release candidate (`0.1.0-rc`): its API can still change before `0.1.0`.
