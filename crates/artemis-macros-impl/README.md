# artemis-macros-impl

Shared `proc_macro2` expansion logic for Artemis proc-macro crates (used by
`artemis-schema-first` and `artemis-code-first-macros`). It is a lockstep
implementation detail with no stability promise of its own: depend on
`artemis-schema-first` or `artemis-code-first` directly instead.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[schema-first resolvers guide](https://github.com/artemis-hq/graphql/blob/main/docs/resolvers.md)
and the
[code-first guide](https://github.com/artemis-hq/graphql/blob/main/docs/code-first.md).

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
