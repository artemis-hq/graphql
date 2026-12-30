# artemis-code-first-macros

Proc-macro crate for `artemis-code-first`: `#[object]`.

All six unified data-type derives (`SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union`, `Interface`) live in `artemis-schema-first` and are
re-exported alongside `#[object]` by `artemis-code-first`. This is a lockstep
implementation detail of `artemis-code-first`; depend on `artemis-code-first`
directly.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[code-first guide](https://github.com/artemis-hq/graphql/blob/main/docs/code-first.md).

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.
