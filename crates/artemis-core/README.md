# artemis-core

The GraphQL type system, schema building from SDL, document validation,
introspection and a runtime-agnostic async executor, with subscriptions,
`@defer` / `@stream` (opt-in), instrumentation hooks, and the batch-dispatch
hook `artemis-dataloader` plugs into. It is the graphql-java analog of the
Artemis stack.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
