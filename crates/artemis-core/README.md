# artemis-core

The GraphQL type system, schema building from SDL, document validation,
introspection and a runtime-agnostic async executor, with subscriptions,
`@defer` / `@stream` (opt-in), instrumentation hooks, and the batch-dispatch
hook `artemis-dataloader` plugs into. It is the graphql-java analog of the
Artemis stack.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[guide index](https://github.com/artemis-hq/graphql/blob/main/docs/README.md),
[instrumentation and limits](https://github.com/artemis-hq/graphql/blob/main/docs/limits.md),
and [document cache](https://github.com/artemis-hq/graphql/blob/main/docs/document-cache.md).

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
