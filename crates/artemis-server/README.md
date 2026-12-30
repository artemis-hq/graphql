# artemis-server

The shared GraphQL server runtime for Artemis: load a schema, register
resolvers, entities, scalars, directives, dataloaders and error mappers
against it, and get every mistake reported when the server is built. It is
the DGS / Spring GraphQL analog, targets schema-first macros
(`artemis-schema-first`), build-time codegen (`artemis-codegenerator`), and
direct builder usage alike, and knows nothing about HTTP or any async runtime.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See
[getting started](https://github.com/artemis-hq/graphql/blob/main/docs/getting-started.md)
and the
[schema-first resolvers guide](https://github.com/artemis-hq/graphql/blob/main/docs/resolvers.md).

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
