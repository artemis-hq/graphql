# artemis-schema-first

Schema-first proc macros and the unified data-type derives for
`artemis-server`: `#[resolvers]` and friends register functions with typed
arguments and parents, and the `SimpleObject`, `InputObject`, `Enum` and
`Scalar` derives (re-exported identically by `artemis-code-first`) implement
both value conversions and `artemis_server::schema` metadata. Given the schema
path, they check names and types against the SDL at compile time.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is unreleased: this crate has not been published, and its API can
still change.
