# artemis-codegenerator

`build.rs` code generation for `artemis-server`: Rust types, a resolver
trait per type (a missing or mistyped resolver does not compile) and
one-call registration from GraphQL SDL.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is unreleased: this crate has not been published, and its API can
still change.
