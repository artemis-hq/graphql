# artemis-macros-impl

Shared `proc_macro2` expansion logic for Artemis proc-macro crates (used by
`artemis-schema-first` and `artemis-code-first-macros`). It is a lockstep
implementation detail with no stability promise of its own: depend on
`artemis-schema-first` or `artemis-code-first` directly instead.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is unreleased: this crate has not been published, and its API can
still change.
