# artemis-dataloader

A standalone, runtime-agnostic DataLoader: batching, deduplication, caching,
priming and clearing, with explicit `dispatch()` and no timers. It depends
only on `std`.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is unreleased: this crate has not been published, and its API can
still change.
