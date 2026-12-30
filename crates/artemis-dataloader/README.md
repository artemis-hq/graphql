# artemis-dataloader

A standalone, runtime-agnostic DataLoader: batching, deduplication, caching,
priming and clearing, with explicit `dispatch()` and no timers. It depends
only on `std`.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[dataloaders guide](https://github.com/artemis-hq/graphql/blob/main/docs/dataloaders.md).

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.
