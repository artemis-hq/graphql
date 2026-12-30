# Performance and profiling

Each runtime, macro, codegen, and test crate (`artemis-parser`,
`artemis-core`, `artemis-dataloader`, `artemis-federation`, `artemis-server`,
`artemis-schema-first`, `artemis-codegenerator`, `artemis-axum`,
`artemis-opentelemetry`, and `artemis-test`) has a latency and profiling
harness under `benches/`. The shared, unpublished `artemis-bench` crate
(`bench/`) provides the corpora (small, medium and large SDLs, query suites,
entity batches), a counting global allocator and percentile tables. The
benches use dev-dependencies only, so the runtime crates' dependencies stay
the same.

| Kind | Benches | Measures |
|---|---|---|
| Latency | `core`, `parser`, `server`, `axum`, `dataloader`, `federation`, `tracing`, `generate`, `expand`, `runtime`, `incremental`, `incremental_transport`, `subscription`, `streaming`, `json`, `sha256`, `instrumentation`, `overhead`, `transports` | criterion wall-clock with saved baselines |
| Allocations | every `*_allocs` bench, plus `allocs` | deterministic alloc count, bytes and peak heap per operation |
| Tail latency & contention | `tail_latency` (dataloader, server, axum, test), `subscription_latency`, `document_cache_contention` | `hdrhistogram` p50/p95/p99/p99.9 and throughput under concurrency |

CI only checks that the benches compile in the profiling profile
(`cargo check --workspace --benches --profile profiling`). It never runs
them. Numbers in pull requests come from developer machines.

## The workflow

Each optimisation pass follows the same loop:

1. Record a baseline on the unchanged code:
   `cargo bench -p artemis-core --bench core -- --save-baseline before`.
   The allocation benches print deterministic counts, so save their output
   too.
2. Profile the target harness. The workspace `[profile.profiling]`
   inherits `release` with debug info and no stripping, so any bench runs
   under `samply`, Instruments, `perf` or `cargo flamegraph`:
   `cargo bench -p artemis-core --profile profiling --bench core -- --profile-time 10 <filter>`.
3. Make one focused change.
4. Compare against the baseline
   (`cargo bench -p artemis-core --bench core -- --baseline before`) and
   re-run the other crates' harnesses that depend on the change, to check
   for regressions.

Allocation counts are the most useful signal on a noisy machine, because
they do not vary between runs. Several harnesses assert first that the two
sides being compared produce identical responses. For example, the
codegenerator and macros `runtime` benches compare generated or
macro-registered resolvers against hand-written ones (see
`crates/artemis-codegenerator/benches/README.md`).

There are no comparative benchmarks against other GraphQL implementations
in this repository.

## Detached closures vs. borrowing `async fn` resolvers

`ServerBuilder` offers several field-resolver forms with different allocation
profiles:

- **Synchronous resolvers**: `sync_resolver` (closure taking `Ctx<'_>`) and
  `sync_resolver_impl` (`SyncFieldResolver` taking `ResolveContext` directly
  and returning `Result<Value, FieldError>`, bypassing `Ctx` and error mapping)
  hit the executor's synchronous `resolve_detached` fast path without boxing a
  future.
- **Detached async resolvers**: `resolver("Type", "field", |ctx| { ... Ok(async move { ... }) })`
  (and `DetachedFieldResolver` via `resolver_impl`) extract inputs synchronously
  before boxing a small future on `FieldResolver::resolve_detached_borrowed`.
  For stateful core-level resolvers that do not need `Ctx` or server error
  mapping, `detached_resolver_impl` (`DetachedCoreFieldResolver`) runs on the
  same `resolve_detached_borrowed` fast path and may return
  `ResolveFuture::ready` on synchronous hits (zero boxing) or
  `ResolveFuture::pending` for async I/O.
- **Borrowing `async fn` (`resolver_async_fn`) and `AsyncFieldResolver`
  (`resolver_impl`)**: route through `FieldResolver::resolve_owned`
  (`OwnedResolveContext`) so the future can borrow `&Ctx<'_>` across `.await`.
  Both allocate the same number of blocks, with `resolver_async_fn` using
  `8 B` less per call because it does not capture `&self`.

Deterministic allocation counts from
`cargo bench -p artemis-server --bench allocs` on the 2-level dataloader N+1
workload (100 posts, 200 non-root async field calls; measured at commit
`fe9e63ca`, rustc 1.101.0):

| Workload | Allocs | Bytes | Peak live | vs. detached |
|---|---:|---:|---:|---|
| Typed (`SimpleObject`) — detached closure | 1,585 | 165,101 | 128,006 | baseline |
| Typed (`SimpleObject`) — `resolver_async_fn` | 1,685 | 204,351 | 152,856 | `+100` allocs (`+6.3%`), `+39,250 B` (`+23.8%`) |
| Typed (`SimpleObject`) — `AsyncFieldResolver` | 1,685 | 205,951 | 153,656 | `+100` allocs (`+6.3%`), `+40,850 B` (`+24.7%`) |
| Untyped (`Value::Object`) — detached closure | 1,251 | 159,293 | 137,498 | baseline |
| Untyped (`Value::Object`) — `resolver_async_fn` | 1,254 | 196,365 | 151,170 | `+3` allocs (`+0.2%`), `+37,072 B` (`+23.3%`) |
| Untyped (`Value::Object`) — `AsyncFieldResolver` | 1,254 | 197,965 | 151,970 | `+3` allocs (`+0.2%`), `+38,672 B` (`+24.3%`) |

For typed parents, cloning the parent is an `Arc::clone` (zero allocation);
the `+100` allocations come from holding that `Arc` across `.await`, which
prevents moving non-`Copy` sibling default fields out via `Arc::get_mut`
(`+100` `String` clones for `Author.name`), while the remaining byte delta is
boxing `OwnedResolveContext` + `Ctx` into each future. For untyped
`Value::Object` parents, copy-on-write `OrderedMap` avoids deep-cloning the
map, leaving mostly the boxed `OwnedResolveContext` + `Ctx` future overhead.
Re-run `cargo bench -p artemis-server --bench server` for wall-clock latency
on your hardware.
