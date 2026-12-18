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

The `artemis-server` `allocs` and `server` benches compare the three async
field-resolver forms on the 2-level dataloader N+1 workload (100 posts, 200
non-root async field calls) for both dynamic `Value::Object` parents and
`#[derive(SimpleObject)]` typed parents (`ctx.parent::<T>()`):

- **Detached closures** (`resolver("Type", "field", |ctx| { ... Ok(async move { ... }) })`)
  are the default and lowest-cost form: inputs are extracted synchronously
  before boxing a small future on `FieldResolver::resolve_detached_borrowed`.
- **Borrowing `async fn` (`resolver_async_fn`) and `AsyncFieldResolver`
  (`resolver_impl`)** route through `FieldResolver::resolve_owned`
  (`OwnedResolveContext`) so the future can borrow `&Ctx<'_>` across
  `.await`. Both forms allocate the same number of blocks (with
  `resolver_async_fn` using 8 B less per call because it does not capture
  `&self`). Compared to detached closures on the 100-post N+1 workload:
  - **Typed (`SimpleObject`) parents**: `2,380` vs `2,280` allocations
    (`+100`, `+4.4%`), `250,292` vs `203,042` bytes (`+23.3%`), and
    `~14%` higher median latency (`94.0 µs` vs `82.5 µs`). The parent clone
    is an `Arc::clone` (zero allocation), so the remaining cost is: (1)
    holding that `Arc` across `.await` prevents the executor from moving
    non-`Copy` sibling default fields out via `Arc::get_mut` (`+100` `String`
    clones for `Author.name`), and (2) boxing `OwnedResolveContext` + `Ctx`
    into each future (`+232 B/call`) plus the initial
    `resolve_detached_borrowed` probe.
  - **Untyped (`Value::Object`) parents**: `2,649` vs `2,049` allocations
    (`+600`, `+29.3%`), `271,156` vs `206,306` bytes (`+31.4%`), and
    `~20%` higher median latency (`107.0 µs` vs `89.0 µs`), because
    `OwnedResolveContext` must deep-clone each parent `Value::Object` map
    (`+2` allocs per `Post` and `+4` allocs per `Author`).
