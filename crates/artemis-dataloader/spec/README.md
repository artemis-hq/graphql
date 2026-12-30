# Model-checked lifecycles

Each lifecycle of `DataLoader` is one explicit state machine with one pure
transition function in `src/lifecycle.rs`, and a TLA+ model here that checks
it against every interleaving of its environment. Change
the Rust function and the table in its spec together; the last column names the
unit test that pins them, or the tests that cover the behaviour.

| Spec | Machine(s) | Rust table | Pinned by |
| --- | --- | --- | --- |
| `KeyCache.tla` | a key's cache entry, the pending queue, dispatches in flight | `transition` (`NextPhase`, `EvictionEffects`) | not pinned |
| `BatchWaiters.tla` | a batch from queued to settled; each future's entry in the batch's waiter list | `batch_transition` (`BatchNext`, `BatchFx`), `waiter_transition` (`WaiterNext`, `WaiterFx`) | regression tests in `tests/suite/implicit_states.rs` |
| `WakerDrop.tla` | a waker displaced from the waiter list: re-entrant locking when its drop frees another future on the batch | none (lock discipline of `Waiter::park` and `Batch::unregister`) | `dropping_a_displaced_waker_may_reenter_the_batch` in `tests/suite/implicit_states.rs` |
| `ChunkedDispatch.tla` | chunked `dispatch_chunked()` storage mode (`Unified` vs `Chunked` vs `Settled`), prefix flush across chunk groups, and `MultiGroupState` move-out-before-poll / re-poll trap | `chunk_dispatch_transition` (`ChunkDispatchNext`, `ChunkDispatchFx`) + `MultiGroupState::poll_with` | unit tests in `src/loader.rs` + regression tests in `tests/suite/implicit_states.rs` |
| `BatchTable.tla` | `BatchTable<V, E>` (`Empty { base_id }` vs `NonEmpty { base_id, first, extra }`) across `push`, `get`, `pop_last`, `clear_keeping`, and `u32` overflow bounds | `BatchTable::{push, get, pop_last, clear_keeping}` in `src/loader.rs` | unit tests in `src/loader.rs` |
| `LoadManyFuture.tla` | single-enum lifecycle of `LoadFuture` (`LoadFutureInner`), `LoadManyFuture` (`LoadManyState`), and `LoadManyOrderedFuture` (`LoadManyOrderedState`), including cached errors, `aborted()` unwinds, and move-out-before-drain user-panic settlement unwinds | single-enum state (`Ready`, pending variants, `Completed`) + move-out settlement in `src/slot.rs` | regression tests in `tests/suite/implicit_states.rs` |
| `WaveDispatch.tla` | chained / re-entrant wave-driver loop shared by `DataLoader::dispatch` (`LoaderWaves`) and `LoaderRegistry::dispatch_all` (`DispatchAllFuture` + `ActiveDispatches`) | `wave_transition` (`WaveTransition`) | regression tests in `tests/suite/implicit_states.rs` |
| `PendingQueue.tla` | `LoaderState` pending queue (`PendingQueue::{Empty, Open}` + `PendingTx` rollback guard) across cached, uncached-dedup, and uncached-no-dedup modes and unwinds | `pending_queue_transition` (`PendingQueueTransition`) | regression tests in `tests/suite/implicit_states.rs` |
| `RunDriver.tla` | standalone `run_with_dispatch` concurrent wave driver (`RunStorage` + `poll_run_with_dispatch`) shared by `DataLoader::run_with_dispatch` and `LoaderRegistry::run_with_dispatch` | `run_driver_transition` (`RunDriverTransition`) | `run_driver_transition_invariants_and_zero_dead_rows` in `src/lifecycle.rs` + hostile-sequence tests in `src/join.rs` and `tests/suite/implicit_states.rs` |

`KeyCache.tla` covers callers doing `load`, `prime`, `prime_overwrite`,
`clear` and `clear_all` in any order (`caching = true`) while up to two
dispatches are queued, in flight, failing or being cancelled.

`BatchWaiters.tla` covers one queued batch (3 slots across 2 chunks with
`max_batch_size = 2`, so `chunk != slot` and slots 1 and 2 share chunk 0) and
the futures waiting on it: a `LoadFuture` on slot 1 and a single-batch
`LoadManyFuture` on slots `{2, 3}` (the `LoadManyOrderedFuture` single-batch
paths make the same `Waiter` calls). It models shared deduplicated waiter
entries (`id -> (chunk, count, task)`), stale ids after publisher take, task
migration between polls, `Waiter::park` as join / refresh-in-place (`count = 1`)
/ split (`count > 1`), `Batch::unregister` as count decrement, park-time chunk
computation from `Batch::chunk_layout` before `init_chunks` runs, and unwinds
during `Waiter::park`. The dispatch publishes one outcome for the whole batch or
one per chunk (ok or err), and may be cancelled between chunks; the loader may
be dropped while the batch is still queued; futures are polled, woken, polled
spuriously and dropped in any order, and race the publisher on the batch mutex
and the `has_waiters` / `OnceLock` Dekker handshake (modeled sequentially
consistent, which is what the first-waiter `SeqCst` fence under `Batch::state`
in `lock_and_mark_waiters` / `mark_has_waiters_locked` paired with
`has_waiters_after_publish` provides).

`WakerDrop.tla` covers up to three futures registered on one batch whose wakers
own each other in any acyclic way, while the caller drops or re-polls them and
the publisher takes the whole list. It checks that no thread waits for a batch
lock it already holds (`NoSelfDeadlock`), that no waker is dropped inside the
critical section (`NoWakerDropUnderLock`), and that every call returns
(`CallsReturn`). `WakerDropPlantDropLocked.cfg` drops the waker before
unlocking and must violate `NoSelfDeadlock`; run it with
`npx --yes tla@0.0.11 -deadlock -config WakerDropPlantDropLocked.cfg WakerDrop.tla`.

`ChunkedDispatch.tla` covers `dispatch_chunked()`, `MultiGroupState::poll_with()`,
`run_chunk_group()`, and `poll_group_slots()` across two chunk groups (5 chunks:
Group 0 = chunks 1..2, Group 1 = chunks 3..5) with every combination of `Ok`,
`Err`, `Pending`, `Panic`, cancellation, move-out-before-poll dropping remaining
groups immediately on unwind, and hostile re-polls after `MultiGroupState::Done`
(2,117 distinct states, depth 17; all 11 probes reached). Group futures are
owned either by `MultiGroupState::Polling` (`pendingGroups`) or by the running
`poll_with` stack frame (`localGroups`); a panic drops only the frame, so
`MultiGroupStorageConsistency` fails if a poll starts without moving out first.

`BatchTable.tla` covers the explicit `BatchTable<V, E>` enum (`Empty { base_id }`
vs `NonEmpty { base_id, first, extra }`) in `src/loader.rs` across `push`, `get`,
`pop_last`, and `clear_keeping` (with or without a retained pending batch),
including empty/mismatched `pop_last`, empty/stale/out-of-range `get`, monotonic `base_id`
advancement (`BaseIdMonotonic`), no reuse of released batch IDs
(`ReleasedIdsNeverReused`), and unwind-safe `u32` overflow rejection
(`MaxId = 3`, `MaxOps = 5`: 171 distinct states, depth 6; all 11 probes reached).

`LoadManyFuture.tla` covers constructing and polling `LoadFuture`,
`LoadManyFuture`, and `LoadManyOrderedFuture` across cached hits, misses,
cached errors, waiter parking, `FastOutcome::Aborted` unwinds, caught user
panics during settlement (`V::clone`, `E::clone`, `K::hash`, `K::eq`,
`Waker::drop`), and re-polls after completion. `poll` is split at every point
where user code can unwind, so the order move out → settle waiter → read is
checked (`UserCodeRunsAfterMoveOut`), as is `Multi` draining some siblings and
putting the rest back. `LoadManyFuturePlantDrainInPlace.cfg` drains before
moving out and must violate `UserPanicMarksCompleted`, `PendingHasEntries` and
`UserCodeRunsAfterMoveOut`; run it from `spec/` with
`npx --yes tla@0.0.15 -continue -config LoadManyFuturePlantDrainInPlace.cfg LoadManyFuture.tla`.
Regression tests for the historical batch,
waiter, chunked-dispatch, and load-many violations are in
`tests/suite/implicit_states.rs`.

`WaveDispatch.tla` covers the explicit wave-driver loop (`WavePhase`,
`WaveEvent`, `WaveAction`, `wave_transition` in `src/lifecycle.rs`) shared by
`DataLoader::dispatch` (`LoaderWaves` in `src/loader.rs`) and
`LoaderRegistry::dispatch_all` (`DispatchAllFuture` in `src/registry.rs` +
`ActiveDispatches` / `WavePass` in `src/join.rs`), including re-entrant and
chained wave spawning, inline-to-spilled promotion, empty (`Ready(0)`) waves
racing with progressing (`Ready(n > 0)`) waves, anti-spin `YieldAndWake`, and
caught panics during `poll_pass`. `WaveTransition(p, ev)` mirrors
`wave_transition` across all 21 `(WavePhase, WaveEvent)` pairs. 871
distinct states (depth 27) with `MaxWaves = 3`, `MaxEmptyStalls = 1`,
`MaxChainedKeys = 2`, `MaxLoopSteps = 4` (also checked at `MaxWaves = 4`,
`MaxEmptyStalls = 2`: 2,088 distinct states, depth 29); all 7 probes reached,
`EventuallyDone` holds.

`PendingQueue.tla` covers the explicit `LoaderState::pending` state machine
(`PendingQueuePhase`, `PendingQueueEvent`, `PendingQueueEffect`,
`pending_queue_transition` in `src/lifecycle.rs`, and `PendingQueue::{Empty,
Open}` + `PendingTx` in `src/loader.rs`) across all three `KeyIndex` modes
(`Cached`, `UncachedDedup`, `Uncached`), panics in user `iter.next()` /
`K::clone()` / `K::hash()` / `K::eq()` recovered via `PoisonError::into_inner`,
synchronous cached-error early returns, `clear` / `clear_all` evictions,
`dispatch_once`, and `LoaderInner::drop`. `PendingQueueTransition(p, ev)`
mirrors `pending_queue_transition` across all 12 `(PendingQueuePhase,
PendingQueueEvent)` pairs.
1,691 distinct states (depth 13) with `Keys = {k1, k2}`, `MaxOps = 4` (also
checked at `MaxOps = 5`: 3,349 distinct states, depth 14); all 8 probes
reached, `TxEventuallyCompletes` holds. Historical pre-refactor models are
preserved in git history.

`RunDriver.tla` covers the explicit standalone `run_with_dispatch` future
driver (`RunDriverPhase`, `RunDriverEvent`, `RunDriverAction`,
`run_driver_transition` in `src/lifecycle.rs`, and `RunStorage` /
`poll_run_with_dispatch` in `src/join.rs`) shared by
`DataLoader::run_with_dispatch` and `LoaderRegistry::run_with_dispatch`. It
models storage/phase lockstep across all 8 phases (including `StartingWaves`
and `SpawningWaves`), hostile concurrent drainers racing `StartWaves`
(`collect_pending() == None`), `SpawnWaves` (`spawn_pending_into() == false`),
and `dispatch_once_boxed()` before `PollWaves` (empty `Ready(0)` waves),
chunked partial-publish wakes inside `PollWaves`, multi-stage inner futures
and re-entrant chained waves, mixed empty + progressing wave passes, anti-spin
`YieldAndWake`, and caught panics/unwinds across `PollFut`, `PollWaves`,
`StartWaves`, `SpawnWaves`, and `CheckPending`. `RunDriverTransition(p, ev)` mirrors
`run_driver_transition` across all 104 `(RunDriverPhase, RunDriverEvent)` pairs
(32 reachable transitions, 72 rejected pairs). 45,800 distinct states (depth
30) with `MaxWaves = 3`, `MaxEmptyStalls = 1`, `MaxFutStages = 2`,
`MaxChainedKeys = 2`, `MaxLoopSteps = 4`; all 16 probes reached,
`StorageMatchesPhase`, `NeverParkedWithoutWakeup`, and `EventuallyDone` hold.
`NeverParkedWithoutWakeup` requires that an unwoken, parked driver has polled
`fut` and every live wave with the current waker, has left no real key queued,
and is waiting on something that still exists.

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
for spec in KeyCache BatchWaiters WakerDrop ChunkedDispatch BatchTable LoadManyFuture WaveDispatch PendingQueue RunDriver; do
  npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/$spec.tla \
    | grep -E "(is|was) violated" | sort | uniq -c
done
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all nine in
`KeyCache.cfg`, all fifteen in `BatchWaiters.cfg`, all four in
`WakerDrop.cfg`, all eleven in `ChunkedDispatch.cfg`, all eleven in
`BatchTable.cfg`, all nine in `LoadManyFuture.cfg`, all seven in
`WaveDispatch.cfg`, all eight in `PendingQueue.cfg`, and all sixteen in `RunDriver.cfg` must appear). Any
other name in the list is a bug in the code or in the model; drop the `grep` to
see its trace. Specs whose `.cfg` has a `PROPERTIES` section (for example
`EveryFutureFinishes` in `BatchWaiters.cfg` and `EventuallyDone` in
`RunDriver.cfg`) also check temporal properties; a violation prints
`Temporal property <name> was violated` and is a bug too.

## Rerun when

`KeyCache.tla`:

- `transition` in `src/lifecycle.rs` changes, or a phase or eviction is added;
- anything new writes `LoaderState::index` (`KeyIndex`), `pending_keys`,
  `pending_batch`, `pending_may_have_dups`, `cache_mutation_epoch` or
  `has_pending`;
- `extract_batch_values`, `remove_pending_cache_entries`, `DispatchGuard` or
  `BatchTable::clear_keeping` change.

`BatchWaiters.tla`:

- `batch_transition` or `waiter_transition` change, or a phase, event or
  effect is added;
- `Waiter`, `Waiters`, `BatchInner`, `ChunkLayout`,
  `Batch::{is_published, unregister, abort_unresolved}`, the `set_*_outcome`
  publishers, `lock_and_mark_waiters` / `mark_has_waiters_locked` /
  `has_waiters_after_publish` change;
- a future type gains a new way to wait on a `Batch`, or a new place takes a
  batch out of `pending_batch` (anything that owns a batch must apply
  `batch_transition`).

`WakerDrop.tla`:

- `Waiter::park`, `BatchInner::unregister` or `Batch::unregister` change, or
  anything else drops or runs a waker taken from `BatchInner`.

`ChunkedDispatch.tla`:

- `chunk_dispatch_transition` in `src/lifecycle.rs` changes, or a phase, event,
  or effect is added;
- `MultiGroupState`, `dispatch_chunked`, `run_chunk_group`, `poll_group_slots`,
  `transition_to_chunked`, `flush_unified_prefix`, or `Batch::init_chunks`
  change.

`BatchTable.tla`:

- `BatchTable` or any of `BatchTable::{new, get, push, pop_last, clear_keeping}`
  in `src/loader.rs` change;
- a new caller mutates `LoaderState::batches` or `PendingBatch::id`.

`LoadManyFuture.tla`:

- `LoadFutureInner`, `LoadManyState`, `LoadManyOrderedState`,
  `LoadFuture::poll_outcome`, `poll_single_batch_slow`, `settle_many_*`,
  `settle_ordered_*`, `load_many_cached_warm`,
  `load_many_ordered_cached_cold`, or `load_many_ordered_cached_warm` change.

`WaveDispatch.tla`:

- `WavePhase`, `WaveEvent`, `WaveAction`, or `wave_transition` in
  `src/lifecycle.rs` change;
- `LoaderWaves` or `DataLoader::dispatch` in `src/loader.rs`,
  `WavePass` or `ActiveDispatches` in `src/join.rs`, or `DispatchAllFuture`
  in `src/registry.rs` change.

`PendingQueue.tla`:

- `PendingQueuePhase`, `PendingQueueEvent`, `PendingQueueEffect`, or
  `pending_queue_transition` in `src/lifecycle.rs` change;
- `PendingQueue`, `PendingTx`, `BatchTable::pop_last`, `enqueue_locked`,
  `load_many*`, `load_many_ordered*`, `clear`, `clear_all`, `prime_overwrite`,
  `dispatch_once`, or `LoaderInner::drop` in `src/loader.rs` change.

`RunDriver.tla`:

- `RunDriverPhase`, `RunDriverEvent`, `RunDriverAction`, or
  `run_driver_transition` in `src/lifecycle.rs` change;
- `RunStorage`, `WaveSource`, `run_with_dispatch`, `poll_run_with_dispatch`,
  or `ActiveDispatches::poll_pass` in `src/join.rs` change;
- `WaveSource` implementations on `DataLoader` (`src/loader.rs`) or
  `LoaderRegistry` (`src/registry.rs`) change.

## What they do not cover

- `KeyCache.tla`: `caching = false`, `max_batch_size` chunking, and panics
  inside user code (`K::clone`, the batch loader's hashing). Bounds: 2 keys,
  5 caller actions, 2 dispatches (117,250 distinct states); also checked once
  at 3 keys, 6 actions and 3 dispatches.
- `BatchWaiters.tla`: one batch, 3 slots across 2 chunks (`max_batch_size = 2`),
  2 futures, 2 tasks, 3 waiter ids (118,699 distinct states, depth 32). It does
  not model weak-memory reorderings beyond the fences, the `Multi` (several
  batches) future variants (they are built from `LoadFuture`s), or inline vs
  heap waiter storage (`Waiters::Empty | NonEmpty { first, extra }` makes
  `first = None, extra != []` unrepresentable in Rust and is covered by unit
  tests). Polls of a finished future panic and are not modeled.
- `WakerDrop.tla`: one batch, 3 futures, 3 top-level calls (3,958 distinct states, depth 19). Each
  waker owns at most one future. It ignores chunks, shared entries and the
  lock-free fast path (`BatchWaiters.tla`), and wakers that panic when woken
  or dropped.
- `ChunkedDispatch.tla`: 2 chunk groups (5 chunks: 2 in Group 0, 3 in Group 1;
  2,093 distinct states, depth 17), abstracting `CHUNK_GROUP_SIZE = 4`. It does
  not model panics inside user `Hash`/`Eq`/`Clone` during `scatter_chunk_group_into`
  or `extract_batch_values`.
- `BatchTable.tla`: `MaxId = 3` (abstracting `u32::MAX`) and `MaxOps = 5`
  (171 distinct states, depth 6). Does not model `Arc<Batch>` reference counts
  or cache entries pointing into `BatchTable` (covered by `KeyCache.tla` and
  `PendingQueue.tla`).
- `LoadManyFuture.tla`: 2 keys (80 distinct states, depth 8), abstracting the
  `Pending` variants into `single` and `multi` storage. One `hasWaiter` flag
  stands for every waiter the future holds; waiter registration details
  (including `Waker::clone` panics while a single-batch future parks in place)
  are covered by `BatchWaiters.tla`. Batch readiness is a free choice, so
  wakeups are not modeled.
- `WaveDispatch.tla`: abstracts `INLINE_JOIN_CAP = 4` to spill at `MaxWaves`
  (`MaxWaves = 3`, `MaxEmptyStalls = 1`, `MaxChainedKeys = 2`,
  `MaxLoopSteps = 4`: 871 distinct states, depth 27; also checked at
  `MaxWaves = 4`, `MaxEmptyStalls = 2`: 2,088 distinct states, depth 29).
  Per-batch key caching and waiter wakeups are covered by `KeyCache.tla`,
  `BatchWaiters.tla`, and `ChunkedDispatch.tla`.
- `PendingQueue.tla`: 2 keys (`Keys = {k1, k2}`), queue bound 3, `MaxOps = 4`
  (1,691 distinct states, depth 13; also checked at `MaxOps = 5`: 3,349
  distinct states, depth 14). Models all three `KeyIndex` modes and unwind /
  cached-error rollbacks under the mutex, abstracting post-dispatch in-flight
  resolution (covered by `KeyCache.tla`, `BatchWaiters.tla`, and
  `ChunkedDispatch.tla`) and assuming `K::hash()`/`K::eq()` do not double-panic
  while removing rolled-back keys during an active unwind.
- `RunDriver.tla`: `MaxWaves = 3`, `MaxEmptyStalls = 1`, `MaxFutStages = 2`,
  `MaxChainedKeys = 2`, `MaxLoopSteps = 4` (45,800 distinct states, depth 30).
  Abstracts `ActiveDispatches` inline-vs-spilled storage (covered by
  `WaveDispatch.tla`), per-batch key caching and waiter registration (covered
  by `KeyCache.tla` and `BatchWaiters.tla`), and multi-group chunk flushing
  (covered by `ChunkedDispatch.tla`). Assumes inner futures and batch loaders
  follow Rust's `Future::poll` waker contract when returning `Poll::Pending`.
