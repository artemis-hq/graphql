# Model-checked lifecycles

Each lifecycle of `DataLoader` is one explicit state machine with one pure
transition function in `src/lifecycle.rs`, and a TLA+ model here that checks
it against every interleaving of its environment. A unit test in
`src/lifecycle.rs` pins each Rust function to the table in its spec, so change
both together.

| Spec | Machine(s) | Rust table | Pinned by |
| --- | --- | --- | --- |
| `KeyCache.tla` | a key's cache entry, the pending queue, dispatches in flight | `transition` (`NextPhase`, `EvictionEffects`) | `transition` in `src/lifecycle.rs` |
| `BatchWaiters.tla` | a batch from queued to settled; each future's entry in the batch's waiter list | `batch_transition` (`BatchNext`, `BatchFx`), `waiter_transition` (`WaiterNext`, `WaiterFx`) | `batch_transition`, `waiter_transition` in `src/lifecycle.rs` |
| `ChunkedDispatch.tla` | chunked `dispatch_chunked()` storage mode (`Unified` vs `Chunked` vs `Settled`) and prefix flush across chunk groups | `chunk_dispatch_transition` (`ChunkDispatchNext`, `ChunkDispatchFx`) | `chunk_dispatch_transition_agrees_with_the_model_on_every_pair` |
| `LoadManyFuture.tla` | single-enum lifecycle of `LoadManyFuture` (`LoadManyState`) and `LoadManyOrderedFuture` (`LoadManyOrderedState`), including cached errors and `aborted()` unwinds | single-enum state (`Ready`, pending variants, `Completed`) in `src/slot.rs` | regression tests in `tests/implicit_states.rs` |
| `WaveDispatch.tla` | chained / re-entrant wave-driver loop shared by `DataLoader::dispatch` (`LoaderWaves`) and `LoaderRegistry::dispatch_all` (`DispatchAllFuture` + `ActiveDispatches`) | `wave_transition` (`WaveTransition`) | `lifecycle::tests::wave_transition_agrees_with_spec_on_every_pair` |
| `PendingQueue.tla` | `LoaderState` pending queue (`PendingQueue::{Empty, Open}` + `PendingTx` rollback guard) across cached, uncached-dedup, and uncached-no-dedup modes and unwinds | `pending_queue_transition` (`PendingQueueTransition`) | `lifecycle::tests::pending_queue_transition_agrees_with_spec_on_every_pair` |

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

`asis/BatchWaitersAsIs.tla` is the model of the code before the batch / waiter
machines were made explicit, kept as evidence. It violates:

- `EveryFutureFinishes` (BW-1): dropping every `DataLoader` handle (or
  replacing a registered loader) with keys still queued left their futures
  pending forever, with nothing able to dispatch or wake them.
- `NoWakerRetainedAfterFinish` (BW-2): a single-batch `load_many` /
  `load_many_ordered` over a chunked dispatch that saw an error in one chunk
  returned `Err` but left its waker registered on a still-unresolved slot in
  another chunk; the batch kept the waker alive and woke the finished task
  when that chunk resolved.

`asis/BatchWaitersSharedParkAsIs.tla` is the model of commit `e747933` (after
waiter deduplication was added, before the panic-safety fix in `Waiter::park`).
It violates:

- `CountMatchesHolders`, `ParkedWaiterPresent`, and `EveryFutureFinishes`
  (BW-3): when re-parking on a shared entry (`count > 1`) with a new waker or
  chunk, `existing.count -= 1` ran before `insert_waiter`. If `insert_waiter`
  unwound (`Waker::clone` panic or id overflow), the future still held the old
  id with its count already decremented; its subsequent drop called
  `unregister` and decremented a second time, deleting the entry a sibling
  future still relied on so the sibling was never woken.
- `EntryChunkMatchesRegSlot`: when refreshing an unshared entry in place
  (`count == 1`), `existing.chunk_idx = chunk_idx` ran before
  `existing.waker.clone_from(waker)`, so an unwind in `clone_from` left the
  entry pointing at the new chunk while `SlotWaiter::slot` still held the old
  slot.

All three are reproduced by `tests/implicit_states.rs`.

`ChunkedDispatch.tla` covers `dispatch_chunked()`, `run_chunk_group()`, and
`poll_group_slots()` across two chunk groups (5 chunks: Group 0 = chunks 1..2,
Group 1 = chunks 3..5) with every combination of `Ok`, `Err`, `Pending`,
`Panic`, and cancellation. `asis/ChunkedDispatchAsIs.tla` is the model before
`chunk_dispatch_transition` and `ChunkDispatchStorage` were introduced; it
violates:

- `InitChunksAtMostOnce` (CD-1): passing `chunks_initialized: bool` by value
  into `run_chunk_group` caused `dispatch_chunked` to call `Batch::init_chunks`
  a second time after `poll_group_slots` already initialized per-chunk storage.
- `PrefixFlushedBeforeLaterChunkPublished` (CD-2): when Group 0 completed
  synchronously (`AllOk` in `unified`) and Group 1 hit `Err` or `Pending`,
  `poll_group_slots` published Group 1's earlier chunks to `Batch::chunked`
  while Group 0 remained unflushed in `unified`.
- `NoSucceededPrefixAbortedAfterLaterChunkPublished` (CD-3): if a subsequent
  chunk in Group 1 panicked inside `poll_group_slots`, `DispatchGuard::drop`
  aborted the unflushed Group 0 chunks even though Group 0 had succeeded and a
  later Group 1 chunk was already published.

`LoadManyFuture.tla` covers constructing and polling `LoadManyFuture` and
`LoadManyOrderedFuture` across cached hits, misses, cached errors, and
`FastOutcome::Aborted` unwinds. `asis/LoadManyFutureAsIs.tla` violates:

- `ImmediateErrorExclusive` (LM-1): storing `immediate_error: Option<E>`
  separately from `results`/`pending`/`state` retained cached values and
  `Arc<Batch>` references alongside an immediate cached error.
- `AbortedUnwindMarksCompleted` (LM-2): panicking via `aborted()` before
  transitioning to `Completed` left cached values and sibling pending wakers
  alive on caught unwinds and did not mark the future completed.

All five are reproduced by `tests/implicit_states.rs`.

`WaveDispatch.tla` covers the explicit wave-driver loop (`WavePhase`,
`WaveEvent`, `WaveAction`, `wave_transition` in `src/lifecycle.rs`) shared by
`DataLoader::dispatch` (`LoaderWaves` in `src/loader.rs`) and
`LoaderRegistry::dispatch_all` (`DispatchAllFuture` in `src/registry.rs` +
`ActiveDispatches` / `WavePass` in `src/join.rs`), including re-entrant and
chained wave spawning, inline-to-spilled promotion, empty (`Ready(0)`) waves
racing with progressing (`Ready(n > 0)`) waves, anti-spin `YieldAndWake`, and
caught panics during `poll_pass`. `WaveTransition(p, ev)` is pinned across all
21 `(WavePhase, WaveEvent)` pairs by
`lifecycle::tests::wave_transition_agrees_with_spec_on_every_pair`. 871
distinct states (depth 27) with `MaxWaves = 3`, `MaxEmptyStalls = 1`,
`MaxChainedKeys = 2`, `MaxLoopSteps = 4` (also checked at `MaxWaves = 4`,
`MaxEmptyStalls = 2`: 2,088 distinct states, depth 29); all 7 probes reached,
`EventuallyDone` holds. `asis/WaveDispatchAsIs.tla` (162 distinct states,
depth 8) models the old loops before the refactor, kept as evidence; it
violates:

- `NoSpuriousYieldAfterProgress` (WD-1): `loader.rs` and `registry.rs` declared
  `saw_empty_wave` outside `loop`, latching it across `any_progressed` passes
  so newly queued chained/re-entrant keys in Pass 2 spuriously yielded via
  `wake_by_ref()` instead of dispatching in the same poll. Reproduced by
  `tests/implicit_states.rs::wd1_loader_dispatch_does_not_spuriously_yield_after_mixed_empty_and_progress_pass`
  and `wd1_registry_dispatch_all_does_not_spuriously_yield_after_mixed_empty_and_progress_pass`.
  Fixed: `wave_transition` clears `AfterEmptyWave -> Polling` on
  `WaveEvent::PassProgressed`.
- `ActiveNeverEmpty` and `PanicLeavesCompletedAndDisposed` (WD-2):
  `ActiveDispatches::poll_pass` left `Inline`/`Spilled` empty until `finish()`
  ran, and on a caught panic left `Active` with sibling wave futures alive
  instead of dropping them during unwind and marking `Completed`. Reproduced by
  `join::tests::wd2_active_dispatches_caught_panic_transitions_to_completed_and_drops_siblings`.
  Fixed: `ActiveDispatches::poll_pass` replaces `self` with `Completed` before
  polling, returns `WavePass::AllDone(total)` directly when finished (removing
  `finish()`), and restores active storage only when at least one wave remains
  pending. `LoaderRegistry` storage was also unified into
  `RegistryStorage::{Small, Indexed}` (removing `indexed: bool` and
  `RegistryKey::Indexed`).

`PendingQueue.tla` covers the explicit `LoaderState::pending` state machine
(`PendingQueuePhase`, `PendingQueueEvent`, `PendingQueueEffect`,
`pending_queue_transition` in `src/lifecycle.rs`, and `PendingQueue::{Empty,
Open}` + `PendingTx` in `src/loader.rs`) across all three `KeyIndex` modes
(`Cached`, `UncachedDedup`, `Uncached`), panics in user `iter.next()` /
`K::clone()` / `K::hash()` / `K::eq()` recovered via `PoisonError::into_inner`,
synchronous cached-error early returns, `clear` / `clear_all` evictions,
`dispatch_once`, and `LoaderInner::drop`. `PendingQueueTransition(p, ev)` is
pinned across all 12 `(PendingQueuePhase, PendingQueueEvent)` pairs by
`lifecycle::tests::pending_queue_transition_agrees_with_spec_on_every_pair`.
1,691 distinct states (depth 13) with `Keys = {k1, k2}`, `MaxOps = 4` (also
checked at `MaxOps = 5`: 3,349 distinct states, depth 14); all 8 probes
reached, `TxEventuallyCompletes` holds. `asis/PendingQueueAsIs.tla` (492
distinct states, depth 5) models the old separate `pending_keys` /
`pending_batch` / `has_pending` / `pending_may_have_dups` fields before the
refactor, kept as evidence; it violates:

- `PendingKeysImpliesBatch` and `NeverWedged` (PQ-1):
  `load_many_uncached_no_dedup` and `load_many_ordered_uncached_no_dedup`
  pushed into `pending_keys` inside the `for key in iter` loop and called
  `ensure_uncached_batch` only after the loop, so an unwind on element >= 2
  left `pending_keys` non-empty with `pending_batch == None` and
  `has_pending == false`, leaking orphaned keys into the next batch.
  Reproduced by
  `tests/implicit_states.rs::pq1_uncached_no_dedup_load_many_and_ordered_unwind_leaves_no_orphans`.
- `PendingBatchImpliesKeys`, `PendingKeysImpliesHasPending`, and `NeverWedged`
  (PQ-2): `enqueue_locked`, `load_many_cached_cold`,
  `load_many_cached_warm_miss`, `load_many_uncached_dedup` (cold),
  `load_many_ordered_cached_cold`, and `load_many_ordered_cached_warm` called
  `ensure_*_batch` (setting `pending_batch = Some` and `has_pending = true`)
  before `K::clone()`. A panic on the first key's `clone()` left an empty
  `pending_batch` with `has_pending = true`; the next `dispatch_once` cleared
  `has_pending = false` without taking `pending_batch`, permanently wedging
  subsequent `load()` calls because `ensure_*_batch` only stored
  `has_pending = true` when `pending_batch` was `None`. Reproduced by
  `tests/implicit_states.rs::pq2_clone_panic_before_push_does_not_leave_stale_batch_or_wedge_loader`.
- `DupFlagCoversDuplicates` (PQ-3): `load_many_cached_warm_miss`,
  `load_many_uncached_dedup` (warm), and `load_many_ordered_cached_warm`
  pushed `key.clone()` to `pending_keys` before inserting into `cache` /
  `pending_index`, so a panic on the second `key.clone()` or `Hash`/`Eq` left
  the key in `pending_keys` absent from `index` with
  `pending_may_have_dups == false`; a subsequent `load(k)` queued a duplicate
  key and resolved to `Ok(None)`. Reproduced by
  `tests/implicit_states.rs::pq3_warm_miss_second_clone_panic_does_not_corrupt_dup_flag_or_return_none`.
- `CachedErrorNoPartialEnqueue` (PQ-4): `load_many_cached_warm` and
  `load_many_ordered_cached_warm` with `cache_errors = true` enqueued misses
  before encountering a cached error and returned `Ready(Err(err))` without
  rolling back those misses from `pending_keys`, `cache`, `batches`, and
  `has_pending`. Reproduced by
  `tests/implicit_states.rs::pq4_cached_error_early_return_rolls_back_earlier_misses`.

Fixed: replaced `pending_keys` / `pending_batch` / `pending_may_have_dups`
with `PendingQueue::{Empty, Open { batch, keys, may_have_dups }}` governed by
`pending_queue_transition`, cloned keys and claimed vacant map entries before
mutating `PendingQueue`, and wrapped `load_many` / `load_many_ordered` in the
zero-allocation RAII rollback guard `PendingTx` (backed by
`BatchTable::pop_last`).

## Run them

Needs Node only; the checker (`tla`, a TLC reimplementation) is fetched by `npx`.

```bash
npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/KeyCache.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/BatchWaiters.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/ChunkedDispatch.tla \
  | grep "is violated" | sort | uniq -c

npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/LoadManyFuture.tla \
  | grep "is violated" | sort | uniq -c

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-dataloader/spec/WaveDispatch.tla"

TLA_VERSION=0.0.11 node ~/.claude/skills/fix-implicit-states/scripts/check.mjs \
  "$PWD/crates/artemis-dataloader/spec/asis/WaveDispatchAsIs.tla"

node <skill>/scripts/check.mjs \
  "$PWD/crates/artemis-dataloader/spec/PendingQueue.tla"

node <skill>/scripts/check.mjs \
  "$PWD/crates/artemis-dataloader/spec/asis/PendingQueueAsIs.tla"
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
listed: each proves the model reaches that situation (all nine in
`KeyCache.cfg`, all fifteen in `BatchWaiters.cfg`, all seven in
`ChunkedDispatch.cfg`, all four in `LoadManyFuture.cfg`, all seven in
`WaveDispatch.cfg`, and all eight in `PendingQueue.cfg` must appear). Any
other name in the list is a bug in the code or in the model; drop the `grep` to
see its trace. `BatchWaiters.tla` also checks the temporal property
`EveryFutureFinishes`; a violation prints `Temporal properties were violated`.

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

`ChunkedDispatch.tla`:

- `chunk_dispatch_transition` in `src/lifecycle.rs` changes, or a phase, event,
  or effect is added;
- `dispatch_chunked`, `run_chunk_group`, `poll_group_slots`,
  `transition_to_chunked`, `flush_unified_prefix`, or `Batch::init_chunks`
  change.

`LoadManyFuture.tla`:

- `LoadManyState`, `LoadManyOrderedState`, `LoadFuture::poll_outcome`,
  `load_many_cached_warm`, `load_many_ordered_cached_cold`, or
  `load_many_ordered_cached_warm` change.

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
- `ChunkedDispatch.tla`: 2 chunk groups (5 chunks: 2 in Group 0, 3 in Group 1;
  1,211 distinct states, depth 13), abstracting `CHUNK_GROUP_SIZE = 4`. It does
  not model panics inside user `Hash`/`Eq`/`Clone` during `scatter_chunk_group_into`
  or `extract_batch_values`.
- `LoadManyFuture.tla`: 2 keys (19 distinct states, depth 4), abstracting the
  specific single-batch vs multi-batch storage variants into a single `Pending`
  state; waiter registration details are covered by `BatchWaiters.tla`.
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
