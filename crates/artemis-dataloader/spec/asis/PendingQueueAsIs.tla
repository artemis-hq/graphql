------------------------- MODULE PendingQueueAsIs -------------------------
\* As-is TLA+ model of LoaderState's pending-queue triple
\* (`pending_keys`, `pending_batch`, `has_pending`, `pending_may_have_dups`,
\* `index`) in `crates/artemis-dataloader/src/loader.rs` BEFORE making the
\* pending queue an explicit unwind-safe state machine.
\*
\* Models all three KeyIndex modes (`cached`, `uncached_dedup`,
\* `uncached_no_dedup`) with hostile user code: panics in `iter.next()`,
\* `K::clone()`, and `K::hash()`/`K::eq()` (recovered via
\* `PoisonError::into_inner`), plus cached-error early return in
\* `load_many_cached_warm` / `load_many_ordered_cached_warm`.
\*
\* Run:
\*   node <skill>/scripts/check.mjs \
\*     crates/artemis-dataloader/spec/asis/PendingQueueAsIs.tla
EXTENDS Naturals, Sequences

CONSTANTS
    Keys,       \* {k1, k2}
    MaxOps      \* model-only bound on caller / dispatch operations

VARIABLES
    mode,                   \* "cached" | "uncached_dedup" | "uncached_no_dedup"
    pendingKeys,            \* LoaderState::pending_keys (loader.rs:248)
    pendingBatch,           \* LoaderState::pending_batch.is_some() (loader.rs:249)
    hasPending,             \* LoaderInner::has_pending (loader.rs:384)
    mayHaveDups,            \* LoaderState::pending_may_have_dups (loader.rs:252)
    index,                  \* LoaderState::index (loader.rs:241): [Keys -> {"none","queued","cached_err"}]
    wedged,                 \* witness: dispatch() returned 0 while pendingKeys # <<>>
    cachedErrEnqueuedMiss,  \* witness: load_many([k_miss, k_err]) left k_miss queued
    dispatchedCount,        \* probe witness: count of non-empty dispatches
    ops                     \* model-only bound

vars == <<mode, pendingKeys, pendingBatch, hasPending, mayHaveDups, index,
          wedged, cachedErrEnqueuedMiss, dispatchedCount, ops>>

HasDups(seq) == \E i, j \in 1..Len(seq) : i < j /\ seq[i] = seq[j]

Init ==
    /\ mode \in {"cached", "uncached_dedup", "uncached_no_dedup"}
    /\ pendingKeys = <<>>
    /\ pendingBatch = FALSE
    /\ hasPending = FALSE
    /\ mayHaveDups = FALSE
    /\ index = [k \in Keys |-> "none"]
    /\ wedged = FALSE
    /\ cachedErrEnqueuedMiss = FALSE
    /\ dispatchedCount = 0
    /\ ops = 0

\* Environment setup in cached mode: a prior dispatched batch failed with
\* cache_errors = true, leaving a cached error entry for `k`.
SeedCachedErr(k) ==
    /\ ops < MaxOps
    /\ mode = "cached"
    /\ index[k] = "none"
    /\ pendingKeys = <<>>
    /\ index' = [index EXCEPT ![k] = "cached_err"]
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, pendingKeys, pendingBatch, hasPending, mayHaveDups,
                   wedged, cachedErrEnqueuedMiss, dispatchedCount>>

\* Normal `load(k)` succeeding (`enqueue_locked`, loader.rs:631-726).
\* Note: `ensure_*_batch` (loader.rs:329-379) ONLY sets `hasPending = TRUE`
\* when `pendingBatch` was previously FALSE!
LoadOk(k) ==
    /\ ops < MaxOps
    /\ Len(pendingKeys) < 3 \* model-only bound on queue length
    /\ IF mode \in {"cached", "uncached_dedup"}
       THEN /\ index[k] = "none"
            /\ IF ~pendingBatch
               THEN /\ pendingBatch' = TRUE
                    /\ hasPending' = TRUE
               ELSE UNCHANGED <<pendingBatch, hasPending>>
            /\ pendingKeys' = Append(pendingKeys, k)
            /\ index' = [index EXCEPT ![k] = "queued"]
            /\ UNCHANGED mayHaveDups
       ELSE \* KeyIndex::Uncached (loader.rs:714-724)
            /\ IF ~pendingBatch
               THEN /\ pendingBatch' = TRUE
                    /\ hasPending' = TRUE
               ELSE UNCHANGED <<pendingBatch, hasPending>>
            /\ mayHaveDups' = TRUE
            /\ pendingKeys' = Append(pendingKeys, k)
            /\ UNCHANGED index
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, wedged, cachedErrEnqueuedMiss, dispatchedCount>>

\* Bug #2: `enqueue_locked` (loader.rs:664-672, 699-704),
\* `load_many_cached_cold` (1249-1260), `load_many_uncached_dedup` (1467-1475),
\* `load_many_ordered_cached_cold` (1826-1836), `load_many_ordered_cached_warm`
\* (1927-1934): `ensure_*_batch` sets `pendingBatch = TRUE` and
\* `hasPending = TRUE` BEFORE `K::clone()` panics!
LoadClonePanicBeforePush(k) ==
    /\ ops < MaxOps
    /\ mode \in {"cached", "uncached_dedup"}
    /\ index[k] = "none"
    /\ IF ~pendingBatch
       THEN /\ pendingBatch' = TRUE
            /\ hasPending' = TRUE
       ELSE UNCHANGED <<pendingBatch, hasPending>>
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, pendingKeys, mayHaveDups, index, wedged,
                   cachedErrEnqueuedMiss, dispatchedCount>>

\* Bug #1: `load_many_uncached_no_dedup` (loader.rs:1544-1552) and
\* `load_many_ordered_uncached_no_dedup` (loader.rs:1995-2003):
\* pushes element 1 into `pending_keys` inside the loop, then `iter.next()` or
\* `K::clone()` panics on element 2 BEFORE `ensure_uncached_batch` runs after
\* the loop!
LoadManyNoDedupLoopPanic(k) ==
    /\ ops < MaxOps
    /\ mode = "uncached_no_dedup"
    /\ Len(pendingKeys) < 3
    /\ mayHaveDups' = TRUE
    /\ pendingKeys' = Append(pendingKeys, k)
    \* Unwinds before `ensure_uncached_batch` (line 1552 / 2003):
    \* `pendingBatch` and `hasPending` stay untouched!
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, pendingBatch, hasPending, index, wedged,
                   cachedErrEnqueuedMiss, dispatchedCount>>

\* Bug #2b / Dup-flag violation: `load_many_cached_warm_miss` (loader.rs:1310-1318),
\* `load_many_uncached_dedup` warm path (loader.rs:1500-1503), and
\* `load_many_ordered_cached_warm` (loader.rs:1927-1935):
\* pushes `key.clone()` into `pending_keys` BEFORE `cache.insert(key.clone(), ..)`
\* / `pending_index.insert(key.clone(), ..)`, which panics on the second clone
\* or Hash/Eq! Leaves `k` in `pendingKeys` with `index[k] = "none"` and
\* `mayHaveDups = FALSE`.
LoadManyWarmInsertPanic(k) ==
    /\ ops < MaxOps
    /\ mode \in {"cached", "uncached_dedup"}
    /\ index[k] = "none"
    /\ Len(pendingKeys) < 3
    /\ (mode = "cached" \/ pendingKeys # <<>>) \* warm path precondition for uncached_dedup
    /\ IF ~pendingBatch
       THEN /\ pendingBatch' = TRUE
            /\ hasPending' = TRUE
       ELSE UNCHANGED <<pendingBatch, hasPending>>
    /\ pendingKeys' = Append(pendingKeys, k)
    \* Second clone / map insert panics: `index` and `mayHaveDups` unchanged!
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, mayHaveDups, index, wedged, cachedErrEnqueuedMiss,
                   dispatchedCount>>

\* Bug #3: `load_many_cached_warm` (loader.rs:1381-1434) and
\* `load_many_ordered_cached_warm` (loader.rs:1898-1937) on `[kMiss, kErr]`:
\* enqueues `kMiss` (creating `pendingBatch` + `hasPending = TRUE` + inserting
\* into `cache`), then hits cached error `kErr` and returns `Ready(Err(err))`
\* without rolling back `kMiss`!
LoadManyCachedWarmHitsCachedErr(kMiss, kErr) ==
    /\ ops < MaxOps
    /\ mode = "cached"
    /\ kMiss # kErr
    /\ index[kMiss] = "none"
    /\ index[kErr] = "cached_err"
    /\ Len(pendingKeys) < 3
    /\ IF ~pendingBatch
       THEN /\ pendingBatch' = TRUE
            /\ hasPending' = TRUE
       ELSE UNCHANGED <<pendingBatch, hasPending>>
    /\ pendingKeys' = Append(pendingKeys, kMiss)
    /\ index' = [index EXCEPT ![kMiss] = "queued"]
    /\ cachedErrEnqueuedMiss' = TRUE
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, mayHaveDups, wedged, dispatchedCount>>

\* `dispatch_once` (loader.rs:1000-1041).
Dispatch ==
    /\ ops < MaxOps
    /\ IF ~hasPending
       THEN \* Fast path (loader.rs:923, 1001): returns 0 immediately!
            /\ wedged' = (wedged \/ pendingKeys # <<>>)
            /\ UNCHANGED <<pendingKeys, pendingBatch, hasPending, mayHaveDups,
                           index, dispatchedCount>>
       ELSE IF pendingKeys = <<>>
       THEN \* Empty queue path (loader.rs:1010-1013): clears hasPending,
            \* LEAVES pendingBatch STUCK as TRUE!
            /\ hasPending' = FALSE
            /\ UNCHANGED <<pendingKeys, pendingBatch, mayHaveDups, index,
                           wedged, dispatchedCount>>
       ELSE \* Normal drain (loader.rs:1014-1032)
            /\ pendingBatch \* expect("pending_batch must exist when pending_keys is non-empty")
            /\ pendingKeys' = <<>>
            /\ pendingBatch' = FALSE
            /\ hasPending' = FALSE
            /\ mayHaveDups' = FALSE
            /\ index' = IF mode = "uncached_dedup"
                        THEN [k \in Keys |-> "none"]
                        ELSE index
            /\ dispatchedCount' = dispatchedCount + 1
            /\ UNCHANGED wedged
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, cachedErrEnqueuedMiss>>

Terminated ==
    /\ ops = MaxOps
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys :
          \/ SeedCachedErr(k)
          \/ LoadOk(k)
          \/ LoadClonePanicBeforePush(k)
          \/ LoadManyNoDedupLoopPanic(k)
          \/ LoadManyWarmInsertPanic(k)
    \/ \E k1, k2 \in Keys : LoadManyCachedWarmHitsCachedErr(k1, k2)
    \/ Dispatch
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Intended safety invariants

TypeOK ==
    /\ mode \in {"cached", "uncached_dedup", "uncached_no_dedup"}
    /\ pendingBatch \in BOOLEAN
    /\ hasPending \in BOOLEAN
    /\ mayHaveDups \in BOOLEAN
    /\ wedged \in BOOLEAN
    /\ cachedErrEnqueuedMiss \in BOOLEAN
    /\ ops \in 0..MaxOps

\* PQ-1a: Non-empty pending_keys always has an open pending_batch.
PendingKeysImpliesBatch == pendingKeys # <<>> => pendingBatch

\* PQ-1b: Non-empty pending_keys always has has_pending = TRUE.
PendingKeysImpliesHasPending == pendingKeys # <<>> => hasPending

\* PQ-2a: An open pending_batch always has at least one queued key.
PendingBatchImpliesKeys == pendingBatch => pendingKeys # <<>>

\* PQ-2b: has_pending = TRUE always means pending_keys is non-empty.
HasPendingImpliesKeys == hasPending => pendingKeys # <<>>

\* PQ-2c: dispatch() must never return 0 when keys are queued.
NeverWedged == ~wedged

\* PQ-3: Duplicate keys in pending_keys are always covered by pending_may_have_dups.
DupFlagCoversDuplicates == HasDups(pendingKeys) => mayHaveDups

\* PQ-4: Immediate cached-error return in load_many(_ordered) must not enqueue misses.
CachedErrorNoPartialEnqueue == ~cachedErrEnqueuedMiss

-----------------------------------------------------------------------------
\* Reachability probes (each MUST be violated)
ProbeCachedDispatched        == ~(mode = "cached" /\ dispatchedCount > 0)
ProbeUncachedDedupDispatched == ~(mode = "uncached_dedup" /\ dispatchedCount > 0)
ProbeUncachedNoDedupDispatched == ~(mode = "uncached_no_dedup" /\ dispatchedCount > 0)
ProbeCachedErrSeeded         == ~\E k \in Keys : index[k] = "cached_err"
=============================================================================
