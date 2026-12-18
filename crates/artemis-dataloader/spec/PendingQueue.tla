---------------------------- MODULE PendingQueue ----------------------------
\* Model of LoaderState's explicit pending-queue state machine (`PendingQueue`
\* + `PendingTx` in `crates/artemis-dataloader/src/loader.rs`), governed by
\* `pending_queue_transition` in `crates/artemis-dataloader/src/lifecycle.rs`.
\*
\* `PendingQueueTransition(p, ev)` below is the exact 12-pair transition table
\* of `pending_queue_transition`, pinned across every
\* `(PendingQueuePhase, PendingQueueEvent)` pair by
\* `lifecycle::tests::pending_queue_transition_agrees_with_spec_on_every_pair`.
\*
\* Models:
\*   - All three `KeyIndex` modes (`cached`, `uncached_dedup`, `uncached_no_dedup`)
\*   - Single-key `load(k)` (both succeeding and panicking in `K::clone()` before
\*     mutating `PendingQueue`)
\*   - Multi-key `load_many` / `load_many_ordered` wrapped in `PendingTx`
\*     (atomic commit, unwind rollback via `RollbackToEmpty` / `RollbackKeepOpen`,
\*     and synchronous cached-error early-return rollback)
\*   - Per-key `clear(k)` and `clear_all()` (`MarkDups` on open queues)
\*   - `dispatch_once()` (`Drain` on `Empty` and `Open`)
\*   - `LoaderInner::drop()` (`LoaderDropped` on `Empty` and `Open`)
\*
\* Rerun: see crates/artemis-dataloader/spec/README.md.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Keys,       \* {k1, k2}
    MaxOps      \* model-only bound on top-level operations

VARIABLES
    mode,               \* "cached" | "uncached_dedup" | "uncached_no_dedup"
    phase,              \* PendingQueuePhase: "Empty" | "Open"
    pendingKeys,        \* Vec<K> inside PendingQueue::Open (<<>> when Empty)
    mayHaveDups,        \* bool inside PendingQueue::Open (FALSE when Empty)
    hasPending,         \* LoaderInner::has_pending AtomicBool
    index,              \* KeyIndex: [Keys -> {"none", "queued", "cached_err"}]
    batchTableLen,      \* count of batches in BatchTable (cached mode)
    txActive,           \* whether a PendingTx (load_many / load_many_ordered) is active
    txInitialLen,       \* PendingTx::initial_len
    txInitialDups,      \* PendingTx::initial_may_have_dups
    loaderDropped,      \* LoaderInner::drop executed
    invalidTransition,  \* witness: PendingQueueTransition returned ok = FALSE
    wedged,             \* witness: dispatch() skipped a non-empty queue
    cachedErrLeftMiss,  \* witness: cached-error rollback failed to restore queue len
    sawRollbackEmptyUnwind,   \* probe witness
    sawRollbackEmptyCachedErr,\* probe witness
    sawRollbackKeepOpen,      \* probe witness
    sawMarkDupsEviction,      \* probe witness
    sawLoaderDropOpen,        \* probe witness
    dispatchedCount,          \* probe witness
    ops                 \* model-only counter

vars == <<mode, phase, pendingKeys, mayHaveDups, hasPending, index,
          batchTableLen, txActive, txInitialLen, txInitialDups, loaderDropped,
          invalidTransition, wedged, cachedErrLeftMiss, sawRollbackEmptyUnwind,
          sawRollbackEmptyCachedErr, sawRollbackKeepOpen, sawMarkDupsEviction,
          sawLoaderDropOpen, dispatchedCount, ops>>

Range(seq) == {seq[i] : i \in 1..Len(seq)}
HasDups(seq) == \E i, j \in 1..Len(seq) : i < j /\ seq[i] = seq[j]

\* ---- The explicit transition table (src/lifecycle.rs::pending_queue_transition, 12 pairs) ----
PendingQueueTransition(p, ev) ==
    CASE (p = "Empty" /\ ev = "EnqueueKey") ->
            [ok |-> TRUE, next |-> "Open", fx |-> "OpenBatchAndSetHasPending"]
      [] (p = "Empty" /\ ev \in {"RollbackToEmpty", "MarkDups", "Drain", "LoaderDropped"}) ->
            [ok |-> TRUE, next |-> "Empty", fx |-> "Nothing"]
      [] (p = "Empty" /\ ev = "RollbackKeepOpen") ->
            [ok |-> FALSE, next |-> "Empty", fx |-> "Nothing"]
      [] (p = "Open" /\ ev = "EnqueueKey") ->
            [ok |-> TRUE, next |-> "Open", fx |-> "AppendToOpen"]
      [] (p = "Open" /\ ev = "RollbackToEmpty") ->
            [ok |-> TRUE, next |-> "Empty", fx |-> "CloseAndClearHasPending"]
      [] (p = "Open" /\ ev = "RollbackKeepOpen") ->
            [ok |-> TRUE, next |-> "Open", fx |-> "TruncateOpen"]
      [] (p = "Open" /\ ev = "MarkDups") ->
            [ok |-> TRUE, next |-> "Open", fx |-> "MarkMayHaveDups"]
      [] (p = "Open" /\ ev = "Drain") ->
            [ok |-> TRUE, next |-> "Empty", fx |-> "DrainAndClearHasPending"]
      [] (p = "Open" /\ ev = "LoaderDropped") ->
            [ok |-> TRUE, next |-> "Empty", fx |-> "AbortAndClearHasPending"]
      [] OTHER ->
            [ok |-> FALSE, next |-> p, fx |-> "Nothing"]

Init ==
    /\ mode \in {"cached", "uncached_dedup", "uncached_no_dedup"}
    /\ phase = "Empty"
    /\ pendingKeys = <<>>
    /\ mayHaveDups = FALSE
    /\ hasPending = FALSE
    /\ index = [k \in Keys |-> "none"]
    /\ batchTableLen = 0
    /\ txActive = FALSE
    /\ txInitialLen = 0
    /\ txInitialDups = FALSE
    /\ loaderDropped = FALSE
    /\ invalidTransition = FALSE
    /\ wedged = FALSE
    /\ cachedErrLeftMiss = FALSE
    /\ sawRollbackEmptyUnwind = FALSE
    /\ sawRollbackEmptyCachedErr = FALSE
    /\ sawRollbackKeepOpen = FALSE
    /\ sawMarkDupsEviction = FALSE
    /\ sawLoaderDropOpen = FALSE
    /\ dispatchedCount = 0
    /\ ops = 0

\* Environment setup in cached mode: a prior dispatched batch failed with
\* cache_errors = true, leaving a cached error entry for `k`.
SeedCachedErr(k) ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ mode = "cached"
    /\ index[k] = "none"
    /\ phase = "Empty"
    /\ index' = [index EXCEPT ![k] = "cached_err"]
    /\ batchTableLen' = batchTableLen + 1
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, phase, pendingKeys, mayHaveDups, hasPending,
                   txActive, txInitialLen, txInitialDups, loaderDropped,
                   invalidTransition, wedged, cachedErrLeftMiss,
                   sawRollbackEmptyUnwind, sawRollbackEmptyCachedErr,
                   sawRollbackKeepOpen, sawMarkDupsEviction,
                   sawLoaderDropOpen, dispatchedCount>>

\* Single-key `load(k)` succeeding (`enqueue_locked`).
LoadOk(k) ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ Len(pendingKeys) < 3 \* model-only bound
    /\ (mode = "uncached_no_dedup" \/ index[k] = "none")
    /\ LET tr == PendingQueueTransition(phase, "EnqueueKey") IN
       /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
       /\ phase' = tr.next
       /\ pendingKeys' = Append(pendingKeys, k)
       /\ hasPending' = IF tr.fx = "OpenBatchAndSetHasPending" THEN TRUE ELSE hasPending
       /\ mayHaveDups' = IF mode = "uncached_no_dedup" THEN TRUE ELSE mayHaveDups
       /\ batchTableLen' = IF mode = "cached" /\ tr.fx = "OpenBatchAndSetHasPending"
                           THEN batchTableLen + 1 ELSE batchTableLen
       /\ index' = IF mode \in {"cached", "uncached_dedup"}
                   THEN [index EXCEPT ![k] = "queued"]
                   ELSE index
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, txActive, txInitialLen, txInitialDups, loaderDropped,
                   wedged, cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawMarkDupsEviction, sawLoaderDropOpen, dispatchedCount>>

\* Single-key `load(k)` panicking in `K::clone()` (`enqueue_locked`):
\* clone runs BEFORE `PendingQueue::push_*`, so no state changes!
LoadClonePanic(k) ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ mode \in {"cached", "uncached_dedup"}
    /\ index[k] = "none"
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, phase, pendingKeys, mayHaveDups, hasPending, index,
                   batchTableLen, txActive, txInitialLen, txInitialDups,
                   loaderDropped, invalidTransition, wedged, cachedErrLeftMiss,
                   sawRollbackEmptyUnwind, sawRollbackEmptyCachedErr,
                   sawRollbackKeepOpen, sawMarkDupsEviction,
                   sawLoaderDropOpen, dispatchedCount>>

\* Begin a `PendingTx` (`load_many` / `load_many_ordered`).
BeginTx ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ txActive' = TRUE
    /\ txInitialLen' = Len(pendingKeys)
    /\ txInitialDups' = mayHaveDups
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, phase, pendingKeys, mayHaveDups, hasPending, index,
                   batchTableLen, loaderDropped, invalidTransition, wedged,
                   cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawMarkDupsEviction, sawLoaderDropOpen, dispatchedCount>>

\* Push one key inside an active `PendingTx` (after `K::clone()` and bucket
\* lookup succeed).
TxPushKey(k) ==
    /\ ~loaderDropped /\ txActive
    /\ Len(pendingKeys) < 3 \* model-only bound
    /\ (mode = "uncached_no_dedup" \/ index[k] = "none")
    /\ LET tr == PendingQueueTransition(phase, "EnqueueKey") IN
       /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
       /\ phase' = tr.next
       /\ pendingKeys' = Append(pendingKeys, k)
       /\ hasPending' = IF tr.fx = "OpenBatchAndSetHasPending" THEN TRUE ELSE hasPending
       /\ mayHaveDups' = IF mode = "uncached_no_dedup" THEN TRUE ELSE mayHaveDups
       /\ batchTableLen' = IF mode = "cached" /\ tr.fx = "OpenBatchAndSetHasPending"
                           THEN batchTableLen + 1 ELSE batchTableLen
       /\ index' = IF mode \in {"cached", "uncached_dedup"}
                   THEN [index EXCEPT ![k] = "queued"]
                   ELSE index
    /\ UNCHANGED <<mode, txActive, txInitialLen, txInitialDups, loaderDropped,
                   wedged, cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawMarkDupsEviction, sawLoaderDropOpen, dispatchedCount, ops>>

\* Commit the active `PendingTx` normally.
TxCommit ==
    /\ ~loaderDropped /\ txActive
    /\ txActive' = FALSE
    /\ txInitialLen' = 0
    /\ txInitialDups' = FALSE
    /\ UNCHANGED <<mode, phase, pendingKeys, mayHaveDups, hasPending, index,
                   batchTableLen, loaderDropped, invalidTransition, wedged,
                   cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawMarkDupsEviction, sawLoaderDropOpen, dispatchedCount, ops>>

\* Roll back an active `PendingTx` via `PendingTx::drop` (either due to a panic
\* in `iter.next()`/`K::clone()`/`Hash`/`Eq`/`V::clone()`, OR due to a
\* synchronous cached-error early return in `load_many_cached_warm` /
\* `load_many_ordered_cached_warm`).
TxRollback(reason) ==
    /\ ~loaderDropped /\ txActive
    /\ reason \in {"unwind", "cached_err"}
    /\ (reason = "cached_err" => (mode = "cached" /\ \E k \in Keys : index[k] = "cached_err"))
    /\ IF Len(pendingKeys) <= txInitialLen
       THEN \* Nothing was pushed during this Tx.
            /\ LET tr == IF txInitialLen = 0
                         THEN PendingQueueTransition(phase, "RollbackToEmpty")
                         ELSE [ok |-> TRUE, next |-> phase, fx |-> "Nothing"]
               IN
               /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
               /\ phase' = tr.next
            /\ txActive' = FALSE
            /\ txInitialLen' = 0
            /\ txInitialDups' = FALSE
            /\ UNCHANGED <<pendingKeys, mayHaveDups, hasPending, index,
                           batchTableLen, cachedErrLeftMiss,
                           sawRollbackEmptyUnwind, sawRollbackEmptyCachedErr,
                           sawRollbackKeepOpen>>
       ELSE \* Drain rolled-back slice `txInitialLen+1 .. Len(pendingKeys)`.
            /\ LET ev == IF txInitialLen = 0 THEN "RollbackToEmpty" ELSE "RollbackKeepOpen"
                   tr == PendingQueueTransition(phase, ev)
                   removedKeys == {pendingKeys[i] : i \in (txInitialLen + 1)..Len(pendingKeys)}
                   newKeys == SubSeq(pendingKeys, 1, txInitialLen)
               IN
               /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
               /\ phase' = tr.next
               /\ pendingKeys' = newKeys
               /\ index' = IF mode \in {"cached", "uncached_dedup"}
                           THEN [k \in Keys |-> IF k \in removedKeys THEN "none" ELSE index[k]]
                           ELSE index
               /\ hasPending' = IF tr.fx = "CloseAndClearHasPending" THEN FALSE ELSE hasPending
               /\ mayHaveDups' = IF tr.fx = "CloseAndClearHasPending" THEN FALSE
                                 ELSE IF tr.fx = "TruncateOpen" THEN txInitialDups
                                 ELSE mayHaveDups
               /\ batchTableLen' = IF mode = "cached" /\ tr.fx = "CloseAndClearHasPending"
                                   THEN batchTableLen - 1 ELSE batchTableLen
               /\ cachedErrLeftMiss' = (cachedErrLeftMiss \/
                                        (reason = "cached_err" /\ Len(newKeys) # txInitialLen))
               /\ sawRollbackEmptyUnwind' = (sawRollbackEmptyUnwind \/
                                             (tr.fx = "CloseAndClearHasPending" /\ reason = "unwind"))
               /\ sawRollbackEmptyCachedErr' = (sawRollbackEmptyCachedErr \/
                                                (tr.fx = "CloseAndClearHasPending" /\ reason = "cached_err"))
               /\ sawRollbackKeepOpen' = (sawRollbackKeepOpen \/ (tr.fx = "TruncateOpen"))
            /\ txActive' = FALSE
            /\ txInitialLen' = 0
            /\ txInitialDups' = FALSE
    /\ UNCHANGED <<mode, loaderDropped, wedged, sawMarkDupsEviction,
                   sawLoaderDropOpen, dispatchedCount, ops>>

\* `clear(k)` in cached mode on a queued key (`entry_evicted` -> `MarkDups`).
ClearQueuedKey(k) ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ mode = "cached"
    /\ index[k] = "queued"
    /\ LET tr == PendingQueueTransition(phase, "MarkDups") IN
       /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
       /\ phase' = tr.next
       /\ mayHaveDups' = IF tr.fx = "MarkMayHaveDups" THEN TRUE ELSE mayHaveDups
       /\ sawMarkDupsEviction' = (sawMarkDupsEviction \/ (tr.fx = "MarkMayHaveDups"))
    /\ index' = [index EXCEPT ![k] = "none"]
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, pendingKeys, hasPending, batchTableLen, txActive,
                   txInitialLen, txInitialDups, loaderDropped, wedged,
                   cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawLoaderDropOpen, dispatchedCount>>

\* `clear_all()`: calls `pending.mark_may_have_dups()` and clears cached entries.
ClearAll ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ LET tr == PendingQueueTransition(phase, "MarkDups") IN
       /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
       /\ phase' = tr.next
       /\ mayHaveDups' = IF tr.fx = "MarkMayHaveDups" THEN TRUE ELSE mayHaveDups
       /\ sawMarkDupsEviction' = (sawMarkDupsEviction \/
                                  (mode = "cached" /\ tr.fx = "MarkMayHaveDups"))
    /\ index' = IF mode = "cached" THEN [k \in Keys |-> "none"] ELSE index
    /\ batchTableLen' = IF mode = "cached"
                        THEN (IF phase = "Open" THEN 1 ELSE 0)
                        ELSE batchTableLen
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, pendingKeys, hasPending, txActive, txInitialLen,
                   txInitialDups, loaderDropped, wedged, cachedErrLeftMiss,
                   sawRollbackEmptyUnwind, sawRollbackEmptyCachedErr,
                   sawRollbackKeepOpen, sawLoaderDropOpen, dispatchedCount>>

\* `dispatch_once()`: fast-path checks `hasPending`, then `pending.drain(...)`.
Dispatch ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ IF ~hasPending
       THEN /\ wedged' = (wedged \/ pendingKeys # <<>>)
            /\ UNCHANGED <<phase, pendingKeys, mayHaveDups, hasPending, index,
                           invalidTransition, dispatchedCount>>
       ELSE /\ LET tr == PendingQueueTransition(phase, "Drain") IN
               /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
               /\ phase' = tr.next
               /\ IF tr.fx = "DrainAndClearHasPending"
                  THEN /\ pendingKeys' = <<>>
                       /\ mayHaveDups' = FALSE
                       /\ hasPending' = FALSE
                       /\ index' = IF mode = "uncached_dedup"
                                   THEN [k \in Keys |-> "none"]
                                   ELSE index
                       /\ dispatchedCount' = dispatchedCount + 1
                  ELSE UNCHANGED <<pendingKeys, mayHaveDups, hasPending, index,
                                   dispatchedCount>>
            /\ UNCHANGED wedged
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, batchTableLen, txActive, txInitialLen, txInitialDups,
                   loaderDropped, cachedErrLeftMiss, sawRollbackEmptyUnwind,
                   sawRollbackEmptyCachedErr, sawRollbackKeepOpen,
                   sawMarkDupsEviction, sawLoaderDropOpen>>

\* `LoaderInner::drop()`: tears down the pending queue via `LoaderDropped`.
LoaderDrop ==
    /\ ~loaderDropped /\ ~txActive
    /\ ops < MaxOps
    /\ LET tr == PendingQueueTransition(phase, "LoaderDropped") IN
       /\ invalidTransition' = (invalidTransition \/ ~tr.ok)
       /\ phase' = tr.next
       /\ IF tr.fx = "AbortAndClearHasPending"
          THEN /\ pendingKeys' = <<>>
               /\ mayHaveDups' = FALSE
               /\ hasPending' = FALSE
               /\ sawLoaderDropOpen' = TRUE
          ELSE /\ UNCHANGED <<pendingKeys, mayHaveDups, hasPending, sawLoaderDropOpen>>
    /\ loaderDropped' = TRUE
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, index, batchTableLen, txActive, txInitialLen,
                   txInitialDups, wedged, cachedErrLeftMiss,
                   sawRollbackEmptyUnwind, sawRollbackEmptyCachedErr,
                   sawRollbackKeepOpen, sawMarkDupsEviction, dispatchedCount>>

Terminated ==
    /\ (~txActive /\ (loaderDropped \/ ops = MaxOps))
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys : SeedCachedErr(k) \/ LoadOk(k) \/ LoadClonePanic(k)
                       \/ TxPushKey(k) \/ ClearQueuedKey(k)
    \/ BeginTx
    \/ TxCommit
    \/ \E r \in {"unwind", "cached_err"} : TxRollback(r)
    \/ ClearAll
    \/ Dispatch
    \/ LoaderDrop
    \/ Terminated

Fairness ==
    /\ WF_vars(TxCommit)
    /\ WF_vars(Dispatch)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
    /\ mode \in {"cached", "uncached_dedup", "uncached_no_dedup"}
    /\ phase \in {"Empty", "Open"}
    /\ mayHaveDups \in BOOLEAN
    /\ hasPending \in BOOLEAN
    /\ batchTableLen \in 0..(MaxOps + 4)
    /\ txActive \in BOOLEAN
    /\ txInitialLen \in 0..3
    /\ txInitialDups \in BOOLEAN
    /\ loaderDropped \in BOOLEAN
    /\ invalidTransition \in BOOLEAN
    /\ wedged \in BOOLEAN
    /\ cachedErrLeftMiss \in BOOLEAN
    /\ ops \in 0..MaxOps

NoInvalidTransition == ~invalidTransition

\* Core triple invariant: `PendingQueuePhase`, `pendingKeys`, `hasPending`, and
\* `mayHaveDups` ALWAYS agree (never empty-Open, never non-empty-Empty, never
\* stale `hasPending`).
TripleConsistent ==
    /\ (phase = "Empty") => (pendingKeys = <<>> /\ ~hasPending /\ ~mayHaveDups)
    /\ (phase = "Open")  => (pendingKeys # <<>> /\ hasPending)

\* dispatch() never skips a non-empty queue.
NeverWedged == ~wedged

\* Duplicate keys in `pendingKeys` are always covered by `mayHaveDups`.
DupFlagCoversDuplicates == HasDups(pendingKeys) => mayHaveDups

\* In `uncached_dedup` mode, `pending_index` matches `pendingKeys` with no
\* duplicates and no orphan entries.
UncachedDedupIndexExact ==
    (mode = "uncached_dedup" /\ ~loaderDropped) =>
        /\ ~HasDups(pendingKeys)
        /\ \A k \in Keys : (index[k] = "queued") <=> (k \in Range(pendingKeys))

\* BatchTable stays consistent with open cached batches.
BatchTableConsistent ==
    /\ (mode # "cached") => (batchTableLen = 0)
    /\ (mode = "cached" /\ phase = "Open") => (batchTableLen >= 1)

\* Synchronous cached-error early return never leaves misses queued.
CachedErrorNoPartialEnqueue == ~cachedErrLeftMiss

\* Liveness: every open transaction eventually finishes (commits or rolls back).
TxEventuallyCompletes == txActive ~> ~txActive

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; every probe MUST be violated)
ProbeRollbackKeepOpen        == ~sawRollbackKeepOpen
ProbeRollbackEmptyCachedErr  == ~sawRollbackEmptyCachedErr
ProbeRollbackEmptyUnwind     == ~sawRollbackEmptyUnwind
ProbeMarkDupsEviction        == ~sawMarkDupsEviction
ProbeLoaderDropOpen          == ~sawLoaderDropOpen
ProbeCachedDispatched        == ~(mode = "cached" /\ dispatchedCount > 0)
ProbeUncachedDedupDispatched == ~(mode = "uncached_dedup" /\ dispatchedCount > 0)
ProbeUncachedNoDedupDispatched == ~(mode = "uncached_no_dedup" /\ dispatchedCount > 0)
=============================================================================
