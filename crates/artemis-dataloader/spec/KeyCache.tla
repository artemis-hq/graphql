---------------------------- MODULE KeyCache -------------------------------
\* Model of the key / pending-queue / cache lifecycle of DataLoader with
\* `caching = true` (crates/artemis-dataloader/src/loader/{mod,state,enqueue}.rs).
\*
\* The per-key eviction rules are the explicit machine in src/lifecycle.rs:
\* NextPhase and EvictionEffects below are the table of its `transition`.
\* Everything else is the environment that drives it: the
\* queue, the dispatches in flight, and callers doing things in any order.
\* Slots are 1-based here and 0-based in the code.
\*
\* Rerun:  node <skill>/scripts/check.mjs crates/artemis-dataloader/spec/KeyCache.tla
\* (see spec/README.md for when).
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Keys,           \* two keys are enough to tell "same key" from "another key"
    MaxOps,         \* model-only bound on caller actions (load/prime/clear/...)
    MaxDispatches,  \* model-only bound on dispatch() calls
    CacheErrors     \* LoaderConfig::cache_errors

VARIABLES
    cache,        \* LoaderState::cache: per key Absent | Batch{batch_id, slot_idx} | ResolvedSome
    epoch,        \* LoaderState::cache_mutation_epoch
    pendingKeys,  \* LoaderState::pending_keys
    pending,      \* LoaderState::pending_batch (open = is_some, with id and epoch)
    mayHaveDups,  \* LoaderState::pending_may_have_dups
    hasPending,   \* LoaderInner::has_pending
    tableBase,    \* BatchTable::base_id
    tableCount,   \* BatchTable: first.is_some() + extra.len()
    inflight,     \* dispatch() calls between taking the queue and publishing the outcome
    done,         \* published Batch outcomes: per id, st = ok | failed | aborted, and values per slot
    ops,          \* model-only counter
    dispatches,   \* model-only counter
    path          \* model-only: which extraction path the last Ok resolution took

vars == <<cache, epoch, pendingKeys, pending, mayHaveDups, hasPending,
          tableBase, tableCount, inflight, done, ops, dispatches, path>>

Absent      == [t |-> "absent", b |-> 0, s |-> 0]
Primed      == [t |-> "primed", b |-> 0, s |-> 0]
Ref(b, s)   == [t |-> "batch", b |-> b, s |-> s]
Closed      == [open |-> FALSE, id |-> 0, epoch |-> 0]
Range(seq)  == {seq[i] : i \in 1..Len(seq)}
HasDups(seq) == \E i, j \in 1..Len(seq) : i < j /\ seq[i] = seq[j]

\* ---- The explicit machine (src/lifecycle.rs) ----
\* KeyPhase, derived from the cache entry: LoaderState::phase_of.
PhaseOf(k) ==
    IF cache[k].t = "absent" THEN "Absent"
    ELSE IF cache[k].t = "primed" THEN "Resolved"
    ELSE IF pending.open /\ pending.id = cache[k].b THEN "Queued"
    ELSE "Dispatched"

\* transition(phase, eviction).0
NextPhase(phase, eviction) ==
    IF eviction = "Clear" THEN "Absent" ELSE "Resolved"

\* transition(phase, eviction).1 -- depends on the phase only.
EvictionEffects(phase, eviction) ==
    CASE phase = "Absent"     -> [bumpEpoch |-> FALSE, markDups |-> FALSE]
      [] phase = "Resolved"   -> [bumpEpoch |-> FALSE, markDups |-> FALSE]
      [] phase = "Dispatched" -> [bumpEpoch |-> TRUE,  markDups |-> FALSE]
      [] phase = "Queued"     -> [bumpEpoch |-> TRUE,  markDups |-> TRUE]

\* LoaderState::entry_evicted: the only per-key writer of epoch and the dup flag.
Evict(k, eviction) ==
    LET fx == EvictionEffects(PhaseOf(k), eviction) IN
    /\ cache' = [cache EXCEPT ![k] =
                    IF NextPhase(PhaseOf(k), eviction) = "Absent" THEN Absent ELSE Primed]
    /\ epoch' = IF fx.bumpEpoch THEN epoch + 1 ELSE epoch
    /\ mayHaveDups' = IF fx.markDups THEN TRUE ELSE mayHaveDups

Init ==
    /\ cache = [k \in Keys |-> Absent]
    /\ epoch = 0
    /\ pendingKeys = <<>>
    /\ pending = Closed
    /\ mayHaveDups = FALSE
    /\ hasPending = FALSE
    /\ tableBase = 0
    /\ tableCount = 0
    /\ inflight = {}
    /\ done = {}
    /\ ops = 0
    /\ dispatches = 0
    /\ path = "none"

\* load(k) on a vacant key: enqueue_locked (load_many* do the
\* same per key under one lock). A hit on an existing entry writes no state, so
\* it is not an action here.
Load(k) ==
    /\ ops < MaxOps
    /\ cache[k] = Absent
    /\ LET id == IF pending.open THEN pending.id ELSE tableBase + tableCount IN
        /\ pending' = IF pending.open THEN pending
                      ELSE [open |-> TRUE, id |-> id, epoch |-> epoch]   \* init_cached_batch
        /\ tableCount' = IF pending.open THEN tableCount ELSE tableCount + 1
        /\ hasPending' = IF pending.open THEN hasPending ELSE TRUE
        /\ pendingKeys' = Append(pendingKeys, k)
        /\ cache' = [cache EXCEPT ![k] = Ref(id, Len(pendingKeys) + 1)]
    /\ ops' = ops + 1
    /\ UNCHANGED <<epoch, mayHaveDups, tableBase, inflight, done, dispatches, path>>

\* prime(k, v). Guard in the code: key not in cache.
Prime(k) ==
    /\ ops < MaxOps
    /\ cache[k] = Absent
    /\ cache' = [cache EXCEPT ![k] = Primed]
    /\ ops' = ops + 1
    /\ UNCHANGED <<epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, inflight, done, dispatches, path>>

\* prime_overwrite(k, v). No guard in the code.
PrimeOverwrite(k) ==
    /\ ops < MaxOps
    /\ cache[k] # Primed                       \* model-only: skip the no-op self-loop
    /\ Evict(k, "Overwrite")
    /\ ops' = ops + 1
    /\ UNCHANGED <<pendingKeys, pending, hasPending,
                   tableBase, tableCount, inflight, done, dispatches, path>>

\* clear(k).
Clear(k) ==
    /\ ops < MaxOps
    /\ cache[k] # Absent                       \* model-only: skip the no-op self-loop
    /\ Evict(k, "Clear")
    /\ ops' = ops + 1
    /\ UNCHANGED <<pendingKeys, pending, hasPending, tableBase, tableCount,
                   inflight, done, dispatches, path>>

\* clear_all(), with BatchTable::clear_keeping.
ClearAll ==
    /\ ops < MaxOps
    /\ LET nonEmpty == \E k \in Keys : cache[k] # Absent
           newEpoch == IF nonEmpty THEN epoch + 1 ELSE epoch
           newBase  == tableBase + tableCount IN
        /\ mayHaveDups' = IF pendingKeys # <<>> THEN TRUE ELSE mayHaveDups
        /\ epoch' = newEpoch
        /\ cache' = [k \in Keys |-> Absent]
        /\ tableBase' = newBase
        /\ tableCount' = IF pending.open THEN 1 ELSE 0
        /\ pending' = IF pending.open
                      THEN [open |-> TRUE, id |-> newBase, epoch |-> newEpoch]
                      ELSE pending
    /\ ops' = ops + 1
    /\ UNCHANGED <<pendingKeys, hasPending, inflight, done, dispatches, path>>

\* dispatch() up to the first await: takes the whole queue.
DispatchStart ==
    /\ dispatches < MaxDispatches
    /\ hasPending
    /\ pendingKeys # <<>>
    /\ pending.open
    /\ inflight' = inflight \cup {[id |-> pending.id, epoch |-> pending.epoch,
                                   keys |-> pendingKeys, dups |-> mayHaveDups,
                                   phase |-> "loading"]}
    /\ pendingKeys' = <<>>
    /\ pending' = Closed
    /\ hasPending' = FALSE
    /\ mayHaveDups' = FALSE
    /\ dispatches' = dispatches + 1
    /\ UNCHANGED <<cache, epoch, tableBase, tableCount, done, ops, path>>

\* dispatch() finding an empty queue behind a set flag.
DispatchEmpty ==
    /\ hasPending
    /\ pendingKeys = <<>>
    /\ hasPending' = FALSE
    /\ UNCHANGED <<cache, epoch, pendingKeys, pending, mayHaveDups, tableBase,
                   tableCount, inflight, done, ops, dispatches, path>>

\* The loader returned Ok with a value for every key it was asked for.
\* resolve_batch -> extract_batch_values.
ResolveOk(f) ==
    /\ f.phase = "loading"
    /\ LET fast == ~f.dups /\ epoch = f.epoch
           n    == Len(f.keys)
           res  == [i \in 1..n |->
                     IF fast
                     THEN IF \E k \in Range(f.keys) : cache[k] = Ref(f.id, i)
                          THEN "val" ELSE "none"
                     ELSE IF f.dups
                     THEN "val"                                    \* extract_values: map.get(key).cloned()
                     ELSE IF \E j \in 1..(i - 1) : f.keys[j] = f.keys[i]
                          THEN "none" ELSE "val"]                  \* extract_values: map.remove(key)
       IN /\ done' = done \cup {[id |-> f.id, keys |-> f.keys, st |-> "ok", res |-> res]}
          /\ path' = IF fast THEN "fast" ELSE "slow"
    /\ inflight' = inflight \ {f}
    /\ UNCHANGED <<cache, epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, ops, dispatches>>

\* remove_cache_entries: drop the entries that
\* still point at exactly this batch and slot.
Scrubbed(f) ==
    [k \in Keys |->
        IF \E i \in 1..Len(f.keys) : f.keys[i] = k /\ cache[k] = Ref(f.id, i)
        THEN Absent ELSE cache[k]]

\* The loader returned Err: first lock section.
ErrScrub(f) ==
    /\ f.phase = "loading"
    /\ cache' = IF CacheErrors THEN cache ELSE Scrubbed(f)
    /\ inflight' = (inflight \ {f}) \cup {[f EXCEPT !.phase = "failing"]}
    /\ UNCHANGED <<epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, done, ops, dispatches, path>>

\* ... then the outcome is published without the lock.
ErrPublish(f) ==
    /\ f.phase = "failing"
    /\ done' = done \cup {[id |-> f.id, keys |-> f.keys, st |-> "failed", res |-> <<>>]}
    /\ inflight' = inflight \ {f}
    /\ UNCHANGED <<cache, epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, ops, dispatches, path>>

\* dispatch() future dropped or loader panicked: DispatchGuard::drop,
\*. Scrub under the lock, then abort without it.
CancelScrub(f) ==
    /\ f.phase = "loading"
    /\ cache' = Scrubbed(f)
    /\ inflight' = (inflight \ {f}) \cup {[f EXCEPT !.phase = "aborting"]}
    /\ UNCHANGED <<epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, done, ops, dispatches, path>>

CancelPublish(f) ==
    /\ f.phase = "aborting"
    /\ done' = done \cup {[id |-> f.id, keys |-> f.keys, st |-> "aborted", res |-> <<>>]}
    /\ inflight' = inflight \ {f}
    /\ UNCHANGED <<cache, epoch, pendingKeys, pending, mayHaveDups, hasPending,
                   tableBase, tableCount, ops, dispatches, path>>

\* The caller is free to stop at any time; nothing here is a deadlock.
Idle == UNCHANGED vars

Next ==
    \/ \E k \in Keys : Load(k) \/ Prime(k) \/ PrimeOverwrite(k) \/ Clear(k)
    \/ ClearAll
    \/ DispatchStart
    \/ DispatchEmpty
    \/ \E f \in inflight :
          ResolveOk(f) \/ ErrScrub(f) \/ ErrPublish(f) \/ CancelScrub(f) \/ CancelPublish(f)
    \/ Idle

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Intended rules.

\* A waiter never sees Ok(None) for a key the loader returned a value for.
EverySlotGetsLoaderValue ==
    \A d \in done : d.st = "ok" =>
        \A i \in 1..Len(d.keys) : d.res[i] = "val"

\* The doc comment on pending_may_have_dups ().
DupFlagCoversDuplicates == HasDups(pendingKeys) => mayHaveDups

\* Queued keys are always visible to dispatch(): it returns 0 without looking
\* when has_pending is false ().
QueuedKeysAreDispatchable == pendingKeys # <<>> => hasPending

\* `expect("pending_batch must exist when pending_keys is non-empty")`.
QueueHasBatch == pendingKeys # <<>> => pending.open

\* BatchTable::get () never indexes outside the table.
CacheRefsInsideTable ==
    \A k \in Keys : cache[k].t = "batch" =>
        cache[k].b >= tableBase /\ cache[k].b < tableBase + tableCount

\* A Batch entry points at a slot that really holds that key.
CacheRefsOwnSlot ==
    \A k \in Keys : cache[k].t = "batch" =>
        \/ pending.open /\ pending.id = cache[k].b
             /\ cache[k].s \in 1..Len(pendingKeys) /\ pendingKeys[cache[k].s] = k
        \/ \E f \in inflight : f.id = cache[k].b
             /\ cache[k].s \in 1..Len(f.keys) /\ f.keys[cache[k].s] = k
        \/ \E d \in done : d.id = cache[k].b
             /\ cache[k].s \in 1..Len(d.keys) /\ d.keys[cache[k].s] = k

\* Reading an aborted slot panics; the cache must never hand one out
\* (it would panic inside load() while holding the loader lock).
CacheNeverPointsAtAborted ==
    \A k \in Keys : cache[k].t = "batch" =>
        ~\E d \in done : d.id = cache[k].b /\ d.st = "aborted"

\* "errors not cached by default".
ErrorsNotCachedUnlessAsked ==
    CacheErrors \/ \A k \in Keys : cache[k].t = "batch" =>
        ~\E d \in done : d.id = cache[k].b /\ d.st = "failed"

\* Batch ids are never reused.
BatchIdsUnique ==
    /\ \A f, g \in inflight : f.id = g.id => f = g
    /\ \A d, e \in done : d.id = e.id => d = e
    /\ \A f \in inflight : ~\E d \in done : d.id = f.id
    /\ pending.open => /\ ~\E f \in inflight : f.id = pending.id
                       /\ ~\E d \in done : d.id = pending.id

\* A primed value is only ever removed by the caller, never by a resolution.
PrimedSurvivesResolution ==
    [][\A k \in Keys :
          (cache[k] = Primed /\ ops' = ops) => cache'[k] = Primed]_vars

----------------------------------------------------------------------------
\* Reachability probes: each SHOULD be violated.
ProbeDuplicateQueued  == ~HasDups(pendingKeys)
ProbeFastPath         == path # "fast"
ProbeSlowPath         == path # "slow"
ProbeTwoInFlight      == Cardinality(inflight) < 2
ProbeFailed           == ~\E d \in done : d.st = "failed"
ProbeAborted          == ~\E d \in done : d.st = "aborted"
ProbeClearAllMidFlight == ~(tableBase > 0 /\ inflight # {})
ProbeQueuedOverwritten == ~\E k \in Keys : cache[k] = Primed /\ k \in Range(pendingKeys)
ProbeResolvedOk       == ~\E d \in done : d.st = "ok" /\ Len(d.keys) = 2 /\ d.keys[1] # d.keys[2]
=============================================================================
