--------------------------- MODULE DocumentCacheTable ---------------------------
\* `DocumentCache` explicit state machines (`crates/artemis-core/src/cache.rs`):
\*
\* Mode `"Table"` — one shard of `DocumentCache` (`ShardState` + `CacheStorage`):
\* - Cache-level pre-shard gate `CacheGate(mode, fit)` (mirrors
\*   `cache_insert_gate`, 4 pairs).
\* - Explicit shard insert/update admission state machine
\*   `InsertTransition(p, ev)` (mirrors `insert_transition`, 60 pairs).
\* - Flat open-addressing linear-probing table that is also the CLOCK ring,
\*   resized by `ensure_capacity_for_one_more`, with cluster repair after
\*   removal (`repair_after_clear`), single- and multi-victim CLOCK eviction
\*   (`evict_for_admission`, excluding an already-resident key during a
\*   weight-increasing update so it is never destroyed on rejection or evicted
\*   as its own victim), and in-place resident updates.
\*
\* Mode `"StatsObserver"` — concurrent shard write-guard publication, lock-free
\* `DocumentCache::stats()` reader, and out-of-lock `DocumentCacheObserver`
\* notification lifecycle (`ShardWriteGuard::commit_insert`, `sync_occupancy`,
\* `DocumentCache::stats`, `notify_insert`, `InsertNotifyGuard`):
\* - Explicit two-step `on_evict` -> `on_insert` guard state machine
\*   `NotifyTransition(p, ev)` (mirrors `notify_transition`, 16 pairs).
\* - Counters (`insertions`, `evictions`, `rejected_*`) are published inside
\*   `ShardWriteGuard::commit_insert` BEFORE `sync_occupancy` publishes `bytes`
\*   then `len` (`Release`) and releases the shard write lock.
\* - `DocumentCache::stats()` reads strictly lock-free (`len` -> `bytes` ->
\*   `evictions` with `Acquire`, then `insertions`).
\* - Observer callbacks run strictly outside all shard locks; if `on_evict`
\*   panics, `InsertNotifyGuard::drop` still delivers `on_insert` under
\*   `catch_unwind` so observer insertion metrics stay aligned without risking
\*   a double-panic abort.
EXTENDS Integers, Sequences, FiniteSets

\* Up to four documents whose hashes collide at every table size the model
\* reaches (homes mod 4 and mod 8: 0, 0, 1, 7), so a key can sit past two
\* holes of one multi-victim eviction.
Hash == <<0, 8, 1, 7>>

CONSTANTS
    NKeys,       \* number of documents (<= 4)
    Weights,     \* possible positive source byte lengths of an insert
    MaxEntries,  \* `ShardState::max_entries`
    MaxBytes,    \* `ShardState::max_bytes`
    MaxFreq,     \* saturating frequency (15 in the code)
    MaxStatsOps  \* model-only bound on ops in StatsObserver mode (2)

Modes == {"Table", "StatsObserver"}
None == 0
Keys == 1..NKeys
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
RECURSIVE Pow2AtLeast(_, _)
Pow2AtLeast(n, p) == IF p >= n THEN p ELSE Pow2AtLeast(n, 2 * p)
\* `max_entries.saturating_mul(2).next_power_of_two().max(2)`
MaxCap == Max(Pow2AtLeast(MaxEntries * 2, 1), 2)
Idx == 0..(MaxCap - 1)

VARIABLES
    mode,
    \* --- Table mode variables ---
    cap,                  \* slots.len() (0 or a power of two)
    slots,                \* [Idx -> Keys \cup {None}] (only 0..cap-1 used)
    weight,               \* [Keys -> Nat]: weight of the resident entry of each key
    visited,              \* [Keys -> BOOLEAN]: CLOCK visited bit (meta)
    freq,                 \* [Keys -> 0..MaxFreq]: frequency (meta)
    len,
    bytes,
    hand,                 \* clock_hand
    last,                 \* the last operation's outcome, for probes
    invalidTransition,    \* TRUE if CacheGate/InsertTransition/NotifyTransition hit invalid
    residentLostOnReject, \* TRUE if a rejected insert destroyed/altered a resident entry
    silentDropOnReject,   \* TRUE if a rejected insert silently changed len/bytes
    badDisabledStat,      \* TRUE if a disabled-cache insert reported the wrong stat bucket
    \* --- StatsObserver mode variables ---
    soOps,                \* model-only bound counter (0..MaxStatsOps)
    lockHeld,             \* shard.inner write lock held
    tableLen,             \* ShardState::len (0..1)
    tableBytes,           \* ShardState::bytes (0..2)
    trueIns,              \* committed insertions in ShardState
    trueEvict,            \* committed evictions in ShardState
    trueRejAdmit,         \* committed admission rejections in ShardState
    pubLen,               \* shard.len atomic mirror
    pubBytes,             \* shard.bytes atomic mirror
    pubIns,               \* shard.insertions atomic counter
    pubEvict,             \* shard.evictions atomic counter
    pubRejAdmit,          \* shard.rejected_by_admission atomic counter
    wStep,                \* writer publication & notification step
    wKind,                \* "none" | "cold" | "evict" | "reject"
    notifyPhase,          \* NotifyPhase for InsertNotifyGuard
    rStep,                \* concurrent lock-free stats() reader step
    rLen,
    rBytes,
    rEvict,
    rIns,
    obsIns,
    obsEvict,
    obsRejAdmit,
    evictPanicked,
    insertPanicked,
    secondaryPanicCaught,
    callbackUnderLock,
    aborted

tableVars == <<cap, slots, weight, visited, freq, len, bytes, hand, last,
               residentLostOnReject, silentDropOnReject, badDisabledStat>>

soVars == <<soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
            pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
            wStep, wKind, notifyPhase, rStep, rLen, rBytes, rEvict, rIns,
            obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
            secondaryPanicCaught, callbackUnderLock, aborted>>

vars == <<mode, invalidTransition,
          cap, slots, weight, visited, freq, len, bytes, hand, last,
          residentLostOnReject, silentDropOnReject, badDisabledStat,
          soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
          pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
          wStep, wKind, notifyPhase, rStep, rLen, rBytes, rEvict, rIns,
          obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
          secondaryPanicCaught, callbackUnderLock, aborted>>

\* Exact 4-row transition table of `cache_insert_gate` (src/cache.rs).
CacheGate(m, fit) ==
    IF fit = "exceeds_limit" THEN "reject_too_large"
    ELSE IF m = "disabled" THEN "reject_by_admission"
    ELSE "proceed_to_shard"

\* Exact 60-pair transition table of `insert_transition` (src/cache.rs).
InsertTransition(p, ev) ==
    CASE p = "evaluating" /\ ev = "exceeds_max_bytes" ->
            [phase |-> "done", action |-> "reject_too_large"]
      [] p = "evaluating" /\ ev = "zero_entry_cap" ->
            [phase |-> "done", action |-> "reject_by_admission"]
      [] p = "evaluating" /\ ev = "resident_fits_in_place" ->
            [phase |-> "done", action |-> "update_in_place"]
      [] p = "evaluating" /\ ev = "absent_fits_cold" ->
            [phase |-> "done", action |-> "admit_cold"]
      [] p = "evaluating" /\ ev = "absent_needs_eviction" ->
            [phase |-> "checking_admission_absent", action |-> "consult_filter"]
      [] p = "evaluating" /\ ev = "resident_needs_eviction" ->
            [phase |-> "checking_admission_resident", action |-> "consult_filter"]
      [] p = "checking_admission_absent" /\ ev = "candidate_one_shot" ->
            [phase |-> "done", action |-> "reject_by_admission"]
      [] p = "checking_admission_absent" /\ ev = "candidate_eligible" ->
            [phase |-> "sweeping_absent", action |-> "sweep_all"]
      [] p = "checking_admission_resident" /\ ev = "candidate_one_shot" ->
            [phase |-> "done", action |-> "reject_by_admission"]
      [] p = "checking_admission_resident" /\ ev = "candidate_eligible" ->
            [phase |-> "sweeping_resident", action |-> "sweep_excluding_resident"]
      [] p = "sweeping_absent" /\ ev = "sweep_failed" ->
            [phase |-> "done", action |-> "reject_by_admission"]
      [] p = "sweeping_absent" /\ ev = "sweep_succeeded" ->
            [phase |-> "done", action |-> "store_new_after_evict"]
      [] p = "sweeping_resident" /\ ev = "sweep_failed" ->
            [phase |-> "done", action |-> "reject_by_admission"]
      [] p = "sweeping_resident" /\ ev = "sweep_succeeded" ->
            [phase |-> "done", action |-> "update_resident_after_evict"]
      [] OTHER ->
            [phase |-> "done", action |-> "invalid"]

\* Exact 16-pair transition table of `notify_transition` (src/cache.rs).
NotifyTransition(p, ev) ==
    CASE p = "pending_evict" /\ ev = "evict_completed" ->
            [phase |-> "pending_insert", action |-> "call_insert"]
      [] p = "pending_evict" /\ ev = "evict_panicked" ->
            [phase |-> "unwinding_insert", action |-> "call_insert_catching_panic"]
      [] p = "pending_insert" /\ ev = "insert_completed" ->
            [phase |-> "done", action |-> "finish_ok"]
      [] p = "pending_insert" /\ ev = "insert_panicked" ->
            [phase |-> "done", action |-> "propagate_panic"]
      [] p = "unwinding_insert" /\ ev \in {"insert_completed", "insert_panicked"} ->
            [phase |-> "done", action |-> "resume_evict_panic"]
      [] OTHER ->
            [phase |-> "done", action |-> "invalid"]

Home(k, c) == Hash[k] % c

\* Probing: index of `k`, -1 when an empty slot ends the cluster, -2 when the
\* probe wraps the whole table without an empty slot (no termination).
RECURSIVE Scan(_, _, _, _, _)
Scan(s, c, k, i, n) ==
    IF n = 0 THEN -2
    ELSE IF s[i] = None THEN -1
    ELSE IF s[i] = k THEN i
    ELSE Scan(s, c, k, (i + 1) % c, n - 1)
Find(s, c, k) == IF c = 0 THEN -1 ELSE Scan(s, c, k, Home(k, c), c)

RECURSIVE FirstEmpty(_, _, _, _)
FirstEmpty(s, c, i, n) ==
    IF n = 0 \/ s[i] = None THEN i ELSE FirstEmpty(s, c, (i + 1) % c, n - 1)
\* place_entry
Place(s, c, k) == [s EXCEPT ![FirstEmpty(s, c, Home(k, c), c)] = k]

\* repair_after_clear(hole)
RECURSIVE Walk(_, _, _, _)
Walk(s, c, j, n) ==
    IF n = 0 \/ s[j] = None THEN s
    ELSE Walk(Place([s EXCEPT ![j] = None], c, s[j]), c, (j + 1) % c, n - 1)
Repair(s, c, hole) == Walk(s, c, (hole + 1) % c, c)

RECURSIVE RepairAll(_, _, _)
RepairAll(s, c, holes) ==
    IF holes = <<>> THEN s ELSE RepairAll(Repair(s, c, Head(holes)), c, Tail(holes))

Resident(s, c) == {s[i] : i \in {j \in Idx : j < c /\ s[j] # None}}

\* ensure_capacity_for_one_more: rehash in old slot order, hand reset.
RECURSIVE Rehash(_, _, _, _)
Rehash(old, oc, s, c) ==
    IF oc = 0 THEN s
    ELSE LET i == oc - 1
             rest == Rehash(old, i, s, c)
         IN IF old[i] = None THEN rest ELSE Place(rest, c, old[i])

EmptyTable == [i \in Idx |-> None]

Grown(c, n) ==
    IF (n + 1) * 2 <= c THEN c
    ELSE IF c = 0 THEN Min(4, MaxCap) ELSE Min(c * 2, MaxCap)

\* The CLOCK sweep of `evict_for_admission` (src/cache.rs).
RECURSIVE Sweep(_, _, _, _, _, _, _, _, _, _)
Sweep(st, s, c, n, b, fr, w, cf, excludedIdx, excludedW) ==
    LET lenOk == IF excludedIdx >= 0
                 THEN n - st.count <= MaxEntries
                 ELSE n - st.count < MaxEntries
        bytesOk == b - excludedW - st.freed + w <= MaxBytes
    IN IF st.steps = 0 \/ (lenOk /\ bytesOk)
       THEN st
       ELSE LET idx == st.hand
                st1 == [st EXCEPT !.hand = (idx + 1) % c, !.steps = @ - 1]
            IN IF idx = excludedIdx \/ s[idx] = None
               THEN Sweep(st1, s, c, n, b, fr, w, cf, excludedIdx, excludedW)
               ELSE LET k == s[idx] IN
                    IF st.vis[k]
                    THEN Sweep([st1 EXCEPT !.vis[k] = FALSE], s, c, n, b, fr, w, cf, excludedIdx, excludedW)
                    ELSE IF cf > fr[k] /\ ~(\E v \in 1..Len(st.victims) : st.victims[v] = idx)
                         THEN Sweep([st1 EXCEPT !.victims = Append(@, idx),
                                                !.count = @ + 1,
                                                !.freed = @ + weight[k]],
                                    s, c, n, b, fr, w, cf, excludedIdx, excludedW)
                         ELSE Sweep(st1, s, c, n, b, fr, w, cf, excludedIdx, excludedW)

TypeOK ==
    /\ mode \in Modes
    /\ invalidTransition \in BOOLEAN
    /\ cap \in {0} \cup {Pow2AtLeast(4, 1), Pow2AtLeast(8, 1), MaxCap}
    /\ slots \in [Idx -> Keys \cup {None}]
    /\ len \in 0..MaxCap
    /\ hand \in Idx
    /\ residentLostOnReject \in BOOLEAN
    /\ silentDropOnReject \in BOOLEAN
    /\ badDisabledStat \in BOOLEAN
    /\ soOps \in 0..MaxStatsOps
    /\ lockHeld \in BOOLEAN
    /\ tableLen \in 0..1
    /\ tableBytes \in 0..2
    /\ trueIns \in 0..MaxStatsOps
    /\ trueEvict \in 0..MaxStatsOps
    /\ trueRejAdmit \in 0..MaxStatsOps
    /\ pubLen \in 0..1
    /\ pubBytes \in 0..2
    /\ pubIns \in 0..MaxStatsOps
    /\ pubEvict \in 0..MaxStatsOps
    /\ pubRejAdmit \in 0..MaxStatsOps
    /\ wStep \in {"idle", "pub_ins", "pub_evict", "pub_rej", "sync_bytes", "sync_len",
                  "notify_evict", "notify_insert", "notify_insert_unwind", "notify_rej", "unwound"}
    /\ wKind \in {"none", "cold", "evict", "reject"}
    /\ notifyPhase \in {"pending_evict", "pending_insert", "unwinding_insert", "done"}
    /\ rStep \in {"idle", "read_len", "read_bytes", "read_evict", "done"}
    /\ rLen \in 0..1
    /\ rBytes \in 0..2
    /\ rEvict \in 0..MaxStatsOps
    /\ rIns \in 0..MaxStatsOps
    /\ obsIns \in 0..MaxStatsOps
    /\ obsEvict \in 0..MaxStatsOps
    /\ obsRejAdmit \in 0..MaxStatsOps
    /\ evictPanicked \in BOOLEAN
    /\ insertPanicked \in BOOLEAN
    /\ secondaryPanicCaught \in BOOLEAN
    /\ callbackUnderLock \in BOOLEAN
    /\ aborted \in BOOLEAN

Init ==
    /\ mode \in Modes
    /\ invalidTransition = FALSE
    /\ cap = 0
    /\ slots = EmptyTable
    /\ weight = [k \in Keys |-> 0]
    /\ visited = [k \in Keys |-> FALSE]
    /\ freq = [k \in Keys |-> 0]
    /\ len = 0
    /\ bytes = 0
    /\ hand = 0
    /\ last = "none"
    /\ residentLostOnReject = FALSE
    /\ silentDropOnReject = FALSE
    /\ badDisabledStat = FALSE
    /\ soOps = 0
    /\ lockHeld = FALSE
    /\ tableLen = 0
    /\ tableBytes = 0
    /\ trueIns = 0
    /\ trueEvict = 0
    /\ trueRejAdmit = 0
    /\ pubLen = 0
    /\ pubBytes = 0
    /\ pubIns = 0
    /\ pubEvict = 0
    /\ pubRejAdmit = 0
    /\ wStep = "idle"
    /\ wKind = "none"
    /\ notifyPhase = "done"
    /\ rStep = "idle"
    /\ rLen = 0
    /\ rBytes = 0
    /\ rEvict = 0
    /\ rIns = 0
    /\ obsIns = 0
    /\ obsEvict = 0
    /\ obsRejAdmit = 0
    /\ evictPanicked = FALSE
    /\ insertPanicked = FALSE
    /\ secondaryPanicCaught = FALSE
    /\ callbackUnderLock = FALSE
    /\ aborted = FALSE

\* ===========================================================================
\* Mode "Table": shard table + CacheGate + InsertTransition
\* ===========================================================================

StoreNew(s, c, k, w, f, n, b, h, vis, fr, outcome) ==
    LET nc == Grown(c, n)
        s1 == IF nc = c THEN s ELSE Rehash(s, c, EmptyTable, nc)
    IN /\ cap' = nc
       /\ slots' = Place(s1, nc, k)
       /\ len' = n + 1
       /\ bytes' = b + w
       /\ weight' = [weight EXCEPT ![k] = w]
       /\ visited' = [vis EXCEPT ![k] = TRUE]
       /\ freq' = [fr EXCEPT ![k] = Max(1, Min(f, MaxFreq))]
       /\ hand' = IF nc = c THEN h ELSE 0
       /\ last' = outcome
       /\ UNCHANGED <<mode, invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>

Insert(k, w, cf, aged) ==
    /\ mode = "Table"
    /\ LET resIdx == Find(slots, cap, k)
           isRes == resIdx >= 0
           oldW == IF isRes THEN weight[k] ELSE 0
           evalEv ==
               IF w > MaxBytes THEN "exceeds_max_bytes"
               ELSE IF MaxEntries = 0 THEN "zero_entry_cap"
               ELSE IF isRes THEN
                   IF bytes - oldW + w <= MaxBytes
                   THEN "resident_fits_in_place"
                   ELSE "resident_needs_eviction"
               ELSE IF len < MaxEntries /\ bytes + w <= MaxBytes
                   THEN "absent_fits_cold"
                   ELSE "absent_needs_eviction"
           t1 == InsertTransition("evaluating", evalEv)
       IN CASE t1.action = "reject_too_large" ->
               /\ last' = "rejected_too_large"
               /\ invalidTransition' = invalidTransition
               /\ UNCHANGED <<mode, cap, slots, weight, visited, freq, len, bytes, hand, badDisabledStat, soVars>>
               /\ residentLostOnReject' = (residentLostOnReject \/ (isRes /\ (Find(slots', cap', k) < 0 \/ weight'[k] # oldW)))
               /\ silentDropOnReject' = (silentDropOnReject \/ len' # len \/ bytes' # bytes)
          [] t1.action = "reject_by_admission" ->
               /\ last' = "rejected_zero_cap"
               /\ UNCHANGED <<mode, cap, slots, weight, visited, freq, len, bytes, hand,
                              invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>
          [] t1.action = "update_in_place" ->
               /\ bytes' = bytes - oldW + w
               /\ weight' = [weight EXCEPT ![k] = w]
               /\ visited' = [visited EXCEPT ![k] = TRUE]
               /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
               /\ last' = "updated"
               /\ UNCHANGED <<mode, cap, slots, len, hand,
                              invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>
          [] t1.action = "admit_cold" ->
               StoreNew(slots, cap, k, w, 1, len, bytes, hand, visited, freq, "admitted_cold")
          [] t1.action = "consult_filter" ->
               LET fr == IF aged
                         THEN [x \in Keys |-> IF x \in Resident(slots, cap)
                                              THEN Max(1, freq[x] \div 2) ELSE freq[x]]
                         ELSE freq
                   effFreq == IF isRes THEN Max(cf, fr[k]) ELSE cf
                   admitEv == IF effFreq <= 1 THEN "candidate_one_shot" ELSE "candidate_eligible"
                   t2 == InsertTransition(t1.phase, admitEv)
               IN IF t2.action = "reject_by_admission"
                  THEN /\ freq' = fr
                       /\ last' = IF isRes THEN "rejected_res_one_shot" ELSE "rejected_abs_one_shot"
                       /\ UNCHANGED <<mode, cap, slots, weight, visited, len, bytes, hand,
                                      invalidTransition, badDisabledStat, soVars>>
                       /\ residentLostOnReject' =
                              (residentLostOnReject \/ (isRes /\ (Find(slots', cap', k) < 0 \/ weight'[k] # oldW)))
                       /\ silentDropOnReject' = (silentDropOnReject \/ len' # len \/ bytes' # bytes)
                  ELSE IF t2.action \in {"sweep_all", "sweep_excluding_resident"}
                  THEN LET exclIdx == IF t2.action = "sweep_excluding_resident" THEN resIdx ELSE -1
                           exclW == IF t2.action = "sweep_excluding_resident" THEN oldW ELSE 0
                           st == Sweep([hand |-> hand % Max(cap, 1), steps |-> 2 * cap,
                                        vis |-> visited, victims |-> <<>>, count |-> 0, freed |-> 0],
                                       slots, cap, len, bytes, fr, w, effFreq, exclIdx, exclW)
                           lenOk == IF exclIdx >= 0
                                    THEN len - st.count <= MaxEntries
                                    ELSE len - st.count < MaxEntries
                           bytesOk == bytes - exclW - st.freed + w <= MaxBytes
                           sweepEv == IF lenOk /\ bytesOk THEN "sweep_succeeded" ELSE "sweep_failed"
                           t3 == InsertTransition(t2.phase, sweepEv)
                       IN CASE t3.action = "reject_by_admission" ->
                               /\ freq' = fr
                               /\ visited' = st.vis
                               /\ hand' = st.hand
                               /\ last' = IF isRes THEN "rejected_res_cold" ELSE "rejected_abs_cold"
                               /\ UNCHANGED <<mode, cap, slots, weight, len, bytes,
                                              invalidTransition, badDisabledStat, soVars>>
                               /\ residentLostOnReject' =
                                      (residentLostOnReject \/ (isRes /\ (Find(slots', cap', k) < 0 \/ weight'[k] # oldW)))
                               /\ silentDropOnReject' = (silentDropOnReject \/ len' # len \/ bytes' # bytes)
                          [] t3.action = "store_new_after_evict" ->
                               LET cleared == [i \in Idx |->
                                       IF \E v \in 1..Len(st.victims) : st.victims[v] = i
                                       THEN None ELSE slots[i]]
                                   s2 == RepairAll(cleared, cap, st.victims)
                               IN StoreNew(s2, cap, k, w, effFreq, len - st.count, bytes - st.freed,
                                           st.hand, st.vis, fr,
                                           IF st.count > 1 THEN "admitted_multi_victim"
                                           ELSE "admitted_evicting")
                          [] t3.action = "update_resident_after_evict" ->
                               LET cleared == [i \in Idx |->
                                       IF \E v \in 1..Len(st.victims) : st.victims[v] = i
                                       THEN None ELSE slots[i]]
                                   s2 == RepairAll(cleared, cap, st.victims)
                               IN /\ slots' = s2
                                  /\ len' = len - st.count
                                  /\ bytes' = bytes - st.freed - oldW + w
                                  /\ weight' = [weight EXCEPT ![k] = w]
                                  /\ visited' = [st.vis EXCEPT ![k] = TRUE]
                                  /\ freq' = [fr EXCEPT ![k] = Max(1, Min(effFreq, MaxFreq))]
                                  /\ hand' = st.hand
                                  /\ last' = IF st.count > 1 THEN "updated_multi_victim"
                                             ELSE "updated_evicting"
                                  /\ UNCHANGED <<mode, cap, invalidTransition, residentLostOnReject,
                                                 silentDropOnReject, badDisabledStat, soVars>>
                          [] OTHER ->
                               /\ invalidTransition' = TRUE
                               /\ UNCHANGED <<mode, tableVars, soVars>>
                  ELSE /\ invalidTransition' = TRUE
                       /\ UNCHANGED <<mode, tableVars, soVars>>
          [] OTHER ->
               /\ invalidTransition' = TRUE
               /\ UNCHANGED <<mode, tableVars, soVars>>

InsertDisabled(cfgKind, w) ==
    /\ mode = "Table"
    /\ cap = 0
    /\ LET limitBytes == IF cfgKind = "zero_entries" THEN MaxBytes ELSE 0
           fit == IF w > limitBytes THEN "exceeds_limit" ELSE "within_limit"
           act == CacheGate("disabled", fit)
           expectedBucket == IF w > limitBytes THEN "reject_too_large" ELSE "reject_by_admission"
       IN /\ last' = IF act = "reject_too_large" THEN "disabled_too_large"
                     ELSE "disabled_by_admission"
          /\ invalidTransition' = (invalidTransition \/ (act = "proceed_to_shard"))
          /\ badDisabledStat' = (badDisabledStat \/ (act # expectedBucket))
          /\ UNCHANGED <<mode, cap, slots, weight, visited, freq, len, bytes, hand,
                         residentLostOnReject, silentDropOnReject, soVars>>

InsertTooLarge(k) ==
    /\ mode = "Table"
    /\ LET gateAct == CacheGate("enabled", "exceeds_limit")
           t1 == InsertTransition("evaluating", "exceeds_max_bytes")
           resIdx == Find(slots, cap, k)
           isRes == resIdx >= 0
           oldW == IF isRes THEN weight[k] ELSE 0
       IN /\ last' = IF isRes THEN "rejected_res_too_large" ELSE "rejected_abs_too_large"
          /\ invalidTransition' = (invalidTransition \/ gateAct # "reject_too_large" \/ t1.action # "reject_too_large")
          /\ UNCHANGED <<mode, cap, slots, weight, visited, freq, len, bytes, hand,
                         silentDropOnReject, badDisabledStat, soVars>>
          /\ residentLostOnReject' = (residentLostOnReject \/ (isRes /\ (Find(slots', cap', k) < 0 \/ weight'[k] # oldW)))

Get(k) ==
    /\ mode = "Table"
    /\ Find(slots, cap, k) >= 0
    /\ visited' = [visited EXCEPT ![k] = TRUE]
    /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
    /\ last' = "hit"
    /\ UNCHANGED <<mode, cap, slots, weight, len, bytes, hand,
                   invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>

Remove(k) ==
    /\ mode = "Table"
    /\ LET i == Find(slots, cap, k) IN
       /\ i >= 0
       /\ slots' = Repair([slots EXCEPT ![i] = None], cap, i)
       /\ len' = len - 1
       /\ bytes' = bytes - weight[k]
       /\ last' = "removed"
       /\ UNCHANGED <<mode, cap, weight, visited, freq, hand,
                      invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>

Clear ==
    /\ mode = "Table"
    /\ len > 0
    /\ slots' = EmptyTable
    /\ len' = 0
    /\ bytes' = 0
    /\ hand' = 0
    /\ last' = "cleared"
    /\ UNCHANGED <<mode, cap, weight, visited, freq,
                   invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat, soVars>>

\* ===========================================================================
\* Mode "StatsObserver": ShardWriteGuard::commit_insert + sync_occupancy +
\* lock-free stats() + InsertNotifyGuard (NotifyTransition)
\* ===========================================================================

SOStartColdInsert ==
    /\ mode = "StatsObserver"
    /\ wStep = "idle"
    /\ soOps < MaxStatsOps
    /\ tableLen = 0
    /\ soOps' = soOps + 1
    /\ lockHeld' = TRUE
    /\ tableLen' = 1
    /\ tableBytes' = 1
    /\ trueIns' = trueIns + 1
    /\ wStep' = "pub_ins"
    /\ wKind' = "cold"
    /\ evictPanicked' = FALSE
    /\ insertPanicked' = FALSE
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   trueEvict, trueRejAdmit, pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                   notifyPhase, rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, secondaryPanicCaught, callbackUnderLock, aborted>>

SOStartEvictInsert ==
    /\ mode = "StatsObserver"
    /\ wStep = "idle"
    /\ soOps < MaxStatsOps
    /\ tableLen = 1
    /\ tableBytes = 1
    /\ soOps' = soOps + 1
    /\ lockHeld' = TRUE
    /\ tableLen' = 1
    /\ tableBytes' = 2
    /\ trueIns' = trueIns + 1
    /\ trueEvict' = trueEvict + 1
    /\ wStep' = "pub_ins"
    /\ wKind' = "evict"
    /\ evictPanicked' = FALSE
    /\ insertPanicked' = FALSE
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   trueRejAdmit, pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                   notifyPhase, rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, secondaryPanicCaught, callbackUnderLock, aborted>>

SOStartRejectInsert ==
    /\ mode = "StatsObserver"
    /\ wStep = "idle"
    /\ soOps < MaxStatsOps
    /\ tableLen = 1
    /\ soOps' = soOps + 1
    /\ lockHeld' = TRUE
    /\ trueRejAdmit' = trueRejAdmit + 1
    /\ wStep' = "pub_rej"
    /\ wKind' = "reject"
    /\ evictPanicked' = FALSE
    /\ insertPanicked' = FALSE
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   tableLen, tableBytes, trueIns, trueEvict,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                   notifyPhase, rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, secondaryPanicCaught, callbackUnderLock, aborted>>

\* ShardWriteGuard::commit_insert: store `insertions` (Release) BEFORE occupancy.
SOCommitIns ==
    /\ mode = "StatsObserver"
    /\ wStep = "pub_ins"
    /\ pubIns' = pubIns + 1
    /\ wStep' = IF wKind = "evict" THEN "pub_evict" ELSE "sync_bytes"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubEvict, pubRejAdmit, wKind, notifyPhase,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

\* ShardWriteGuard::commit_insert: store `evictions` (Release) BEFORE occupancy.
SOCommitEvict ==
    /\ mode = "StatsObserver"
    /\ wStep = "pub_evict"
    /\ pubEvict' = pubEvict + 1
    /\ wStep' = "sync_bytes"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubRejAdmit, wKind, notifyPhase,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

\* ShardWriteGuard::commit_insert: store `rejected_by_admission` BEFORE unlock.
SOCommitRej ==
    /\ mode = "StatsObserver"
    /\ wStep = "pub_rej"
    /\ pubRejAdmit' = pubRejAdmit + 1
    /\ wStep' = "sync_bytes"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, wKind, notifyPhase,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

\* ShardWriteGuard::drop -> sync_occupancy: store `bytes` (Release) while locked.
SOSyncBytes ==
    /\ mode = "StatsObserver"
    /\ wStep = "sync_bytes"
    /\ pubBytes' = tableBytes
    /\ wStep' = "sync_len"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubIns, pubEvict, pubRejAdmit, wKind, notifyPhase,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

\* ShardWriteGuard::drop -> sync_occupancy: store `len` (Release) and unlock.
SOSyncLenAndUnlock ==
    /\ mode = "StatsObserver"
    /\ wStep = "sync_len"
    /\ pubLen' = tableLen
    /\ lockHeld' = FALSE
    /\ wStep' = CASE wKind = "evict"  -> "notify_evict"
                  [] wKind = "cold"   -> "notify_insert"
                  [] OTHER            -> "notify_rej"
    /\ notifyPhase' = IF wKind = "evict" THEN "pending_evict" ELSE "done"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubBytes, pubIns, pubEvict, pubRejAdmit, wKind,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

\* Out-of-lock `obs.on_evict(...)` succeeds -> `InsertNotifyGuard::complete_evict`.
SONotifyEvictOk ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_evict"
    /\ LET t == NotifyTransition(notifyPhase, "evict_completed") IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ obsEvict' = obsEvict + 1
       /\ notifyPhase' = t.phase
       /\ invalidTransition' = (invalidTransition \/ t.action # "call_insert")
       /\ wStep' = "notify_insert"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wKind,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsIns, obsRejAdmit, evictPanicked, insertPanicked,
                      secondaryPanicCaught, aborted>>

\* Out-of-lock `obs.on_evict(...)` panics -> `InsertNotifyGuard::drop` runs during unwind.
SONotifyEvictPanic ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_evict"
    /\ LET t == NotifyTransition(notifyPhase, "evict_panicked") IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ obsEvict' = obsEvict + 1
       /\ evictPanicked' = TRUE
       /\ notifyPhase' = t.phase
       /\ invalidTransition' = (invalidTransition \/ t.action # "call_insert_catching_panic")
       /\ wStep' = "notify_insert_unwind"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wKind,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsIns, obsRejAdmit, insertPanicked, secondaryPanicCaught, aborted>>

\* Out-of-lock `obs.on_insert(...)` succeeds (cold insert or after normal `on_evict`).
SONotifyInsertOk ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_insert"
    /\ LET valid == IF wKind = "evict"
                    THEN NotifyTransition(notifyPhase, "insert_completed")
                    ELSE [phase |-> "done", action |-> "finish_ok"] IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ obsIns' = obsIns + 1
       /\ notifyPhase' = valid.phase
       /\ invalidTransition' = (invalidTransition \/ valid.action # "finish_ok")
       /\ wStep' = "idle"
       /\ wKind' = "none"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                      secondaryPanicCaught, aborted>>

\* Out-of-lock `obs.on_insert(...)` panics on the normal path -> propagates cleanly.
SONotifyInsertPanic ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_insert"
    /\ LET valid == IF wKind = "evict"
                    THEN NotifyTransition(notifyPhase, "insert_panicked")
                    ELSE [phase |-> "done", action |-> "propagate_panic"] IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ insertPanicked' = TRUE
       /\ notifyPhase' = valid.phase
       /\ invalidTransition' = (invalidTransition \/ valid.action # "propagate_panic")
       /\ wStep' = "unwound"
       /\ wKind' = "none"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsIns, obsEvict, obsRejAdmit, evictPanicked,
                      secondaryPanicCaught, aborted>>

\* `InsertNotifyGuard::drop`: `obs.on_insert(...)` succeeds under `catch_unwind`.
SONotifyInsertUnwindOk ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_insert_unwind"
    /\ LET t == NotifyTransition(notifyPhase, "insert_completed") IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ obsIns' = obsIns + 1
       /\ notifyPhase' = t.phase
       /\ invalidTransition' = (invalidTransition \/ t.action # "resume_evict_panic")
       /\ wStep' = "unwound"
       /\ wKind' = "none"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                      secondaryPanicCaught, aborted>>

\* `InsertNotifyGuard::drop`: `obs.on_insert(...)` also panics -> caught by
\* `catch_unwind` (no double-panic abort), original `on_evict` panic resumes.
\* Aborts if the action chosen on `evict_panicked` does not catch the panic.
SONotifyInsertUnwindPanic ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_insert_unwind"
    /\ LET t == NotifyTransition(notifyPhase, "insert_panicked")
           caught == NotifyTransition("pending_evict", "evict_panicked").action
                         = "call_insert_catching_panic"
       IN
       /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
       /\ insertPanicked' = TRUE
       /\ secondaryPanicCaught' = (secondaryPanicCaught \/ caught)
       /\ aborted' = (aborted \/ ~caught)
       /\ notifyPhase' = t.phase
       /\ invalidTransition' = (invalidTransition \/ t.action # "resume_evict_panic")
       /\ wStep' = "unwound"
       /\ wKind' = "none"
       /\ UNCHANGED <<mode, tableVars,
                      soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                      pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit,
                      rStep, rLen, rBytes, rEvict, rIns,
                      obsIns, obsEvict, obsRejAdmit, evictPanicked>>

\* Out-of-lock `obs.on_reject_admission(...)` returns normally.
SONotifyRejOk ==
    /\ mode = "StatsObserver"
    /\ wStep = "notify_rej"
    /\ callbackUnderLock' = (callbackUnderLock \/ lockHeld)
    /\ obsRejAdmit' = obsRejAdmit + 1
    /\ wStep' = "idle"
    /\ wKind' = "none"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, notifyPhase,
                   rStep, rLen, rBytes, rEvict, rIns,
                   obsIns, obsEvict, evictPanicked, insertPanicked,
                   secondaryPanicCaught, aborted>>

\* Concurrent lock-free `DocumentCache::stats()` in exact reverse load order:
\* `len` (Acquire) -> `bytes` (Acquire) -> `evictions` (Acquire) -> `insertions`.
SOStatsReadLen ==
    /\ mode = "StatsObserver"
    /\ rStep = "idle"
    /\ rLen' = pubLen
    /\ rStep' = "read_len"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wStep, wKind, notifyPhase,
                   rBytes, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

SOStatsReadBytes ==
    /\ mode = "StatsObserver"
    /\ rStep = "read_len"
    /\ rBytes' = pubBytes
    /\ rStep' = "read_bytes"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wStep, wKind, notifyPhase,
                   rLen, rEvict, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

SOStatsReadEvict ==
    /\ mode = "StatsObserver"
    /\ rStep = "read_bytes"
    /\ rEvict' = pubEvict
    /\ rStep' = "read_evict"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wStep, wKind, notifyPhase,
                   rLen, rBytes, rIns,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

SOStatsReadIns ==
    /\ mode = "StatsObserver"
    /\ rStep = "read_evict"
    /\ rIns' = pubIns
    /\ rStep' = "done"
    /\ UNCHANGED <<mode, invalidTransition, tableVars,
                   soOps, lockHeld, tableLen, tableBytes, trueIns, trueEvict, trueRejAdmit,
                   pubLen, pubBytes, pubIns, pubEvict, pubRejAdmit, wStep, wKind, notifyPhase,
                   rLen, rBytes, rEvict,
                   obsIns, obsEvict, obsRejAdmit, evictPanicked, insertPanicked,
                   secondaryPanicCaught, callbackUnderLock, aborted>>

SOTerminated ==
    /\ mode = "StatsObserver"
    /\ wStep \in {"idle", "unwound"}
    /\ rStep \in {"idle", "done"}
    /\ (soOps = MaxStatsOps \/ wStep = "unwound")
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys, w \in Weights, cf \in 1..MaxFreq, aged \in BOOLEAN :
          Insert(k, w, cf, aged)
    \/ \E k \in Keys : InsertTooLarge(k)
    \/ \E cfgKind \in {"zero_entries", "zero_bytes"}, w \in {0} \cup Weights \cup {MaxBytes + 1} :
          InsertDisabled(cfgKind, w)
    \/ \E k \in Keys : Get(k) \/ Remove(k)
    \/ Clear
    \/ SOStartColdInsert
    \/ SOStartEvictInsert
    \/ SOStartRejectInsert
    \/ SOCommitIns
    \/ SOCommitEvict
    \/ SOCommitRej
    \/ SOSyncBytes
    \/ SOSyncLenAndUnlock
    \/ SONotifyEvictOk
    \/ SONotifyEvictPanic
    \/ SONotifyInsertOk
    \/ SONotifyInsertPanic
    \/ SONotifyInsertUnwindOk
    \/ SONotifyInsertUnwindPanic
    \/ SONotifyRejOk
    \/ SOStatsReadLen
    \/ SOStatsReadBytes
    \/ SOStatsReadEvict
    \/ SOStatsReadIns
    \/ SOTerminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Live == {i \in Idx : i < cap /\ slots[i] # None}

\* Table invariants
Findable == mode = "Table" => \A i \in Live : Find(slots, cap, slots[i]) = i
NoDuplicates == mode = "Table" => \A i, j \in Live : i # j => slots[i] # slots[j]
ProbingTerminates == mode = "Table" => (cap > 0 => 2 * len <= cap)
NoSlotsBeyondCap == mode = "Table" => \A i \in Idx : i >= cap => slots[i] = None
LenAccurate == mode = "Table" => len = Cardinality(Live)
BytesAccurate ==
    mode = "Table" =>
        LET RECURSIVE SumW(_)
            SumW(S) == IF S = {} THEN 0
                       ELSE LET i == CHOOSE x \in S : TRUE IN weight[slots[i]] + SumW(S \ {i})
        IN bytes = SumW(Live)
WithinBounds == mode = "Table" => (len <= MaxEntries /\ bytes <= MaxBytes)
ResidentFreqPositive == mode = "Table" => \A i \in Live : freq[slots[i]] >= 1
HandInRing == mode = "Table" => (cap > 0 => hand < cap)
NoInvalidTransition == ~invalidTransition
RejectedUpdatePreservesResident == ~residentLostOnReject
RejectedNeverSilentlyDrops == ~silentDropOnReject
DisabledRejectionStatAccurate == ~badDisabledStat

\* StatsObserver invariants
NoCallbackUnderLock == ~callbackUnderLock
NoDoublePanicAbort == ~aborted
PublishedMatchesWhenUnlocked ==
    (mode = "StatsObserver" /\ ~lockHeld) =>
        /\ pubLen = tableLen
        /\ pubBytes = tableBytes
        /\ pubIns = trueIns
        /\ pubEvict = trueEvict
        /\ pubRejAdmit = trueRejAdmit
NoTornEntriesGtInsertions ==
    (mode = "StatsObserver" /\ rStep = "done") =>
        /\ rLen <= rIns
        /\ rEvict <= rIns
NoPostEvictionWithoutEvictCount ==
    (mode = "StatsObserver" /\ rStep = "done" /\ rBytes = 2) => rEvict >= 1
NoSplitEvictInsertOnEvictPanic ==
    (mode = "StatsObserver" /\ wStep \in {"idle", "unwound"} /\ ~insertPanicked) =>
        obsIns = trueIns
NoDoubleInsertNotification ==
    mode = "StatsObserver" => obsIns <= trueIns
NotifyGuardTerminalWhenSettled ==
    (mode = "StatsObserver" /\ wStep \in {"idle", "unwound"}) => notifyPhase = "done"

\* Probes (from most specific to least specific).
ProbeDoublePanicCaughtCleanly      == ~(mode = "StatsObserver" /\ secondaryPanicCaught /\ ~aborted /\ wStep = "unwound")
ProbeEvictPanicStillNotifiesInsert == ~(mode = "StatsObserver" /\ evictPanicked /\ ~insertPanicked /\ wStep = "unwound" /\ obsIns = trueIns)
ProbeInsertPanicked                == ~(mode = "StatsObserver" /\ ~evictPanicked /\ insertPanicked /\ wStep = "unwound")
ProbeStatsObserverEvictDone        == ~(mode = "StatsObserver" /\ rStep = "done" /\ rBytes = 2 /\ rEvict = 1 /\ rIns = 2)
ProbeStatsObserverRejectDone       == ~(mode = "StatsObserver" /\ obsRejAdmit >= 1)
ProbeUpdatedEvicting               == last # "updated_evicting"
ProbeRejectedResOneShot            == last # "rejected_res_one_shot"
ProbeRejectedResCold               == last # "rejected_res_cold"
ProbeRejectedResTooLarge           == last # "rejected_res_too_large"
ProbeMultiVictim                   == last # "admitted_multi_victim"
ProbeRejectedAbsCold               == last # "rejected_abs_cold"
ProbeRejectedAbsTooLarge           == last # "rejected_abs_too_large"
ProbeDisabledByAdmission           == last # "disabled_by_admission"
ProbeDisabledTooLarge              == last # "disabled_too_large"
ProbeEvicting                      == last # "admitted_evicting"
ProbeUpdated                       == last # "updated"
ProbeFull                          == len < MaxEntries
ProbeGrown                         == cap < MaxCap
=============================================================================
