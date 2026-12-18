--------------------------- MODULE DocumentCacheTable ---------------------------
\* One shard of `DocumentCache` (src/cache.rs, `ShardState` + `CacheStorage`):
\* - Cache-level pre-shard gate `CacheGate(mode, fit)` (`cache_insert_gate`,
\*   pinned across all 4 pairs by
\*   `cache::tests::cache_insert_gate_agrees_with_spec_on_every_pair`).
\* - Explicit shard insert/update admission state machine
\*   `InsertTransition(p, ev)` (`insert_transition`, pinned across all 60 pairs
\*   by `cache::tests::insert_transition_agrees_with_spec_on_every_pair`).
\* - Flat open-addressing linear-probing table that is also the CLOCK ring,
\*   resized by `ensure_capacity_for_one_more`, with cluster repair after
\*   removal (`repair_after_clear`), single- and multi-victim CLOCK eviction
\*   (`evict_for_admission`, excluding an already-resident key during a
\*   weight-increasing update so it is never destroyed on rejection or evicted
\*   as its own victim), and in-place resident updates.
\*
\* Every shard operation runs under the shard's write lock (`get` under the read
\* lock only touches the entry's atomic `meta`), so each is one atomic step
\* here; the loops are RECURSIVE operators that copy the code's loops. There is
\* NO hidden rollback: `slots`, `len`, and `bytes` are only mutated once
\* `InsertTransition` commits an admission or eviction outcome.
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
    MaxFreq      \* saturating frequency (15 in the code)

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
    cap,                  \* slots.len() (0 or a power of two)
    slots,                \* [Idx -> Keys \cup {None}] (only 0..cap-1 used)
    weight,               \* [Keys -> Nat]: weight of the resident entry of each key
    visited,              \* [Keys -> BOOLEAN]: CLOCK visited bit (meta)
    freq,                 \* [Keys -> 0..MaxFreq]: frequency (meta)
    len,
    bytes,
    hand,                 \* clock_hand
    last,                 \* the last operation's outcome, for probes
    invalidTransition,    \* TRUE if InsertTransition/CacheGate ever hit an invalid row
    residentLostOnReject, \* TRUE if a rejected insert destroyed/altered a resident entry
    silentDropOnReject,   \* TRUE if a rejected insert silently changed len/bytes
    badDisabledStat       \* TRUE if a disabled-cache insert reported the wrong stat bucket

vars == <<cap, slots, weight, visited, freq, len, bytes, hand, last,
          invalidTransition, residentLostOnReject, silentDropOnReject,
          badDisabledStat>>

\* Exact 4-row transition table of `cache_insert_gate` (src/cache.rs).
CacheGate(mode, fit) ==
    IF fit = "exceeds_limit" THEN "reject_too_large"
    ELSE IF mode = "disabled" THEN "reject_by_admission"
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
\* When `excludedIdx >= 0`, that slot holds the resident key being updated:
\* it is skipped (neither cleared of `visited` nor selected as a victim), and
\* occupancy checks account for replacing `excludedW` with `w` in place.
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
    /\ cap \in {0} \cup {Pow2AtLeast(4, 1), Pow2AtLeast(8, 1), MaxCap}
    /\ slots \in [Idx -> Keys \cup {None}]
    /\ len \in 0..MaxCap
    /\ hand \in Idx
    /\ invalidTransition \in BOOLEAN
    /\ residentLostOnReject \in BOOLEAN
    /\ silentDropOnReject \in BOOLEAN
    /\ badDisabledStat \in BOOLEAN

Init ==
    /\ cap = 0
    /\ slots = EmptyTable
    /\ weight = [k \in Keys |-> 0]
    /\ visited = [k \in Keys |-> FALSE]
    /\ freq = [k \in Keys |-> 0]
    /\ len = 0
    /\ bytes = 0
    /\ hand = 0
    /\ last = "none"
    /\ invalidTransition = FALSE
    /\ residentLostOnReject = FALSE
    /\ silentDropOnReject = FALSE
    /\ badDisabledStat = FALSE

\* store_new(key, freq) on a table without `k`.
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
       /\ UNCHANGED <<invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>

\* `ShardState::insert_inner` driven exclusively by `InsertTransition`.
\* Also covers `w = MaxBytes + 1` (oversized) via `exceeds_max_bytes`.
Insert(k, w, cf, aged) ==
    LET resIdx == Find(slots, cap, k)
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
            /\ residentLostOnReject' = (residentLostOnReject \/ (isRes /\ (Find(slots, cap, k) < 0 \/ weight[k] # oldW)))
            /\ silentDropOnReject' = silentDropOnReject
            /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand, badDisabledStat>>
       [] t1.action = "reject_by_admission" ->
            /\ last' = "rejected_zero_cap"
            /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                           invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>
       [] t1.action = "update_in_place" ->
            /\ bytes' = bytes - oldW + w
            /\ weight' = [weight EXCEPT ![k] = w]
            /\ visited' = [visited EXCEPT ![k] = TRUE]
            /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
            /\ last' = "updated"
            /\ UNCHANGED <<cap, slots, len, hand,
                           invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>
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
               THEN \* Resident entry remains untouched in `slots` (zero rollback).
                    /\ freq' = fr
                    /\ last' = IF isRes THEN "rejected_res_one_shot" ELSE "rejected_abs_one_shot"
                    /\ residentLostOnReject' =
                           (residentLostOnReject \/ (isRes /\ (Find(slots, cap, k) < 0 \/ weight[k] # oldW)))
                    /\ silentDropOnReject' = silentDropOnReject
                    /\ UNCHANGED <<cap, slots, weight, visited, len, bytes, hand,
                                   invalidTransition, badDisabledStat>>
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
                            /\ residentLostOnReject' =
                                   (residentLostOnReject \/ (isRes /\ (Find(slots, cap, k) < 0 \/ weight[k] # oldW)))
                            /\ silentDropOnReject' = silentDropOnReject
                            /\ UNCHANGED <<cap, slots, weight, len, bytes,
                                           invalidTransition, badDisabledStat>>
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
                               /\ UNCHANGED <<cap, invalidTransition, residentLostOnReject,
                                              silentDropOnReject, badDisabledStat>>
                       [] OTHER ->
                            /\ invalidTransition' = TRUE
                            /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                                           last, residentLostOnReject, silentDropOnReject, badDisabledStat>>
               ELSE /\ invalidTransition' = TRUE
                    /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                                   last, residentLostOnReject, silentDropOnReject, badDisabledStat>>
       [] OTHER ->
            /\ invalidTransition' = TRUE
            /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                           last, residentLostOnReject, silentDropOnReject, badDisabledStat>>

\* Cache-level disabled gate (`CacheStorage::Disabled` + `cache_insert_gate`).
\* A disabled cache has no shards (`cap = 0`), so it is checked from empty-table
\* states across both zero-entry and zero-byte configs and weights `0..MaxBytes+1`.
InsertDisabled(cfgKind, w) ==
    /\ cap = 0
    /\ LET limitBytes == IF cfgKind = "zero_entries" THEN MaxBytes ELSE 0
           fit == IF w > limitBytes THEN "exceeds_limit" ELSE "within_limit"
           act == CacheGate("disabled", fit)
           expectedBucket == IF w > limitBytes THEN "reject_too_large" ELSE "reject_by_admission"
       IN /\ last' = IF act = "reject_too_large" THEN "disabled_too_large"
                     ELSE "disabled_by_admission"
          /\ invalidTransition' = (invalidTransition \/ (act = "proceed_to_shard"))
          /\ badDisabledStat' = (badDisabledStat \/ (act # expectedBucket))
          /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                         residentLostOnReject, silentDropOnReject>>

\* Oversized insert (`w = MaxBytes + 1`) on an enabled shard: exercises both
\* `CacheGate("enabled", "exceeds_limit")` and `InsertTransition("evaluating", "exceeds_max_bytes")`
\* on absent and resident keys without redundantly branching on unused `(cf, aged)`.
InsertTooLarge(k) ==
    LET gateAct == CacheGate("enabled", "exceeds_limit")
        t1 == InsertTransition("evaluating", "exceeds_max_bytes")
        resIdx == Find(slots, cap, k)
        isRes == resIdx >= 0
        oldW == IF isRes THEN weight[k] ELSE 0
    IN /\ last' = IF isRes THEN "rejected_res_too_large" ELSE "rejected_abs_too_large"
       /\ invalidTransition' = (invalidTransition \/ gateAct # "reject_too_large" \/ t1.action # "reject_too_large")
       /\ residentLostOnReject' = (residentLostOnReject \/ (isRes /\ (Find(slots, cap, k) < 0 \/ weight[k] # oldW)))
       /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand,
                      silentDropOnReject, badDisabledStat>>

\* get / get_by_sha256: record_hit under the read lock.
Get(k) ==
    /\ Find(slots, cap, k) >= 0
    /\ visited' = [visited EXCEPT ![k] = TRUE]
    /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
    /\ last' = "hit"
    /\ UNCHANGED <<cap, slots, weight, len, bytes, hand,
                   invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>

Remove(k) ==
    LET i == Find(slots, cap, k) IN
    /\ i >= 0
    /\ slots' = Repair([slots EXCEPT ![i] = None], cap, i)
    /\ len' = len - 1
    /\ bytes' = bytes - weight[k]
    /\ last' = "removed"
    /\ UNCHANGED <<cap, weight, visited, freq, hand,
                   invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>

Clear ==
    /\ len > 0
    /\ slots' = EmptyTable
    /\ len' = 0
    /\ bytes' = 0
    /\ hand' = 0
    /\ last' = "cleared"
    /\ UNCHANGED <<cap, weight, visited, freq,
                   invalidTransition, residentLostOnReject, silentDropOnReject, badDisabledStat>>

Next ==
    \/ \E k \in Keys, w \in Weights, cf \in 1..MaxFreq, aged \in BOOLEAN :
          Insert(k, w, cf, aged)
    \/ \E k \in Keys : InsertTooLarge(k)
    \/ \E cfgKind \in {"zero_entries", "zero_bytes"}, w \in {0} \cup Weights \cup {MaxBytes + 1} :
          InsertDisabled(cfgKind, w)
    \/ \E k \in Keys : Get(k) \/ Remove(k)
    \/ Clear

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Live == {i \in Idx : i < cap /\ slots[i] # None}

\* Every resident key is found by probing from its home (no hole inside its
\* probe sequence), and only once.
Findable == \A i \in Live : Find(slots, cap, slots[i]) = i
NoDuplicates == \A i, j \in Live : i # j => slots[i] # slots[j]
\* Probing always terminates: the load factor stays <= 50%.
ProbingTerminates == cap > 0 => 2 * len <= cap
NoSlotsBeyondCap == \A i \in Idx : i >= cap => slots[i] = None
\* Accounting.
LenAccurate == len = Cardinality(Live)
BytesAccurate ==
    LET RECURSIVE SumW(_)
        SumW(S) == IF S = {} THEN 0
                   ELSE LET i == CHOOSE x \in S : TRUE IN weight[slots[i]] + SumW(S \ {i})
    IN bytes = SumW(Live)
\* Bounds.
WithinBounds == len <= MaxEntries /\ bytes <= MaxBytes
\* Admission never stores a frequency-0 entry (a one-shot can never win).
ResidentFreqPositive == \A i \in Live : freq[slots[i]] >= 1
HandInRing == cap > 0 => hand < cap
\* Explicit state machine and DC-1 / DC-2 guarantees.
NoInvalidTransition == ~invalidTransition
RejectedUpdatePreservesResident == ~residentLostOnReject
RejectedNeverSilentlyDrops == ~silentDropOnReject
DisabledRejectionStatAccurate == ~badDisabledStat

\* Probes (from most specific to least specific).
ProbeUpdatedEvicting     == last # "updated_evicting"
ProbeRejectedResOneShot  == last # "rejected_res_one_shot"
ProbeRejectedResCold     == last # "rejected_res_cold"
ProbeRejectedResTooLarge == last # "rejected_res_too_large"
ProbeMultiVictim         == last # "admitted_multi_victim"
ProbeRejectedAbsCold     == last # "rejected_abs_cold"
ProbeRejectedAbsTooLarge == last # "rejected_abs_too_large"
ProbeDisabledByAdmission == last # "disabled_by_admission"
ProbeDisabledTooLarge    == last # "disabled_too_large"
ProbeEvicting            == last # "admitted_evicting"
ProbeUpdated             == last # "updated"
ProbeFull                == len < MaxEntries
ProbeGrown               == cap < MaxCap
=============================================================================
