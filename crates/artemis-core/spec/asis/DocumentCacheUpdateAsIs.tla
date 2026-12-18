------------------------ MODULE DocumentCacheUpdateAsIs ------------------------
\* As-is model of `ShardState::insert_inner` (src/cache.rs:1211-1272) and
\* `DocumentCache` disabled-cache rejection accounting (src/cache.rs:294-304,
\* 424-427, 436-439, 491-494, 574-577), faithful to the ACTUAL Rust mutations.
\*
\* Unlike the original `DocumentCacheTable.tla` (lines 168-180, 204-206) —
\* which passed the post-`remove_at` table into `Admit` and then used
\* `UNCHANGED <<slots, len, bytes>>` on rejection, silently rolling back the
\* removal in TLA+ — this spec faithfully persists the in-place `remove_at`
\* mutation when `insert_inner` subsequently returns `RejectedByAdmission`.
EXTENDS Integers, Sequences, FiniteSets

Hash == <<0, 8, 1, 7>>

CONSTANTS
    NKeys,       \* number of documents (<= 4)
    Weights,     \* positive source byte lengths for normal inserts
    MaxEntries,  \* ShardState::max_entries
    MaxBytes,    \* ShardState::max_bytes
    MaxFreq      \* saturating frequency (15 in the code)

None == 0
Keys == 1..NKeys
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
RECURSIVE Pow2AtLeast(_, _)
Pow2AtLeast(n, p) == IF p >= n THEN p ELSE Pow2AtLeast(n, 2 * p)
MaxCap == Max(Pow2AtLeast(MaxEntries * 2, 1), 2)
Idx == 0..(MaxCap - 1)

VARIABLES
    cap,            \* slots.len() (0 or a power of two)
    slots,          \* [Idx -> Keys \cup {None}]
    weight,         \* [Keys -> Nat]
    visited,        \* [Keys -> BOOLEAN]
    freq,           \* [Keys -> 0..MaxFreq]
    len,
    bytes,
    hand,           \* clock_hand
    lastOutcome,    \* outcome of the last operation
    lastKey,        \* key targeted by last shard operation (or None)
    lastWasRes,     \* whether lastKey was resident before the last operation
    lastOldW,       \* weight of lastKey before the last operation (0 if absent)
    lastNewW,       \* requested weight of the last operation
    lastOldLen,     \* shard len before the last operation
    lastOldBytes,   \* shard bytes before the last operation
    lastEvicted,    \* evicted count reported in InsertOutcome
    lastLimitBytes, \* effective byte limit checked on disabled insert
    lastStatBucket  \* stats bucket incremented ("none" | "too_large" | "by_admission")

vars == <<cap, slots, weight, visited, freq, len, bytes, hand,
          lastOutcome, lastKey, lastWasRes, lastOldW, lastNewW,
          lastOldLen, lastOldBytes, lastEvicted, lastLimitBytes, lastStatBucket>>

Home(k, c) == Hash[k] % c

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
Place(s, c, k) == [s EXCEPT ![FirstEmpty(s, c, Home(k, c), c)] = k]

RECURSIVE Walk(_, _, _, _)
Walk(s, c, j, n) ==
    IF n = 0 \/ s[j] = None THEN s
    ELSE Walk(Place([s EXCEPT ![j] = None], c, s[j]), c, (j + 1) % c, n - 1)
Repair(s, c, hole) == Walk(s, c, (hole + 1) % c, c)

RECURSIVE RepairAll(_, _, _)
RepairAll(s, c, holes) ==
    IF holes = <<>> THEN s ELSE RepairAll(Repair(s, c, Head(holes)), c, Tail(holes))

Resident(s, c) == {s[i] : i \in {j \in Idx : j < c /\ s[j] # None}}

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

\* CLOCK sweep of evict_for_admission (src/cache.rs:1277-1350).
RECURSIVE Sweep(_, _, _, _, _, _, _, _)
Sweep(st, s, c, n, b, fr, w, cf) ==
    IF st.steps = 0
       \/ (n - st.count < MaxEntries /\ b - st.freed + w <= MaxBytes)
    THEN st
    ELSE LET idx == st.hand
             st1 == [st EXCEPT !.hand = (idx + 1) % c, !.steps = @ - 1]
         IN IF s[idx] = None THEN Sweep(st1, s, c, n, b, fr, w, cf)
            ELSE LET k == s[idx] IN
                 IF st.vis[k] THEN Sweep([st1 EXCEPT !.vis[k] = FALSE], s, c, n, b, fr, w, cf)
                 ELSE IF cf > fr[k] /\ ~(\E v \in 1..Len(st.victims) : st.victims[v] = idx)
                      THEN Sweep([st1 EXCEPT !.victims = Append(@, idx),
                                             !.count = @ + 1,
                                             !.freed = @ + weight[k]], s, c, n, b, fr, w, cf)
                      ELSE Sweep(st1, s, c, n, b, fr, w, cf)

TypeOK ==
    /\ cap \in {0} \cup {Pow2AtLeast(4, 1), Pow2AtLeast(8, 1), MaxCap}
    /\ slots \in [Idx -> Keys \cup {None}]
    /\ len \in 0..MaxCap
    /\ hand \in Idx
    /\ lastWasRes \in BOOLEAN
    /\ lastStatBucket \in {"none", "too_large", "by_admission"}

Init ==
    /\ cap = 0
    /\ slots = EmptyTable
    /\ weight = [k \in Keys |-> 0]
    /\ visited = [k \in Keys |-> FALSE]
    /\ freq = [k \in Keys |-> 0]
    /\ len = 0
    /\ bytes = 0
    /\ hand = 0
    /\ lastOutcome = "none"
    /\ lastKey = None
    /\ lastWasRes = FALSE
    /\ lastOldW = 0
    /\ lastNewW = 0
    /\ lastOldLen = 0
    /\ lastOldBytes = 0
    /\ lastEvicted = 0
    /\ lastLimitBytes = 0
    /\ lastStatBucket = "none"

StoreNew(s, c, k, w, f, n, b, h, vis, fr, outcome, evCount, wasRes, oldW) ==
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
       /\ lastOutcome' = outcome
       /\ lastKey' = k
       /\ lastWasRes' = wasRes
       /\ lastOldW' = oldW
       /\ lastNewW' = w
       /\ lastOldLen' = len
       /\ lastOldBytes' = bytes
       /\ lastEvicted' = evCount
       /\ lastLimitBytes' = MaxBytes
       /\ lastStatBucket' = "none"

\* Faithful as-is admission path (src/cache.rs:1234-1271):
\* `s, n, b` are the CURRENT in-place shard state AFTER `remove_at(slot_idx)`
\* has already mutated `self.slots`, `self.len`, and `self.bytes`!
\* On rejection (`cand_freq <= 1` or `evict_for_admission` returns `None`),
\* Rust returns `RejectedByAdmission` leaving `slots' = s`, `len' = n`,
\* `bytes' = b` (NO rollback of the prior `remove_at`).
AdmitAsIs(s, c, k, w, n, b, cf, aged, wasRes, oldW) ==
    IF n < MaxEntries /\ b + w <= MaxBytes
    THEN StoreNew(s, c, k, w, 1, n, b, hand, visited, freq, "admitted_cold", 0, wasRes, oldW)
    ELSE LET fr == IF aged
                   THEN [x \in Keys |-> IF x \in Resident(s, c)
                                         THEN Max(1, freq[x] \div 2) ELSE freq[x]]
                   ELSE freq
         IN IF cf <= 1
            THEN \* src/cache.rs:1263-1265: returns RejectedByAdmission WITHOUT restoring s/n/b
                 /\ cap' = c
                 /\ slots' = s
                 /\ len' = n
                 /\ bytes' = b
                 /\ freq' = fr
                 /\ lastOutcome' = "rejected_one_shot"
                 /\ lastKey' = k
                 /\ lastWasRes' = wasRes
                 /\ lastOldW' = oldW
                 /\ lastNewW' = w
                 /\ lastOldLen' = len
                 /\ lastOldBytes' = bytes
                 /\ lastEvicted' = 0
                 /\ lastLimitBytes' = MaxBytes
                 /\ lastStatBucket' = "by_admission"
                 /\ UNCHANGED <<weight, visited, hand>>
            ELSE LET st == Sweep([hand |-> hand % Max(c, 1), steps |-> 2 * c, vis |-> visited,
                                  victims |-> <<>>, count |-> 0, freed |-> 0],
                                 s, c, n, b, fr, w, cf)
                 IN IF n - st.count >= MaxEntries \/ b - st.freed + w > MaxBytes
                    THEN \* src/cache.rs:1267-1269: returns RejectedByAdmission WITHOUT restoring s/n/b
                         /\ cap' = c
                         /\ slots' = s
                         /\ len' = n
                         /\ bytes' = b
                         /\ freq' = fr
                         /\ visited' = st.vis
                         /\ hand' = st.hand
                         /\ lastOutcome' = "rejected_cold_victims"
                         /\ lastKey' = k
                         /\ lastWasRes' = wasRes
                         /\ lastOldW' = oldW
                         /\ lastNewW' = w
                         /\ lastOldLen' = len
                         /\ lastOldBytes' = bytes
                         /\ lastEvicted' = 0
                         /\ lastLimitBytes' = MaxBytes
                         /\ lastStatBucket' = "by_admission"
                         /\ UNCHANGED <<weight>>
                    ELSE LET cleared == [i \in Idx |->
                                IF \E v \in 1..Len(st.victims) : st.victims[v] = i
                                THEN None ELSE s[i]]
                             s2 == RepairAll(cleared, c, st.victims)
                         IN StoreNew(s2, c, k, w, cf, n - st.count, b - st.freed,
                                     st.hand, st.vis, fr,
                                     IF wasRes THEN "updated_evicting"
                                     ELSE "admitted_evicting",
                                     st.count, wasRes, oldW)

\* src/cache.rs:1211-1272 (`ShardState::insert_inner`, weight already <= MaxBytes).
Insert(k, w, cf, aged) ==
    /\ w <= MaxBytes
    /\ LET i == Find(slots, cap, k) IN
       IF i >= 0
       THEN IF bytes - weight[k] + w <= MaxBytes
            THEN \* src/cache.rs:1222-1225: update in place (+ record_hit)
                 /\ bytes' = bytes - weight[k] + w
                 /\ weight' = [weight EXCEPT ![k] = w]
                 /\ visited' = [visited EXCEPT ![k] = TRUE]
                 /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
                 /\ lastOutcome' = "updated"
                 /\ lastKey' = k
                 /\ lastWasRes' = TRUE
                 /\ lastOldW' = weight[k]
                 /\ lastNewW' = w
                 /\ lastOldLen' = len
                 /\ lastOldBytes' = bytes
                 /\ lastEvicted' = 0
                 /\ lastLimitBytes' = MaxBytes
                 /\ lastStatBucket' = "none"
                 /\ UNCHANGED <<cap, slots, len, hand>>
            ELSE \* src/cache.rs:1229: unconditionally removes resident entry BEFORE admission!
                 AdmitAsIs(Repair([slots EXCEPT ![i] = None], cap, i), cap, k, w,
                           len - 1, bytes - weight[k], cf, aged, TRUE, weight[k])
       ELSE AdmitAsIs(slots, cap, k, w, len, bytes, cf, aged, FALSE, 0)

\* src/cache.rs:294-304, 424-427, 436-439, 491-494, 574-577:
\* Disabled cache (`max_entries == 0` OR `max_cacheable_bytes == 0`):
\* Every insert increments `disabled_rejected`, which `stats()` unconditionally
\* reports in `out.rejected_too_large`.
InsertDisabled(cfgKind, w) ==
    LET limitBytes == IF cfgKind = "zero_entries" THEN MaxBytes ELSE 0
    IN /\ lastOutcome' = "disabled_insert"
       /\ lastKey' = None
       /\ lastWasRes' = FALSE
       /\ lastOldW' = 0
       /\ lastNewW' = w
       /\ lastOldLen' = len
       /\ lastOldBytes' = bytes
       /\ lastEvicted' = 0
       /\ lastLimitBytes' = limitBytes
       /\ lastStatBucket' = "too_large" \* BUG: src/cache.rs:575 reports ALL disabled rejections as rejected_too_large
       /\ UNCHANGED <<cap, slots, weight, visited, freq, len, bytes, hand>>

Get(k) ==
    /\ Find(slots, cap, k) >= 0
    /\ visited' = [visited EXCEPT ![k] = TRUE]
    /\ freq' = [freq EXCEPT ![k] = Min(@ + 1, MaxFreq)]
    /\ lastOutcome' = "hit"
    /\ lastKey' = k
    /\ lastWasRes' = TRUE
    /\ lastOldW' = weight[k]
    /\ lastNewW' = weight[k]
    /\ lastOldLen' = len
    /\ lastOldBytes' = bytes
    /\ lastEvicted' = 0
    /\ lastLimitBytes' = MaxBytes
    /\ lastStatBucket' = "none"
    /\ UNCHANGED <<cap, slots, weight, len, bytes, hand>>

Remove(k) ==
    LET i == Find(slots, cap, k) IN
    /\ i >= 0
    /\ slots' = Repair([slots EXCEPT ![i] = None], cap, i)
    /\ len' = len - 1
    /\ bytes' = bytes - weight[k]
    /\ lastOutcome' = "removed"
    /\ lastKey' = k
    /\ lastWasRes' = TRUE
    /\ lastOldW' = weight[k]
    /\ lastNewW' = 0
    /\ lastOldLen' = len
    /\ lastOldBytes' = bytes
    /\ lastEvicted' = 0
    /\ lastLimitBytes' = MaxBytes
    /\ lastStatBucket' = "none"
    /\ UNCHANGED <<cap, weight, visited, freq, hand>>

Next ==
    \/ \E k \in Keys, w \in Weights, cf \in 1..MaxFreq, aged \in BOOLEAN :
          Insert(k, w, cf, aged)
    \/ \E cfgKind \in {"zero_entries", "zero_bytes"}, w \in {0} \cup Weights :
          InsertDisabled(cfgKind, w)
    \/ \E k \in Keys : Get(k) \/ Remove(k)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Live == {i \in Idx : i < cap /\ slots[i] # None}

Findable == \A i \in Live : Find(slots, cap, slots[i]) = i
NoDuplicates == \A i, j \in Live : i # j => slots[i] # slots[j]
ProbingTerminates == cap > 0 => 2 * len <= cap
NoSlotsBeyondCap == \A i \in Idx : i >= cap => slots[i] = None
LenAccurate == len = Cardinality(Live)
BytesAccurate ==
    LET RECURSIVE SumW(_)
        SumW(S) == IF S = {} THEN 0
                   ELSE LET i == CHOOSE x \in S : TRUE IN weight[slots[i]] + SumW(S \ {i})
    IN bytes = SumW(Live)
WithinBounds == len <= MaxEntries /\ bytes <= MaxBytes
ResidentFreqPositive == \A i \in Live : freq[slots[i]] >= 1
HandInRing == cap > 0 => hand < cap

\* Rule 1a (DC-1a): A one-shot admission rejection (`cand_freq <= 1`) on an
\* already-resident key must NOT destroy the resident entry or alter occupancy.
RejectedOneShotPreservesResident ==
    (lastWasRes /\ lastOutcome = "rejected_one_shot") =>
        /\ Find(slots, cap, lastKey) >= 0
        /\ weight[lastKey] = lastOldW
        /\ len = lastOldLen
        /\ bytes = lastOldBytes

\* Rule 1b (DC-1b): A CLOCK-sweep eviction failure (`evict_for_admission == None`)
\* on an already-resident key must NOT destroy the resident entry or alter occupancy.
RejectedSweepPreservesResident ==
    (lastWasRes /\ lastOutcome = "rejected_cold_victims") =>
        /\ Find(slots, cap, lastKey) >= 0
        /\ weight[lastKey] = lastOldW
        /\ len = lastOldLen
        /\ bytes = lastOldBytes

\* Rule 2 (DC-1 accounting): A rejected admission must never silently drop
\* entries without incrementing evictions.
RejectedNeverSilentlyDrops ==
    (lastOutcome \in {"rejected_one_shot", "rejected_cold_victims"}) =>
        (len = lastOldLen /\ bytes = lastOldBytes /\ lastEvicted = 0)

\* Rule 3 (DC-2): Disabled-cache rejections must report `too_large` iff the
\* weight actually exceeded the configured byte limit, and `by_admission`
\* otherwise (e.g. `max_entries == 0` with small weight, or `weight == 0`).
DisabledRejectionStatAccurate ==
    (lastOutcome = "disabled_insert") =>
        IF lastNewW > lastLimitBytes
        THEN lastStatBucket = "too_large"
        ELSE lastStatBucket = "by_admission"

\* Probes (declared after real invariants).
ProbeUpdateRejectedOneShot == ~(lastWasRes /\ lastOutcome = "rejected_one_shot")
ProbeUpdateRejectedCold    == ~(lastWasRes /\ lastOutcome = "rejected_cold_victims")
ProbeUpdateEvicting        == lastOutcome # "updated_evicting"
ProbeUpdatedInPlace        == lastOutcome # "updated"
ProbeAbsentEvicting        == ~(lastWasRes = FALSE /\ lastOutcome = "admitted_evicting")
ProbeDisabledOverLimit     == ~(lastOutcome = "disabled_insert" /\ lastNewW > lastLimitBytes)
ProbeDisabledWithinLimit   == ~(lastOutcome = "disabled_insert" /\ lastNewW <= lastLimitBytes)
=============================================================================
