-------------------------- MODULE BatchTable --------------------------
\* Model of the explicit `BatchTable<V, E>` enum (`Empty { base_id } |
\* NonEmpty { base_id, first, extra }`) in `crates/artemis-dataloader/src/loader/state.rs`.
\*
\* Checks every operation (`push`, `get`, `pop_last`, `clear_keeping`) including
\* hostile calls (empty `pop_last`, mismatched `pop_last`,
\* stale/out-of-range/empty `get`,
\* and `u32::MAX` overflow bounds abstracted to `MaxId = 3`).
\*
\* Bounds:
\*   MaxId  = 3 (abstracting `u32::MAX`)
\*   MaxOps = 5 (model-only action bound)
\*
\* Rerun:
\*   node /path/to/fix-implicit-states/scripts/check.mjs crates/artemis-dataloader/spec/BatchTable.tla
EXTENDS Naturals, FiniteSets

MaxId == 3
MaxOps == 5
Ids == 0..MaxId

VARIABLES
    phase,            \* "Empty" | "NonEmpty"
    baseId,           \* 0..MaxId
    extraLen,         \* 0..MaxId (always 0 when phase = "Empty")
    everReleasedIds,  \* model-only ghost set: batch IDs cleared by `clear_keeping`
    ops,              \* model-only action bound (0..MaxOps)
    lastReject,       \* "none" | "pushOverflow" | "clearOverflow" | "popEmpty" | "popMismatch" | "getEmpty" | "getStale" | "getOutOfRange"
    keptPending,      \* model-only probe flag: TRUE while the latest step is a `clear_keeping(Some(pending))` that released IDs
    rolledBackToEmpty \* model-only probe flag: TRUE after NonEmpty(extraLen=0) -> Empty via pop_last

vars == <<phase, baseId, extraLen, everReleasedIds, ops, lastReject, keptPending, rolledBackToEmpty>>

ActiveIds ==
    IF phase = "Empty"
    THEN {}
    ELSE baseId..(baseId + extraLen)

Count ==
    IF phase = "Empty"
    THEN 0
    ELSE 1 + extraLen

Init ==
    /\ phase = "Empty"
    /\ baseId = 0
    /\ extraLen = 0
    /\ everReleasedIds = {}
    /\ ops = 0
    /\ lastReject = "none"
    /\ keptPending = FALSE
    /\ rolledBackToEmpty = FALSE

\* `BatchTable::push`:
\* - Empty { base_id } -> NonEmpty { base_id, first, extra: [] }, returns `base_id`.
\* - NonEmpty { base_id, first, extra } -> checks `base_id + extra.len() + 1 <= MaxId`,
\*   pushes to `extra`, returns `base_id + extra.len()`.
Push ==
    /\ ops < MaxOps
    /\ IF phase = "Empty"
       THEN /\ phase' = "NonEmpty"
            /\ extraLen' = 0
            /\ lastReject' = "none"
       ELSE IF baseId + extraLen + 1 <= MaxId
       THEN /\ phase' = "NonEmpty"
            /\ extraLen' = extraLen + 1
            /\ lastReject' = "none"
       ELSE \* Overflow panics BEFORE mutating `phase`, `baseId`, or `extraLen`.
            /\ UNCHANGED <<phase, extraLen>>
            /\ lastReject' = "pushOverflow"
    /\ keptPending' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<baseId, everReleasedIds, rolledBackToEmpty>>

\* `BatchTable::get(id)` on a valid active ID: direct read without `.expect()`.
GetValid(id) ==
    /\ ops < MaxOps
    /\ phase = "NonEmpty"
    /\ id \in ActiveIds
    /\ lastReject' = "none"
    /\ keptPending' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<phase, baseId, extraLen, everReleasedIds, rolledBackToEmpty>>

\* `BatchTable::get(id)` on Empty or stale/out-of-range ID: panics cleanly.
GetInvalid(id) ==
    /\ ops < MaxOps
    /\ id \in Ids
    /\ (phase = "Empty" \/ id \notin ActiveIds)
    /\ lastReject' = IF phase = "Empty" THEN "getEmpty"
                      ELSE IF id < baseId THEN "getStale"
                      ELSE "getOutOfRange"
    /\ keptPending' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<phase, baseId, extraLen, everReleasedIds, rolledBackToEmpty>>

\* `BatchTable::pop_last(expected_id)` with matching last ID:
\* - extraLen = 0 -> transitions NonEmpty -> Empty preserving `baseId`.
\* - extraLen > 0 -> decrements `extraLen`.
PopLastValid ==
    /\ ops < MaxOps
    /\ phase = "NonEmpty"
    /\ IF extraLen = 0
       THEN /\ phase' = "Empty"
            /\ extraLen' = 0
            /\ rolledBackToEmpty' = TRUE
       ELSE /\ phase' = "NonEmpty"
            /\ extraLen' = extraLen - 1
            /\ UNCHANGED rolledBackToEmpty
    /\ lastReject' = "none"
    /\ keptPending' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<baseId, everReleasedIds>>

\* `BatchTable::pop_last(expected_id)` on Empty or with mismatched expected_id:
\* panics cleanly BEFORE mutating `phase`, `baseId`, or `extraLen`.
PopLastInvalid(expectedId) ==
    /\ ops < MaxOps
    /\ expectedId \in Ids
    /\ (phase = "Empty" \/ expectedId # baseId + extraLen)
    /\ lastReject' = IF phase = "Empty" THEN "popEmpty" ELSE "popMismatch"
    /\ keptPending' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<phase, baseId, extraLen, everReleasedIds, rolledBackToEmpty>>

\* `BatchTable::clear_keeping(pending)`:
\* Checks `base_id + count <= MaxId` BEFORE mutating state, advances `base_id`
\* past all cleared IDs, and transitions to `NonEmpty { base_id: new_base, .. }`
\* if `keepPending` else `Empty { base_id: new_base }`.
ClearKeeping(keepPending) ==
    /\ ops < MaxOps
    /\ IF baseId + Count <= MaxId
       THEN /\ baseId' = baseId + Count
            /\ everReleasedIds' = everReleasedIds \cup ActiveIds
            /\ phase' = IF keepPending THEN "NonEmpty" ELSE "Empty"
            /\ extraLen' = 0
            /\ keptPending' = (keepPending /\ phase = "NonEmpty")
            /\ lastReject' = "none"
       ELSE \* Overflow panics BEFORE mutating `phase`, `baseId`, or `extraLen`.
            /\ UNCHANGED <<phase, baseId, extraLen, everReleasedIds>>
            /\ keptPending' = FALSE
            /\ lastReject' = "clearOverflow"
    /\ ops' = ops + 1
    /\ UNCHANGED rolledBackToEmpty

Terminated ==
    /\ ops = MaxOps
    /\ UNCHANGED vars

Next ==
    \/ Push
    \/ \E id \in Ids : GetValid(id)
    \/ \E id \in Ids : GetInvalid(id)
    \/ PopLastValid
    \/ \E id \in Ids : PopLastInvalid(id)
    \/ \E keep \in BOOLEAN : ClearKeeping(keep)
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---- Invariants & Action Properties ----

TypeOK ==
    /\ phase \in {"Empty", "NonEmpty"}
    /\ baseId \in Ids
    /\ extraLen \in 0..MaxId
    /\ everReleasedIds \subseteq Ids
    /\ ops \in 0..MaxOps
    /\ lastReject \in {"none", "pushOverflow", "clearOverflow", "popEmpty", "popMismatch", "getEmpty", "getStale", "getOutOfRange"}
    /\ keptPending \in BOOLEAN
    /\ rolledBackToEmpty \in BOOLEAN

\* Rule 1: `Empty` never carries `extra` entries (unrepresentable in Rust enum).
EmptyHasNoExtra ==
    phase = "Empty" => extraLen = 0

\* Rule 2: Every active batch ID lies within `0..MaxId` (never overflows `u32`).
ActiveIdsWithinBounds ==
    phase = "NonEmpty" => baseId + extraLen <= MaxId

\* Rule 3: No batch ID released by `clear_keeping` is ever assigned again.
ReleasedIdsNeverReused ==
    ActiveIds \cap everReleasedIds = {}

\* Rule 4: `baseId` never decreases across any step.
BaseIdMonotonic ==
    [][baseId' >= baseId]_vars

\* ---- Probes (most specific first; every probe must be REACHABLE) ----

ProbeClearOverflow == lastReject # "clearOverflow"
ProbePushOverflow == lastReject # "pushOverflow"
ProbePopMismatchRejected == lastReject # "popMismatch"
ProbePopEmptyRejected == lastReject # "popEmpty"
ProbeGetStaleRejected == lastReject # "getStale"
ProbeGetOutOfRangeRejected == lastReject # "getOutOfRange"
ProbeGetEmptyRejected == lastReject # "getEmpty"
ProbeRollbackToEmpty == ~(phase = "Empty" /\ rolledBackToEmpty)
ProbeClearKeepingPending == ~(keptPending /\ phase = "NonEmpty" /\ baseId > 0 /\ extraLen = 0)
ProbeClearToEmpty == ~(phase = "Empty" /\ baseId > 0 /\ everReleasedIds # {})
ProbeManyBatches == ~(phase = "NonEmpty" /\ extraLen >= 2)
=============================================================================
