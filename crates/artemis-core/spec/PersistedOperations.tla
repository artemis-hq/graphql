------------------------- MODULE PersistedOperations -------------------------
\* Explicit state machine model of `PersistedOperations`
\* (crates/artemis-core/src/persisted.rs) and deferred validation commit
\* (crates/artemis-core/src/instrumentation/runners.rs).
\*
\* Mirrors the five decision and lifecycle tables in `src/persisted.rs`
\* (`DecideRequestPlan` is exhaustively checked by
\* `persisted::state_machine_tests::decide_parts_matches_the_spec_on_every_request_shape`):
\*   - `DecideRequestPlan`        <-> `PersistedOperations::decide_parts` (80 rows)
\*   - `ResolveRegistrationPlan`  <-> `PersistedOperations::resolve_registration` (20 rows)
\*   - `CarriedDecisionAction`    <-> `carried_decision_action` (8 rows)
\*   - `ValidateStageAction`      <-> `validate_stage_action` (12 rows)
\*   - `ValidateCommitAction`     <-> `validate_commit_action` (6 rows)
\*
\* The 4 implicit fields are replaced by one explicit 5-variant `PersistedMode`
\* enum (`Modes`), making the 19 invalid configurations unrepresentable.
\*
\* Two documents: `docA` (present in the trusted manifest when the mode has a
\* trusted store, with id `idA` and sha256 `v1A`) and `docB` (arbitrary
\* document not in the manifest, sha256 `v1B`). Up to `MaxRequests = 2`
\* sequential requests with APQ eviction, hostile outer `on_request_start`
\* mutations after `PersistedDecision::attach`, and outer validators that may
\* reject after `PersistedOperations::wrap_validate` returns.
EXTENDS Integers, FiniteSets

MaxRequests == 2

Modes == {
    "apq_only",
    "apq_not_supported",
    "allow_list",
    "permissive",
    "permissive_apq"
}

Queries == {"none", "docA", "docB"}
DocIds  == {"none", "idA", "idUnknown"}
PqExts  == {"absent", "v1A", "v1B", "v1Bad", "unsupported", "malformed"}

ExtKind(ext) ==
    IF ext = "absent"           THEN "absent"
    ELSE IF ext = "unsupported" THEN "unsupported"
    ELSE IF ext = "malformed"   THEN "malformed"
    ELSE "v1"

StartOutcomes == {
    "none", "continue",
    "respond_not_supported", "respond_only", "respond_ambiguous",
    "respond_id_and_body", "respond_unsupported_ver", "respond_hash_mismatch",
    "respond_not_found", "respond_not_in_list",
    "validated_manifest_hit", "validated_apq_hit",
    "pending_manifest", "pending_apq_a", "pending_apq_b"
}

ValEnvs == [innerOk : BOOLEAN, outerOk : BOOLEAN, shallow : BOOLEAN]
Reqs == [q : Queries, d : DocIds, ext : PqExts]
EmptyReq == [q |-> "none", d |-> "none", ext |-> "absent"]

\* ---------------------------------------------------------------------------
\* Pure transition / decision tables (exact mirror of src/persisted.rs)
\* ---------------------------------------------------------------------------

\* Exact 80-row mirror of `decide_parts` (src/persisted.rs).
DecideRequestPlan(mode, hasQ, hasD, extKind) ==
    IF mode = "apq_not_supported" THEN
        IF ~hasD /\ extKind = "absent" THEN "continue"
        ELSE "reject_not_supported"
    ELSE IF mode = "allow_list" THEN
        IF hasQ THEN "reject_only"
        ELSE IF hasD /\ extKind # "absent" THEN "reject_ambiguous"
        ELSE IF hasD THEN "lookup_trusted_doc_id"
        ELSE IF extKind = "absent"      THEN "reject_only"
        ELSE IF extKind = "v1"          THEN "lookup_trusted_pq_id"
        ELSE IF extKind = "unsupported" THEN "reject_unsupported_ver"
        ELSE "reject_not_in_list"
    ELSE IF mode = "apq_only" THEN
        IF hasD /\ extKind # "absent" THEN "reject_ambiguous"
        ELSE IF hasD THEN
            IF hasQ THEN "reject_id_and_body" ELSE "reject_not_supported"
        ELSE IF extKind = "absent"      THEN "continue"
        ELSE IF extKind = "unsupported" THEN "reject_unsupported_ver"
        ELSE IF extKind = "malformed"   THEN
            IF hasQ THEN "reject_hash_mismatch" ELSE "reject_not_found"
        ELSE \* v1
            IF hasQ THEN "register_apq" ELSE "lookup_apq"
    ELSE IF mode = "permissive" THEN
        IF hasD /\ extKind # "absent" THEN "reject_ambiguous"
        ELSE IF hasD THEN
            IF hasQ THEN "reject_id_and_body" ELSE "lookup_trusted_doc_id"
        ELSE IF extKind = "absent"      THEN "continue"
        ELSE IF extKind = "unsupported" THEN "reject_unsupported_ver"
        ELSE IF extKind = "malformed"   THEN
            IF hasQ THEN "reject_id_and_body" ELSE "reject_not_in_list"
        ELSE \* v1
            IF hasQ THEN "reject_id_and_body" ELSE "lookup_trusted_pq_id"
    ELSE \* permissive_apq
        IF hasD /\ extKind # "absent" THEN "reject_ambiguous"
        ELSE IF hasD THEN
            IF hasQ THEN "reject_id_and_body" ELSE "lookup_trusted_doc_id"
        ELSE IF extKind = "absent"      THEN "continue"
        ELSE IF extKind = "unsupported" THEN "reject_unsupported_ver"
        ELSE IF extKind = "malformed"   THEN
            IF hasQ THEN "reject_hash_mismatch" ELSE "reject_not_found"
        ELSE \* v1
            IF hasQ THEN "register_trusted_or_apq" ELSE "lookup_trusted_then_apq"

\* Exact 20-row mirror of `resolve_registration` (src/persisted.rs).
ResolveRegistrationPlan(hashMatches, trustedKind, apqHit) ==
    IF ~hashMatches THEN "hash_mismatch"
    ELSE IF trustedKind = "manifest_validated" THEN "use_manifest_validated"
    ELSE IF trustedKind = "manifest_cold"      THEN "warm_manifest_slot"
    ELSE IF trustedKind = "custom_validated"   THEN "use_custom_validated"
    ELSE IF trustedKind = "custom_source"      THEN "continue_without_apq"
    ELSE IF apqHit                             THEN "use_apq_hit"
    ELSE "pending_apq_register"

\* Exact 8-row mirror of `carried_decision_action` (src/persisted.rs).
CarriedDecisionAction(present, ownerMatches, fpMatches) ==
    IF present /\ ownerMatches /\ fpMatches  THEN "reuse"
    ELSE IF present /\ ownerMatches          THEN "discard_and_redecide"
    ELSE "redecide"

\* Exact 12-row mirror of `validate_stage_action` (src/persisted.rs).
ValidateStageAction(innerOk, shallow, stateKind) ==
    IF innerOk /\ shallow /\ stateKind = "pending_apq"      THEN "stage_apq"
    ELSE IF innerOk /\ shallow /\ stateKind = "pending_manifest" THEN "stage_manifest"
    ELSE "none"

\* Exact 6-row mirror of `validate_commit_action` (src/persisted.rs).
ValidateCommitAction(outerChainOk, staged) ==
    IF outerChainOk /\ staged = "stage_apq"      THEN "commit_apq"
    ELSE IF outerChainOk /\ staged = "stage_manifest" THEN "commit_manifest"
    ELSE "discard"

\* ---------------------------------------------------------------------------
\* State variables
\* ---------------------------------------------------------------------------

VARIABLES
    mode,               \* Modes (explicit 5-variant PersistedMode)
    env,                \* ValEnvs
    manifestCached,     \* OnceLock<CachedManifestEntry> for docA
    apqDocForA,         \* "none" | "docA" | "docB"
    apqHasB,            \* BOOLEAN
    pc,                 \* "idle" | "pre_resolved" | "decided"
    reqCount,           \* 0..MaxRequests (model-only bound)
    req,                \* Reqs
    carriedAction,      \* "none" | "pending_manifest" | "pending_apq_a" | "pending_apq_b"
    carriedFp,          \* Reqs (CarriedFingerprint captured in __resolve_for_server)
    carriedOwnerOk,     \* BOOLEAN (whether CarriedDecision came from this instance)
    mutatedAfterAttach, \* ghost: outer hook mutated request after attach
    carriedStatus,      \* "none" | "reused" | "discarded" | "redecided"
    startOutcome,       \* StartOutcomes
    execDoc,            \* "none" | "docA" | "docB"
    lastResult          \* "none" | "data" | "rejected_start" | "rejected_validate"

vars == <<
    mode, env, manifestCached, apqDocForA, apqHasB,
    pc, reqCount, req,
    carriedAction, carriedFp, carriedOwnerOk,
    mutatedAfterAttach, carriedStatus,
    startOutcome, execDoc, lastResult
>>

TypeOK ==
    /\ mode \in Modes
    /\ env \in ValEnvs
    /\ manifestCached \in BOOLEAN
    /\ apqDocForA \in {"none", "docA", "docB"}
    /\ apqHasB \in BOOLEAN
    /\ pc \in {"idle", "pre_resolved", "decided"}
    /\ reqCount \in 0..MaxRequests
    /\ req \in Reqs
    /\ carriedAction \in {"none", "pending_manifest", "pending_apq_a", "pending_apq_b"}
    /\ carriedFp \in Reqs
    /\ carriedOwnerOk \in BOOLEAN
    /\ mutatedAfterAttach \in BOOLEAN
    /\ carriedStatus \in {"none", "reused", "discarded", "redecided"}
    /\ startOutcome \in StartOutcomes
    /\ execDoc \in {"none", "docA", "docB"}
    /\ lastResult \in {"none", "data", "rejected_start", "rejected_validate"}

Init ==
    /\ mode \in Modes
    /\ env \in ValEnvs
    /\ manifestCached = FALSE
    /\ apqDocForA = "none"
    /\ apqHasB = FALSE
    /\ pc = "idle"
    /\ reqCount = 0
    /\ req = EmptyReq
    /\ carriedAction = "none"
    /\ carriedFp = EmptyReq
    /\ carriedOwnerOk = FALSE
    /\ mutatedAfterAttach = FALSE
    /\ carriedStatus = "none"
    /\ startOutcome = "none"
    /\ execDoc = "none"
    /\ lastResult = "none"

\* Execute `decide_parts` driven by `DecideRequestPlan` and `ResolveRegistrationPlan`.
DecideParts(q, d, ext) ==
    LET plan == DecideRequestPlan(mode, q # "none", d # "none", ExtKind(ext)) IN
    IF plan = "continue"               THEN "continue"
    ELSE IF plan = "reject_not_supported"   THEN "respond_not_supported"
    ELSE IF plan = "reject_only"            THEN "respond_only"
    ELSE IF plan = "reject_ambiguous"       THEN "respond_ambiguous"
    ELSE IF plan = "reject_id_and_body"     THEN "respond_id_and_body"
    ELSE IF plan = "reject_unsupported_ver" THEN "respond_unsupported_ver"
    ELSE IF plan = "reject_hash_mismatch"   THEN "respond_hash_mismatch"
    ELSE IF plan = "reject_not_found"       THEN "respond_not_found"
    ELSE IF plan = "reject_not_in_list"     THEN "respond_not_in_list"
    ELSE IF plan = "lookup_trusted_doc_id"  THEN
        IF d = "idA" THEN
            IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
        ELSE "respond_not_in_list"
    ELSE IF plan = "lookup_trusted_pq_id"   THEN
        IF ext = "v1A" THEN
            IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
        ELSE "respond_not_in_list"
    ELSE IF plan = "lookup_apq"             THEN
        IF ext = "v1A" /\ apqDocForA # "none" THEN "validated_apq_hit"
        ELSE IF ext = "v1B" /\ apqHasB        THEN "validated_apq_hit"
        ELSE "respond_not_found"
    ELSE IF plan = "lookup_trusted_then_apq" THEN
        IF ext = "v1A" THEN
            IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
        ELSE IF ext = "v1B" /\ apqHasB THEN "validated_apq_hit"
        ELSE "respond_not_found"
    ELSE \* register_apq | register_trusted_or_apq
        LET hashMatches == (ext = "v1A" /\ q = "docA") \/ (ext = "v1B" /\ q = "docB")
            trustedKind ==
                IF plan = "register_trusted_or_apq" /\ ext = "v1A" /\ q = "docA" THEN
                    IF manifestCached THEN "manifest_validated" ELSE "manifest_cold"
                ELSE "none"
            apqHit ==
                IF ext = "v1A" THEN apqDocForA # "none"
                ELSE IF ext = "v1B" THEN apqHasB
                ELSE FALSE
            regOut == ResolveRegistrationPlan(hashMatches, trustedKind, apqHit)
        IN
        IF regOut = "hash_mismatch"          THEN "respond_hash_mismatch"
        ELSE IF regOut = "use_manifest_validated" THEN "validated_manifest_hit"
        ELSE IF regOut = "warm_manifest_slot"     THEN "pending_manifest"
        ELSE IF regOut = "use_apq_hit"            THEN "validated_apq_hit"
        ELSE IF ext = "v1A"                       THEN "pending_apq_a"
        ELSE "pending_apq_b"

IsReject(o) ==
    o \in {
        "respond_not_supported", "respond_only", "respond_ambiguous",
        "respond_id_and_body", "respond_unsupported_ver", "respond_hash_mismatch",
        "respond_not_found", "respond_not_in_list"
    }

IsFullPipelineOutcome(o) ==
    o \in {"pending_manifest", "pending_apq_a", "pending_apq_b"}

ExecDocOf(o, q, ext) ==
    IF IsReject(o) THEN "none"
    ELSE IF o \in {"validated_manifest_hit", "pending_manifest"} THEN "docA"
    ELSE IF o = "validated_apq_hit" THEN (IF ext = "v1A" THEN apqDocForA ELSE "docB")
    ELSE q

\* Action 1: Direct hook pipeline request (`on_request_start` without carried decision).
StartHookRequest(q, d, ext) ==
    /\ pc = "idle"
    /\ reqCount < MaxRequests
    /\ LET o == DecideParts(q, d, ext) IN
       /\ req' = [q |-> q, d |-> d, ext |-> ext]
       /\ carriedAction' = "none"
       /\ carriedFp' = EmptyReq
       /\ carriedOwnerOk' = FALSE
       /\ mutatedAfterAttach' = FALSE
       /\ carriedStatus' = "none"
       /\ startOutcome' = o
       /\ pc' = IF IsReject(o) THEN "idle" ELSE "decided"
       /\ reqCount' = IF IsReject(o) THEN reqCount + 1 ELSE reqCount
       /\ execDoc' = ExecDocOf(o, q, ext)
       /\ lastResult' = IF IsReject(o) THEN "rejected_start" ELSE lastResult
    /\ UNCHANGED <<mode, env, manifestCached, apqDocForA, apqHasB>>

\* Action 2: `__resolve_for_server` returns `NeedsFullPipeline` and attaches
\* `CarriedDecision` with `CarriedFingerprint` (owner may or may not match).
PreResolveNeedsFullPipeline(q, d, ext, ownerOk) ==
    /\ pc = "idle"
    /\ reqCount < MaxRequests
    /\ LET o == DecideParts(q, d, ext) IN
       /\ IsFullPipelineOutcome(o)
       /\ pc' = "pre_resolved"
       /\ req' = [q |-> q, d |-> d, ext |-> ext]
       /\ carriedAction' = o
       /\ carriedFp' = [q |-> q, d |-> d, ext |-> ext]
       /\ carriedOwnerOk' = ownerOk
       /\ mutatedAfterAttach' = FALSE
       /\ carriedStatus' = "none"
       /\ startOutcome' = "none"
       /\ execDoc' = "none"
    /\ UNCHANGED <<mode, env, manifestCached, apqDocForA, apqHasB, reqCount, lastResult>>

\* Action 3: Outer `on_request_start` hook mutates `(query, document_id, extensions)`.
OuterMutateRequest(q2, d2, ext2) ==
    /\ pc = "pre_resolved"
    /\ ~mutatedAfterAttach
    /\ (q2 # req.q \/ d2 # req.d \/ ext2 # req.ext)
    /\ req' = [q |-> q2, d |-> d2, ext |-> ext2]
    /\ mutatedAfterAttach' = TRUE
    /\ UNCHANGED <<mode, env, manifestCached, apqDocForA, apqHasB,
                   pc, reqCount, carriedAction, carriedFp, carriedOwnerOk,
                   carriedStatus, startOutcome, execDoc, lastResult>>

\* Action 4: `decide_request` runs `CarriedDecisionAction` to reuse, discard,
\* or re-decide cleanly.
DecideAfterAttach ==
    /\ pc = "pre_resolved"
    /\ LET fpMatches == (req.q = carriedFp.q /\ req.d = carriedFp.d /\ req.ext = carriedFp.ext)
           act == CarriedDecisionAction(carriedAction # "none", carriedOwnerOk, fpMatches)
           o   == IF act = "reuse" THEN carriedAction
                  ELSE DecideParts(req.q, req.d, req.ext)
       IN
       /\ carriedStatus' =
            IF act = "reuse" THEN "reused"
            ELSE IF act = "discard_and_redecide" THEN "discarded"
            ELSE "redecided"
       /\ carriedAction' = IF act = "redecide" THEN carriedAction ELSE "none"
       /\ startOutcome' = o
       /\ pc' = IF IsReject(o) THEN "idle" ELSE "decided"
       /\ reqCount' = IF IsReject(o) THEN reqCount + 1 ELSE reqCount
       /\ execDoc' = ExecDocOf(o, req.q, req.ext)
       /\ lastResult' = IF IsReject(o) THEN "rejected_start" ELSE lastResult
    /\ UNCHANGED <<mode, env, manifestCached, apqDocForA, apqHasB,
                   req, carriedFp, carriedOwnerOk, mutatedAfterAttach>>

\* Action 5: Parse + validate (`wrap_validate` stages via `ValidateStageAction`,
\* `run_validate_chain` commits via `ValidateCommitAction` only after `outerOk`).
RunValidate ==
    /\ pc = "decided"
    /\ LET isHit     == startOutcome \in {"validated_manifest_hit", "validated_apq_hit"}
           passInner == isHit \/ env.innerOk
           chainOk   == passInner /\ env.outerOk
           passAll   == chainOk /\ env.shallow
           stateKind ==
                IF startOutcome = "pending_manifest" THEN "pending_manifest"
                ELSE IF startOutcome \in {"pending_apq_a", "pending_apq_b"} THEN "pending_apq"
                ELSE "validated_hit"
           staged == IF execDoc # "none"
                     THEN ValidateStageAction(passInner, env.shallow, stateKind)
                     ELSE "none"
           commit == ValidateCommitAction(chainOk, staged)
       IN
       /\ manifestCached' =
            IF commit = "commit_manifest" THEN TRUE ELSE manifestCached
       /\ apqDocForA' =
            IF commit = "commit_apq" /\ startOutcome = "pending_apq_a"
            THEN execDoc
            ELSE apqDocForA
       /\ apqHasB' =
            IF commit = "commit_apq" /\ startOutcome = "pending_apq_b"
            THEN TRUE
            ELSE apqHasB
       /\ lastResult' = IF execDoc # "none" /\ passAll THEN "data" ELSE "rejected_validate"
       /\ pc' = "idle"
       /\ reqCount' = reqCount + 1
    /\ UNCHANGED <<mode, env, req, carriedAction, carriedFp, carriedOwnerOk,
                   mutatedAfterAttach, carriedStatus, startOutcome, execDoc>>

\* Action 6: Evict bounded APQ cache (manifest `OnceLock` is never evicted).
EvictApq ==
    /\ pc = "idle"
    /\ (apqDocForA # "none" \/ apqHasB)
    /\ apqDocForA' = "none"
    /\ apqHasB' = FALSE
    /\ UNCHANGED <<mode, env, manifestCached,
                   pc, reqCount, req,
                   carriedAction, carriedFp, carriedOwnerOk,
                   mutatedAfterAttach, carriedStatus, startOutcome, execDoc,
                   lastResult>>

Terminated ==
    /\ pc = "idle"
    /\ reqCount = MaxRequests
    /\ UNCHANGED vars

Next ==
    \/ \E q \in Queries, d \in DocIds, ext \in PqExts : StartHookRequest(q, d, ext)
    \/ \E q \in Queries, d \in DocIds, ext \in PqExts, ow \in BOOLEAN :
          PreResolveNeedsFullPipeline(q, d, ext, ow)
    \/ \E q2 \in Queries, d2 \in DocIds, ext2 \in PqExts : OuterMutateRequest(q2, d2, ext2)
    \/ DecideAfterAttach
    \/ RunValidate
    \/ EvictApq
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants

\* PO-1: `apq_not_supported` rejects ANY request carrying `documentId` (even
\* alongside `query`) with `PERSISTED_QUERY_NOT_SUPPORTED`.
NotSupportedRejectsDocIdWithQuery ==
    (mode = "apq_not_supported" /\ req.d # "none" /\ startOutcome # "none")
        => startOutcome = "respond_not_supported"

\* PO-2a: Trusted manifest entry `docA` is never duplicated into APQ.
TrustedEntryNeverDuplicatedInApq ==
    (mode \in {"allow_list", "permissive", "permissive_apq"}) => (apqDocForA = "none")

\* PO-2b: In `permissive_apq`, a registration matching a warm manifest entry
\* hits the manifest directly without re-parsing or pending APQ registration.
WarmManifestRegistrationHitsManifest ==
    (mode = "permissive_apq" /\ pc = "decided" /\ manifestCached
     /\ req.q = "docA" /\ req.d = "none" /\ req.ext = "v1A")
        => startOutcome = "validated_manifest_hit"

\* PO-3a: Manifest `OnceLock` is only latched after full validation + depth pass.
ManifestCacheOnlyWhenFullyValid ==
    manifestCached => (env.innerOk /\ env.shallow /\ env.outerOk)

\* PO-3b: APQ cache only admits entries after full validation + depth pass.
ApqOnlyWhenFullyValid ==
    (apqDocForA # "none" \/ apqHasB) => (env.innerOk /\ env.shallow /\ env.outerOk)

\* PO-4a: A carried decision is never reused when inputs changed or owner differs.
NoStaleCarriedDecision ==
    carriedStatus = "reused" => (~mutatedAfterAttach /\ carriedOwnerOk)

\* PO-4b: APQ cache under `sha256(docA)` never holds any AST other than `docA`.
NoApqCachePoisoning ==
    apqDocForA \in {"none", "docA"}

\* Strict allow-list never executes a request carrying a `query` body.
AllowListRejectsQueryBody ==
    (mode = "allow_list" /\ pc = "decided") => req.q = "none"

-----------------------------------------------------------------------------
\* Probes (must all be REACHABLE)

ProbeManifestWarmHit               == startOutcome # "validated_manifest_hit"
ProbeManifestWarmViaRegistration   == ~(mode = "permissive_apq" /\ pc = "decided" /\ manifestCached /\ req.q = "docA" /\ req.ext = "v1A" /\ startOutcome = "validated_manifest_hit")
ProbeApqHit                        == startOutcome # "validated_apq_hit"
ProbeApqNotSupportedDocIdWithQuery == ~(mode = "apq_not_supported" /\ req.q # "none" /\ req.d # "none" /\ startOutcome = "respond_not_supported")
ProbeAllowListReject               == ~(mode = "allow_list" /\ startOutcome = "respond_only")
ProbeCarriedReused                 == carriedStatus # "reused"
ProbeCarriedDiscardedOnMutation    == ~(carriedStatus = "discarded" /\ mutatedAfterAttach)
ProbeOuterRejectsWithoutLatching   == ~(lastResult = "rejected_validate" /\ ~env.outerOk /\ env.innerOk /\ env.shallow /\ ~manifestCached)
ProbeEvictApqPreservesManifest     == ~(mode = "permissive_apq" /\ manifestCached /\ apqDocForA = "none" /\ ~apqHasB /\ reqCount >= 1)
=============================================================================
