----------------------- MODULE PersistedOperationsAsIs -----------------------
\* As-is model of `PersistedOperations` (crates/artemis-core/src/persisted.rs):
\* - 4-field implicit mode matrix (`trusted`, `allow_arbitrary`, `apq`,
\*   `explicit_not_supported`, lines 937-1014; 24 representable combinations
\*   where only 5 constructors are valid)
\* - `decide_parts` (lines 1169-1308)
\* - `__resolve_for_server` + `CarriedDecision` + `decide_request`
\*   (lines 1098-1149, 1340-1356)
\* - `TrustedRuntime::Manifest` `OnceLock` caching + `PersistedState` in
\*   `wrap_validate` (lines 788-896, 1423-1459)
\*
\* Two documents: `docA` (present in the trusted manifest when `hasTrusted`,
\* with id `idA` / hash `v1A`) and `docB` (arbitrary document not in the
\* manifest, hash `v1B`).
\*
\* Hostile environment:
\* - Any request shape across all 5 constructed modes (up to `MaxRequests = 2`
\*   sequential requests, plus APQ eviction at any time).
\* - On the server fast path (`__resolve_for_server` -> `NeedsFullPipeline`),
\*   an outer `on_request_start` hook may mutate `query`, `document_id`, or
\*   `extensions` after `PersistedDecision::attach`.
\* - An outer validator (`outerOk`) may reject a document after
\*   `PersistedOperations::wrap_validate` returns `Ok`.
EXTENDS Integers, FiniteSets

MaxRequests == 2

Queries == {"none", "docA", "docB"}
DocIds  == {"none", "idA", "idUnknown"}
PqExts  == {"absent", "v1A", "v1B", "v1Bad", "unsupported", "malformed"}

StartOutcomes == {
    "none", "continue",
    "respond_not_supported", "respond_only", "respond_ambiguous",
    "respond_id_and_body", "respond_unsupported_ver", "respond_hash_mismatch",
    "respond_not_found", "respond_not_in_list",
    "validated_manifest_hit", "validated_apq_hit",
    "pending_manifest", "pending_apq_a", "pending_apq_b"
}

ModeConfigs == {
    [hasTrusted |-> FALSE, allowArbitrary |-> TRUE,  hasApq |-> TRUE,  explicitNotSupported |-> FALSE],
    [hasTrusted |-> FALSE, allowArbitrary |-> TRUE,  hasApq |-> FALSE, explicitNotSupported |-> TRUE],
    [hasTrusted |-> TRUE,  allowArbitrary |-> FALSE, hasApq |-> FALSE, explicitNotSupported |-> FALSE],
    [hasTrusted |-> TRUE,  allowArbitrary |-> TRUE,  hasApq |-> FALSE, explicitNotSupported |-> FALSE],
    [hasTrusted |-> TRUE,  allowArbitrary |-> TRUE,  hasApq |-> TRUE,  explicitNotSupported |-> FALSE]
}

ValEnvs == [innerOk : BOOLEAN, outerOk : BOOLEAN, shallow : BOOLEAN]

Reqs == [q : Queries, d : DocIds, ext : PqExts]
EmptyReq == [q |-> "none", d |-> "none", ext |-> "absent"]

VARIABLES
    \* Implicit 4-field mode matrix (persisted.rs:937-942)
    cfg,                \* ModeConfigs
    \* Fixed validation environment for docA / docB
    env,                \* ValEnvs
    \* Persistent store / cache state across requests
    manifestCached,     \* OnceLock<CachedManifestEntry> for docA (persisted.rs:793)
    apqDocForA,         \* "none" | "docA" | "docB" (AST stored under sha256(docA))
    apqHasB,            \* BOOLEAN (AST stored under sha256(docB))
    \* Per-request lifecycle
    pc,                 \* "idle" | "pre_resolved" | "decided"
    reqCount,           \* 0..MaxRequests (model-only bound)
    req,                \* Reqs
    carriedAction,      \* "none" | "pending_manifest" | "pending_apq_a" | "pending_apq_b"
    mutatedAfterAttach, \* ghost: outer on_request_start mutated request after attach
    reusedStaleCarried, \* ghost: decide_request consumed carriedAction after mutation
    startOutcome,       \* StartOutcomes
    execDoc,            \* "none" | "docA" | "docB"
    lastResult          \* "none" | "data" | "rejected_start" | "rejected_validate"

vars == <<
    cfg, env, manifestCached, apqDocForA, apqHasB,
    pc, reqCount, req, carriedAction,
    mutatedAfterAttach, reusedStaleCarried,
    startOutcome, execDoc, lastResult
>>

TypeOK ==
    /\ cfg \in ModeConfigs
    /\ env \in ValEnvs
    /\ manifestCached \in BOOLEAN
    /\ apqDocForA \in {"none", "docA", "docB"}
    /\ apqHasB \in BOOLEAN
    /\ pc \in {"idle", "pre_resolved", "decided"}
    /\ reqCount \in 0..MaxRequests
    /\ req \in Reqs
    /\ carriedAction \in {"none", "pending_manifest", "pending_apq_a", "pending_apq_b"}
    /\ mutatedAfterAttach \in BOOLEAN
    /\ reusedStaleCarried \in BOOLEAN
    /\ startOutcome \in StartOutcomes
    /\ execDoc \in {"none", "docA", "docB"}
    /\ lastResult \in {"none", "data", "rejected_start", "rejected_validate"}

Init ==
    /\ cfg \in ModeConfigs
    /\ env \in ValEnvs
    /\ manifestCached = FALSE
    /\ apqDocForA = "none"
    /\ apqHasB = FALSE
    /\ pc = "idle"
    /\ reqCount = 0
    /\ req = EmptyReq
    /\ carriedAction = "none"
    /\ mutatedAfterAttach = FALSE
    /\ reusedStaleCarried = FALSE
    /\ startOutcome = "none"
    /\ execDoc = "none"
    /\ lastResult = "none"

\* Exact copy of `PersistedOperations::decide_parts` (persisted.rs:1169-1308).
DecidePartsAsIs(q, d, ext) ==
    LET hasQ == q # "none"
        hasD == d # "none"
    IN
    \* 0. Explicit `PersistedQueryNotSupported` responder (lines 1184-1189).
    IF cfg.explicitNotSupported THEN
        IF ext # "absent" \/ (~hasQ /\ hasD) THEN "respond_not_supported"
        ELSE "continue"
    \* 1. Strict allow-list mode (lines 1193-1223).
    ELSE IF ~cfg.allowArbitrary THEN
        IF hasQ THEN "respond_only"
        ELSE IF hasD /\ ext # "absent" THEN "respond_ambiguous"
        ELSE IF hasD THEN
            IF ~cfg.hasTrusted THEN "respond_not_in_list"
            ELSE IF d = "idA" THEN
                IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
            ELSE "respond_not_in_list"
        ELSE IF ext = "unsupported" THEN "respond_unsupported_ver"
        ELSE IF ext = "malformed"   THEN "respond_not_in_list"
        ELSE IF ext = "absent"      THEN "respond_only"
        ELSE IF ext = "v1A"         THEN
            IF ~cfg.hasTrusted THEN "respond_not_in_list"
            ELSE IF manifestCached THEN "validated_manifest_hit"
            ELSE "pending_manifest"
        ELSE "respond_not_in_list"
    \* 2. Permissive trusted store and/or APQ mode (lines 1226-1307).
    ELSE IF hasD /\ ext # "absent" THEN "respond_ambiguous"
    \* 2a. documentId (lines 1231-1243).
    ELSE IF hasD THEN
        IF hasQ THEN "respond_id_and_body"
        ELSE IF cfg.hasTrusted THEN
            IF d = "idA" THEN
                IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
            ELSE "respond_not_in_list"
        ELSE "respond_not_supported"
    \* 2b. extensions.persistedQuery (lines 1246-1307).
    ELSE IF ext = "absent"      THEN "continue"
    ELSE IF ext = "unsupported" THEN "respond_unsupported_ver"
    ELSE IF ext = "malformed"   THEN
        IF cfg.hasApq THEN (IF hasQ THEN "respond_hash_mismatch" ELSE "respond_not_found")
        ELSE (IF hasQ THEN "respond_id_and_body" ELSE "respond_not_in_list")
    ELSE \* V1 { id } (ext \in {"v1A", "v1B", "v1Bad"})
        IF ~hasQ THEN
            IF cfg.hasTrusted /\ ext = "v1A" THEN
                IF manifestCached THEN "validated_manifest_hit" ELSE "pending_manifest"
            ELSE IF cfg.hasApq THEN
                IF ext = "v1A" /\ apqDocForA # "none" THEN "validated_apq_hit"
                ELSE IF ext = "v1B" /\ apqHasB THEN "validated_apq_hit"
                ELSE "respond_not_found"
            ELSE "respond_not_in_list"
        ELSE \* hasQ /\ V1 (lines 1284-1306)
            IF ~cfg.hasApq THEN "respond_id_and_body"
            ELSE IF ext = "v1A" /\ q = "docA" THEN
                \* AS-IS BUG #2 (line 1296): skips `trusted`, only checks `apq`!
                IF apqDocForA # "none" THEN "validated_apq_hit"
                ELSE "pending_apq_a"
            ELSE IF ext = "v1B" /\ q = "docB" THEN
                IF apqHasB THEN "validated_apq_hit"
                ELSE "pending_apq_b"
            ELSE "respond_hash_mismatch"

IsReject(o) ==
    o \in {
        "respond_not_supported", "respond_only", "respond_ambiguous",
        "respond_id_and_body", "respond_unsupported_ver", "respond_hash_mismatch",
        "respond_not_found", "respond_not_in_list"
    }

IsFullPipelineOutcome(o) ==
    o \in {"pending_manifest", "pending_apq_a", "pending_apq_b"}

\* Action 1: Request starts directly on the hook pipeline (`on_request_start`).
StartHookRequest(q, d, ext) ==
    /\ pc = "idle"
    /\ reqCount < MaxRequests
    /\ LET o == DecidePartsAsIs(q, d, ext) IN
       /\ req' = [q |-> q, d |-> d, ext |-> ext]
       /\ carriedAction' = "none"
       /\ mutatedAfterAttach' = FALSE
       /\ reusedStaleCarried' = FALSE
       /\ startOutcome' = o
       /\ pc' = IF IsReject(o) THEN "idle" ELSE "decided"
       /\ reqCount' = IF IsReject(o) THEN reqCount + 1 ELSE reqCount
       /\ execDoc' =
            IF IsReject(o) THEN "none"
            ELSE IF o \in {"validated_manifest_hit", "pending_manifest"} THEN "docA"
            ELSE IF o = "validated_apq_hit" THEN (IF ext = "v1A" THEN apqDocForA ELSE "docB")
            ELSE q
       /\ lastResult' = IF IsReject(o) THEN "rejected_start" ELSE lastResult
    /\ UNCHANGED <<cfg, env, manifestCached, apqDocForA, apqHasB>>

\* Action 2: `__resolve_for_server` runs and returns `NeedsFullPipeline`,
\* attaching `CarriedDecision` to `request.data` (persisted.rs:1098-1123, 1343-1348).
PreResolveNeedsFullPipeline(q, d, ext) ==
    /\ pc = "idle"
    /\ reqCount < MaxRequests
    /\ LET o == DecidePartsAsIs(q, d, ext) IN
       /\ IsFullPipelineOutcome(o)
       /\ pc' = "pre_resolved"
       /\ req' = [q |-> q, d |-> d, ext |-> ext]
       /\ carriedAction' = o
       /\ mutatedAfterAttach' = FALSE
       /\ reusedStaleCarried' = FALSE
       /\ startOutcome' = "none"
       /\ execDoc' = "none"
    /\ UNCHANGED <<cfg, env, manifestCached, apqDocForA, apqHasB, reqCount, lastResult>>

\* Action 3: An outer `on_request_start` hook mutates `query`, `document_id`,
\* or `extensions` after `PersistedDecision::attach` (before
\* `PersistedOperations::on_request_start` runs).
OuterMutateRequest(q2, d2, ext2) ==
    /\ pc = "pre_resolved"
    /\ ~mutatedAfterAttach
    /\ (q2 # req.q \/ d2 # req.d \/ ext2 # req.ext)
    /\ req' = [q |-> q2, d |-> d2, ext |-> ext2]
    /\ mutatedAfterAttach' = TRUE
    /\ UNCHANGED <<cfg, env, manifestCached, apqDocForA, apqHasB,
                   pc, reqCount, carriedAction, reusedStaleCarried, startOutcome,
                   execDoc, lastResult>>

\* Action 4: `PersistedOperations::on_request_start` runs after `attach`,
\* consuming `CarriedDecision` blindly without checking request mutations
\* (AS-IS BUG #4, persisted.rs:1134-1149).
ConsumeCarriedAsIs ==
    /\ pc = "pre_resolved"
    /\ LET o == carriedAction IN
       /\ startOutcome' = o
       /\ reusedStaleCarried' = mutatedAfterAttach
       /\ carriedAction' = "none"
       /\ pc' = "decided"
       /\ execDoc' = IF o = "pending_manifest" THEN "docA" ELSE req.q
    /\ UNCHANGED <<cfg, env, manifestCached, apqDocForA, apqHasB,
                   reqCount, req, mutatedAfterAttach, lastResult>>

\* Action 5: Parse + validate + `PersistedOperations::wrap_validate`
\* (persisted.rs:1416-1459).
\* AS-IS BUG #3: `wrap_validate` latches `manifestCached` (and inserts APQ) as
\* soon as `innerOk /\ shallow` holds, BEFORE `outerOk` is checked!
RunValidateAsIs ==
    /\ pc = "decided"
    /\ LET isHit == startOutcome \in {"validated_manifest_hit", "validated_apq_hit"}
           passInner == isHit \/ env.innerOk
           passAll   == passInner /\ env.shallow /\ env.outerOk
           admitNow  == passInner /\ env.shallow
       IN
       /\ manifestCached' =
            IF startOutcome = "pending_manifest" /\ admitNow /\ execDoc # "none"
            THEN TRUE
            ELSE manifestCached
       /\ apqDocForA' =
            IF startOutcome = "pending_apq_a" /\ admitNow /\ execDoc # "none"
            THEN execDoc
            ELSE apqDocForA
       /\ apqHasB' =
            IF startOutcome = "pending_apq_b" /\ admitNow /\ execDoc # "none"
            THEN TRUE
            ELSE apqHasB
       /\ lastResult' = IF execDoc # "none" /\ passAll THEN "data" ELSE "rejected_validate"
       /\ pc' = "idle"
       /\ reqCount' = reqCount + 1
    /\ UNCHANGED <<cfg, env, req, carriedAction,
                   mutatedAfterAttach, reusedStaleCarried, startOutcome, execDoc>>

\* Action 6: Evict APQ cache (trusted manifest `OnceLock` is never evicted).
EvictApq ==
    /\ pc = "idle"
    /\ (apqDocForA # "none" \/ apqHasB)
    /\ apqDocForA' = "none"
    /\ apqHasB' = FALSE
    /\ UNCHANGED <<cfg, env, manifestCached,
                   pc, reqCount, req, carriedAction,
                   mutatedAfterAttach, reusedStaleCarried, startOutcome, execDoc,
                   lastResult>>

Terminated ==
    /\ pc = "idle"
    /\ reqCount = MaxRequests
    /\ UNCHANGED vars

Next ==
    \/ \E q \in Queries, d \in DocIds, ext \in PqExts : StartHookRequest(q, d, ext)
    \/ \E q \in Queries, d \in DocIds, ext \in PqExts : PreResolveNeedsFullPipeline(q, d, ext)
    \/ \E q2 \in Queries, d2 \in DocIds, ext2 \in PqExts : OuterMutateRequest(q2, d2, ext2)
    \/ ConsumeCarriedAsIs
    \/ RunValidateAsIs
    \/ EvictApq
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Intended safety properties

\* Bug #1: `apq_not_supported` must never silently ignore `documentId` and
\* execute `query` when both are sent.
NotSupportedRejectsDocIdWithQuery ==
    (cfg.explicitNotSupported /\ req.d # "none") => startOutcome # "continue"

\* Bug #2: In `trusted_and_apq`, a registration matching a trusted manifest
\* entry must hit/warm the trusted manifest rather than duplicating into APQ.
TrustedEntryNeverDuplicatedInApq ==
    cfg.hasTrusted => (apqDocForA = "none")

\* Bug #3: A manifest entry's permanent `OnceLock` must only be latched after
\* the full validation chain (including outer validators) and `max_depth` pass.
ManifestCacheOnlyWhenFullyValid ==
    manifestCached => (env.innerOk /\ env.shallow /\ env.outerOk)

\* Bug #4a: `CarriedDecision` must never be consumed after an outer hook
\* mutated `query`, `document_id`, or `extensions`.
NoStaleCarriedDecision ==
    ~reusedStaleCarried

\* Bug #4b: APQ cache under `sha256(docA)` must never hold a different AST.
NoApqCachePoisoning ==
    apqDocForA \in {"none", "docA"}

\* Allow-list mode must never execute a request carrying a `query` body.
AllowListRejectsQueryBody ==
    (~cfg.allowArbitrary /\ pc = "decided") => req.q = "none"

-----------------------------------------------------------------------------
\* Probes (must all be REACHABLE)

ProbeManifestWarmHit   == startOutcome # "validated_manifest_hit"
ProbeApqHit            == startOutcome # "validated_apq_hit"
ProbeApqNotSupported   == ~(cfg.explicitNotSupported /\ startOutcome = "respond_not_supported")
ProbeAllowListReject   == ~(~cfg.allowArbitrary /\ startOutcome = "respond_only")
ProbeCarriedUnmutated  == ~(pc = "decided" /\ ~mutatedAfterAttach /\ lastResult = "none" /\ startOutcome \in {"pending_manifest", "pending_apq_a"})
ProbeOuterRejects      == ~(lastResult = "rejected_validate" /\ ~env.outerOk /\ env.innerOk /\ env.shallow)
=============================================================================
