---------------------------- MODULE CacheControl ----------------------------
\* Explicit model of CacheControlInstrumentation (src/cache_control.rs),
\* dynamic/entity cache hints (src/cache_control.rs, src/headers.rs,
\* src/resolver.rs, artemis-federation/src/entity.rs), and incremental
\* execution units (src/incremental/exec.rs, incremental/wire.rs).
\*
\* Four pure transition tables mirror `src/cache_control.rs` row-for-row:
\*   1. `SessionTransition(p, ev)`      <-> `cache_control_transition` (12 pairs)
\*   2. `HeaderMergeTransition(p, ev)`  <-> `header_merge_transition`  (6 pairs)
\*   3. `HeaderEmitDecision(p, z, az)`  <-> `header_emit_decision`     (12 triples)
\*   4. `HintTransition(p, ev)`         <-> `hint_transition`          (9 pairs)
\*
\* Scenarios checked:
\*   - "single": single query with sync + async abstract field, resolver headers
\*     (none, single plugin-form, appended custom `no-store`, appended stricter
\*     `max-age=0, private`, appended `max-age=10, private`), allowZero in {F, T}.
\*   - "initial_complete": `execute_incremental` whose deferred fragment is
\*     unreachable -> `FinalPayload::InitialComplete` (single response).
\*   - "incremental": `execute_incremental` with pending work (`hasNext: true`)
\*     followed by two concurrent follow-up units (`is_incremental_followup`).
\*   - "concurrent_queries": two overlapping trackable queries sharing one
\*     `CacheControlState` (verifying per-ExecutionId isolation and late
\*     post-cancel abstract completions).
\*   - "concurrent_dynamic": two overlapping trackable queries sharing one
\*     `RequestData`/`CacheControlState` where resolvers call
\*     `ResolveContext::set_cache_hint` / `EntityContext::set_cache_hint`
\*     (routed strictly via `response_headers.execution_id()`, never dropped
\*     under `Many` overlap).
\*   - "query_and_untracked": one trackable query overlapping an untracked
\*     execution (mutation/subscription/uninstrumented) sharing `RequestData`
\*     whose resolver sets a dynamic/entity hint (routed by its own non-active
\*     `ExecutionId` or `ExecutionId::NONE`, never contaminating the query).
\*   - "outer_post_apply": resolver (or entity batch) sets a hint that is
\*     applied (including multi-item `Applied -> Applied` apply for entities),
\*     then an outer `FieldWrapper` after `next.resolve.await` (or late entity
\*     write) sets `0/private`, re-opening `Applied -> Pending` via
\*     `HintTransition` so `finish()` folds it and updates the existing path
\*     hint in place without duplicating it.
\*   - "inner_default_override": default-resolved concrete/abstract field
\*     (`!has_custom_resolver`, static `10/private`) wrapped by an inner
\*     `FieldWrapper` setting `60/public`; deferred post-resolve recording
\*     applies the override cleanly (`60/public`, single path hint).
EXTENDS Naturals, Sequences, FiniteSets

Units == {1, 2, 3}

SessionPhases == {"Absent", "Recording"}
SessionEvents == {
    "ExecuteStartTrackable", "ExecuteStartIgnored", "RecordField",
    "ExecuteEndEligible", "ExecuteEndSuppressed", "ExecuteCancelled"
}
SessionActions == {"Open", "Record", "Emit", "Discard", "Ignore"}

\* cache_control_transition(phase, event) -> <<phase', action>>
SessionTransition(p, ev) ==
    CASE ev = "ExecuteStartTrackable" -> <<"Recording", "Open">>
      [] p = "Recording" /\ ev = "ExecuteStartIgnored" -> <<"Absent", "Discard">>
      [] p = "Absent"    /\ ev = "ExecuteStartIgnored" -> <<"Absent", "Ignore">>
      [] p = "Recording" /\ ev = "RecordField"         -> <<"Recording", "Record">>
      [] p = "Absent"    /\ ev = "RecordField"         -> <<"Absent", "Ignore">>
      [] p = "Recording" /\ ev = "ExecuteEndEligible"  -> <<"Absent", "Emit">>
      [] p = "Recording" /\ ev \in {"ExecuteEndSuppressed", "ExecuteCancelled"} -> <<"Absent", "Discard">>
      [] p = "Absent"    /\ ev \in {"ExecuteEndEligible", "ExecuteEndSuppressed", "ExecuteCancelled"} -> <<"Absent", "Ignore">>

HeaderMergePhases == {"NoExisting", "Mergeable", "Custom"}
HeaderMergeEvents == {"PluginForm", "NonPluginForm"}
HeaderMergeActions == {"Restrict", "Preserve"}

\* header_merge_transition(phase, event) -> <<phase', action>>
HeaderMergeTransition(p, ev) ==
    CASE p \in {"NoExisting", "Mergeable"} /\ ev = "PluginForm"    -> <<"Mergeable", "Restrict">>
      [] p \in {"NoExisting", "Mergeable", "Custom"} /\ ev = "NonPluginForm" -> <<"Custom", "Preserve">>
      [] p = "Custom" /\ ev = "PluginForm"                         -> <<"Custom", "Preserve">>

\* header_emit_decision(phase, max_age_is_zero, allow_zero_max_age) -> action
HeaderEmitDecision(p, isZero, allowZero) ==
    CASE p = "Custom"                                       -> "LeaveUntouched"
      [] p = "NoExisting" /\ isZero /\ ~allowZero           -> "LeaveUntouched"
      [] p = "Mergeable"  /\ isZero /\ ~allowZero           -> "RemoveExisting"
      [] p \in {"NoExisting", "Mergeable"} /\ (~isZero \/ allowZero) -> "WriteMerged"

HintPhases == {"Absent", "Pending", "Applied"}
HintEvents == {"Record", "Apply", "Finish"}
HintActions == {"InsertPending", "MergePending", "TakeApplied", "FoldOnFinish", "Ignore"}

\* hint_transition(phase, event) -> <<phase', action>>
HintTransition(p, ev) ==
    CASE p = "Absent"  /\ ev = "Record" -> <<"Pending", "InsertPending">>
      [] p = "Absent"  /\ ev \in {"Apply", "Finish"} -> <<"Absent", "Ignore">>
      [] p = "Pending" /\ ev = "Record" -> <<"Pending", "MergePending">>
      [] p = "Pending" /\ ev = "Apply"  -> <<"Applied", "TakeApplied">>
      [] p = "Pending" /\ ev = "Finish" -> <<"Applied", "FoldOnFinish">>
      [] p = "Applied" /\ ev = "Record" -> <<"Pending", "MergePending">>
      [] p = "Applied" /\ ev = "Apply"  -> <<"Applied", "TakeApplied">>
      [] p = "Applied" /\ ev = "Finish" -> <<"Applied", "Ignore">>

ExistingHeaderSets == {
    <<>>,
    <<"p60">>,
    <<"p60", "custom">>,
    <<"p60", "p0priv">>,
    <<"p60", "p10priv">>
}

Scenarios == {
    "single",
    "initial_complete",
    "incremental",
    "concurrent_queries",
    "concurrent_dynamic",
    "query_and_untracked",
    "outer_post_apply",
    "inner_default_override"
}

DynamicScenarios == {
    "concurrent_dynamic",
    "query_and_untracked",
    "outer_post_apply",
    "inner_default_override"
}

VARIABLES
    scenario,
    allowZero,
    existingHdrs,   \* resolver Cache-Control entries on unit 1
    sessions,       \* [u -> [maxAge, scope, owners, hintPhase, hintAge, hintScope, pathHints]]
    unitPhase,      \* [Units -> "idle" | "running" | "ended" | "cancelled"]
    syncDone,       \* [Units -> BOOLEAN]
    absPhase,       \* [Units -> "none" | "pending" | "inflight" | "done"]
    dynStep,        \* [Units -> "none" | "init" | "hint_written" | "applied" | "reapplied" | "done"]
    lateFlags,      \* [absWrite, absIgnored, hintReopened, hintMultiApplied : BOOLEAN]
    emittedHdr,     \* [Units -> "none" | "p60" | "p60priv" | "p10pub" | "p10priv" | "p0pub" | "p0priv" | "custom_kept" | "wiped_custom" | "removed"]
    emittedExt,     \* [Units -> "none" | "own" | "foreign" | "empty"]
    emittedPathCnt  \* [Units -> 0..2]

vars == <<scenario, allowZero, existingHdrs, sessions, unitPhase, syncDone,
          absPhase, dynStep, lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

AgeVal(a) == CASE a = "0" -> 0 [] a = "10" -> 10 [] a = "60" -> 60
MinAge(a, b) ==
    IF a = "none" THEN b
    ELSE IF b = "none" THEN a
    ELSE IF AgeVal(a) <= AgeVal(b) THEN a ELSE b
MergeScope(a, b) == IF a = "private" \/ b = "private" THEN "private" ELSE "public"

Remove(f, k) == [x \in DOMAIN f \ {k} |-> f[x]]

SessionPhase(u) == IF u \in DOMAIN sessions THEN "Recording" ELSE "Absent"

Trackable(u) ==
    CASE scenario = "incremental"         -> u = 1
      [] scenario = "concurrent_queries"  -> u \in {1, 2}
      [] scenario = "concurrent_dynamic"  -> u \in {1, 2}
      [] scenario = "query_and_untracked" -> u = 1
      [] OTHER                            -> u = 1

EligibleEnd(u) ==
    IF scenario = "incremental" THEN FALSE   \* run_initial sets response.incremental = Some(...) when has_pending
    ELSE TRUE

UnitAllowed(u) ==
    CASE scenario \in {"single", "initial_complete", "outer_post_apply", "inner_default_override"} -> u = 1
      [] scenario \in {"concurrent_queries", "concurrent_dynamic", "query_and_untracked"}          -> u \in {1, 2}
      [] scenario = "incremental" -> IF u = 1 THEN TRUE ELSE unitPhase[1] = "ended"

SyncAge(u)   == "60"
SyncScope(u) == "public"

HasAbstract(s, u) ==
    \/ (s = "single" /\ u = 1)
    \/ (s = "concurrent_queries" /\ u = 1)
    \/ (s = "incremental" /\ u = 2)

EmptySession == [
    maxAge    |-> "none",
    scope     |-> "public",
    owners    |-> {},
    hintPhase |-> "Absent",
    hintAge   |-> "none",
    hintScope |-> "none",
    pathHints |-> 0
]

\* Fold ALL entries of `hdrs` using HeaderMergeTransition + HeaderEmitDecision.
RECURSIVE FoldHeaders(_, _, _, _)
FoldHeaders(hdrs, phase, ma, sc) ==
    IF hdrs = <<>> THEN [phase |-> phase, ma |-> ma, sc |-> sc]
    ELSE
        LET h == Head(hdrs)
            ev == IF h = "custom" THEN "NonPluginForm" ELSE "PluginForm"
            tr == HeaderMergeTransition(phase, ev)
            nPhase == tr[1]
            act == tr[2]
            hAge == IF h = "p60" THEN "60" ELSE IF h = "p10priv" THEN "10" ELSE "0"
            hSc  == IF h = "p60" THEN "public" ELSE "private"
            nMa  == IF act = "Restrict" THEN MinAge(ma, hAge) ELSE ma
            nSc  == IF act = "Restrict" THEN MergeScope(sc, hSc) ELSE sc
        IN FoldHeaders(Tail(hdrs), nPhase, nMa, nSc)

FormatPolicy(ma, sc) ==
    CASE ma = "0"  /\ sc = "private" -> "p0priv"
      [] ma = "0"  /\ sc = "public"  -> "p0pub"
      [] ma = "10" /\ sc = "private" -> "p10priv"
      [] ma = "10" /\ sc = "public"  -> "p10pub"
      [] ma = "60" /\ sc = "private" -> "p60priv"
      [] ma = "60" /\ sc = "public"  -> "p60"

MergeAndEmitHeader(u, ma, sc) ==
    IF ma = "none" THEN "none"
    ELSE
        LET hdrs == IF u = 1 THEN existingHdrs ELSE <<>>
            folded == FoldHeaders(hdrs, "NoExisting", ma, sc)
            dec == HeaderEmitDecision(folded.phase, folded.ma = "0", allowZero)
        IN
        CASE dec = "WriteMerged"    -> FormatPolicy(folded.ma, folded.sc)
          [] dec = "RemoveExisting" -> "removed"
          [] dec = "LeaveUntouched" ->
                IF folded.phase = "Custom" THEN "custom_kept" ELSE "none"

\* Apply dynamic hint override to a static field policy (replace semantics).
OverrideAge(staticAge, hintAge) == IF hintAge # "none" THEN hintAge ELSE staticAge
OverrideScope(staticSc, hintSc) == IF hintSc  # "none" THEN hintSc  ELSE staticSc

\* Record a hint into session `s` via HintTransition(s.hintPhase, "Record") (replace semantics).
\* Entity hints merge with `CacheHint::restrict` instead; the only merge explored here
\* (10/public, then 0/private) gives the same result under both rules, so the model
\* does not tell them apart.
ApplyHintRecord(s, owner, newAge, newSc) ==
    LET tr == HintTransition(s.hintPhase, "Record")
        nPhase == tr[1]
        act == tr[2]
    IN
    CASE act = "InsertPending" -> [s EXCEPT
            !.hintPhase = nPhase,
            !.hintAge   = newAge,
            !.hintScope = newSc,
            !.owners    = s.owners \cup {owner}
        ]
      [] act = "MergePending" -> [s EXCEPT
            !.hintPhase = nPhase,
            !.hintAge   = IF newAge # "none" THEN newAge ELSE s.hintAge,
            !.hintScope = IF newSc  # "none" THEN newSc  ELSE s.hintScope,
            !.owners    = s.owners \cup {owner}
        ]

TypeOK ==
    /\ scenario \in Scenarios
    /\ allowZero \in BOOLEAN
    /\ existingHdrs \in ExistingHeaderSets
    /\ DOMAIN sessions \subseteq Units
    /\ \A u \in DOMAIN sessions :
        /\ sessions[u].maxAge \in {"none", "0", "10", "60"}
        /\ sessions[u].scope \in {"public", "private"}
        /\ sessions[u].owners \subseteq Units
        /\ sessions[u].hintPhase \in HintPhases
        /\ sessions[u].hintAge \in {"none", "0", "10", "60"}
        /\ sessions[u].hintScope \in {"none", "public", "private"}
        /\ sessions[u].pathHints \in 0..2
    /\ unitPhase \in [Units -> {"idle", "running", "ended", "cancelled"}]
    /\ syncDone \in [Units -> BOOLEAN]
    /\ absPhase \in [Units -> {"none", "pending", "inflight", "done"}]
    /\ dynStep \in [Units -> {"none", "init", "hint_written", "applied", "reapplied", "done"}]
    /\ lateFlags.absWrite \in BOOLEAN
    /\ lateFlags.absIgnored \in BOOLEAN
    /\ lateFlags.hintReopened \in BOOLEAN
    /\ lateFlags.hintMultiApplied \in BOOLEAN
    /\ emittedHdr \in [Units -> {"none", "p60", "p60priv", "p10pub", "p10priv", "p0pub", "p0priv",
                               "custom_kept", "wiped_custom", "removed"}]
    /\ emittedExt \in [Units -> {"none", "own", "foreign", "empty"}]
    /\ emittedPathCnt \in [Units -> 0..2]

Init ==
    /\ scenario \in Scenarios
    /\ allowZero \in (IF scenario = "single" THEN BOOLEAN
                      ELSE IF scenario \in {"concurrent_dynamic", "outer_post_apply"} THEN {TRUE}
                      ELSE {FALSE})
    /\ existingHdrs \in (IF scenario = "single" THEN ExistingHeaderSets
                         ELSE IF scenario = "initial_complete" THEN {<<>>, <<"p60", "custom">>}
                         ELSE {<<>>})
    /\ sessions = [u \in {} |-> EmptySession]
    /\ unitPhase = [u \in Units |-> "idle"]
    /\ syncDone = [u \in Units |-> IF scenario \in DynamicScenarios THEN TRUE ELSE FALSE]
    /\ absPhase = [u \in Units |-> IF HasAbstract(scenario, u) THEN "pending" ELSE "none"]
    /\ dynStep = [u \in Units |-> IF scenario \in DynamicScenarios /\ UnitAllowed(u) THEN "init" ELSE "none"]
    /\ lateFlags = [absWrite |-> FALSE, absIgnored |-> FALSE, hintReopened |-> FALSE, hintMultiApplied |-> FALSE]
    /\ emittedHdr = [u \in Units |-> "none"]
    /\ emittedExt = [u \in Units |-> "none"]
    /\ emittedPathCnt = [u \in Units |-> 0]

ExecuteStart(u) ==
    /\ UnitAllowed(u)
    /\ unitPhase[u] = "idle"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "running"]
    /\ LET ev == IF Trackable(u) THEN "ExecuteStartTrackable" ELSE "ExecuteStartIgnored"
           act == SessionTransition(SessionPhase(u), ev)[2]
       IN
       CASE act = "Open" ->
            sessions' = [x \in DOMAIN sessions \cup {u} |->
                IF x = u THEN EmptySession ELSE sessions[x]]
         [] act = "Discard" -> sessions' = Remove(sessions, u)
         [] act = "Ignore"  -> UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase,
                   dynStep, lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

SyncField(u) ==
    /\ scenario \notin DynamicScenarios
    /\ unitPhase[u] = "running"
    /\ ~syncDone[u]
    /\ syncDone' = [syncDone EXCEPT ![u] = TRUE]
    /\ LET act == SessionTransition(SessionPhase(u), "RecordField")[2] IN
       IF act = "Record" THEN
           LET s == sessions[u] IN
           sessions' = [sessions EXCEPT ![u] = [s EXCEPT
               !.maxAge = MinAge(s.maxAge, SyncAge(u)),
               !.scope  = MergeScope(s.scope, SyncScope(u)),
               !.owners = s.owners \cup {u}
           ]]
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, absPhase,
                   dynStep, lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

AbstractStart(u) ==
    /\ unitPhase[u] = "running"
    /\ absPhase[u] = "pending"
    /\ absPhase' = [absPhase EXCEPT ![u] =
            IF SessionPhase(u) = "Recording" THEN "inflight" ELSE "done"]
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, sessions, unitPhase, syncDone,
                   dynStep, lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

AbstractComplete(u) ==
    /\ absPhase[u] = "inflight"
    /\ absPhase' = [absPhase EXCEPT ![u] = "done"]
    /\ LET act == SessionTransition(SessionPhase(u), "RecordField")[2] IN
       IF act = "Record" THEN
           LET s == sessions[u] IN
           /\ sessions' = [sessions EXCEPT ![u] = [s EXCEPT
                  !.maxAge = MinAge(s.maxAge, "10"),
                  !.scope  = MergeScope(s.scope, "private"),
                  !.owners = s.owners \cup {u}
              ]]
           /\ lateFlags' = [lateFlags EXCEPT !.absWrite = (@ \/ unitPhase[u] # "running")]
       ELSE
           /\ UNCHANGED sessions
           /\ lateFlags' = [lateFlags EXCEPT !.absIgnored = (@ \/ unitPhase[u] # "running")]
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone,
                   dynStep, emittedHdr, emittedExt, emittedPathCnt>>

\* --- Dynamic & Entity Hint actions (always explicitly keyed by `u`'s ExecutionId) ---

\* Resolver or inner FieldWrapper calls `set_cache_hint` / `record_entity_cache_hint_for`.
\* Always routed via `SessionTransition(SessionPhase(u), "RecordField")` (no untargeted fallback).
DynHintWrite(u) ==
    /\ scenario \in DynamicScenarios
    /\ unitPhase[u] = "running"
    /\ dynStep[u] = "init"
    /\ dynStep' = [dynStep EXCEPT ![u] = "hint_written"]
    /\ LET sAct == SessionTransition(SessionPhase(u), "RecordField")[2]
           hAge == CASE scenario = "concurrent_dynamic"     -> IF u = 1 THEN "0" ELSE "60"
                     [] scenario = "query_and_untracked"    -> IF u = 1 THEN "60" ELSE "0"
                     [] scenario = "outer_post_apply"       -> "10"
                     [] scenario = "inner_default_override" -> "60"
           hSc  == CASE scenario = "concurrent_dynamic"     -> IF u = 1 THEN "private" ELSE "public"
                     [] scenario = "query_and_untracked"    -> IF u = 1 THEN "public" ELSE "private"
                     [] scenario = "outer_post_apply"       -> "public"
                     [] scenario = "inner_default_override" -> "public"
       IN
       IF sAct = "Record" THEN
           sessions' = [sessions EXCEPT ![u] = ApplyHintRecord(sessions[u], u, hAge, hSc)]
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone, absPhase,
                   lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

\* CacheControlInstrumentation::wrap_field completes post-resolve and calls
\* `take_dynamic_hint` / `entity_hint` via `HintTransition(s.hintPhase, "Apply")`.
\* Note: even on `!has_custom_resolver` ("inner_default_override"), static policy
\* (10/private) is combined post-resolve with any dynamic hint before recording.
DynFieldApply(u) ==
    /\ scenario \in DynamicScenarios
    /\ unitPhase[u] = "running"
    /\ dynStep[u] = "hint_written"
    /\ dynStep' = [dynStep EXCEPT ![u] = IF scenario = "outer_post_apply" THEN "applied" ELSE "done"]
    /\ LET sAct == SessionTransition(SessionPhase(u), "RecordField")[2]
           stAge == IF scenario = "inner_default_override" THEN "10" ELSE "60"
           stSc  == IF scenario = "inner_default_override" THEN "private" ELSE "public"
       IN
       IF sAct = "Record" THEN
           LET s == sessions[u]
               tr == HintTransition(s.hintPhase, "Apply")
               nHintPhase == tr[1]
               hAct == tr[2]
               effAge == IF hAct = "TakeApplied" THEN OverrideAge(stAge, s.hintAge) ELSE stAge
               effSc  == IF hAct = "TakeApplied" THEN OverrideScope(stSc, s.hintScope) ELSE stSc
           IN
           sessions' = [sessions EXCEPT ![u] = [s EXCEPT
               !.maxAge    = MinAge(s.maxAge, effAge),
               !.scope     = MergeScope(s.scope, effSc),
               !.hintPhase = nHintPhase,
               !.owners    = s.owners \cup {u},
               !.pathHints = 1
           ]]
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone, absPhase,
                   lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

\* Second item of an entity batch reads the already-`Applied` hint (`Applied -> Applied`).
DynEntityReapply(u) ==
    /\ scenario = "outer_post_apply"
    /\ unitPhase[u] = "running"
    /\ dynStep[u] = "applied"
    /\ dynStep' = [dynStep EXCEPT ![u] = "reapplied"]
    /\ LET s == sessions[u]
           tr == HintTransition(s.hintPhase, "Apply")
           nHintPhase == tr[1]
           hAct == tr[2]
       IN
       /\ sessions' = [sessions EXCEPT ![u] = [s EXCEPT
              !.maxAge    = MinAge(s.maxAge, IF hAct = "TakeApplied" THEN OverrideAge("60", s.hintAge) ELSE "60"),
              !.scope     = MergeScope(s.scope, IF hAct = "TakeApplied" THEN OverrideScope("public", s.hintScope) ELSE "public"),
              !.hintPhase = nHintPhase
          ]]
       /\ lateFlags' = [lateFlags EXCEPT !.hintMultiApplied = TRUE]
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone, absPhase,
                   emittedHdr, emittedExt, emittedPathCnt>>

\* Outer FieldWrapper after `next.resolve.await` (or late entity write) writes `0/private`
\* onto an already-`Applied` entry: `HintTransition("Applied", "Record") -> <<"Pending", "MergePending">>`.
DynPostApplyWrite(u) ==
    /\ scenario = "outer_post_apply"
    /\ unitPhase[u] = "running"
    /\ dynStep[u] \in {"applied", "reapplied"}
    /\ dynStep' = [dynStep EXCEPT ![u] = "done"]
    /\ LET s == sessions[u] IN
       /\ sessions' = [sessions EXCEPT ![u] = ApplyHintRecord(s, u, "0", "private")]
       /\ lateFlags' = [lateFlags EXCEPT !.hintReopened = (@ \/ s.hintPhase = "Applied")]
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone, absPhase,
                   emittedHdr, emittedExt, emittedPathCnt>>

ExecuteEnd(u) ==
    /\ unitPhase[u] = "running"
    /\ syncDone[u]
    /\ absPhase[u] \in {"none", "done"}
    /\ dynStep[u] \in {"none", "done"}
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "ended"]
    /\ LET ev == IF EligibleEnd(u) THEN "ExecuteEndEligible" ELSE "ExecuteEndSuppressed"
           act == SessionTransition(SessionPhase(u), ev)[2]
       IN
       CASE act = "Emit" ->
            LET tr == sessions[u]
                hAct == HintTransition(tr.hintPhase, "Finish")[2]
                finAge == IF hAct = "FoldOnFinish" THEN MinAge(tr.maxAge, tr.hintAge) ELSE tr.maxAge
                finSc  == IF hAct = "FoldOnFinish" /\ tr.hintScope # "none"
                          THEN MergeScope(tr.scope, tr.hintScope)
                          ELSE tr.scope
                \* finish() restricts the existing RecordedHint(s) of the field in place!
                finCnt == IF hAct = "FoldOnFinish" /\ tr.pathHints = 0 THEN 1 ELSE tr.pathHints
            IN
            /\ sessions' = Remove(sessions, u)
            /\ emittedHdr' = [emittedHdr EXCEPT ![u] = MergeAndEmitHeader(u, finAge, finSc)]
            /\ emittedExt' = [emittedExt EXCEPT ![u] =
                   IF tr.owners = {} THEN "empty"
                   ELSE IF tr.owners = {u} THEN "own"
                   ELSE "foreign"]
            /\ emittedPathCnt' = [emittedPathCnt EXCEPT ![u] = finCnt]
         [] act = "Discard" ->
            /\ sessions' = Remove(sessions, u)
            /\ UNCHANGED <<emittedHdr, emittedExt, emittedPathCnt>>
         [] act = "Ignore" ->
            /\ UNCHANGED <<sessions, emittedHdr, emittedExt, emittedPathCnt>>
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase, dynStep, lateFlags>>

Cancel(u) ==
    /\ unitPhase[u] = "running"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "cancelled"]
    /\ LET act == SessionTransition(SessionPhase(u), "ExecuteCancelled")[2] IN
       IF act = "Discard" THEN sessions' = Remove(sessions, u)
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase,
                   dynStep, lateFlags, emittedHdr, emittedExt, emittedPathCnt>>

AllDone ==
    CASE scenario \in {"single", "initial_complete", "outer_post_apply", "inner_default_override"} ->
            unitPhase[1] \in {"ended", "cancelled"} /\ absPhase[1] # "inflight"
      [] scenario \in {"concurrent_queries", "concurrent_dynamic", "query_and_untracked"} ->
            \A u \in {1, 2} : unitPhase[u] \in {"ended", "cancelled"} /\ absPhase[u] # "inflight"
      [] scenario = "incremental" ->
            /\ unitPhase[1] \in {"ended", "cancelled"}
            /\ (unitPhase[1] = "cancelled" \/
                (\A u \in {2, 3} : unitPhase[u] \in {"ended", "cancelled"} /\ absPhase[u] # "inflight"))

Done == AllDone /\ UNCHANGED vars

Next == Done \/ \E u \in Units :
    \/ ExecuteStart(u)
    \/ SyncField(u)
    \/ AbstractStart(u)
    \/ AbstractComplete(u)
    \/ DynHintWrite(u)
    \/ DynFieldApply(u)
    \/ DynEntityReapply(u)
    \/ DynPostApplyWrite(u)
    \/ ExecuteEnd(u)
    \/ Cancel(u)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Safety properties:

SessionIffRunning ==
    \A u \in Units : (u \in DOMAIN sessions) <=> (unitPhase[u] = "running" /\ Trackable(u))

HintPhaseConsistent ==
    \A u \in DOMAIN sessions :
        (sessions[u].hintPhase = "Absent") <=>
            (sessions[u].hintAge = "none" /\ sessions[u].hintScope = "none")

NoHeaderOnIncrementalInitial ==
    scenario = "incremental" => emittedHdr[1] = "none"

NoExtOnIncrementalUnits ==
    scenario = "incremental" => \A u \in Units : emittedExt[u] = "none"

NoForeignHints ==
    /\ \A u \in DOMAIN sessions : sessions[u].owners \subseteq {u}
    /\ \A u \in Units : emittedExt[u] # "foreign"

CustomHeaderNeverWiped ==
    emittedHdr[1] # "wiped_custom"

MultiEntryRestrictsAll ==
    (scenario = "single" /\ existingHdrs = <<"p60", "p0priv">> /\ unitPhase[1] = "ended")
        => IF allowZero THEN emittedHdr[1] = "p0priv" ELSE emittedHdr[1] = "removed"

NoPostCancelAbstractWrite == ~lateFlags.absWrite

SingleResponseExact ==
    (scenario = "single" /\ unitPhase[1] = "ended") =>
        /\ emittedExt[1] = "own"
        /\ CASE existingHdrs = <<>>              -> emittedHdr[1] = "p10priv"
             [] existingHdrs = <<"p60">>         -> emittedHdr[1] = "p10priv"
             [] existingHdrs = <<"p60", "custom">> -> emittedHdr[1] = "custom_kept"
             [] existingHdrs = <<"p60", "p0priv">> ->
                    emittedHdr[1] = (IF allowZero THEN "p0priv" ELSE "removed")
             [] existingHdrs = <<"p60", "p10priv">> -> emittedHdr[1] = "p10priv"

InitialCompleteExact ==
    (scenario = "initial_complete" /\ unitPhase[1] = "ended") =>
        /\ emittedExt[1] = "own"
        /\ emittedHdr[1] = (IF existingHdrs = <<>> THEN "p60" ELSE "custom_kept")

ConcurrentQueriesExact ==
    scenario = "concurrent_queries" =>
        /\ (unitPhase[1] = "ended" => emittedHdr[1] = "p10priv" /\ emittedExt[1] = "own")
        /\ (unitPhase[2] = "ended" => emittedHdr[2] = "p60" /\ emittedExt[2] = "own")

NoDroppedSecurityHint ==
    scenario = "concurrent_dynamic" =>
        /\ (unitPhase[1] = "ended" => emittedHdr[1] = "p0priv" /\ emittedExt[1] = "own")
        /\ (unitPhase[2] = "ended" => emittedHdr[2] = "p60" /\ emittedExt[2] = "own")

UntrackedNeverContaminatesQuery ==
    (scenario = "query_and_untracked" /\ unitPhase[1] = "ended") =>
        emittedHdr[1] = "p60" /\ emittedExt[1] = "own"

PostApplyWriteNotLost ==
    (scenario = "outer_post_apply" /\ unitPhase[1] = "ended") =>
        emittedHdr[1] = "p0priv" /\ emittedExt[1] = "own"

InnerWrapperOverrideExact ==
    (scenario = "inner_default_override" /\ unitPhase[1] = "ended") =>
        emittedHdr[1] = "p60" /\ emittedExt[1] = "own"

NoDuplicatePathHints ==
    \A u \in Units : emittedPathCnt[u] <= 1

\* Reachability probes (all must be REACHABLE):
ProbeSingleNoExisting           == ~(scenario = "single" /\ existingHdrs = <<>> /\ unitPhase[1] = "ended")
ProbeSingleMergedCustomKept     == ~(scenario = "single" /\ existingHdrs = <<"p60", "custom">> /\ emittedHdr[1] = "custom_kept")
ProbeSingleMergedZeroRemoved    == ~(scenario = "single" /\ ~allowZero /\ existingHdrs = <<"p60", "p0priv">> /\ emittedHdr[1] = "removed")
ProbeSingleMergedZeroAllowed    == ~(scenario = "single" /\ allowZero /\ existingHdrs = <<"p60", "p0priv">> /\ emittedHdr[1] = "p0priv")
ProbeSingleMergedTenPrivate     == ~(scenario = "single" /\ existingHdrs = <<"p60", "p10priv">> /\ emittedHdr[1] = "p10priv")
ProbeInitialCompleteEnded       == ~(scenario = "initial_complete" /\ unitPhase[1] = "ended" /\ emittedHdr[1] = "custom_kept")
ProbeIncrementalEnded           == ~(scenario = "incremental" /\ unitPhase[2] = "ended" /\ unitPhase[3] = "ended")
ProbeConcurrentOverlap          == ~(scenario = "concurrent_queries" /\ 1 \in DOMAIN sessions /\ 2 \in DOMAIN sessions)
ProbeConcurrentBothEnded        == ~(scenario = "concurrent_queries" /\ unitPhase[1] = "ended" /\ unitPhase[2] = "ended")
ProbeConcurrentDynamicOverlap   == ~(scenario = "concurrent_dynamic" /\ 1 \in DOMAIN sessions /\ 2 \in DOMAIN sessions)
ProbeConcurrentDynamicBothEnded == ~(scenario = "concurrent_dynamic" /\ unitPhase[1] = "ended" /\ unitPhase[2] = "ended")
ProbeUntrackedOverlapEnded      == ~(scenario = "query_and_untracked" /\ unitPhase[1] = "ended" /\ unitPhase[2] = "ended")
ProbeOuterPostApplyEnded        == ~(scenario = "outer_post_apply" /\ unitPhase[1] = "ended")
ProbeInnerDefaultOverrideEnded  == ~(scenario = "inner_default_override" /\ unitPhase[1] = "ended")
ProbeHintReopenedAfterApply     == ~lateFlags.hintReopened
ProbeHintMultiApplied           == ~lateFlags.hintMultiApplied
ProbeLateAbstractIgnored        == ~lateFlags.absIgnored
ProbeCancelled                  == \A u \in Units : unitPhase[u] # "cancelled"
=============================================================================
