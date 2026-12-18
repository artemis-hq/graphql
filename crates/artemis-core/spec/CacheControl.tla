---------------------------- MODULE CacheControl ----------------------------
\* Explicit model of CacheControlInstrumentation (src/cache_control.rs) and
\* incremental execution units (src/incremental/exec.rs, incremental/wire.rs).
\*
\* Three pure transition tables match the Rust code row-for-row and are pinned
\* on every pair/triple by unit tests in `cache_control::tests`:
\*   1. `SessionTransition(p, ev)`      <-> `cache_control_transition` (12 pairs)
\*   2. `HeaderMergeTransition(p, ev)`  <-> `header_merge_transition`  (6 pairs)
\*   3. `HeaderEmitDecision(p, z, az)`  <-> `header_emit_decision`     (12 triples)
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
\*
\* Compare spec/asis/CacheControlAsIs.tla, which violates
\* NoHeaderOnIncrementalInitial, NoExtOnIncrementalUnits, NoForeignHints,
\* CustomHeaderNeverWiped, MultiEntryRestrictsAll, and NoPostCancelAbstractWrite.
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

ExistingHeaderSets == {
    <<>>,
    <<"p60">>,
    <<"p60", "custom">>,
    <<"p60", "p0priv">>,
    <<"p60", "p10priv">>
}

Scenarios == {"single", "initial_complete", "incremental", "concurrent_queries"}

VARIABLES
    scenario,
    allowZero,
    existingHdrs,   \* resolver Cache-Control entries on unit 1
    sessions,       \* [u -> [maxAge |-> ..., scope |-> ..., owners |-> ...]] keyed by ExecutionId
    unitPhase,      \* [Units -> "idle" | "running" | "ended" | "cancelled"]
    syncDone,       \* [Units -> BOOLEAN]
    absPhase,       \* [Units -> "none" | "pending" | "inflight" | "done"]
    lateAbsWrite,   \* TRUE iff an abstract completion mutated any session after its unit ended/cancelled
    lateAbsIgnored, \* reachability witness: late abstract completion safely ignored
    emittedHdr,     \* [Units -> "none" | "p60" | "p10priv" | "p0priv" | "custom_kept" | "wiped_custom" | "removed"]
    emittedExt      \* [Units -> "none" | "own" | "foreign" | "empty"]

vars == <<scenario, allowZero, existingHdrs, sessions, unitPhase, syncDone,
          absPhase, lateAbsWrite, lateAbsIgnored, emittedHdr, emittedExt>>

AgeVal(a) == CASE a = "0" -> 0 [] a = "10" -> 10 [] a = "60" -> 60
MinAge(a, b) ==
    IF a = "none" THEN b
    ELSE IF b = "none" THEN a
    ELSE IF AgeVal(a) <= AgeVal(b) THEN a ELSE b
MergeScope(a, b) == IF a = "private" \/ b = "private" THEN "private" ELSE "public"

Remove(f, k) == [x \in DOMAIN f \ {k} |-> f[x]]

SessionPhase(u) == IF u \in DOMAIN sessions THEN "Recording" ELSE "Absent"

Trackable(u) ==
    IF scenario = "incremental" THEN u = 1
    ELSE IF scenario = "concurrent_queries" THEN u \in {1, 2}
    ELSE u = 1

EligibleEnd(u) ==
    IF scenario = "incremental" THEN FALSE   \* run_initial sets response.incremental = Some(...) when has_pending
    ELSE TRUE

UnitAllowed(u) ==
    CASE scenario \in {"single", "initial_complete"} -> u = 1
      [] scenario = "concurrent_queries"             -> u \in {1, 2}
      [] scenario = "incremental"                    -> IF u = 1 THEN TRUE ELSE unitPhase[1] = "ended"

\* Unit field policies:
\*   Unit 1: sync -> 60/public; abstract (in "single" and "concurrent_queries") -> 10/private
\*   Unit 2: sync -> 60/public; abstract (in "incremental") -> 10/private
\*   Unit 3: sync -> 60/public
SyncAge(u)   == "60"
SyncScope(u) == "public"

HasAbstract(s, u) ==
    \/ (s = "single" /\ u = 1)
    \/ (s = "concurrent_queries" /\ u = 1)
    \/ (s = "incremental" /\ u = 2)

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
    IF ma = "0" THEN "p0priv"
    ELSE IF ma = "10" /\ sc = "private" THEN "p10priv"
    ELSE "p60"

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

TypeOK ==
    /\ scenario \in Scenarios
    /\ allowZero \in BOOLEAN
    /\ existingHdrs \in ExistingHeaderSets
    /\ DOMAIN sessions \subseteq Units
    /\ \A u \in DOMAIN sessions :
        /\ sessions[u].maxAge \in {"none", "0", "10", "60"}
        /\ sessions[u].scope \in {"public", "private"}
        /\ sessions[u].owners \subseteq Units
    /\ unitPhase \in [Units -> {"idle", "running", "ended", "cancelled"}]
    /\ syncDone \in [Units -> BOOLEAN]
    /\ absPhase \in [Units -> {"none", "pending", "inflight", "done"}]
    /\ lateAbsWrite \in BOOLEAN
    /\ lateAbsIgnored \in BOOLEAN
    /\ emittedHdr \in [Units -> {"none", "p60", "p10priv", "p0priv", "custom_kept", "wiped_custom", "removed"}]
    /\ emittedExt \in [Units -> {"none", "own", "foreign", "empty"}]

Init ==
    /\ scenario \in Scenarios
    /\ allowZero \in (IF scenario = "single" THEN BOOLEAN ELSE {FALSE})
    /\ existingHdrs \in (IF scenario = "single" THEN ExistingHeaderSets
                         ELSE IF scenario = "initial_complete" THEN {<<>>, <<"p60", "custom">>}
                         ELSE {<<>>})
    /\ sessions = [u \in {} |-> [maxAge |-> "none", scope |-> "public", owners |-> {}]]
    /\ unitPhase = [u \in Units |-> "idle"]
    /\ syncDone = [u \in Units |-> FALSE]
    /\ absPhase = [u \in Units |-> IF HasAbstract(scenario, u) THEN "pending" ELSE "none"]
    /\ lateAbsWrite = FALSE
    /\ lateAbsIgnored = FALSE
    /\ emittedHdr = [u \in Units |-> "none"]
    /\ emittedExt = [u \in Units |-> "none"]

ExecuteStart(u) ==
    /\ UnitAllowed(u)
    /\ unitPhase[u] = "idle"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "running"]
    /\ LET ev == IF Trackable(u) THEN "ExecuteStartTrackable" ELSE "ExecuteStartIgnored"
           act == SessionTransition(SessionPhase(u), ev)[2]
       IN
       CASE act = "Open" ->
            sessions' = [x \in DOMAIN sessions \cup {u} |->
                IF x = u THEN [maxAge |-> "none", scope |-> "public", owners |-> {}]
                ELSE sessions[x]]
         [] act = "Discard" -> sessions' = Remove(sessions, u)
         [] act = "Ignore"  -> UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase,
                   lateAbsWrite, lateAbsIgnored, emittedHdr, emittedExt>>

SyncField(u) ==
    /\ unitPhase[u] = "running"
    /\ ~syncDone[u]
    /\ syncDone' = [syncDone EXCEPT ![u] = TRUE]
    /\ LET act == SessionTransition(SessionPhase(u), "RecordField")[2] IN
       IF act = "Record" THEN
           sessions' = [sessions EXCEPT ![u] = [
               maxAge |-> MinAge(@.maxAge, SyncAge(u)),
               scope  |-> MergeScope(@.scope, SyncScope(u)),
               owners |-> @.owners \cup {u}
           ]]
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, absPhase,
                   lateAbsWrite, lateAbsIgnored, emittedHdr, emittedExt>>

AbstractStart(u) ==
    /\ unitPhase[u] = "running"
    /\ absPhase[u] = "pending"
    /\ absPhase' = [absPhase EXCEPT ![u] =
            IF SessionPhase(u) = "Recording" THEN "inflight" ELSE "done"]
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, sessions, unitPhase, syncDone,
                   lateAbsWrite, lateAbsIgnored, emittedHdr, emittedExt>>

AbstractComplete(u) ==
    /\ absPhase[u] = "inflight"
    /\ absPhase' = [absPhase EXCEPT ![u] = "done"]
    /\ LET act == SessionTransition(SessionPhase(u), "RecordField")[2] IN
       IF act = "Record" THEN
           /\ sessions' = [sessions EXCEPT ![u] = [
                  maxAge |-> MinAge(@.maxAge, "10"),
                  scope  |-> MergeScope(@.scope, "private"),
                  owners |-> @.owners \cup {u}
              ]]
           /\ lateAbsWrite' = (lateAbsWrite \/ unitPhase[u] # "running")
           /\ UNCHANGED lateAbsIgnored
       ELSE
           /\ UNCHANGED <<sessions, lateAbsWrite>>
           /\ lateAbsIgnored' = (lateAbsIgnored \/ unitPhase[u] # "running")
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, unitPhase, syncDone,
                   emittedHdr, emittedExt>>

ExecuteEnd(u) ==
    /\ unitPhase[u] = "running"
    /\ syncDone[u]
    /\ absPhase[u] \in {"none", "done"}
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "ended"]
    /\ LET ev == IF EligibleEnd(u) THEN "ExecuteEndEligible" ELSE "ExecuteEndSuppressed"
           act == SessionTransition(SessionPhase(u), ev)[2]
       IN
       CASE act = "Emit" ->
            LET tr == sessions[u] IN
            /\ sessions' = Remove(sessions, u)
            /\ emittedHdr' = [emittedHdr EXCEPT ![u] = MergeAndEmitHeader(u, tr.maxAge, tr.scope)]
            /\ emittedExt' = [emittedExt EXCEPT ![u] =
                   IF tr.owners = {} THEN "empty"
                   ELSE IF tr.owners = {u} THEN "own"
                   ELSE "foreign"]
         [] act = "Discard" ->
            /\ sessions' = Remove(sessions, u)
            /\ UNCHANGED <<emittedHdr, emittedExt>>
         [] act = "Ignore" ->
            /\ UNCHANGED <<sessions, emittedHdr, emittedExt>>
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase,
                   lateAbsWrite, lateAbsIgnored>>

Cancel(u) ==
    /\ unitPhase[u] = "running"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "cancelled"]
    /\ LET act == SessionTransition(SessionPhase(u), "ExecuteCancelled")[2] IN
       IF act = "Discard" THEN sessions' = Remove(sessions, u)
       ELSE UNCHANGED sessions
    /\ UNCHANGED <<scenario, allowZero, existingHdrs, syncDone, absPhase,
                   lateAbsWrite, lateAbsIgnored, emittedHdr, emittedExt>>

AllDone ==
    CASE scenario \in {"single", "initial_complete"} ->
            unitPhase[1] \in {"ended", "cancelled"} /\ absPhase[1] # "inflight"
      [] scenario = "concurrent_queries" ->
            \A u \in {1, 2} : unitPhase[u] \in {"ended", "cancelled"} /\ absPhase[u] # "inflight"
      [] scenario = "incremental" ->
            /\ unitPhase[1] \in {"ended", "cancelled"}
            /\ (unitPhase[1] = "cancelled" \/
                (\A u \in {2, 3} : unitPhase[u] \in {"ended", "cancelled"} /\ absPhase[u] # "inflight"))

Done == AllDone /\ UNCHANGED vars

Next == Done \/ \E u \in Units :
    ExecuteStart(u) \/ SyncField(u) \/ AbstractStart(u) \/ AbstractComplete(u) \/ ExecuteEnd(u) \/ Cancel(u)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Safety properties:

SessionIffRunning ==
    \A u \in Units : (u \in DOMAIN sessions) <=> (unitPhase[u] = "running" /\ Trackable(u))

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

NoPostCancelAbstractWrite == ~lateAbsWrite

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

\* Reachability probes (all must be REACHABLE):
ProbeSingleNoExisting        == ~(scenario = "single" /\ existingHdrs = <<>> /\ unitPhase[1] = "ended")
ProbeSingleMergedCustomKept  == ~(scenario = "single" /\ existingHdrs = <<"p60", "custom">> /\ emittedHdr[1] = "custom_kept")
ProbeSingleMergedZeroRemoved == ~(scenario = "single" /\ ~allowZero /\ existingHdrs = <<"p60", "p0priv">> /\ emittedHdr[1] = "removed")
ProbeSingleMergedZeroAllowed == ~(scenario = "single" /\ allowZero /\ existingHdrs = <<"p60", "p0priv">> /\ emittedHdr[1] = "p0priv")
ProbeSingleMergedTenPrivate  == ~(scenario = "single" /\ existingHdrs = <<"p60", "p10priv">> /\ emittedHdr[1] = "p10priv")
ProbeInitialCompleteEnded    == ~(scenario = "initial_complete" /\ unitPhase[1] = "ended" /\ emittedHdr[1] = "custom_kept")
ProbeIncrementalEnded        == ~(scenario = "incremental" /\ unitPhase[2] = "ended" /\ unitPhase[3] = "ended")
ProbeConcurrentOverlap       == ~(scenario = "concurrent_queries" /\ 1 \in DOMAIN sessions /\ 2 \in DOMAIN sessions)
ProbeConcurrentBothEnded     == ~(scenario = "concurrent_queries" /\ unitPhase[1] = "ended" /\ unitPhase[2] = "ended")
ProbeLateAbstractIgnored     == ~lateAbsIgnored
ProbeCancelled               == \A u \in Units : unitPhase[u] # "cancelled"
=============================================================================
