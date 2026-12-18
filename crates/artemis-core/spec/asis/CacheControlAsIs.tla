-------------------------- MODULE CacheControlAsIs --------------------------
\* As-is model (before the fix) of CacheControlInstrumentation
\* (src/cache_control.rs) and incremental execution units
\* (src/incremental/exec.rs).
\*
\* Captures the exact as-is state & missing guards:
\* 1. Single unkeyed CacheControlState { active: AtomicBool (Relaxed),
\*    tracker: Mutex<CacheControlTracker> } per request (cache_control.rs:486).
\* 2. `run_initial` calls `on_execute_end` BEFORE `PayloadBuilder::initial`
\*    attaches `response.incremental = Some(...)` (incremental/exec.rs:753,
\*    publisher.rs:891), making `cache_control.rs:773` dead.
\* 3. Concurrent incremental follow-up units (`run_group_instrumented`,
\*    `run_stream_batch_instrumented`) share the same unkeyed state and also
\*    see `response.incremental == None`.
\* 4. Async abstract `wrap_field` `.map(...)` writes into `state.tracker()`
\*    after `.await` without checking `active` or `execution_id`
\*    (cache_control.rs:701-709).
\* 5. `on_execute_end` merges only `response.headers.get("cache-control")`
\*    (entry 0) and overwrites/removes all entries, wiping appended custom
\*    (`no-store`) or stricter plugin-form (`max-age=0, private`) entries
\*    (cache_control.rs:795-819).
EXTENDS Naturals, Sequences, FiniteSets

Units == {1, 2, 3}
\* Unit 1: single query (in "single") or initial unit with pending work (in "incremental").
\* Units 2, 3: concurrent deferred/stream follow-up units (in "incremental" only).

\* Each unit's own policy contribution:
\*   Unit 1: maxAge 60, Public (and in "single", also an async abstract field: 10, Private)
\*   Unit 2: maxAge 10, Private (async abstract field)
\*   Unit 3: maxAge 60, Public (sync field)

ExistingHeaderSets == {
    <<>>,
    <<"p60">>,
    <<"p60", "custom">>,
    <<"p60", "p0priv">>
}

VARIABLES
    scenario,       \* "single" | "incremental"
    existingHdrs,   \* resolver Cache-Control entries on unit 1's response
    \* As-is CacheControlState (unkeyed, shared by all units of one request):
    active,         \* AtomicBool (Relaxed)
    trackerMaxAge,  \* "none" | "0" | "10" | "60"
    trackerScope,   \* "public" | "private"
    trackerOwners,  \* subset of Units whose hints are in tracker.hints
    \* Per-unit environment:
    unitPhase,      \* [Units -> "idle" | "running" | "ended" | "cancelled"]
    syncDone,       \* [Units -> BOOLEAN]
    absPhase,       \* [Units -> "none" | "pending" | "inflight" | "done"]
    lateAbsWrite,   \* BOOLEAN: an abstract field completed after its unit ended/cancelled
    \* Per-unit observable outputs:
    emittedHdr,     \* [Units -> "none" | "p60" | "p10priv" | "p0priv" | "custom_kept" | "wiped_custom" | "removed"]
    emittedExt      \* [Units -> "none" | "own" | "foreign" | "empty"]

vars == <<scenario, existingHdrs, active, trackerMaxAge, trackerScope,
          trackerOwners, unitPhase, syncDone, absPhase, lateAbsWrite,
          emittedHdr, emittedExt>>

AgeVal(a) == CASE a = "0" -> 0 [] a = "10" -> 10 [] a = "60" -> 60
MinAge(a, b) ==
    IF a = "none" THEN b
    ELSE IF b = "none" THEN a
    ELSE IF AgeVal(a) <= AgeVal(b) THEN a ELSE b
MergeScope(a, b) == IF a = "private" \/ b = "private" THEN "private" ELSE "public"

TypeOK ==
    /\ scenario \in {"single", "incremental"}
    /\ existingHdrs \in ExistingHeaderSets
    /\ active \in BOOLEAN
    /\ trackerMaxAge \in {"none", "0", "10", "60"}
    /\ trackerScope \in {"public", "private"}
    /\ trackerOwners \subseteq Units
    /\ unitPhase \in [Units -> {"idle", "running", "ended", "cancelled"}]
    /\ syncDone \in [Units -> BOOLEAN]
    /\ absPhase \in [Units -> {"none", "pending", "inflight", "done"}]
    /\ lateAbsWrite \in BOOLEAN
    /\ emittedHdr \in [Units -> {"none", "p60", "p10priv", "p0priv", "custom_kept", "wiped_custom", "removed"}]
    /\ emittedExt \in [Units -> {"none", "own", "foreign", "empty"}]

Init ==
    /\ scenario \in {"single", "incremental"}
    /\ existingHdrs \in (IF scenario = "single" THEN ExistingHeaderSets ELSE {<<>>})
    /\ active = FALSE
    /\ trackerMaxAge = "none"
    /\ trackerScope = "public"
    /\ trackerOwners = {}
    /\ unitPhase = [u \in Units |-> "idle"]
    /\ syncDone = [u \in Units |-> FALSE]
    /\ absPhase = [u \in Units |->
            IF (scenario = "single" /\ u = 1) \/ (scenario = "incremental" /\ u = 2)
            THEN "pending" ELSE "none"]
    /\ lateAbsWrite = FALSE
    /\ emittedHdr = [u \in Units |-> "none"]
    /\ emittedExt = [u \in Units |-> "none"]

UnitAllowed(u) ==
    IF scenario = "single" THEN u = 1
    ELSE IF u = 1 THEN TRUE
    ELSE unitPhase[1] = "ended"   \* follow-up units start once initial payload is published

\* cache_control.rs:746-756 on_execute_start:
\* Resets the single shared tracker and stores active = true (Relaxed).
ExecuteStart(u) ==
    /\ UnitAllowed(u)
    /\ unitPhase[u] = "idle"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "running"]
    /\ trackerMaxAge' = "none"
    /\ trackerScope' = "public"
    /\ trackerOwners' = {}
    /\ active' = TRUE
    /\ UNCHANGED <<scenario, existingHdrs, syncDone, absPhase, lateAbsWrite,
                   emittedHdr, emittedExt>>

\* cache_control.rs:647,662-683 wrap_field (sync/object field):
\* Checks shared `active`; records into shared tracker.
SyncField(u) ==
    /\ unitPhase[u] = "running"
    /\ ~syncDone[u]
    /\ syncDone' = [syncDone EXCEPT ![u] = TRUE]
    /\ IF active THEN
         /\ trackerMaxAge' = MinAge(trackerMaxAge, "60")
         /\ trackerScope' = trackerScope
         /\ trackerOwners' = trackerOwners \cup {u}
       ELSE
         UNCHANGED <<trackerMaxAge, trackerScope, trackerOwners>>
    /\ UNCHANGED <<scenario, existingHdrs, active, unitPhase, absPhase,
                   lateAbsWrite, emittedHdr, emittedExt>>

\* cache_control.rs:647,687-701 wrap_field (abstract field enters before .await):
\* Captures `state` if `active == true`; otherwise bypasses without wrapping.
AbstractStart(u) ==
    /\ unitPhase[u] = "running"
    /\ absPhase[u] = "pending"
    /\ absPhase' = [absPhase EXCEPT ![u] = IF active THEN "inflight" ELSE "done"]
    /\ UNCHANGED <<scenario, existingHdrs, active, trackerMaxAge, trackerScope,
                   trackerOwners, unitPhase, syncDone, lateAbsWrite,
                   emittedHdr, emittedExt>>

\* cache_control.rs:701-709 wrap_field (.map callback after .await):
\* BUG: does NOT check `active` or `execution_id`! Unconditionally writes into
\* the shared tracker, even after the unit ended/cancelled or another unit reset it.
AbstractComplete(u) ==
    /\ absPhase[u] = "inflight"
    /\ absPhase' = [absPhase EXCEPT ![u] = "done"]
    /\ trackerMaxAge' = MinAge(trackerMaxAge, "10")
    /\ trackerScope' = MergeScope(trackerScope, "private")
    /\ trackerOwners' = trackerOwners \cup {u}
    /\ lateAbsWrite' = (lateAbsWrite \/ unitPhase[u] # "running")
    /\ UNCHANGED <<scenario, existingHdrs, active, unitPhase, syncDone,
                   emittedHdr, emittedExt>>

\* Helper modeling the as-is cache_control.rs:795-819 header merge (get() entry 0 only):
AsIsMergeHeader(u, ma, sc) ==
    IF ma = "none" THEN "none"
    ELSE IF u # 1 \/ existingHdrs = <<>> THEN
        IF ma = "0" THEN "none"
        ELSE IF ma = "10" /\ sc = "private" THEN "p10priv"
        ELSE "p60"
    ELSE
        \* existingHdrs[1] is ALWAYS "p60" in ExistingHeaderSets!
        \* As-is `response.headers.get("cache-control")` inspects ONLY entry 1 ("p60")!
        LET mergedMa == MinAge(ma, "60")
            hasCustom == \E i \in 1..Len(existingHdrs) : existingHdrs[i] = "custom"
        IN
        IF hasCustom THEN "wiped_custom"
        ELSE IF mergedMa = "0" THEN "removed"
        ELSE IF mergedMa = "10" /\ sc = "private" THEN "p10priv"
        ELSE "p60"

\* cache_control.rs:764-833 on_execute_end:
\* Swaps shared `active` to false; dead `response.incremental.is_some()` check
\* (always FALSE in run_initial, run_group_instrumented, run_stream_batch_instrumented!).
ExecuteEnd(u) ==
    /\ unitPhase[u] = "running"
    /\ syncDone[u]
    /\ absPhase[u] \in {"none", "done"}
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "ended"]
    /\ IF active THEN
         /\ active' = FALSE
         /\ emittedHdr' = [emittedHdr EXCEPT ![u] = AsIsMergeHeader(u, trackerMaxAge, trackerScope)]
         /\ emittedExt' = [emittedExt EXCEPT ![u] =
                IF trackerOwners = {} THEN "empty"
                ELSE IF trackerOwners = {u} THEN "own"
                ELSE "foreign"]
         /\ trackerOwners' = {}
       ELSE
         UNCHANGED <<active, emittedHdr, emittedExt, trackerOwners>>
    /\ UNCHANGED <<scenario, existingHdrs, trackerMaxAge, trackerScope,
                   syncDone, absPhase, lateAbsWrite>>

\* cache_control.rs:758-762 on_execute_cancelled:
\* Unconditionally clears shared `active = false` without checking execution_id.
Cancel(u) ==
    /\ unitPhase[u] = "running"
    /\ unitPhase' = [unitPhase EXCEPT ![u] = "cancelled"]
    /\ active' = FALSE
    /\ UNCHANGED <<scenario, existingHdrs, trackerMaxAge, trackerScope,
                   trackerOwners, syncDone, absPhase, lateAbsWrite,
                   emittedHdr, emittedExt>>

AllDone ==
    /\ IF scenario = "single"
       THEN unitPhase[1] \in {"ended", "cancelled"} /\ absPhase[1] # "inflight"
       ELSE /\ unitPhase[1] \in {"ended", "cancelled"}
            /\ (unitPhase[1] = "cancelled" \/
                (\A u \in {2, 3} : unitPhase[u] \in {"ended", "cancelled"} /\ absPhase[u] # "inflight"))

Done == AllDone /\ UNCHANGED vars

Next == Done \/ \E u \in Units :
    ExecuteStart(u) \/ SyncField(u) \/ AbstractStart(u) \/ AbstractComplete(u) \/ ExecuteEnd(u) \/ Cancel(u)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Properties (intended rules):

\* CC-1: Incremental initial response with pending work must never emit Cache-Control.
NoHeaderOnIncrementalInitial ==
    scenario = "incremental" => emittedHdr[1] = "none"

\* CC-2: Incremental units (initial with pending + follow-up units) must never emit extensions.cacheControl.
NoExtOnIncrementalUnits ==
    scenario = "incremental" => \A u \in Units : emittedExt[u] = "none"

\* CC-3: Concurrent units must never cross-contaminate hints.
NoForeignHints ==
    \A u \in Units : emittedExt[u] # "foreign"

\* CC-4: Appended custom Cache-Control (e.g. `no-store`) must never be wiped by merge.
CustomHeaderNeverWiped ==
    emittedHdr[1] # "wiped_custom"

\* CC-5: Multi-entry plugin-form Cache-Control (`max-age=60, public` + `max-age=0, private`)
\* must restrict across ALL entries (cannot emit max-age=60 or max-age=10 when entry 2 is max-age=0).
MultiEntryRestrictsAll ==
    (scenario = "single" /\ existingHdrs = <<"p60", "p0priv">> /\ unitPhase[1] = "ended")
        => emittedHdr[1] \in {"none", "removed"}

\* CC-6: An abstract field completing after its unit was cancelled/ended must not write.
NoPostCancelAbstractWrite == ~lateAbsWrite

\* Probes:
ProbeSingleEnded == ~(scenario = "single" /\ unitPhase[1] = "ended" /\ existingHdrs = <<>>)
ProbeIncrementalEnded == ~(scenario = "incremental" /\ unitPhase[2] = "ended" /\ unitPhase[3] = "ended")
ProbeCancelled == \A u \in Units : unitPhase[u] # "cancelled"
=============================================================================
