----------------------------- MODULE TraceTreeAsIs -----------------------------
\* As-is model of `TraceTree` (`crates/artemis-federation/src/tracing/mod.rs`)
\* after commit 240cf00 (#154) added selective field filtering, bare
\* intermediate container nodes, and error-created bare nodes, plus
\* `index_children` (`mod.rs:602-620`) and `PoisonError::into_inner`
\* (`mod.rs:770-773`).
\*
\* Models `{ a l { x } }` over a 1-item list (`a`, `l`, `l0x`) where `a` and `l`
\* may be selectively filtered (`traced[f] \in BOOLEAN`), at most one error may
\* be recorded on any field at `on_request_end` (creating bare nodes if skipped),
\* unpaired/duplicate `end_field` calls may arrive (as allowed when
\* `should_trace_field.is_none()`), and a wide parent's `index_children` may
\* panic after `mark_indexed()` (`mod.rs:608`) before populating `child_index`
\* (`mod.rs:615-619`) and be recovered by `PoisonError::into_inner`
\* (`mod.rs:773`).
EXTENDS Naturals, FiniteSets

CONSTANTS Hostile

Fields == {"a", "l", "l0x"}
Paths == Fields \cup {"l0"}
Par == [p \in Paths |->
          CASE p \in {"a", "l"} -> "root"
            [] p = "l0" -> "l"
            [] p = "l0x" -> "l0"]
Chain(p) == IF Par[p] = "root" THEN {p}
            ELSE IF Par[Par[p]] = "root" THEN {Par[p], p}
            ELSE {Par[Par[p]], Par[p], p}
Depth(p) == Cardinality(Chain(p))
ParentField(f) == IF Par[f] = "root" THEN "root"
                  ELSE IF Par[f] \in Fields THEN Par[f]
                  ELSE Par[Par[f]]
HasChild(p, nd) == \E q \in Paths : Par[q] = p /\ nd[q] /= "absent"

VARIABLES
    traced,      \* field -> BOOLEAN (whether selective filter admits f)
    exec,        \* core: field -> "idle" | "running" | "done"
    node,        \* tree: path -> "absent" | "bare" | "started" | "ended"
    idx,         \* tree: arena index (0 when absent)
    nextIdx,
    hint,        \* last_started
    endsOn,      \* path -> number of end_field writes applied
    hasError,    \* path -> BOOLEAN (record_error attached an error)
    errCount,    \* model bound: at most 1 error recorded per request
    bareTimed,   \* TRUE if end_field wrote end_time onto a bare/absent node
    \* Wide-parent indexing state (mod.rs:602-620 & 770-773):
    \*   indexState = "none" -> "marked" (line 608) -> "populated" (line 619)
    \*   A panic in "marked" recovered via PoisonError::into_inner leaves
    \*   is_indexed = TRUE while child_index lacks existing children!
    indexState,  \* "none" | "marked" | "populated"
    dupChild,    \* TRUE if ensure_child missed an existing child & pushed a duplicate
    hostileUsed, \* model bound: at most 1 hostile end/poison step
    emitted

vars == <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError, errCount,
          bareTimed, indexState, dupChild, hostileUsed, emitted>>

TypeOK ==
    /\ traced \in [Fields -> BOOLEAN]
    /\ exec \in [Fields -> {"idle", "running", "done"}]
    /\ node \in [Paths -> {"absent", "bare", "started", "ended"}]
    /\ idx \in [Paths -> 0..8] /\ nextIdx \in 1..8
    /\ hint \in Paths \cup {"root", "none"}
    /\ endsOn \in [Paths -> 0..2]
    /\ hasError \in [Paths -> BOOLEAN]
    /\ errCount \in 0..1
    /\ bareTimed \in BOOLEAN
    /\ indexState \in {"none", "marked", "populated"}
    /\ dupChild \in BOOLEAN
    /\ hostileUsed \in 0..1
    /\ emitted \in BOOLEAN

Init ==
    /\ traced \in [Fields -> BOOLEAN]
    /\ exec = [f \in Fields |-> "idle"]
    /\ node = [p \in Paths |-> "absent"]
    /\ idx = [p \in Paths |-> 0]
    /\ nextIdx = 1 /\ hint = "none"
    /\ endsOn = [p \in Paths |-> 0]
    /\ hasError = [p \in Paths |-> FALSE]
    /\ errCount = 0
    /\ bareTimed = FALSE
    /\ indexState = "none" /\ dupChild = FALSE
    /\ hostileUsed = 0 /\ emitted = FALSE

Missing(p) == {q \in Chain(p) : node[q] = "absent"}

\* mod.rs:453-459 ensure_node: creates missing nodes along Chain(p) as "bare",
\* setting `p` to `mark` (or keeping existing state if `mark = "keep"`).
Ensure(p, mark) ==
    /\ idx' = [q \in Paths |-> IF q \in Missing(p)
                 THEN nextIdx + Cardinality({r \in Missing(p) : Depth(r) < Depth(q)})
                 ELSE idx[q]]
    /\ nextIdx' = nextIdx + Cardinality(Missing(p))
    /\ node' = [q \in Paths |->
                 IF q = p /\ mark /= "keep" THEN mark
                 ELSE IF q \in Missing(p) THEN "bare"
                 ELSE node[q]]

\* ---- Normal execution with selective filtering --------------------------
Start(f) ==
    /\ ~emitted /\ exec[f] = "idle"
    /\ IF ParentField(f) = "root" THEN TRUE ELSE exec[ParentField(f)] = "done"
    /\ exec' = [exec EXCEPT ![f] = "running"]
    /\ IF traced[f] THEN
           /\ Ensure(f, "started")
           /\ hint' = f
       ELSE UNCHANGED <<node, idx, nextIdx, hint>>
    /\ UNCHANGED <<traced, endsOn, hasError, errCount, bareTimed, indexState,
                   dupChild, hostileUsed, emitted>>

\* mod.rs:687-696 end_field as written: calls ensure_node(path) if hint misses!
ApplyEndFieldAsIs(p) ==
    /\ IF node[p] = "absent" THEN
           /\ Ensure(p, "bare")
           /\ bareTimed' = TRUE
       ELSE IF node[p] = "bare" THEN
           /\ bareTimed' = TRUE
           /\ UNCHANGED <<node, idx, nextIdx>>
       ELSE
           /\ node' = [node EXCEPT ![p] = "ended"]
           /\ UNCHANGED <<idx, nextIdx, bareTimed>>
    /\ endsOn' = [endsOn EXCEPT ![p] = IF @ < 2 THEN @ + 1 ELSE 2]
    /\ hint' = Par[p]

End(f) ==
    /\ ~emitted /\ exec[f] = "running"
    /\ exec' = [exec EXCEPT ![f] = "done"]
    /\ IF traced[f] THEN ApplyEndFieldAsIs(f)
       ELSE UNCHANGED <<node, idx, nextIdx, hint, endsOn, bareTimed>>
    /\ UNCHANGED <<traced, hasError, errCount, indexState, dupChild,
                   hostileUsed, emitted>>

\* ---- Hostile end_field calls (allowed when should_trace_field is None) --
HostileUnpairedEnd(f) ==
    /\ Hostile /\ ~emitted /\ hostileUsed = 0
    /\ (exec[f] = "idle" \/ ~traced[f])
    /\ hostileUsed' = 1
    /\ ApplyEndFieldAsIs(f)
    /\ UNCHANGED <<traced, exec, hasError, errCount, indexState, dupChild, emitted>>

HostileDuplicateEnd(f) ==
    /\ Hostile /\ ~emitted /\ hostileUsed = 0
    /\ exec[f] = "done" /\ traced[f]
    /\ hostileUsed' = 1
    /\ ApplyEndFieldAsIs(f)
    /\ UNCHANGED <<traced, exec, hasError, errCount, indexState, dupChild, emitted>>

\* ---- Wide-parent index_children (mod.rs:602-620) + poison recovery ------
BeginIndexChildren ==
    /\ ~emitted /\ indexState = "none" /\ node["a"] /= "absent"
    /\ indexState' = "marked"
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, dupChild, hostileUsed, emitted>>

FinishIndexChildren ==
    /\ ~emitted /\ indexState = "marked"
    /\ indexState' = "populated"
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, dupChild, hostileUsed, emitted>>

HostileIndexPanicLookup ==
    /\ Hostile /\ ~emitted /\ indexState = "marked" /\ hostileUsed = 0
    /\ hostileUsed' = 1
    /\ dupChild' = TRUE
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, indexState, emitted>>

\* ---- mod.rs:698-714 record_error during on_request_end ------------------
RecordError(f) ==
    /\ ~emitted /\ \A g \in Fields : exec[g] /= "running"
    /\ errCount = 0 /\ ~hasError[f]
    /\ errCount' = 1
    /\ Ensure(f, "keep")
    /\ hasError' = [hasError EXCEPT ![f] = TRUE]
    /\ UNCHANGED <<traced, exec, hint, endsOn, bareTimed, indexState, dupChild,
                   hostileUsed, emitted>>

Emit ==
    /\ ~emitted /\ \A f \in Fields : exec[f] /= "running"
    /\ indexState /= "marked"
    /\ emitted' = TRUE
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, indexState, dupChild, hostileUsed>>

Terminated == emitted /\ UNCHANGED vars

Next == (\E f \in Fields : Start(f) \/ End(f) \/ RecordError(f)
                           \/ HostileUnpairedEnd(f) \/ HostileDuplicateEnd(f))
        \/ BeginIndexChildren \/ FinishIndexChildren \/ HostileIndexPanicLookup
        \/ Emit \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Emit) /\ WF_vars(FinishIndexChildren)
        /\ \A f \in Fields : WF_vars(End(f))

\* ---- Properties ---------------------------------------------------------
NoBareNodeTimed == ~bareTimed
EndOnItsNode ==
    \A p \in Paths :
        endsOn[p] = IF p \in Fields /\ traced[p] /\ exec[p] = "done" THEN 1 ELSE 0
NoDanglingBareNode ==
    emitted => \A p \in Paths :
        node[p] = "bare" => (HasChild(p, node) \/ hasError[p])
EmittedFieldsEnded == emitted => \A p \in Paths : node[p] /= "started"
IndexNodesNeverStarted == node["l0"] \in {"absent", "bare"}
ChildAfterParent ==
    \A p \in Paths : node[p] /= "absent" =>
        IF Par[p] = "root" THEN TRUE
        ELSE node[Par[p]] /= "absent" /\ idx[Par[p]] < idx[p]
NoDuplicateIndexedChild == ~dupChild
Finishes == <>emitted

\* ---- Probes -------------------------------------------------------------
ProbeBareContainerForTracedChild ==
    ~(emitted /\ ~traced["l"] /\ traced["l0x"] /\ node["l"] = "bare" /\ node["l0x"] = "ended")
ProbeBareErrorNode ==
    ~(emitted /\ ~traced["a"] /\ node["a"] = "bare" /\ hasError["a"])
ProbeTracedFieldWithError ==
    ~(emitted /\ traced["a"] /\ node["a"] = "ended" /\ hasError["a"])
ProbeIndexedPopulated == ~(indexState = "populated")
=============================================================================
