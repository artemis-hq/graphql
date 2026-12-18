------------------------------- MODULE TraceTree -------------------------------
\* The `ftv1` trace tree (`TraceTree` in src/tracing/mod.rs + `SpanState` in
\* src/tracing/proto.rs) under selective field filtering, errors on skipped or
\* traced fields, concurrent sibling/list execution, wide-parent indexing, and
\* hostile unpaired/duplicate field calls.
\*
\* Query shape: `{ a l { x y } }` where `l` is a list of two items (fields
\* `a`, `l`, `l0x`, `l0y`, `l1x`). `a` and `l` may be selectively filtered
\* (`traced[f] \in BOOLEAN`), so a traced child `l0x` beneath a skipped `l`
\* lazily creates bare intermediate container nodes (`l`, `l0`), and
\* `record_error` at `on_request_end` lazily creates bare error nodes for
\* skipped fields.
\*
\* The tree:
\*   start_field(p)  ensure_node(parent) + ensure_field_child_id: create any
\*                   missing node on the path in root-to-leaf order at the end
\*                   of the arena as `SpanState::Bare`; if `node` is `Bare`,
\*                   populate metadata/times, set `SpanState::Started`, and
\*                   `last_started := p`. Ignores non-field paths or already
\*                   started/ended nodes.
\*   end_field(p)    if `node_matches_path(last_started, p)` use it, else
\*                   `find_node(p)` (lookup-only, never creates nodes!). Only
\*                   when `span_state() == SpanState::Started`: set `end_time`,
\*                   mark `SpanState::Ended`, and `last_started := parent(node)`.
\*   record_error(p) `ensure_node(p)` (preserving `SpanState`), attach error.
\*   index_children  populate `child_index` for all existing children FIRST,
\*                   then `mark_indexed()` LAST, so a panic mid-population
\*                   never publishes `is_indexed = TRUE` with missing entries.
EXTENDS Naturals, FiniteSets

CONSTANTS Hostile

Fields == {"a", "l", "l0x", "l0y", "l1x"}
Paths == Fields \cup {"l0", "l1"}
Par == [p \in Paths |->
          CASE p \in {"a", "l"} -> "root"
            [] p \in {"l0", "l1"} -> "l"
            [] p \in {"l0x", "l0y"} -> "l0"
            [] p = "l1x" -> "l1"]
Chain(p) == IF Par[p] = "root" THEN {p}
            ELSE IF Par[Par[p]] = "root" THEN {Par[p], p}
            ELSE {Par[Par[p]], Par[p], p}
Depth(p) == Cardinality(Chain(p))
ParentField(f) == IF Par[f] = "root" THEN "root"
                  ELSE IF Par[f] \in Fields THEN Par[f]
                  ELSE Par[Par[f]]
HasChild(p, nd) == \E q \in Paths : Par[q] = p /\ nd[q] /= "absent"

VARIABLES
    traced,      \* field -> BOOLEAN (selective filter on `a` and `l`; leaves traced)
    exec,        \* core: field -> "idle" | "running" | "done"
    node,        \* tree: path -> "absent" | "bare" | "started" | "ended" (SpanState)
    idx,         \* tree: arena index (0 when absent)
    nextIdx,
    hint,        \* last_started: a path, "root" or "none"
    endsOn,      \* path -> number of end_field writes applied to that node
    hasError,    \* path -> BOOLEAN (record_error attached an error)
    errCount,    \* model bound: at most 1 error recorded per request
    bareTimed,   \* TRUE if end_field ever mutated a bare or absent node
    indexState,  \* "none" | "populating" | "indexed" (populate before mark_indexed!)
    dupChild,    \* TRUE if a lookup missed an existing child & pushed a duplicate
    hostileUsed, \* model bound: at most 1 hostile call
    emitted

vars == <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError, errCount,
          bareTimed, indexState, dupChild, hostileUsed, emitted>>

TypeOK ==
    /\ traced \in [Fields -> BOOLEAN]
    /\ exec \in [Fields -> {"idle", "running", "done"}]
    /\ node \in [Paths -> {"absent", "bare", "started", "ended"}]
    /\ idx \in [Paths -> 0..10] /\ nextIdx \in 1..10
    /\ hint \in Paths \cup {"root", "none"}
    /\ endsOn \in [Paths -> 0..2]
    /\ hasError \in [Paths -> BOOLEAN]
    /\ errCount \in 0..1
    /\ bareTimed \in BOOLEAN
    /\ indexState \in {"none", "populating", "indexed"}
    /\ dupChild \in BOOLEAN
    /\ hostileUsed \in 0..1
    /\ emitted \in BOOLEAN

Init ==
    \* Allow selective filtering on `a` (leaf) and `l` (container parent);
    \* keep `l0x`/`l0y`/`l1x` traced so interleavings and bare containers are
    \* both covered within a compact state space.
    /\ traced \in [Fields -> BOOLEAN]
    /\ traced["l0x"] /\ traced["l0y"] /\ traced["l1x"]
    /\ exec = [f \in Fields |-> "idle"]
    /\ node = [p \in Paths |-> "absent"] /\ idx = [p \in Paths |-> 0]
    /\ nextIdx = 1 /\ hint = "none"
    /\ endsOn = [p \in Paths |-> 0]
    /\ hasError = [p \in Paths |-> FALSE] /\ errCount = 0
    /\ bareTimed = FALSE
    /\ indexState = "none" /\ dupChild = FALSE
    /\ hostileUsed = 0 /\ emitted = FALSE

Missing(p) == {q \in Chain(p) : node[q] = "absent"}

\* ensure_node: append missing nodes along Chain(p) shallowest first as "bare";
\* if `mark = "started"`, upgrade `p` ONLY when `node[p] \in {"absent", "bare"}`.
Ensure(p, mark) ==
    /\ idx' = [q \in Paths |-> IF q \in Missing(p)
                 THEN nextIdx + Cardinality({r \in Missing(p) : Depth(r) < Depth(q)})
                 ELSE idx[q]]
    /\ nextIdx' = nextIdx + Cardinality(Missing(p))
    /\ node' = [q \in Paths |->
                 IF q = p /\ mark = "started" /\ node[p] \in {"absent", "bare"} THEN "started"
                 ELSE IF q \in Missing(p) THEN "bare"
                 ELSE node[q]]

\* TraceTree::end_field (src/tracing/mod.rs):
\*   find_node(p) (never creates!) + require SpanState::Started.
ApplyEndField(p) ==
    IF node[p] = "started" THEN
        /\ node' = [node EXCEPT ![p] = "ended"]
        /\ endsOn' = [endsOn EXCEPT ![p] = IF @ < 2 THEN @ + 1 ELSE 2]
        /\ hint' = Par[p]
        /\ UNCHANGED <<idx, nextIdx, bareTimed>>
    ELSE
        UNCHANGED <<node, idx, nextIdx, hint, endsOn, bareTimed>>

\* ---- Normal execution ---------------------------------------------------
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

End(f) ==
    /\ ~emitted /\ exec[f] = "running"
    /\ exec' = [exec EXCEPT ![f] = "done"]
    /\ IF traced[f] THEN ApplyEndField(f)
       ELSE UNCHANGED <<node, idx, nextIdx, hint, endsOn, bareTimed>>
    /\ UNCHANGED <<traced, hasError, errCount, indexState, dupChild,
                   hostileUsed, emitted>>

\* ---- Hostile field calls ------------------------------------------------
HostileUnpairedEnd(f) ==
    /\ Hostile /\ ~emitted /\ hostileUsed = 0
    /\ (exec[f] = "idle" \/ ~traced[f])
    /\ hostileUsed' = 1
    /\ ApplyEndField(f)
    /\ UNCHANGED <<traced, exec, hasError, errCount, indexState, dupChild, emitted>>

HostileDuplicateEnd(f) ==
    /\ Hostile /\ ~emitted /\ hostileUsed = 0
    /\ exec[f] = "done" /\ traced[f]
    /\ hostileUsed' = 1
    /\ ApplyEndField(f)
    /\ UNCHANGED <<traced, exec, hasError, errCount, indexState, dupChild, emitted>>

\* ---- Wide-parent index_children (populate BEFORE mark_indexed) ----------
\* Triggered once all fields stopped running (before emit), keeping the state
\* space compact while checking populate -> panic -> retry -> indexed.
BeginIndexChildren ==
    /\ ~emitted /\ \A f \in Fields : exec[f] /= "running"
    /\ indexState = "none" /\ node["a"] /= "absent"
    /\ indexState' = "populating"
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, dupChild, hostileUsed, emitted>>

FinishIndexChildren ==
    /\ ~emitted /\ indexState = "populating"
    /\ indexState' = "indexed"
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, dupChild, hostileUsed, emitted>>

\* Even if a panic aborts `index_children` mid-population and the tree were
\* accessed again, `is_indexed` is still FALSE so lookups use linear scan /
\* re-index and never miss existing children (`dupChild` stays FALSE).
HostileIndexPanicLookup ==
    /\ Hostile /\ ~emitted /\ indexState = "populating" /\ hostileUsed = 0
    /\ hostileUsed' = 1
    /\ indexState' = "none"
    /\ UNCHANGED <<traced, exec, node, idx, nextIdx, hint, endsOn, hasError,
                   errCount, bareTimed, dupChild, emitted>>

\* ---- record_error during on_request_end ---------------------------------
RecordError(f) ==
    /\ ~emitted /\ \A g \in Fields : exec[g] /= "running"
    /\ f \in {"a", "l", "l0x"}
    /\ errCount = 0 /\ ~hasError[f]
    /\ errCount' = 1
    /\ Ensure(f, "keep")
    /\ hasError' = [hasError EXCEPT ![f] = TRUE]
    /\ UNCHANGED <<traced, exec, hint, endsOn, bareTimed, indexState, dupChild,
                   hostileUsed, emitted>>

Emit ==
    /\ ~emitted /\ \A f \in Fields : exec[f] /= "running"
    /\ indexState /= "populating"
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
EndNeverCreates ==
    \A f \in Fields : (traced[f] /\ exec[f] = "done") => node[f] = "ended"
NoDanglingBareNode ==
    emitted => \A p \in Paths :
        node[p] = "bare" => (HasChild(p, node) \/ hasError[p])
EmittedFieldsEnded == emitted => \A p \in Paths : node[p] /= "started"
IndexNodesNeverStarted == \A p \in {"l0", "l1"} : node[p] \in {"absent", "bare"}
ChildAfterParent ==
    \A p \in Paths : node[p] /= "absent" =>
        IF Par[p] = "root" THEN TRUE
        ELSE node[Par[p]] /= "absent" /\ idx[Par[p]] < idx[p]
IndicesDistinct ==
    \A p, q \in Paths :
        p /= q /\ node[p] /= "absent" /\ node[q] /= "absent" => idx[p] /= idx[q]
NoDuplicateIndexedChild == ~dupChild
Finishes == <>emitted

\* ---- Probes -------------------------------------------------------------
ProbeItemsOutOfOrder == ~(exec["l1x"] = "done" /\ exec["l0x"] = "running")
ProbeSiblingsInterleaved == ~(exec["l0x"] = "running" /\ exec["l0y"] = "running" /\ hint = "l0y")
ProbeHintMissed == ~(\E f \in Fields : traced[f] /\ exec[f] = "running" /\ hint /= f /\ hint /= "none")
ProbeSecondItemCreatedFirst == ~(node["l1"] /= "absent" /\ node["l0"] = "absent")
ProbeEmittedPartial == ~(emitted /\ exec["l1x"] = "idle" /\ exec["l0x"] = "done")
ProbeEmittedAll == ~(emitted /\ \A f \in Fields : exec[f] = "done")
ProbeBareContainerForTracedChild == ~(emitted /\ ~traced["l"] /\ node["l"] = "bare" /\ node["l0x"] = "ended")
ProbeBareErrorNode == ~(emitted /\ ~traced["a"] /\ node["a"] = "bare" /\ hasError["a"])
ProbeTracedFieldWithError == ~(emitted /\ traced["a"] /\ node["a"] = "ended" /\ hasError["a"])
ProbeIndexedPopulated == ~(indexState = "indexed")
=============================================================================
