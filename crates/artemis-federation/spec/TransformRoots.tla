--------------------------- MODULE TransformRoots ---------------------------
\* Explicit state machine for subgraph query-root resolution during
\* `TransformedSubgraph::from_documents` (`crates/artemis-federation/src/transform.rs`:
\* `QueryRootState`, `QueryRootEvent`, `QueryRootState::transition`,
\* `QueryRootState::finish`, `first_query_root`, and `scan_definitions`).
\*
\* Transition table pinned row-for-row by:
\*   - `transform::tests::query_root_transition_agrees_with_spec_on_every_pair`
\*   - `transform::tests::query_root_finish_agrees_with_spec`
\*   - `transform::tests::first_query_root_picks_first_query_and_skips_other_ops`
\* Integration & order-independence regression tests live in:
\*   - `tests/federation/implicit_states.rs`
\*
\* Matches `artemis-core`'s schema builder (and PR #270's `SdlIndex` /
\* `ModelBuild` / `SchemaIndex` rules):
\*   1. The first `schema { ... }` block takes precedence over every
\*      `extend schema { ... }` block regardless of document order.
\*   2. Within the first `schema { ... }` block, the first `query:` root wins.
\*   3. Repeated `schema { ... }` blocks after the first are skipped for root
\*      binding (even when the first `schema` omitted `query:`).
\*   4. When no `schema` exists or the first `schema` omitted `query:`, the
\*      first `extend schema { query: ... }` binding wins across all documents.
\*   5. When neither source binds `query:`, `finish()` defaults to `"Query"`.
\*      `artemis-core` applies that default only without an explicit
\*      `schema { ... }`; after one that omitted `query:` it rejects the
\*      document (`Query root type must be provided.`), which is not modeled.

EXTENDS Integers, FiniteSets

States == {
    "BeforeSchemaUnbound",
    "BeforeSchemaFromExt",
    "AfterSchemaUnbound",
    "AfterSchemaFromExt",
    "AfterSchemaFromSchema"
}

Events == {
    "SchemaDefEmpty",
    "SchemaDef",
    "ExtSchema"
}

SchemaModes == {"None", "NoQuery", "WithQuery", "DupQuery"}
BoundNames == {"none", "S1", "S2", "E1", "E2"}
ResolvedNames == {"Query", "S1", "S2", "E1", "E2"}

\* ---------------------------------------------------------------------------
\* Pure 15-row transition table mirroring `QueryRootState::transition`
\* ---------------------------------------------------------------------------
Transition(s, curBound, ev, evName) ==
    CASE s = "BeforeSchemaUnbound" /\ ev = "SchemaDefEmpty" ->
            <<"AfterSchemaUnbound", "none">>
      [] s = "BeforeSchemaUnbound" /\ ev = "SchemaDef" ->
            <<"AfterSchemaFromSchema", evName>>
      [] s = "BeforeSchemaUnbound" /\ ev = "ExtSchema" ->
            <<"BeforeSchemaFromExt", evName>>

      [] s = "BeforeSchemaFromExt" /\ ev = "SchemaDefEmpty" ->
            <<"AfterSchemaFromExt", curBound>>
      [] s = "BeforeSchemaFromExt" /\ ev = "SchemaDef" ->
            <<"AfterSchemaFromSchema", evName>>
      [] s = "BeforeSchemaFromExt" /\ ev = "ExtSchema" ->
            <<"BeforeSchemaFromExt", curBound>>

      [] s = "AfterSchemaUnbound" /\ ev = "SchemaDefEmpty" ->
            <<"AfterSchemaUnbound", "none">>
      [] s = "AfterSchemaUnbound" /\ ev = "SchemaDef" ->
            <<"AfterSchemaUnbound", "none">>
      [] s = "AfterSchemaUnbound" /\ ev = "ExtSchema" ->
            <<"AfterSchemaFromExt", evName>>

      [] s = "AfterSchemaFromExt" /\ ev = "SchemaDefEmpty" ->
            <<"AfterSchemaFromExt", curBound>>
      [] s = "AfterSchemaFromExt" /\ ev = "SchemaDef" ->
            <<"AfterSchemaFromExt", curBound>>
      [] s = "AfterSchemaFromExt" /\ ev = "ExtSchema" ->
            <<"AfterSchemaFromExt", curBound>>

      [] s = "AfterSchemaFromSchema" /\ ev = "SchemaDefEmpty" ->
            <<"AfterSchemaFromSchema", curBound>>
      [] s = "AfterSchemaFromSchema" /\ ev = "SchemaDef" ->
            <<"AfterSchemaFromSchema", curBound>>
      [] s = "AfterSchemaFromSchema" /\ ev = "ExtSchema" ->
            <<"AfterSchemaFromSchema", curBound>>

\* Mirrors `QueryRootState::finish`
Finish(s, curBound) ==
    IF s \in {"BeforeSchemaUnbound", "AfterSchemaUnbound"} THEN "Query"
    ELSE curBound

VARIABLES
    \* Immutable SDL configuration (independent of definition order)
    schemaMode,           \* "None" | "NoQuery" | "WithQuery" | "DupQuery" (query: S1, query: S2)
    hasRepeatSchema,      \* whether a 2nd `schema { ... }` block appears after the 1st
    repeatSchemaHasQuery, \* whether the 2nd `schema` block declares `query: S2`
    extCount,             \* 0..2 `extend schema { query: ... }` bindings ("E1", then "E2")
    \* Scanner state
    pending,              \* subset of {"firstSchema", "repeatSchema", "ext1", "ext2"}
    state,                \* QueryRootState variant
    bound,                \* borrowed `&str` carried by the bound variants ("none" when unbound)
    finished,             \* TRUE after `QueryRootState::finish`
    resolved,             \* winning query root name returned by `finish`
    extBeforeFirstSchema  \* witness: "ext1" was visited before "firstSchema"

vars == <<
    schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
    pending, state, bound, finished, resolved, extBeforeFirstSchema
>>

InitialPending(sm, hr, ec) ==
    (IF sm # "None" THEN {"firstSchema"} ELSE {})
    \cup (IF hr THEN {"repeatSchema"} ELSE {})
    \cup (IF ec >= 1 THEN {"ext1"} ELSE {})
    \cup (IF ec = 2 THEN {"ext2"} ELSE {})

Init ==
    /\ schemaMode \in SchemaModes
    /\ hasRepeatSchema \in BOOLEAN
    /\ (schemaMode = "None") => ~hasRepeatSchema
    /\ repeatSchemaHasQuery \in BOOLEAN
    /\ (~hasRepeatSchema) => ~repeatSchemaHasQuery
    /\ extCount \in 0..2
    /\ pending = InitialPending(schemaMode, hasRepeatSchema, extCount)
    /\ state = "BeforeSchemaUnbound"
    /\ bound = "none"
    /\ finished = FALSE
    /\ resolved = "Query"
    /\ extBeforeFirstSchema = FALSE

\* Visit the first `schema { ... }` definition.
\* `first_query_root` picks "S1" for both "WithQuery" (`query: S1`) and
\* "DupQuery" (`query: S1, query: S2`), and `None` for "NoQuery".
VisitFirstSchema ==
    /\ ~finished
    /\ "firstSchema" \in pending
    /\ pending' = pending \ {"firstSchema"}
    /\ LET ev == IF schemaMode = "NoQuery" THEN "SchemaDefEmpty"
                 ELSE "SchemaDef"
           evName == IF schemaMode = "NoQuery" THEN "none" ELSE "S1"
           tr == Transition(state, bound, ev, evName)
       IN
       /\ state' = tr[1]
       /\ bound' = tr[2]
    /\ UNCHANGED <<schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
                   finished, resolved, extBeforeFirstSchema>>

\* Visit a repeated `schema { ... }` definition (enabled only after the first).
VisitRepeatSchema ==
    /\ ~finished
    /\ "repeatSchema" \in pending
    /\ "firstSchema" \notin pending
    /\ pending' = pending \ {"repeatSchema"}
    /\ LET ev == IF repeatSchemaHasQuery THEN "SchemaDef"
                 ELSE "SchemaDefEmpty"
           evName == IF repeatSchemaHasQuery THEN "S2" ELSE "none"
           tr == Transition(state, bound, ev, evName)
       IN
       /\ state' = tr[1]
       /\ bound' = tr[2]
    /\ UNCHANGED <<schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
                   finished, resolved, extBeforeFirstSchema>>

\* Visit the first `extend schema { query: E1 }` binding.
VisitExt1 ==
    /\ ~finished
    /\ "ext1" \in pending
    /\ pending' = pending \ {"ext1"}
    /\ LET tr == Transition(state, bound, "ExtSchema", "E1") IN
       /\ state' = tr[1]
       /\ bound' = tr[2]
    /\ extBeforeFirstSchema' = ("firstSchema" \in pending)
    /\ UNCHANGED <<schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
                   finished, resolved>>

\* Visit the second `extend schema { query: E2 }` binding (after `ext1`).
VisitExt2 ==
    /\ ~finished
    /\ "ext2" \in pending
    /\ "ext1" \notin pending
    /\ pending' = pending \ {"ext2"}
    /\ LET tr == Transition(state, bound, "ExtSchema", "E2") IN
       /\ state' = tr[1]
       /\ bound' = tr[2]
    /\ UNCHANGED <<schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
                   finished, resolved, extBeforeFirstSchema>>

\* All definitions scanned: consume state in `QueryRootState::finish`.
FinishScan ==
    /\ ~finished
    /\ pending = {}
    /\ finished' = TRUE
    /\ resolved' = Finish(state, bound)
    /\ UNCHANGED <<schemaMode, hasRepeatSchema, repeatSchemaHasQuery, extCount,
                   pending, state, bound, extBeforeFirstSchema>>

Done ==
    /\ finished
    /\ UNCHANGED vars

Next ==
    \/ VisitFirstSchema
    \/ VisitRepeatSchema
    \/ VisitExt1
    \/ VisitExt2
    \/ FinishScan
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Reference oracle matching `artemis-core` (`ingest_definitions` + `apply_schema_extensions`)
\* wherever core resolves a query root. For `schemaMode = "NoQuery"` with no extension
\* binding, core reports an error instead, and `"Query"` is only the transform's default:
ExpectedQueryType ==
    IF schemaMode \in {"WithQuery", "DupQuery"} THEN "S1"
    ELSE IF extCount >= 1 THEN "E1"
    ELSE "Query"

TypeOK ==
    /\ schemaMode \in SchemaModes
    /\ hasRepeatSchema \in BOOLEAN
    /\ repeatSchemaHasQuery \in BOOLEAN
    /\ extCount \in 0..2
    /\ pending \subseteq {"firstSchema", "repeatSchema", "ext1", "ext2"}
    /\ state \in States
    /\ bound \in BoundNames
    /\ finished \in BOOLEAN
    /\ resolved \in ResolvedNames
    /\ extBeforeFirstSchema \in BOOLEAN

\* Structural ownership: unbound states carry no name; bound states always carry one.
PayloadMatchesState ==
    (state \in {"BeforeSchemaUnbound", "AfterSchemaUnbound"}) <=> (bound = "none")

\* Once the first `schema` binds `query: S1`, it stays locked on `"S1"`.
SchemaBindingLocked ==
    (state = "AfterSchemaFromSchema") => (bound = "S1")

\* Neither a duplicate `query: S2` inside `schema` nor a repeated `schema { query: S2 }`
\* ever becomes the bound query root.
RepeatSchemaNeverBinds == bound # "S2"

\* A second `extend schema { query: E2 }` never overwrites the first.
SecondExtNeverBinds == bound # "E2"

\* Finished result agrees with `artemis-core` in every document order (whenever
\* core resolves a query root; see `ExpectedQueryType`).
ResultMatchesCore == finished => (resolved = ExpectedQueryType)

\* `finish()` only runs after every definition has been scanned.
FinishedOnlyWhenEmpty == finished => (pending = {})

\* ---------------------------------------------------------------------------
\* Reachability probes
\* ---------------------------------------------------------------------------
ProbeDefaultQuery ==
    ~(finished /\ state = "BeforeSchemaUnbound" /\ resolved = "Query")

ProbeFirstSchemaNoQueryRepeatIgnored ==
    ~(finished /\ state = "AfterSchemaUnbound" /\ resolved = "Query"
      /\ hasRepeatSchema /\ repeatSchemaHasQuery)

ProbeSchemaOverridesEarlierExt ==
    ~(finished /\ state = "AfterSchemaFromSchema" /\ resolved = "S1"
      /\ schemaMode = "WithQuery" /\ extBeforeFirstSchema)

ProbeSchemaWinsOverLaterExt ==
    ~(finished /\ state = "AfterSchemaFromSchema" /\ resolved = "S1"
      /\ schemaMode = "WithQuery" /\ extCount >= 1 /\ ~extBeforeFirstSchema)

ProbeSchemaDupQueryFirstWins ==
    ~(finished /\ state = "AfterSchemaFromSchema" /\ resolved = "S1"
      /\ schemaMode = "DupQuery")

ProbeRepeatSchemaIgnoredAfterBound ==
    ~(finished /\ state = "AfterSchemaFromSchema" /\ resolved = "S1"
      /\ hasRepeatSchema /\ repeatSchemaHasQuery)

ProbeExtBeforeNoQuerySchema ==
    ~(finished /\ state = "AfterSchemaFromExt" /\ resolved = "E1"
      /\ schemaMode = "NoQuery" /\ hasRepeatSchema /\ repeatSchemaHasQuery
      /\ extBeforeFirstSchema)

ProbeExtAfterNoQuerySchemaAndRepeat ==
    ~(finished /\ state = "AfterSchemaFromExt" /\ resolved = "E1"
      /\ schemaMode = "NoQuery" /\ hasRepeatSchema /\ repeatSchemaHasQuery
      /\ ~extBeforeFirstSchema)

ProbeExtFirstWins ==
    ~(finished /\ state = "BeforeSchemaFromExt" /\ resolved = "E1"
      /\ extCount = 2)
=============================================================================
