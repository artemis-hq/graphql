-------------------------- MODULE ResolverRegistry --------------------------
\* Model of the explicit `ResolverRegistry` entry machine and `@stream` lookup
\* precedence (`crates/artemis-core/src/resolver.rs`, `src/executor/`,
\* `src/incremental/exec.rs`, `crates/artemis-server/src/builder/`).
\*
\* Each `(TypeName, FieldName)` slot in a `ResolverRegistry` is a single
\* `FieldEntry` (discriminant `FieldEntryKind`: `"Empty" | "Field" | "ListStream"`),
\* written exclusively through `insert_field_entry` following `EntryTransition`
\* (`resolver::resolver_entry_transition`). Dual-map desynchronization is
\* unrepresentable because `list_streams` no longer exists as a separate map.
\*
\* Field execution across `(request_entry, schema_entry, stream_active)` is
\* decided by `ResolveLookup` (`resolver::resolve_stream_lookup`, invoked by
\* `TypeResolvers::resolve_for_stream` in `executor.rs` and used in
\* `incremental/exec.rs`).
\*
\* Pinned to the Rust implementation by:
\*   - `resolver::resolver_registry_state_tests::resolver_entry_transition_agrees_with_spec_on_every_pair`
\*     (all 3 x 2 `(FieldEntryKind, ResolverEntryEvent)` pairs + live registry checks)
\*   - `resolver::resolver_registry_state_tests::resolve_stream_lookup_agrees_with_spec_on_every_triple`
\*     (all 3 x 3 x 2 `(request, schema, stream_active)` triples + live `TypeResolvers` checks)
EXTENDS Integers, FiniteSets

MaxSchemaSteps == 2
MaxReqSteps == 2

EntryKinds == {"Empty", "Field", "ListStream"}
EntryEvents == {"RegisterField", "RegisterListStream"}
LookupResults == {"Default", "RequestField", "RequestListStream", "SchemaField", "SchemaListStream"}

SchemaFieldIds == {"r1", "r2"}
SchemaStreamIds == {"s1", "s2"}

CollectOf(s) ==
    CASE s = "s1"    -> "collect_s1"
      [] s = "s2"    -> "collect_s2"
      [] s = "req_s" -> "collect_req_s"

WrapOf(kind, id) ==
    CASE kind = "Empty"      -> "wrapped_prop"
      [] kind = "Field" /\ id = "r1" -> "wrapped_r1"
      [] kind = "Field" /\ id = "r2" -> "wrapped_r2"
      [] kind = "ListStream" /\ id = "s1" -> "wrapped_collect_s1"
      [] kind = "ListStream" /\ id = "s2" -> "wrapped_collect_s2"

SchemaPayloadIds ==
    {"none", "r1", "r2", "s1", "s2",
     "wrapped_prop", "wrapped_r1", "wrapped_r2",
     "wrapped_collect_s1", "wrapped_collect_s2"}

ReqPayloadIds == {"none", "req_r", "req_s"}

ExecutedVals ==
    SchemaPayloadIds \cup ReqPayloadIds
    \cup {"collect_s1", "collect_s2", "collect_req_s", "default"}

\* Pure slot transition table (`resolver::resolver_entry_transition`).
EntryTransition(current, event) ==
    CASE event = "RegisterField"      -> "Field"
      [] event = "RegisterListStream" -> "ListStream"

\* Pure lookup precedence decision (`resolver::resolve_stream_lookup`).
ResolveLookup(reqKind, schemaKind, streamActive) ==
    CASE reqKind = "Field"                               -> "RequestField"
      [] reqKind = "ListStream" /\ streamActive          -> "RequestListStream"
      [] reqKind = "ListStream" /\ ~streamActive         -> "RequestField"
      [] reqKind = "Empty" /\ schemaKind = "Field"       -> "SchemaField"
      [] reqKind = "Empty" /\ schemaKind = "ListStream" /\ streamActive  -> "SchemaListStream"
      [] reqKind = "Empty" /\ schemaKind = "ListStream" /\ ~streamActive -> "SchemaField"
      [] reqKind = "Empty" /\ schemaKind = "Empty"       -> "Default"

\* Concrete resolver executed for a `ResolveLookup` result.
ConcreteExecuted(decision, reqKind, reqId, schemaKind, schemaId) ==
    CASE decision = "Default"           -> "default"
      [] decision = "RequestField"      ->
             IF reqKind = "ListStream" THEN CollectOf(reqId) ELSE reqId
      [] decision = "RequestListStream" -> reqId
      [] decision = "SchemaField"       ->
             IF schemaKind = "ListStream" THEN CollectOf(schemaId) ELSE schemaId
      [] decision = "SchemaListStream"  -> schemaId

VARIABLES
    phase,             \* "schema" | "request" | "executed"
    schemaSteps,       \* 0..MaxSchemaSteps (model-only bound)
    reqSteps,          \* 0..MaxReqSteps (model-only bound)
    \* Explicit single-map entry state for schema and per-request registries
    schemaKind,        \* EntryKinds
    schemaId,          \* SchemaPayloadIds
    reqKind,           \* EntryKinds
    reqId,             \* ReqPayloadIds
    \* Ghost ground truth: last registration applied
    schemaLatestKind,  \* {"none", "field", "list_stream", "wired"}
    schemaLatestId,    \* SchemaPayloadIds
    directiveApplied,  \* BOOLEAN
    reqLatestKind,     \* {"none", "field", "list_stream"}
    reqLatestId,       \* ReqPayloadIds
    \* Execution observation
    queryMode,         \* "none" | "plain" | "stream"
    lookupDecision,    \* LookupResults \cup {"none"}
    executed           \* ExecutedVals

vars == <<phase, schemaSteps, reqSteps,
          schemaKind, schemaId, reqKind, reqId,
          schemaLatestKind, schemaLatestId, directiveApplied,
          reqLatestKind, reqLatestId,
          queryMode, lookupDecision, executed>>

TypeOK ==
    /\ phase \in {"schema", "request", "executed"}
    /\ schemaSteps \in 0..MaxSchemaSteps
    /\ reqSteps \in 0..MaxReqSteps
    /\ schemaKind \in EntryKinds
    /\ schemaId \in SchemaPayloadIds
    /\ reqKind \in EntryKinds
    /\ reqId \in ReqPayloadIds
    /\ schemaLatestKind \in {"none", "field", "list_stream", "wired"}
    /\ schemaLatestId \in SchemaPayloadIds
    /\ directiveApplied \in BOOLEAN
    /\ reqLatestKind \in {"none", "field", "list_stream"}
    /\ reqLatestId \in ReqPayloadIds
    /\ queryMode \in {"none", "plain", "stream"}
    /\ lookupDecision \in LookupResults \cup {"none"}
    /\ executed \in ExecutedVals

Init ==
    /\ phase = "schema"
    /\ schemaSteps = 0
    /\ reqSteps = 0
    /\ schemaKind = "Empty"
    /\ schemaId = "none"
    /\ reqKind = "Empty"
    /\ reqId = "none"
    /\ schemaLatestKind = "none"
    /\ schemaLatestId = "none"
    /\ directiveApplied = FALSE
    /\ reqLatestKind = "none"
    /\ reqLatestId = "none"
    /\ queryMode = "none"
    /\ lookupDecision = "none"
    /\ executed = "none"

\* `ResolverRegistry::register_field` on schema registry.
SchemaRegisterField(r) ==
    /\ phase = "schema"
    /\ schemaSteps < MaxSchemaSteps
    /\ schemaSteps' = schemaSteps + 1
    /\ schemaKind' = EntryTransition(schemaKind, "RegisterField")
    /\ schemaId' = r
    /\ schemaLatestKind' = "field"
    /\ schemaLatestId' = r
    /\ UNCHANGED <<phase, reqSteps, reqKind, reqId, directiveApplied,
                   reqLatestKind, reqLatestId, queryMode, lookupDecision, executed>>

\* `ResolverRegistry::register_list_stream` on schema registry.
SchemaRegisterListStream(s) ==
    /\ phase = "schema"
    /\ schemaSteps < MaxSchemaSteps
    /\ schemaSteps' = schemaSteps + 1
    /\ schemaKind' = EntryTransition(schemaKind, "RegisterListStream")
    /\ schemaId' = s
    /\ schemaLatestKind' = "list_stream"
    /\ schemaLatestId' = s
    /\ UNCHANGED <<phase, reqSteps, reqKind, reqId, directiveApplied,
                   reqLatestKind, reqLatestId, queryMode, lookupDecision, executed>>

FinishBuildNoWiring ==
    /\ phase = "schema"
    /\ phase' = "request"
    /\ UNCHANGED <<schemaSteps, reqSteps, schemaKind, schemaId, reqKind, reqId,
                   schemaLatestKind, schemaLatestId, directiveApplied,
                   reqLatestKind, reqLatestId, queryMode, lookupDecision, executed>>

\* `ServerBuilder::apply_wirings`: wraps current `get_field` (or `PropertyResolver`)
\* and calls `register_field`, transitioning the slot to `Field` via `EntryTransition`.
ApplyDirectiveWiring ==
    /\ phase = "schema"
    /\ LET wrapped == WrapOf(schemaKind, schemaId)
       IN /\ schemaKind' = EntryTransition(schemaKind, "RegisterField")
          /\ schemaId' = wrapped
          /\ schemaLatestKind' = "wired"
          /\ schemaLatestId' = wrapped
          /\ directiveApplied' = TRUE
          /\ phase' = "request"
    /\ UNCHANGED <<schemaSteps, reqSteps, reqKind, reqId,
                   reqLatestKind, reqLatestId, queryMode, lookupDecision, executed>>

\* `ResolverRegistry::register_field` on per-request override registry.
ReqRegisterField ==
    /\ phase = "request"
    /\ reqSteps < MaxReqSteps
    /\ reqSteps' = reqSteps + 1
    /\ reqKind' = EntryTransition(reqKind, "RegisterField")
    /\ reqId' = "req_r"
    /\ reqLatestKind' = "field"
    /\ reqLatestId' = "req_r"
    /\ UNCHANGED <<phase, schemaSteps, schemaKind, schemaId,
                   schemaLatestKind, schemaLatestId, directiveApplied,
                   queryMode, lookupDecision, executed>>

\* `ResolverRegistry::register_list_stream` on per-request override registry.
ReqRegisterListStream ==
    /\ phase = "request"
    /\ reqSteps < MaxReqSteps
    /\ reqSteps' = reqSteps + 1
    /\ reqKind' = EntryTransition(reqKind, "RegisterListStream")
    /\ reqId' = "req_s"
    /\ reqLatestKind' = "list_stream"
    /\ reqLatestId' = "req_s"
    /\ UNCHANGED <<phase, schemaSteps, schemaKind, schemaId,
                   schemaLatestKind, schemaLatestId, directiveApplied,
                   queryMode, lookupDecision, executed>>

\* Execute via `TypeResolvers::resolve_for_stream` (`ResolveLookup`).
Execute(mode) ==
    /\ phase = "request"
    /\ LET streamActive == (mode = "stream")
           decision == ResolveLookup(reqKind, schemaKind, streamActive)
       IN /\ lookupDecision' = decision
          /\ executed' = ConcreteExecuted(decision, reqKind, reqId, schemaKind, schemaId)
    /\ queryMode' = mode
    /\ phase' = "executed"
    /\ UNCHANGED <<schemaSteps, reqSteps, schemaKind, schemaId, reqKind, reqId,
                   schemaLatestKind, schemaLatestId, directiveApplied,
                   reqLatestKind, reqLatestId>>

Terminated ==
    /\ phase = "executed"
    /\ UNCHANGED vars

Next ==
    \/ \E r \in SchemaFieldIds : SchemaRegisterField(r)
    \/ \E s \in SchemaStreamIds : SchemaRegisterListStream(s)
    \/ FinishBuildNoWiring
    \/ ApplyDirectiveWiring
    \/ ReqRegisterField
    \/ ReqRegisterListStream
    \/ \E m \in {"plain", "stream"} : Execute(m)
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

EntryMatchesLatest ==
    /\ (schemaKind = "ListStream") <=> (schemaLatestKind = "list_stream")
    /\ (schemaKind = "Field") <=> (schemaLatestKind \in {"field", "wired"})
    /\ (schemaKind = "Empty") <=> (schemaLatestKind = "none")
    /\ schemaId = schemaLatestId
    /\ (reqKind = "ListStream") <=> (reqLatestKind = "list_stream")
    /\ (reqKind = "Field") <=> (reqLatestKind = "field")
    /\ (reqKind = "Empty") <=> (reqLatestKind = "none")
    /\ reqId = reqLatestId

SameRegistryOverrideEffective ==
    (phase = "executed" /\ ~directiveApplied /\ reqLatestKind = "none") =>
        CASE schemaLatestKind = "none"        -> executed = "default"
          [] schemaLatestKind = "field"       -> executed = schemaLatestId
          [] schemaLatestKind = "list_stream" ->
                 executed = (IF queryMode = "stream"
                             THEN schemaLatestId
                             ELSE CollectOf(schemaLatestId))
          [] OTHER -> TRUE

RequestOverridePrecedence ==
    (phase = "executed" /\ reqLatestKind # "none") =>
        CASE reqLatestKind = "field"       -> executed = reqLatestId
          [] reqLatestKind = "list_stream" ->
                 executed = (IF queryMode = "stream"
                             THEN reqLatestId
                             ELSE CollectOf(reqLatestId))
          [] OTHER -> TRUE

DirectiveWiringNotBypassed ==
    (phase = "executed" /\ directiveApplied /\ reqLatestKind = "none") =>
        executed = schemaLatestId

\* A plain query never dispatches a ListStreamResolver directly.
PlainNeverUsesListStream ==
    (phase = "executed" /\ queryMode = "plain") =>
        lookupDecision \notin {"RequestListStream", "SchemaListStream"}

\* Reachability probes (all expected REACHABLE)
ProbeSameRegistryOverrideStream ==
    ~(phase = "executed" /\ queryMode = "stream" /\ ~directiveApplied
      /\ reqLatestKind = "none" /\ schemaSteps = 2 /\ schemaKind = "Field"
      /\ executed = "r1")
ProbeReqFieldShadowsSchemaStream ==
    ~(phase = "executed" /\ queryMode = "stream"
      /\ schemaKind = "ListStream" /\ reqKind = "Field"
      /\ lookupDecision = "RequestField" /\ executed = "req_r")
ProbeWiredListStreamUnderStream ==
    ~(phase = "executed" /\ queryMode = "stream" /\ directiveApplied
      /\ reqLatestKind = "none" /\ executed = "wrapped_collect_s1")
ProbeReqListStreamOverride ==
    ~(phase = "executed" /\ queryMode = "stream" /\ lookupDecision = "RequestListStream" /\ executed = "req_s")
ProbeReqListStreamPlainCollect ==
    ~(phase = "executed" /\ queryMode = "plain" /\ reqKind = "ListStream" /\ executed = "collect_req_s")
ProbeSchemaListStreamStream ==
    ~(phase = "executed" /\ queryMode = "stream" /\ lookupDecision = "SchemaListStream" /\ executed = "s1")
ProbeSchemaListStreamPlainCollect ==
    ~(phase = "executed" /\ queryMode = "plain" /\ schemaKind = "ListStream" /\ reqKind = "Empty" /\ executed = "collect_s1")
ProbeWiredPropertyField ==
    ~(phase = "executed" /\ directiveApplied /\ reqKind = "Empty" /\ executed = "wrapped_prop")
ProbeDefaultField ==
    ~(phase = "executed" /\ lookupDecision = "Default" /\ executed = "default")
=============================================================================
