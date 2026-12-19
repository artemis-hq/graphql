----------------------------- MODULE ModelBuild -----------------------------
\* Explicit state machine for `Model::build` federation detection and root
\* resolution (crates/artemis-codegenerator/src/model.rs `FederationMode`,
\* `RootState`, `RootEvent`, `detect_federation`, `Model::build`). Pinned by
\* `model::tests::root_state_transitions_agree_with_the_model`,
\* `model::tests::model_build_agrees_with_the_model_across_all_orders`, and
\* `tests/suite/implicit_states.rs`.
\*
\* Three structural properties:
\*   1. `detect_federation(&docs)` computes `federation \in {"Plain", "V1", "V2"}`
\*      up front across every document before merging any definitions, so
\*      skipping federation built-in types (`_Any`, `_Service`, ...) and
\*      recording `@external` are completely order-independent.
\*   2. Root resolution is an explicit 3-state machine (`Implicit`, `Explicit`,
\*      `Resolved`) driven by `RootState::transition`: `schema { ... }` moves
\*      to `Explicit`, `extend schema { op: T }` records bindings without
\*      leaving `Implicit`, and `Finish` fills only `None` slots when
\*      `Implicit`.
\*   3. `Model::roots` is the single source of truth (`TypeDef::root_op` is
\*      removed; `is_root` and `is_root_op` query `roots` directly).

EXTENDS FiniteSets

Ops == {"Query", "Mutation"}
Types == {"_Any", "Entity", "Query", "Mutation", "CustomQ", "CustomM"}
ExtTargets == {"CustomM", "CustomQ"}
FedModes == {"Plain", "V1", "V2"}
RootStates == {"Implicit", "Explicit", "Resolved"}

VARIABLES
    \* Immutable input configuration (the SDL contents before ordering)
    hasLink,        \* federation @link present on schema / schema extension
    hasSchemaDef,   \* `schema { query: CustomQ }` present
    hasSchemaExt,   \* `extend schema { mutation: extMutTarget }` present
    extMutTarget,   \* target of `extend schema { mutation: ... }`
    hasFedType,     \* `scalar _Any` present
    hasKeyType,     \* `type Entity @key` present
    hasMutType,     \* `type Mutation` present
    \* Explicit upfront federation mode (`detect_federation`, immutable after Init)
    federation,     \* "Plain" | "V1" | "V2"
    \* Explicit root-resolution state machine (`RootState`)
    rootState,      \* "Implicit" | "Explicit" | "Resolved"
    roots,          \* single source of truth: [Query |-> ..., Mutation |-> ...]
    \* Remaining builder state
    pending,        \* definitions not yet visited by `add_document`
    types,          \* set of type names added to `Model::types`
    queryHasService,\* whether `Query` still carries `_service`
    fieldExternal   \* whether an `@external` field has `external = true`

vars == <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
          hasKeyType, hasMutType, federation, rootState, roots, pending,
          types, queryHasService, fieldExternal>>

IsFederated == federation # "Plain"

InitialPending(sd, se, ft, kt, mt) ==
    {"queryType"}
    \cup (IF sd THEN {"schemaDef"} ELSE {})
    \cup (IF se THEN {"schemaExt"} ELSE {})
    \cup (IF ft THEN {"fedType"} ELSE {})
    \cup (IF kt THEN {"keyType"} ELSE {})
    \cup (IF mt THEN {"mutType"} ELSE {})

\* `detect_federation(&docs)`: runs over all documents before merging types.
DetectFederation(link, key) ==
    IF link THEN "V2"
    ELSE IF key THEN "V1"
    ELSE "Plain"

Init ==
    /\ hasLink \in BOOLEAN
    /\ hasSchemaDef \in BOOLEAN
    /\ hasSchemaExt \in BOOLEAN
    /\ extMutTarget \in ExtTargets
    /\ (~hasSchemaExt) => extMutTarget = "CustomM"
    /\ hasFedType \in BOOLEAN
    /\ hasKeyType \in BOOLEAN
    /\ hasMutType \in BOOLEAN
    /\ federation = DetectFederation(hasLink, hasKeyType)
    /\ rootState = "Implicit"
    /\ roots = [op \in Ops |-> "none"]
    /\ pending = InitialPending(hasSchemaDef, hasSchemaExt, hasFedType, hasKeyType, hasMutType)
    /\ types = {}
    /\ queryHasService = FALSE
    /\ fieldExternal = FALSE

\* `Definition::Schema(s)`: `RootEvent::SchemaDef` then `RootEvent::Bind(Query, CustomQ)`
AddSchemaDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaDef" \in pending
    /\ pending' = pending \ {"schemaDef"}
    /\ rootState' = "Explicit"
    /\ roots' = [roots EXCEPT !["Query"] = "CustomQ"]
    /\ types' = types \cup {"CustomQ"}
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, queryHasService, fieldExternal>>

\* `Definition::SchemaExtension(s)`: `RootEvent::Bind(Mutation, extMutTarget)` only;
\* stays in `Implicit` if no `schema { ... }` was seen.
AddSchemaExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaExt" \in pending
    /\ pending' = pending \ {"schemaExt"}
    /\ roots' = [roots EXCEPT !["Mutation"] = extMutTarget]
    /\ types' = IF extMutTarget = "CustomM" THEN types \cup {"CustomM"} ELSE types
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, rootState, queryHasService,
                   fieldExternal>>

\* `Builder::entry` for a federation type (`scalar _Any`): uses immutable `federation`.
AddFedType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "fedType" \in pending
    /\ pending' = pending \ {"fedType"}
    /\ types' = IF IsFederated THEN types ELSE types \cup {"_Any"}
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, rootState, roots,
                   queryHasService, fieldExternal>>

\* `type Entity @key`: adds `Entity`; `@external` only recorded when `IsFederated`.
AddKeyType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "keyType" \in pending
    /\ pending' = pending \ {"keyType"}
    /\ types' = types \cup {"Entity"}
    /\ fieldExternal' = IsFederated
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, rootState, roots,
                   queryHasService>>

\* `type Query { _service: _Service, ok: Boolean }`
AddQueryType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "queryType" \in pending
    /\ pending' = pending \ {"queryType"}
    /\ types' = types \cup {"Query"}
    /\ queryHasService' = TRUE
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, rootState, roots,
                   fieldExternal>>

\* `type Mutation { go: Boolean }`
AddMutType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "mutType" \in pending
    /\ pending' = pending \ {"mutType"}
    /\ types' = types \cup {"Mutation"}
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, rootState, roots,
                   queryHasService, fieldExternal>>

\* `Builder::finish`: `RootEvent::Finish(defaults)` + strip `_service` on Query root.
Finish ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ pending = {}
    /\ rootState' = "Resolved"
    /\ LET defaults == [op \in Ops |->
            IF op = "Query" /\ "Query" \in types THEN "Query"
            ELSE IF op = "Mutation" /\ "Mutation" \in types THEN "Mutation"
            ELSE "none"]
           finalRoots ==
            IF rootState = "Implicit" THEN
                [op \in Ops |-> IF roots[op] = "none" THEN defaults[op] ELSE roots[op]]
            ELSE roots
       IN
       /\ roots' = finalRoots
       /\ queryHasService' =
            IF IsFederated /\ finalRoots["Query"] = "Query" /\ "Query" \in types
            THEN FALSE
            ELSE queryHasService
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, hasFedType,
                   hasKeyType, hasMutType, federation, pending, types, fieldExternal>>

Terminated == rootState = "Resolved" /\ UNCHANGED vars

Next ==
    \/ AddSchemaDef
    \/ AddSchemaExt
    \/ AddFedType
    \/ AddKeyType
    \/ AddQueryType
    \/ AddMutType
    \/ Finish
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Derived queries on the single source of truth `roots`:
IsRootOp(t, op) == roots[op] = t
IsRoot(t) == \E op \in Ops : IsRootOp(t, op)

TypeOK ==
    /\ hasLink \in BOOLEAN
    /\ hasSchemaDef \in BOOLEAN
    /\ hasSchemaExt \in BOOLEAN
    /\ extMutTarget \in ExtTargets
    /\ hasFedType \in BOOLEAN
    /\ hasKeyType \in BOOLEAN
    /\ hasMutType \in BOOLEAN
    /\ federation \in FedModes
    /\ rootState \in RootStates
    /\ types \subseteq Types
    /\ queryHasService \in BOOLEAN
    /\ fieldExternal \in BOOLEAN

\* Rule 1: In any federated subgraph (v1 or v2), federation built-in types
\* (`_Any`, `_Service`, ...) NEVER enter `Model::types`, regardless of order.
FederationTypesAlwaysSkipped ==
    IsFederated => ("_Any" \notin types)

\* Rule 2: Without an explicit `schema { ... }` block, `type Query` is always
\* bound as the Query root (even when `extend schema { mutation: ... }` exists).
ImplicitQueryPreserved ==
    (rootState = "Resolved" /\ ~hasSchemaDef) => IsRootOp("Query", "Query")

\* Rule 3: An `extend schema { mutation: T }` binding is never overwritten by
\* default `type Mutation`.
SchemaExtensionRootPreserved ==
    (rootState = "Resolved" /\ hasSchemaExt) => IsRootOp(extMutTarget, "Mutation")

\* Rule 4: An explicit `schema { query: CustomQ }` block without an extension
\* never binds default `type Mutation`.
ExplicitSchemaIgnoresDefaults ==
    (rootState = "Resolved" /\ hasSchemaDef /\ ~hasSchemaExt) => roots["Mutation"] = "none"

\* Rule 5: Single root source of truth: a type shared by Query and Mutation is
\* recognized for BOTH operations simultaneously.
SharedRootRecognizedForBothOps ==
    (rootState = "Resolved" /\ hasSchemaDef /\ hasSchemaExt /\ extMutTarget = "CustomQ")
        => (IsRootOp("CustomQ", "Query") /\ IsRootOp("CustomQ", "Mutation") /\ IsRoot("CustomQ"))

\* Rule 6: In a federated subgraph without explicit `schema { ... }`, `_service`
\* is always stripped from `Query`.
ServiceFieldStripped ==
    (rootState = "Resolved" /\ IsFederated /\ ~hasSchemaDef) => ~queryHasService

\* Rule 7: `@external` is never true outside federation (in ANY state).
ExternalOnlyInFederation ==
    (~IsFederated) => ~fieldExternal

\* Reachability probes (ordered most-specific to least-specific; each MUST fail).
ProbeSharedRoot ==
    ~(rootState = "Resolved" /\ IsRootOp("CustomQ", "Query") /\ IsRootOp("CustomQ", "Mutation"))
ProbeSchemaExtWithDefaultMut ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ hasMutType
      /\ IsRootOp("Query", "Query") /\ IsRootOp("CustomM", "Mutation"))
ProbeFedV1FedType ==
    ~(rootState = "Resolved" /\ federation = "V1" /\ hasFedType /\ "_Any" \notin types)
ProbeFedV2FedType ==
    ~(rootState = "Resolved" /\ federation = "V2" /\ hasFedType /\ "_Any" \notin types)
ProbeExplicitSchema ==
    ~(rootState = "Resolved" /\ hasSchemaDef /\ ~hasSchemaExt /\ IsRootOp("CustomQ", "Query"))
ProbePlain ==
    ~(rootState = "Resolved" /\ federation = "Plain" /\ ~hasSchemaDef /\ ~hasSchemaExt)
=============================================================================
