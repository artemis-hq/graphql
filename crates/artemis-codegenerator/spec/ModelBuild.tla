----------------------------- MODULE ModelBuild -----------------------------
\* Explicit state machine for `Model::build` federation detection and root
\* resolution (crates/artemis-codegenerator/src/model.rs `FederationMode`,
\* `RootState`, `RootEvent`, `RootEffect`, `ExtRoot`, `ExplicitRoot`,
\* `RootSlot`, `detect_federation`, `Model::build`). Pinned by
\* `model::tests::root_state_transition_table_agrees_with_model`,
\* `model::tests::model_build_agrees_with_the_model_across_all_orders`,
\* `model::tests::model_build_duplicate_roots_keep_first_wins_and_diagnose`,
\* and `tests/suite/implicit_states.rs`.
\*
\* Three structural properties:
\*   1. `detect_federation(&docs)` computes `federation \in {"Plain", "V1", "V2"}`
\*      up front across every document before merging any definitions, so
\*      skipping federation built-in types (`_Any`, `_Service`, ...) and
\*      recording `@external` are completely order-independent.
\*   2. Root resolution is an explicit 2-state machine (`Implicit`, `Explicit`;
\*      the model's `Resolved` is the `[RootSlot; 3]` returned by `finish`,
\*      which consumes `RootState` so no event can follow resolution):
\*      `Implicit` holds `[ExtRoot; 3]` (`Unbound | Bound | Duplicate`),
\*      `Explicit` holds `[ExplicitRoot; 3]` (`Unbound | FromSchema | FromExt |
\*      DuplicateFromSchema | DuplicateFromExt`), where `schema { ... }` always
\*      takes precedence over `extend schema { ... }` in every document order
\*      (matching `artemis-core`), first-wins holds within each source, and
\*      every duplicate binding emits `RootEffect::Duplicate` (producing
\*      `"Must provide only one {} type in schema."`). A repeated
\*      `schema { ... }` sends no event: it is reported and never binds.
\*   3. `Model::roots` (`[RootSlot<Sym>; 3]`) is the single source of truth
\*      (`TypeDef::root_op` is removed; `root`, `is_root`, and `is_root_op`
\*      query `roots[..].winner()` directly).
\* Not modelled: `check_declared_roots` (declared winners naming a missing or
\* non-object type), a stateless check over the finished model.

EXTENDS FiniteSets, Naturals

Ops == {"Query", "Mutation"}
Types == {"_Any", "Entity", "Query", "Mutation", "CustomQ", "CustomM", "DupQ", "DupM"}
RootNames == Types \cup {"none"}
ExtTargets == {"CustomM", "CustomQ"}
DupKinds == {"None", "ExtQuery", "ExtMut", "RepeatSchema"}
FedModes == {"Plain", "V1", "V2"}
RootStates == {"Implicit", "Explicit", "Resolved"}
DeclaredStates == {"Unbound", "FromSchema", "FromExt", "DuplicateFromSchema", "DuplicateFromExt"}
SlotStatuses == {"Unset", "Bound", "Duplicate"}

VARIABLES
    \* Immutable input configuration (the SDL contents before ordering)
    hasLink,        \* federation @link present on schema / schema extension
    hasSchemaDef,   \* `schema { query: CustomQ }` present
    hasSchemaExt,   \* `extend schema { mutation: extMutTarget }` present
    extMutTarget,   \* target of `extend schema { mutation: ... }`
    dupKind,        \* "None" | "ExtQuery" (`extend schema { query: DupQ }`) | "ExtMut" (2nd `extend schema { mutation: DupM }`)
                    \* | "RepeatSchema" (a second `schema { query: DupQ mutation: DupM }`)
    hasFedType,     \* `scalar _Any` present
    hasKeyType,     \* `type Entity @key` present
    hasMutType,     \* `type Mutation` present
    \* Explicit upfront federation mode (`detect_federation`, immutable after Init)
    federation,     \* "Plain" | "V1" | "V2"
    \* Explicit root-resolution state machine (`RootState`)
    rootState,      \* "Implicit" | "Explicit" | "Resolved" (`finish` returned)
    declaredState,  \* per-op `ExtRoot` / `ExplicitRoot` variant
    declaredFirst,  \* per-op first-wins binding name
    declaredDup,    \* per-op first duplicate binding name
    slotStatus,     \* resolved `RootSlot` variant per op (when `Resolved`)
    roots,          \* single source of truth winner: [Query |-> ..., Mutation |-> ...]
    dupDiags,       \* number of `RootEffect::Duplicate` diagnostics emitted
    schemaDiags,    \* number of "Must provide only one schema definition." diagnostics
    \* Remaining builder state
    pending,        \* definitions not yet visited by `add_document`
    types,          \* set of type names added to `Model::types`
    queryHasService,\* whether `Query` still carries `_service`
    fieldExternal   \* whether an `@external` field has `external = true`

vars == <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
          hasFedType, hasKeyType, hasMutType, federation, rootState,
          declaredState, declaredFirst, declaredDup, slotStatus, roots,
          dupDiags, pending, types, queryHasService, fieldExternal>>

IsFederated == federation # "Plain"

InitialPending(sd, se, dk, ft, kt, mt) ==
    {"queryType"}
    \cup (IF sd THEN {"schemaDef"} ELSE {})
    \cup (IF se THEN {"schemaExt"} ELSE {})
    \cup (IF dk = "ExtQuery" THEN {"dupExtQuery"} ELSE {})
    \cup (IF dk = "ExtMut" THEN {"dupExtMut"} ELSE {})
    \cup (IF dk = "RepeatSchema" THEN {"repeatSchema"} ELSE {})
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
    /\ dupKind \in DupKinds
    /\ (dupKind = "ExtQuery") =>
        (hasSchemaDef /\ ~hasSchemaExt /\ ~hasLink /\ ~hasFedType /\ ~hasKeyType /\ ~hasMutType)
    /\ (dupKind = "ExtMut") =>
        (~hasSchemaDef /\ hasSchemaExt /\ extMutTarget = "CustomM"
         /\ ~hasLink /\ ~hasFedType /\ ~hasKeyType /\ hasMutType)
    /\ (dupKind = "RepeatSchema") =>
        (hasSchemaDef /\ ~hasLink /\ ~hasFedType /\ ~hasKeyType)
    /\ federation = DetectFederation(hasLink, hasKeyType)
    /\ rootState = "Implicit"
    /\ declaredState = [op \in Ops |-> "Unbound"]
    /\ declaredFirst = [op \in Ops |-> "none"]
    /\ declaredDup = [op \in Ops |-> "none"]
    /\ slotStatus = [op \in Ops |-> "Unset"]
    /\ roots = [op \in Ops |-> "none"]
    /\ dupDiags = 0
    /\ schemaDiags = 0
    /\ pending = InitialPending(hasSchemaDef, hasSchemaExt, dupKind, hasFedType, hasKeyType, hasMutType)
    /\ types = {}
    /\ queryHasService = FALSE
    /\ fieldExternal = FALSE

BindSchemaState(st) ==
    IF st = "Unbound" THEN "FromSchema" ELSE "DuplicateFromSchema"

BindSchemaFirst(st, curFirst, name) ==
    IF st \in {"Unbound", "FromExt", "DuplicateFromExt"} THEN name ELSE curFirst

BindSchemaDup(st, curFirst, curDup, name) ==
    IF st = "Unbound" THEN "none"
    ELSE IF st = "FromSchema" THEN name
    ELSE IF st \in {"FromExt", "DuplicateFromExt"} THEN curFirst
    ELSE curDup

BindExtState(st) ==
    IF st = "Unbound" THEN "FromExt"
    ELSE IF st \in {"FromSchema", "DuplicateFromSchema"} THEN "DuplicateFromSchema"
    ELSE "DuplicateFromExt"

BindExtFirst(st, curFirst, name) ==
    IF st = "Unbound" THEN name ELSE curFirst

BindExtDup(st, curDup, name) ==
    IF st = "Unbound" THEN "none"
    ELSE IF st \in {"FromSchema", "FromExt"} THEN name
    ELSE curDup

\* `Definition::Schema(s)`: `RootEvent::SchemaDef` then `RootEvent::BindSchema(Query, CustomQ)`.
AddSchemaDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaDef" \in pending
    /\ pending' = pending \ {"schemaDef"}
    /\ rootState' = "Explicit"
    /\ declaredState' = [declaredState EXCEPT !["Query"] = BindSchemaState(declaredState["Query"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Query"] = BindSchemaFirst(declaredState["Query"], declaredFirst["Query"], "CustomQ")]
    /\ declaredDup' = [declaredDup EXCEPT !["Query"] = BindSchemaDup(declaredState["Query"], declaredFirst["Query"], declaredDup["Query"], "CustomQ")]
    /\ dupDiags' = IF declaredState["Query"] = "Unbound" THEN dupDiags ELSE dupDiags + 1
    /\ types' = types \cup {"CustomQ"}
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation,
                   slotStatus, roots, queryHasService, fieldExternal>>

\* Every `schema { ... }` after the first (`RootState::Explicit` when visited):
\* reported once, no `RootEvent` is sent, and its roots never bind. The block
\* visited first is by definition `schemaDef`.
AddRepeatedSchemaDef ==
    /\ rootState = "Explicit"
    /\ "repeatSchema" \in pending
    /\ pending' = pending \ {"repeatSchema"}
    /\ schemaDiags' = schemaDiags + 1
    /\ types' = types \cup {"DupQ", "DupM"}
    /\ UNCHANGED <<hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   declaredState, declaredFirst, declaredDup, slotStatus, roots,
                   dupDiags, queryHasService, fieldExternal>>

\* `Definition::SchemaExtension(s)`: `RootEvent::BindExt(Mutation, extMutTarget)` only;
\* stays in `Implicit` if no `schema { ... }` was seen.
AddSchemaExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaExt" \in pending
    /\ pending' = pending \ {"schemaExt"}
    /\ declaredState' = [declaredState EXCEPT !["Mutation"] = BindExtState(declaredState["Mutation"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Mutation"] = BindExtFirst(declaredState["Mutation"], declaredFirst["Mutation"], extMutTarget)]
    /\ declaredDup' = [declaredDup EXCEPT !["Mutation"] = BindExtDup(declaredState["Mutation"], declaredDup["Mutation"], extMutTarget)]
    /\ dupDiags' = IF declaredState["Mutation"] = "Unbound" THEN dupDiags ELSE dupDiags + 1
    /\ types' = IF extMutTarget = "CustomM" THEN types \cup {"CustomM"} ELSE types
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   slotStatus, roots, queryHasService, fieldExternal>>

\* Duplicate `extend schema { query: DupQ }` alongside `schema { query: CustomQ }`.
AddDupExtQuery ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupExtQuery" \in pending
    /\ pending' = pending \ {"dupExtQuery"}
    /\ declaredState' = [declaredState EXCEPT !["Query"] = BindExtState(declaredState["Query"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Query"] = BindExtFirst(declaredState["Query"], declaredFirst["Query"], "DupQ")]
    /\ declaredDup' = [declaredDup EXCEPT !["Query"] = BindExtDup(declaredState["Query"], declaredDup["Query"], "DupQ")]
    /\ dupDiags' = IF declaredState["Query"] = "Unbound" THEN dupDiags ELSE dupDiags + 1
    /\ types' = types \cup {"DupQ"}
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   slotStatus, roots, queryHasService, fieldExternal>>

\* Duplicate `extend schema { mutation: DupM }` alongside `extend schema { mutation: CustomM }`.
AddDupExtMut ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupExtMut" \in pending
    /\ pending' = pending \ {"dupExtMut"}
    /\ declaredState' = [declaredState EXCEPT !["Mutation"] = BindExtState(declaredState["Mutation"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Mutation"] = BindExtFirst(declaredState["Mutation"], declaredFirst["Mutation"], "DupM")]
    /\ declaredDup' = [declaredDup EXCEPT !["Mutation"] = BindExtDup(declaredState["Mutation"], declaredDup["Mutation"], "DupM")]
    /\ dupDiags' = IF declaredState["Mutation"] = "Unbound" THEN dupDiags ELSE dupDiags + 1
    /\ types' = types \cup {"DupM"}
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   slotStatus, roots, queryHasService, fieldExternal>>

\* `Builder::entry` for a federation type (`scalar _Any`): uses immutable `federation`.
AddFedType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "fedType" \in pending
    /\ pending' = pending \ {"fedType"}
    /\ types' = IF IsFederated THEN types ELSE types \cup {"_Any"}
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   declaredState, declaredFirst, declaredDup, slotStatus, roots,
                   dupDiags, queryHasService, fieldExternal>>

\* `type Entity @key`: adds `Entity`; `@external` only recorded when `IsFederated`.
AddKeyType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "keyType" \in pending
    /\ pending' = pending \ {"keyType"}
    /\ types' = types \cup {"Entity"}
    /\ fieldExternal' = IsFederated
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   declaredState, declaredFirst, declaredDup, slotStatus, roots,
                   dupDiags, queryHasService>>

\* `type Query { _service: _Service, ok: Boolean }`
AddQueryType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "queryType" \in pending
    /\ pending' = pending \ {"queryType"}
    /\ types' = types \cup {"Query"}
    /\ queryHasService' = TRUE
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   declaredState, declaredFirst, declaredDup, slotStatus, roots,
                   dupDiags, fieldExternal>>

\* `type Mutation { go: Boolean }`
AddMutType ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "mutType" \in pending
    /\ pending' = pending \ {"mutType"}
    /\ types' = types \cup {"Mutation"}
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation, rootState,
                   declaredState, declaredFirst, declaredDup, slotStatus, roots,
                   dupDiags, queryHasService, fieldExternal>>

IsDupDeclared(st) == st \in {"DuplicateFromSchema", "DuplicateFromExt"}

\* `Builder::finish`: consume `RootState`, resolve `[RootSlot; 3]`, and strip `_service` on Query root.
Finish ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ pending = {}
    /\ rootState' = "Resolved"
    /\ LET defaults == [op \in Ops |->
            IF op = "Query" /\ "Query" \in types THEN "Query"
            ELSE IF op = "Mutation" /\ "Mutation" \in types THEN "Mutation"
            ELSE "none"]
           finalStatus == [op \in Ops |->
            IF IsDupDeclared(declaredState[op]) THEN "Duplicate"
            ELSE IF declaredState[op] # "Unbound" THEN "Bound"
            ELSE IF rootState = "Implicit" /\ defaults[op] # "none" THEN "Bound"
            ELSE "Unset"]
           finalRoots == [op \in Ops |->
            IF declaredState[op] # "Unbound" THEN declaredFirst[op]
            ELSE IF rootState = "Implicit" THEN defaults[op]
            ELSE "none"]
       IN
       /\ slotStatus' = finalStatus
       /\ roots' = finalRoots
       /\ queryHasService' =
            IF IsFederated /\ finalRoots["Query"] = "Query" /\ "Query" \in types
            THEN FALSE
            ELSE queryHasService
    /\ UNCHANGED <<schemaDiags, hasLink, hasSchemaDef, hasSchemaExt, extMutTarget, dupKind,
                   hasFedType, hasKeyType, hasMutType, federation,
                   declaredState, declaredFirst, declaredDup, dupDiags,
                   pending, types, fieldExternal>>

Terminated == rootState = "Resolved" /\ UNCHANGED vars

Next ==
    \/ AddSchemaDef
    \/ AddRepeatedSchemaDef
    \/ AddSchemaExt
    \/ AddDupExtQuery
    \/ AddDupExtMut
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
    /\ dupKind \in DupKinds
    /\ hasFedType \in BOOLEAN
    /\ hasKeyType \in BOOLEAN
    /\ hasMutType \in BOOLEAN
    /\ federation \in FedModes
    /\ rootState \in RootStates
    /\ \A op \in Ops : declaredState[op] \in DeclaredStates
    /\ \A op \in Ops : declaredFirst[op] \in RootNames
    /\ \A op \in Ops : declaredDup[op] \in RootNames
    /\ \A op \in Ops : slotStatus[op] \in SlotStatuses
    /\ \A op \in Ops : roots[op] \in RootNames
    /\ dupDiags \in 0..2
    /\ schemaDiags \in 0..1
    /\ types \subseteq Types
    /\ queryHasService \in BOOLEAN
    /\ fieldExternal \in BOOLEAN

\* Structural invariant: `RootState::Implicit` uses `[ExtRoot; 3]`, so no
\* `FromSchema` / `DuplicateFromSchema` state can exist before `schema { ... }`.
ImplicitHasNoSchemaBinding ==
    rootState = "Implicit" =>
        \A op \in Ops : declaredState[op] \in {"Unbound", "FromExt", "DuplicateFromExt"}

\* Rule 1: In any federated subgraph (v1 or v2), federation built-in types
\* (`_Any`, `_Service`, ...) NEVER enter `Model::types`, regardless of order.
FederationTypesAlwaysSkipped ==
    IsFederated => ("_Any" \notin types)

\* Rule 2: Without an explicit `schema { ... }` block, `type Query` is always
\* bound as the Query root (even when `extend schema { mutation: ... }` or
\* duplicate mutation extensions exist).
ImplicitQueryPreserved ==
    (rootState = "Resolved" /\ ~hasSchemaDef) => IsRootOp("Query", "Query")

\* Rule 3: A single `extend schema { mutation: T }` binding is never overwritten
\* by default `type Mutation`.
SchemaExtensionRootPreserved ==
    (rootState = "Resolved" /\ hasSchemaExt /\ dupKind # "ExtMut") =>
        (slotStatus["Mutation"] = "Bound" /\ IsRootOp(extMutTarget, "Mutation"))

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

\* Rule 8: Duplicate `schema { query: CustomQ }` + `extend schema { query: DupQ }`
\* keeps `CustomQ` in every document order (matching `artemis-core`), marks the
\* slot `Duplicate`, and emits exactly 1 duplicate diagnostic.
DuplicateQuerySchemaWins ==
    (rootState = "Resolved" /\ dupKind = "ExtQuery") =>
        /\ slotStatus["Query"] = "Duplicate"
        /\ IsRootOp("CustomQ", "Query")
        /\ ~IsRoot("DupQ")
        /\ dupDiags = 1

\* Rule 9: Duplicate `extend schema { mutation: ... }` keeps first-wins, marks
\* `Mutation` as `Duplicate`, preserves implicit `Query`, and emits 1 diagnostic.
DuplicateMutExtReported ==
    (rootState = "Resolved" /\ dupKind = "ExtMut") =>
        /\ slotStatus["Mutation"] = "Duplicate"
        /\ roots["Mutation"] \in {"CustomM", "DupM"}
        /\ ~IsRoot("Mutation")
        /\ dupDiags = 1

\* Rule 10: No spurious duplicate-root diagnostics when no operation is duplicated.
NoSpuriousDupDiag ==
    (dupKind = "None") => dupDiags = 0

\* Rule 11: A repeated `schema { ... }` is reported exactly once and its roots
\* neither bind an operation, displace an `extend schema` root, nor count as a
\* duplicate root.
RepeatedSchemaReported ==
    (rootState = "Resolved" /\ dupKind = "RepeatSchema") =>
        /\ schemaDiags = 1
        /\ dupDiags = 0
        /\ roots["Query"] = "CustomQ"
        /\ roots["Mutation"] = IF hasSchemaExt THEN extMutTarget ELSE "none"

\* Rule 12: No spurious repeated-schema diagnostics.
NoSpuriousSchemaDiag ==
    (dupKind # "RepeatSchema") => schemaDiags = 0

\* Reachability probes (ordered most-specific to least-specific; each MUST fail).
ProbeRepeatedSchemaBeforeExt ==
    ~(rootState = "Explicit" /\ schemaDiags = 1 /\ "schemaExt" \in pending)
ProbeRepeatedSchemaResolved ==
    ~(rootState = "Resolved" /\ schemaDiags = 1 /\ IsRootOp("CustomM", "Mutation"))
ProbeDupQueryExtBeforeSchema ==
    ~(rootState = "Implicit" /\ declaredState["Query"] = "FromExt" /\ "schemaDef" \in pending)
ProbeDupQueryResolved ==
    ~(rootState = "Resolved" /\ dupKind = "ExtQuery" /\ slotStatus["Query"] = "Duplicate"
      /\ IsRootOp("CustomQ", "Query") /\ dupDiags = 1)
ProbeDupMutExt ==
    ~(rootState = "Resolved" /\ dupKind = "ExtMut" /\ slotStatus["Mutation"] = "Duplicate"
      /\ IsRootOp("Query", "Query") /\ dupDiags = 1)
ProbeSharedRoot ==
    ~(rootState = "Resolved" /\ IsRootOp("CustomQ", "Query") /\ IsRootOp("CustomQ", "Mutation"))
ProbeSchemaExtWithDefaultMut ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ dupKind = "None"
      /\ hasMutType /\ IsRootOp("Query", "Query") /\ IsRootOp("CustomM", "Mutation"))
ProbeFedV1FedType ==
    ~(rootState = "Resolved" /\ federation = "V1" /\ hasFedType /\ "_Any" \notin types)
ProbeFedV2FedType ==
    ~(rootState = "Resolved" /\ federation = "V2" /\ hasFedType /\ "_Any" \notin types)
ProbeExplicitSchema ==
    ~(rootState = "Resolved" /\ hasSchemaDef /\ ~hasSchemaExt /\ dupKind = "None"
      /\ IsRootOp("CustomQ", "Query"))
ProbePlain ==
    ~(rootState = "Resolved" /\ federation = "Plain" /\ ~hasSchemaDef /\ ~hasSchemaExt)
=============================================================================
