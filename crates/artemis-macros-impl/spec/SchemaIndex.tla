--------------------------- MODULE SchemaIndex ---------------------------
\* Explicit state machine for `SchemaIndex` root-operation resolution in
\* `crates/artemis-macros-impl/src/sdl.rs` (`RootState`, `RootEvent`,
\* `RootSlot`, `ResolvedRoot`, `SchemaIndexBuilder`) and
\* `resolve_sdl_field` in `crates/artemis-macros-impl/src/item/sdl.rs`.
\*
\* Pinned by:
\*   - `sdl::tests::root_state_transition_table_agrees_with_model`
\*   - `sdl::tests::schema_index_order_independence_agrees_with_model`
\*   - `sdl::tests::schema_index_definition_wins_over_earlier_mismatched_extension`
\*   - `item::sdl::tests::resolve_sdl_field_*`
\*   - `item::sdl::tests::unresolved_root_diagnostics_say_why`
\*
\* Structural properties:
\*   1. Root bindings are an explicit 2-state machine (`Implicit`, `Explicit`)
\*      driven by `RootState::transition`: `schema { ... }` moves to `Explicit`,
\*      `extend schema { op: T }` records explicit bindings without leaving
\*      `Implicit`. `RootState::finish` consumes the state and resolves every
\*      slot against the indexed type table (verifying existence and
\*      `Kind::Object`); the model's `Resolved` is the `[RootSlot; 3]` it
\*      returns, so in Rust no event can follow it.
\*   2. Every resolved slot is an explicit 4-variant `RootSlot`:
\*      `Unset | Valid(idx) | Missing(name) | NotObject { name, kind }`.
\*      `SchemaIndex::root` and `SchemaIndex::subscription_root` return `Some`
\*      iff the slot is `Valid`, guaranteeing `index.get(name)` is an indexed
\*      `Kind::Object` with no `.expect(...)` panic.
\*   3. Non-Object types (`input`, `enum`, `scalar`, `interface`, `union`)
\*      never bind as implicit defaults (`Unset`) and produce `NotObject` when
\*      explicitly declared.
\*   4. Type extensions are buffered (`SchemaIndexBuilder::extensions`) and
\*      merged by `finish` after every definition, so the definition decides a
\*      type's kind and a mismatched extension is ignored in every order.

EXTENDS FiniteSets

Ops == {"Query", "Mutation", "Subscription"}
TypeKinds == {"None", "Object", "NonObject"}
RootStates == {"Implicit", "Explicit", "Resolved"}
SlotStatuses == {"Unset", "Valid", "Missing", "NotObject"}
SchemaQueryTargets == {"CustomQ", "MissingQ", "BadKindQ"}
ExtMutTargets == {"CustomM", "CustomQ", "MissingM"}
TypeNames == {"Query", "Mutation", "Subscription", "CustomQ", "CustomM", "MissingQ", "BadKindQ", "MissingM"}
RootNames == TypeNames \cup {"none"}

VARIABLES
    \* Immutable SDL input configuration (before definition ordering)
    hasSchemaDef,       \* `schema { query: schemaQueryTarget }` present
    schemaQueryTarget,  \* target of `schema { query: ... }`
    hasSchemaExt,       \* `extend schema { mutation: extMutTarget }` present
    extMutTarget,       \* target of `extend schema { mutation: ... }`
    defaultQueryKind,   \* kind of `Query` in SDL ("None" | "Object" | "NonObject")
    defaultMutKind,     \* kind of `Mutation` in SDL ("None" | "Object" | "NonObject")
    defaultSubKind,     \* kind of `Subscription` in SDL ("None" | "Object" | "NonObject")
    mutExtKind,         \* kind `extend ... Mutation` extends ("None": no extension)
    \* Explicit root-resolution state machine (`RootState`)
    rootState,          \* "Implicit" | "Explicit" | "Resolved" (`finish` returned)
    declared,           \* explicit bindings recorded in `Implicit` / `Explicit`
    slotStatus,         \* resolved `RootSlot` variant per op (when `Resolved`)
    slotName,           \* resolved `RootSlot` type name per op (when `Resolved`)
    \* Remaining builder state
    pending,            \* definitions not yet visited by `add_definitions`
    mutExtBuffered,     \* `extend ... Mutation` is in `extensions`
    typeKind            \* indexed type table (`by_name` + `TypeInfo::kind`)

vars == <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
          defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind,
          rootState, declared, slotStatus, slotName, pending, mutExtBuffered, typeKind>>

InitialPending(sd, qt, se, mt, dq, dm, ds, me) ==
    (IF sd THEN {"schemaDef"} ELSE {})
    \cup (IF sd /\ qt \in {"CustomQ", "BadKindQ"} THEN {"queryTargetDef"} ELSE {})
    \cup (IF se THEN {"schemaExt"} ELSE {})
    \cup (IF se /\ mt = "CustomM" THEN {"extMutTargetDef"} ELSE {})
    \cup (IF dq # "None" THEN {"defDefaultQuery"} ELSE {})
    \cup (IF dm # "None" THEN {"defDefaultMut"} ELSE {})
    \cup (IF ds # "None" THEN {"defDefaultSub"} ELSE {})
    \cup (IF me # "None" THEN {"mutExt"} ELSE {})

Init ==
    /\ hasSchemaDef \in BOOLEAN
    /\ schemaQueryTarget \in SchemaQueryTargets
    /\ (~hasSchemaDef) => schemaQueryTarget = "CustomQ"
    /\ hasSchemaExt \in BOOLEAN
    /\ extMutTarget \in ExtMutTargets
    /\ (~hasSchemaExt) => extMutTarget = "CustomM"
    /\ (hasSchemaExt /\ extMutTarget = "CustomQ") => (hasSchemaDef /\ schemaQueryTarget = "CustomQ")
    /\ defaultQueryKind \in TypeKinds
    /\ defaultMutKind \in TypeKinds
    /\ defaultSubKind \in TypeKinds
    /\ mutExtKind \in TypeKinds
    \* Extending `Mutation` is independent of the other defaults: fix those.
    /\ (mutExtKind # "None") => (defaultQueryKind = "Object" /\ defaultSubKind = "None")
    /\ rootState = "Implicit"
    /\ declared = [op \in Ops |-> "none"]
    /\ slotStatus = [op \in Ops |-> "Unset"]
    /\ slotName = [op \in Ops |-> "none"]
    /\ pending = InitialPending(hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                                defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind)
    /\ mutExtBuffered = FALSE
    /\ typeKind = [t \in TypeNames |-> "None"]

\* `Definition::Schema(s)`: `RootEvent::SchemaDef` then `RootEvent::Bind(Query, schemaQueryTarget)`.
AddSchemaDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaDef" \in pending
    /\ pending' = pending \ {"schemaDef"}
    /\ rootState' = "Explicit"
    /\ declared' = [declared EXCEPT !["Query"] = schemaQueryTarget]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   slotStatus, slotName, typeKind>>

\* `Definition::SchemaExtension(s)`: `RootEvent::Bind(Mutation, extMutTarget)` only;
\* stays in `Implicit` if no `schema { ... }` was seen.
AddSchemaExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaExt" \in pending
    /\ pending' = pending \ {"schemaExt"}
    /\ declared' = [declared EXCEPT !["Mutation"] = extMutTarget]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, slotStatus, slotName, typeKind>>

\* `add_type` for `CustomQ` (Object) or `BadKindQ` (NonObject).
AddQueryTargetDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "queryTargetDef" \in pending
    /\ pending' = pending \ {"queryTargetDef"}
    /\ typeKind' = [typeKind EXCEPT ![schemaQueryTarget] =
                        IF schemaQueryTarget = "CustomQ" THEN "Object" ELSE "NonObject"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declared, slotStatus, slotName>>

\* `add_type` for `CustomM` (Object).
AddExtMutTargetDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "extMutTargetDef" \in pending
    /\ pending' = pending \ {"extMutTargetDef"}
    /\ typeKind' = [typeKind EXCEPT !["CustomM"] = "Object"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declared, slotStatus, slotName>>

\* `add_type` for `Query`.
AddDefaultQuery ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultQuery" \in pending
    /\ pending' = pending \ {"defDefaultQuery"}
    /\ typeKind' = [typeKind EXCEPT !["Query"] = defaultQueryKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declared, slotStatus, slotName>>

\* `add_type` for `Mutation`.
AddDefaultMut ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultMut" \in pending
    /\ pending' = pending \ {"defDefaultMut"}
    /\ typeKind' = [typeKind EXCEPT !["Mutation"] = defaultMutKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declared, slotStatus, slotName>>

\* `add_type` for `Subscription`.
AddDefaultSub ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultSub" \in pending
    /\ pending' = pending \ {"defDefaultSub"}
    /\ typeKind' = [typeKind EXCEPT !["Subscription"] = defaultSubKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declared, slotStatus, slotName>>

\* `Definition::TypeExtension(t)` for `Mutation`: `extensions.push(t)`.
BufferMutExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "mutExt" \in pending
    /\ pending' = pending \ {"mutExt"}
    /\ mutExtBuffered' = TRUE
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind,
                   rootState, declared, slotStatus, slotName, typeKind>>

\* `add_extension` over the buffered extensions, first in `finish`:
\* `entry_if_kind` creates a missing type and otherwise keeps the indexed kind.
MergedKind ==
    [typeKind EXCEPT !["Mutation"] =
        IF mutExtBuffered /\ typeKind["Mutation"] = "None" THEN mutExtKind
        ELSE typeKind["Mutation"]]

\* `resolve_declared_slot` (sdl.rs): classify an explicitly declared root name.
ResolveDeclaredStatus(name) ==
    IF MergedKind[name] = "Object" THEN "Valid"
    ELSE IF MergedKind[name] = "NonObject" THEN "NotObject"
    ELSE "Missing"

\* `resolve_default_slot` (sdl.rs): bind default root name iff `Kind::Object`.
ResolveDefaultStatus(op) ==
    IF MergedKind[op] = "Object" THEN "Valid" ELSE "Unset"

\* `SchemaIndexBuilder::finish`: merge the extensions, then `RootState::finish`.
Finish ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ pending = {}
    /\ rootState' = "Resolved"
    /\ slotStatus' = [op \in Ops |->
            IF declared[op] # "none" THEN ResolveDeclaredStatus(declared[op])
            ELSE IF rootState = "Implicit" THEN ResolveDefaultStatus(op)
            ELSE "Unset"]
    /\ slotName' = [op \in Ops |->
            IF declared[op] # "none" THEN declared[op]
            ELSE IF rootState = "Implicit" /\ MergedKind[op] = "Object" THEN op
            ELSE "none"]
    /\ typeKind' = MergedKind
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   declared, pending>>

Terminated == rootState = "Resolved" /\ UNCHANGED vars

Next ==
    \/ AddSchemaDef
    \/ AddSchemaExt
    \/ AddQueryTargetDef
    \/ AddExtMutTargetDef
    \/ AddDefaultQuery
    \/ AddDefaultMut
    \/ AddDefaultSub
    \/ BufferMutExt
    \/ Finish
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Derived public API query (`SchemaIndex::root` / `SchemaIndex::subscription_root`):
PublicRoot(op) ==
    IF rootState = "Resolved" /\ slotStatus[op] = "Valid"
    THEN slotName[op]
    ELSE "none"

TypeOK ==
    /\ hasSchemaDef \in BOOLEAN
    /\ schemaQueryTarget \in SchemaQueryTargets
    /\ hasSchemaExt \in BOOLEAN
    /\ extMutTarget \in ExtMutTargets
    /\ defaultQueryKind \in TypeKinds
    /\ defaultMutKind \in TypeKinds
    /\ defaultSubKind \in TypeKinds
    /\ mutExtKind \in TypeKinds
    /\ mutExtBuffered \in BOOLEAN
    /\ \A t \in TypeNames : typeKind[t] \in TypeKinds
    /\ rootState \in RootStates
    /\ \A op \in Ops : declared[op] \in RootNames
    /\ \A op \in Ops : slotStatus[op] \in SlotStatuses
    /\ \A op \in Ops : slotName[op] \in RootNames

\* Rule 1 (NoMissingRootPanic): Every root returned by `SchemaIndex::root` is
\* guaranteed to exist in `by_name`, eliminating the `resolve_sdl_field` panic.
NoMissingRootPanic ==
    rootState = "Resolved" =>
        \A op \in Ops : PublicRoot(op) # "none" => typeKind[PublicRoot(op)] # "None"

\* Rule 2 (ResolvedRootIsObject): Every root returned by `SchemaIndex::root`
\* has `Kind::Object`.
ResolvedRootIsObject ==
    rootState = "Resolved" =>
        \A op \in Ops : PublicRoot(op) # "none" => typeKind[PublicRoot(op)] = "Object"

\* Rule 3 (MissingDeclaredRootClassified): An explicitly bound missing type is
\* classified as `RootSlot::Missing(name)` and never exposed as a valid root.
MissingDeclaredRootClassified ==
    rootState = "Resolved" =>
        \A op \in Ops :
            (declared[op] # "none" /\ typeKind[declared[op]] = "None") =>
                (slotStatus[op] = "Missing" /\ slotName[op] = declared[op] /\ PublicRoot(op) = "none")

\* Rule 4 (NonObjectDeclaredRootClassified): An explicitly bound non-Object type
\* is classified as `RootSlot::NotObject` and never exposed as a valid root.
NonObjectDeclaredRootClassified ==
    rootState = "Resolved" =>
        \A op \in Ops :
            (declared[op] # "none" /\ typeKind[declared[op]] = "NonObject") =>
                (slotStatus[op] = "NotObject" /\ slotName[op] = declared[op] /\ PublicRoot(op) = "none")

\* Rule 5 (NonObjectDefaultIsUnset): Non-Object types named Query/Mutation/Subscription
\* are never bound as implicit defaults (their slot stays `Unset`).
NonObjectDefaultIsUnset ==
    (rootState = "Resolved" /\ ~hasSchemaDef) =>
        /\ (defaultQueryKind = "NonObject" => slotStatus["Query"] = "Unset")
        /\ (~hasSchemaExt /\ defaultMutKind = "NonObject" => slotStatus["Mutation"] = "Unset")
        /\ (defaultSubKind = "NonObject" => slotStatus["Subscription"] = "Unset")

\* Rule 6 (ExplicitSchemaIgnoresDefaults): An explicit `schema { ... }` block
\* suppresses all implicit default root names (`Query`, `Mutation`, `Subscription`).
ExplicitSchemaIgnoresDefaults ==
    (rootState = "Resolved" /\ hasSchemaDef) =>
        /\ slotStatus["Subscription"] = "Unset"
        /\ (~hasSchemaExt => slotStatus["Mutation"] = "Unset")

\* Rule 7 (ImplicitQueryPreserved): Without an explicit `schema { ... }` block,
\* a default `type Query` (Object) is always bound as the Query root (even when
\* `extend schema { mutation: ... }` is present).
ImplicitQueryPreserved ==
    (rootState = "Resolved" /\ ~hasSchemaDef /\ defaultQueryKind = "Object") =>
        (slotStatus["Query"] = "Valid" /\ PublicRoot("Query") = "Query")

\* Rule 8 (SchemaExtensionRootPreserved): An `extend schema { mutation: T }`
\* targeting a valid Object is never overwritten by default `type Mutation`.
SchemaExtensionRootPreserved ==
    (rootState = "Resolved" /\ hasSchemaExt /\ typeKind[extMutTarget] = "Object") =>
        (slotStatus["Mutation"] = "Valid" /\ PublicRoot("Mutation") = extMutTarget)

\* Rule 9 (SharedRootRecognizedForBothOps): A shared Object root bound to both
\* Query and Mutation is recognized for both operations simultaneously.
SharedRootRecognizedForBothOps ==
    (rootState = "Resolved" /\ hasSchemaDef /\ schemaQueryTarget = "CustomQ"
     /\ hasSchemaExt /\ extMutTarget = "CustomQ") =>
        (PublicRoot("Query") = "CustomQ" /\ PublicRoot("Mutation") = "CustomQ")

\* Rule 10 (DefinitionDecidesKind): A definition decides its type's kind; an
\* extension of another kind is ignored, even when it comes first.
DefinitionDecidesKind ==
    (rootState = "Resolved" /\ defaultMutKind # "None") =>
        typeKind["Mutation"] = defaultMutKind

\* Rule 11 (ExtensionOnlyTypeIsIndexed): `extend type Mutation` without
\* `type Mutation` (a federation subgraph) is indexed, and is the default root.
ExtensionOnlyTypeIsIndexed ==
    (rootState = "Resolved" /\ defaultMutKind = "None") =>
        /\ typeKind["Mutation"] = mutExtKind
        /\ (mutExtKind = "Object" /\ ~hasSchemaDef /\ ~hasSchemaExt)
            => PublicRoot("Mutation") = "Mutation"

\* Reachability probes (ordered most-specific to least-specific; each MUST fail).
ProbeSharedRoot ==
    ~(rootState = "Resolved" /\ PublicRoot("Query") = "CustomQ" /\ PublicRoot("Mutation") = "CustomQ")
ProbeSchemaExtWithDefaultMut ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ defaultMutKind = "Object"
      /\ defaultQueryKind = "Object" /\ PublicRoot("Query") = "Query" /\ PublicRoot("Mutation") = "CustomM")
ProbeMissingSchemaExtRoot ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ extMutTarget = "MissingM"
      /\ defaultQueryKind = "Object" /\ PublicRoot("Query") = "Query" /\ slotStatus["Mutation"] = "Missing")
ProbeExplicitSchemaWithDefaultSubIgnored ==
    ~(rootState = "Resolved" /\ hasSchemaDef /\ ~hasSchemaExt /\ defaultSubKind = "Object"
      /\ PublicRoot("Query") = "CustomQ" /\ slotStatus["Subscription"] = "Unset")
ProbeMissingExplicitRoot ==
    ~(rootState = "Resolved" /\ slotStatus["Query"] = "Missing")
ProbeNonObjectExplicitRoot ==
    ~(rootState = "Resolved" /\ slotStatus["Query"] = "NotObject")
ProbeNonObjectDefaultRoot ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ defaultMutKind = "NonObject" /\ slotStatus["Mutation"] = "Unset")
ProbeExtensionOnlyRoot ==
    ~(rootState = "Resolved" /\ defaultMutKind = "None" /\ PublicRoot("Mutation") = "Mutation")
ProbeMismatchedExtensionFirst ==
    ~(mutExtBuffered /\ mutExtKind = "NonObject"
      /\ defaultMutKind = "Object" /\ "defDefaultMut" \in pending)
ProbeExplicitStateReached ==
    ~(rootState = "Explicit")
ProbeImplicitWithExtBinding ==
    ~(rootState = "Implicit" /\ declared["Mutation"] # "none")
ProbePlainDefaults ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ ~hasSchemaExt
      /\ PublicRoot("Query") = "Query" /\ PublicRoot("Mutation") = "Mutation"
      /\ PublicRoot("Subscription") = "Subscription")
=============================================================================
