--------------------------- MODULE SchemaIndex ---------------------------
\* Explicit state machine for `SchemaIndex` root-operation resolution in
\* `crates/artemis-macros-impl/src/sdl.rs` (`RootState`, `RootEvent`,
\* `ExtRoot`, `ExplicitRoot`, `PrimaryRootSlot`, `RootSlot`, `PrimaryRoot`,
\* `ResolvedRoot`, `SchemaIndexBuilder`) and `resolve_sdl_field` in
\* `crates/artemis-macros-impl/src/item/sdl.rs`.
\*
\* Pinned by:
\*   - `sdl::tests::root_state_transition_table_agrees_with_model`
\*   - `sdl::tests::schema_index_duplicate_roots_keep_first_wins_and_record_duplicate`
\*   - `sdl::tests::schema_index_order_independence_agrees_with_model`
\*   - `sdl::tests::schema_index_definition_wins_over_earlier_mismatched_extension`
\*   - `sdl::tests::schema_index_ignores_roots_of_a_repeated_schema_definition`
\*   - `item::sdl::tests::resolve_sdl_field_*`
\*   - `item::sdl::tests::unresolved_root_diagnostics_say_why`
\*
\* Structural properties:
\*   1. Root bindings are an explicit 2-state machine (`Implicit`, `Explicit`)
\*      driven by `RootState::transition`: `Implicit` holds `[ExtRoot; 3]`
\*      (`Unbound | Bound | Duplicate`), so a `FromSchema` binding cannot exist
\*      before `schema { ... }`. `SchemaDef` / `BindSchema` promotes to
\*      `Explicit` (`[ExplicitRoot; 3]`), where `schema { ... }` always takes
\*      precedence over `extend schema { ... }` in every document order
\*      (matching `artemis-core`) and first-wins holds within each source.
\*      `RootState::finish` consumes the state and resolves every slot against
\*      the indexed type table (verifying existence and `Kind::Object`); the
\*      model's `Resolved` is the `[RootSlot; 3]` it returns, so in Rust no
\*      event can follow it.
\*      A repeated `schema { ... }` sends no event: its roots never bind.
\*   2. Every resolved slot is an explicit 5-variant `RootSlot`:
\*      `Unset | Valid(idx) | Missing(name) | NotObject { name, kind } |
\*       Duplicate { first: PrimaryRootSlot, duplicate }`.
\*      `SchemaIndex::root` and `SchemaIndex::subscription_root` return `Some`
\*      iff the slot is `Valid` or `Duplicate { first: Valid(_), .. }`,
\*      guaranteeing `index.get(name)` is an indexed `Kind::Object` with no
\*      `.expect(...)` panic, while `resolve_root_field` surfaces a compile
\*      error for `ResolvedRoot::Duplicate`.
\*   3. Non-Object types (`input`, `enum`, `scalar`, `interface`, `union`)
\*      never bind as implicit defaults (`Unset`) and produce `NotObject` when
\*      explicitly declared (or `Duplicate { first: NotObject, .. }` when
\*      duplicated).
\*   4. Type extensions are buffered (`SchemaIndexBuilder::extensions`) and
\*      merged by `finish` after every definition, so the definition decides a
\*      type's kind and a mismatched extension is ignored in every order.

EXTENDS FiniteSets

Ops == {"Query", "Mutation", "Subscription"}
TypeKinds == {"None", "Object", "NonObject"}
RootStates == {"Implicit", "Explicit", "Resolved"}
DeclaredStates == {"Unbound", "FromSchema", "FromExt", "DuplicateFromSchema", "DuplicateFromExt"}
SlotStatuses == {"Unset", "Valid", "Missing", "NotObject", "Duplicate"}
PrimaryStatuses == {"None", "Valid", "Missing", "NotObject"}
SchemaQueryTargets == {"CustomQ", "MissingQ", "BadKindQ"}
ExtMutTargets == {"CustomM", "CustomQ", "MissingM"}
DupKinds == {"None", "ExtQuery", "ExtMut", "RepeatSchema"}
TypeNames == {"Query", "Mutation", "Subscription", "CustomQ", "CustomM", "MissingQ", "BadKindQ", "MissingM", "DupQ", "DupM"}
RootNames == TypeNames \cup {"none"}

VARIABLES
    \* Immutable SDL input configuration (before definition ordering)
    hasSchemaDef,       \* `schema { query: schemaQueryTarget }` present
    schemaQueryTarget,  \* target of `schema { query: ... }`
    hasSchemaExt,       \* `extend schema { mutation: extMutTarget }` present
    extMutTarget,       \* target of `extend schema { mutation: ... }`
    dupKind,            \* "None" | "ExtQuery" (`extend schema { query: DupQ }`) | "ExtMut" (2nd `extend schema { mutation: DupM }`)
                        \* | "RepeatSchema" (a second `schema { query: DupQ mutation: DupM }`)
    defaultQueryKind,   \* kind of `Query` in SDL ("None" | "Object" | "NonObject")
    defaultMutKind,     \* kind of `Mutation` in SDL ("None" | "Object" | "NonObject")
    defaultSubKind,     \* kind of `Subscription` in SDL ("None" | "Object" | "NonObject")
    mutExtKind,         \* kind `extend ... Mutation` extends ("None": no extension)
    \* Explicit root-resolution state machine (`RootState`)
    rootState,          \* "Implicit" | "Explicit" | "Resolved" (`finish` returned)
    declaredState,      \* per-op `ExtRoot` / `ExplicitRoot` variant
    declaredFirst,      \* per-op first-wins binding name
    declaredDup,        \* per-op first duplicate binding name
    slotStatus,         \* resolved `RootSlot` variant per op (when `Resolved`)
    slotPrimary,        \* `PrimaryRootSlot` variant when `slotStatus[op] = "Duplicate"`
    slotName,           \* resolved `RootSlot` winning type name per op (when `Resolved`)
    slotDupName,        \* resolved `RootSlot` duplicate name per op (when `Duplicate`)
    \* Remaining builder state
    pending,            \* definitions not yet visited by `add_definitions`
    mutExtBuffered,     \* `extend ... Mutation` is in `extensions`
    typeKind            \* indexed type table (`by_name` + `TypeInfo::kind`)

vars == <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
          defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind,
          rootState, declaredState, declaredFirst, declaredDup,
          slotStatus, slotPrimary, slotName, slotDupName,
          pending, mutExtBuffered, typeKind>>

InitialPending(sd, qt, se, mt, dk, dq, dm, ds, me) ==
    (IF sd THEN {"schemaDef"} ELSE {})
    \cup (IF sd /\ qt \in {"CustomQ", "BadKindQ"} THEN {"queryTargetDef"} ELSE {})
    \cup (IF se THEN {"schemaExt"} ELSE {})
    \cup (IF se /\ mt = "CustomM" THEN {"extMutTargetDef"} ELSE {})
    \cup (IF dk = "ExtQuery" THEN {"dupExtQuery", "dupQDef"} ELSE {})
    \cup (IF dk = "ExtMut" THEN {"dupExtMut", "dupMDef"} ELSE {})
    \cup (IF dk = "RepeatSchema" THEN {"repeatSchema", "dupQDef", "dupMDef"} ELSE {})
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
    /\ dupKind \in DupKinds
    /\ (dupKind = "ExtQuery") =>
        (hasSchemaDef /\ ~hasSchemaExt /\ defaultQueryKind = "None"
         /\ defaultMutKind = "None" /\ defaultSubKind = "None" /\ mutExtKind = "None")
    /\ (dupKind = "ExtMut") =>
        (~hasSchemaDef /\ hasSchemaExt /\ extMutTarget \in {"CustomM", "MissingM"}
         /\ defaultQueryKind = "Object" /\ defaultMutKind = "Object"
         /\ defaultSubKind = "None" /\ mutExtKind = "None")
    /\ (dupKind = "RepeatSchema") =>
        (hasSchemaDef /\ defaultQueryKind = "None"
         /\ defaultMutKind = "None" /\ defaultSubKind = "None" /\ mutExtKind = "None")
    /\ rootState = "Implicit"
    /\ declaredState = [op \in Ops |-> "Unbound"]
    /\ declaredFirst = [op \in Ops |-> "none"]
    /\ declaredDup = [op \in Ops |-> "none"]
    /\ slotStatus = [op \in Ops |-> "Unset"]
    /\ slotPrimary = [op \in Ops |-> "None"]
    /\ slotName = [op \in Ops |-> "none"]
    /\ slotDupName = [op \in Ops |-> "none"]
    /\ pending = InitialPending(hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget,
                                dupKind, defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind)
    /\ mutExtBuffered = FALSE
    /\ typeKind = [t \in TypeNames |-> "None"]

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

\* `Definition::Schema(s)`: `RootEvent::SchemaDef` then `RootEvent::BindSchema(Query, schemaQueryTarget)`.
AddSchemaDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaDef" \in pending
    /\ pending' = pending \ {"schemaDef"}
    /\ rootState' = "Explicit"
    /\ declaredState' = [declaredState EXCEPT !["Query"] = BindSchemaState(declaredState["Query"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Query"] = BindSchemaFirst(declaredState["Query"], declaredFirst["Query"], schemaQueryTarget)]
    /\ declaredDup' = [declaredDup EXCEPT !["Query"] = BindSchemaDup(declaredState["Query"], declaredFirst["Query"], declaredDup["Query"], schemaQueryTarget)]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* Every `schema { ... }` after the first (`RootState::Explicit` when visited):
\* `artemis-core` skips it, so no `RootEvent` is sent and its roots never bind.
\* The block visited first is by definition `schemaDef`.
AddRepeatedSchemaDef ==
    /\ rootState = "Explicit"
    /\ "repeatSchema" \in pending
    /\ pending' = pending \ {"repeatSchema"}
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState,
                   declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* `Definition::SchemaExtension(s)`: `RootEvent::BindExt(Mutation, extMutTarget)` only;
\* stays in `Implicit` if no `schema { ... }` was seen.
AddSchemaExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "schemaExt" \in pending
    /\ pending' = pending \ {"schemaExt"}
    /\ declaredState' = [declaredState EXCEPT !["Mutation"] = BindExtState(declaredState["Mutation"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Mutation"] = BindExtFirst(declaredState["Mutation"], declaredFirst["Mutation"], extMutTarget)]
    /\ declaredDup' = [declaredDup EXCEPT !["Mutation"] = BindExtDup(declaredState["Mutation"], declaredDup["Mutation"], extMutTarget)]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* Duplicate `extend schema { query: DupQ }` alongside `schema { query: ... }`.
AddDupExtQuery ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupExtQuery" \in pending
    /\ pending' = pending \ {"dupExtQuery"}
    /\ declaredState' = [declaredState EXCEPT !["Query"] = BindExtState(declaredState["Query"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Query"] = BindExtFirst(declaredState["Query"], declaredFirst["Query"], "DupQ")]
    /\ declaredDup' = [declaredDup EXCEPT !["Query"] = BindExtDup(declaredState["Query"], declaredDup["Query"], "DupQ")]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* Duplicate `extend schema { mutation: DupM }` alongside `extend schema { mutation: ... }`.
AddDupExtMut ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupExtMut" \in pending
    /\ pending' = pending \ {"dupExtMut"}
    /\ declaredState' = [declaredState EXCEPT !["Mutation"] = BindExtState(declaredState["Mutation"])]
    /\ declaredFirst' = [declaredFirst EXCEPT !["Mutation"] = BindExtFirst(declaredState["Mutation"], declaredFirst["Mutation"], "DupM")]
    /\ declaredDup' = [declaredDup EXCEPT !["Mutation"] = BindExtDup(declaredState["Mutation"], declaredDup["Mutation"], "DupM")]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* `add_type` for `CustomQ` (Object) or `BadKindQ` (NonObject).
AddQueryTargetDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "queryTargetDef" \in pending
    /\ pending' = pending \ {"queryTargetDef"}
    /\ typeKind' = [typeKind EXCEPT ![schemaQueryTarget] =
                        IF schemaQueryTarget = "CustomQ" THEN "Object" ELSE "NonObject"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `CustomM` (Object).
AddExtMutTargetDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "extMutTargetDef" \in pending
    /\ pending' = pending \ {"extMutTargetDef"}
    /\ typeKind' = [typeKind EXCEPT !["CustomM"] = "Object"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `DupQ` (Object).
AddDupQDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupQDef" \in pending
    /\ pending' = pending \ {"dupQDef"}
    /\ typeKind' = [typeKind EXCEPT !["DupQ"] = "Object"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `DupM` (Object).
AddDupMDef ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "dupMDef" \in pending
    /\ pending' = pending \ {"dupMDef"}
    /\ typeKind' = [typeKind EXCEPT !["DupM"] = "Object"]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `Query`.
AddDefaultQuery ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultQuery" \in pending
    /\ pending' = pending \ {"defDefaultQuery"}
    /\ typeKind' = [typeKind EXCEPT !["Query"] = defaultQueryKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `Mutation`.
AddDefaultMut ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultMut" \in pending
    /\ pending' = pending \ {"defDefaultMut"}
    /\ typeKind' = [typeKind EXCEPT !["Mutation"] = defaultMutKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `add_type` for `Subscription`.
AddDefaultSub ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "defDefaultSub" \in pending
    /\ pending' = pending \ {"defDefaultSub"}
    /\ typeKind' = [typeKind EXCEPT !["Subscription"] = defaultSubKind]
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName>>

\* `Definition::TypeExtension(t)` for `Mutation`: `extensions.push(t)`.
BufferMutExt ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ "mutExt" \in pending
    /\ pending' = pending \ {"mutExt"}
    /\ mutExtBuffered' = TRUE
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind,
                   rootState, declaredState, declaredFirst, declaredDup,
                   slotStatus, slotPrimary, slotName, slotDupName, typeKind>>

\* `add_extension` over the buffered extensions, first in `finish`:
\* `entry_if_kind` creates a missing type and otherwise keeps the indexed kind.
MergedKind ==
    [typeKind EXCEPT !["Mutation"] =
        IF mutExtBuffered /\ typeKind["Mutation"] = "None" THEN mutExtKind
        ELSE typeKind["Mutation"]]

\* `resolve_primary_slot` (sdl.rs): classify an explicitly declared root name.
ResolvePrimaryStatus(name) ==
    IF MergedKind[name] = "Object" THEN "Valid"
    ELSE IF MergedKind[name] = "NonObject" THEN "NotObject"
    ELSE "Missing"

\* `resolve_default_slot` (sdl.rs): bind default root name iff `Kind::Object`.
ResolveDefaultStatus(op) ==
    IF MergedKind[op] = "Object" THEN "Valid" ELSE "Unset"

IsDupDeclared(st) == st \in {"DuplicateFromSchema", "DuplicateFromExt"}

\* `SchemaIndexBuilder::finish`: merge the extensions, then `RootState::finish`.
Finish ==
    /\ rootState \in {"Implicit", "Explicit"}
    /\ pending = {}
    /\ rootState' = "Resolved"
    /\ slotStatus' = [op \in Ops |->
            IF IsDupDeclared(declaredState[op]) THEN "Duplicate"
            ELSE IF declaredState[op] # "Unbound" THEN ResolvePrimaryStatus(declaredFirst[op])
            ELSE IF rootState = "Implicit" THEN ResolveDefaultStatus(op)
            ELSE "Unset"]
    /\ slotPrimary' = [op \in Ops |->
            IF IsDupDeclared(declaredState[op]) THEN ResolvePrimaryStatus(declaredFirst[op])
            ELSE "None"]
    /\ slotName' = [op \in Ops |->
            IF declaredState[op] # "Unbound" THEN declaredFirst[op]
            ELSE IF rootState = "Implicit" /\ MergedKind[op] = "Object" THEN op
            ELSE "none"]
    /\ slotDupName' = [op \in Ops |->
            IF IsDupDeclared(declaredState[op]) THEN declaredDup[op]
            ELSE "none"]
    /\ typeKind' = MergedKind
    /\ UNCHANGED <<hasSchemaDef, schemaQueryTarget, hasSchemaExt, extMutTarget, dupKind,
                   defaultQueryKind, defaultMutKind, defaultSubKind, mutExtKind, mutExtBuffered,
                   declaredState, declaredFirst, declaredDup, pending>>

Terminated == rootState = "Resolved" /\ UNCHANGED vars

Next ==
    \/ AddSchemaDef
    \/ AddRepeatedSchemaDef
    \/ AddSchemaExt
    \/ AddDupExtQuery
    \/ AddDupExtMut
    \/ AddQueryTargetDef
    \/ AddExtMutTargetDef
    \/ AddDupQDef
    \/ AddDupMDef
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
    IF rootState = "Resolved"
       /\ (slotStatus[op] = "Valid"
           \/ (slotStatus[op] = "Duplicate" /\ slotPrimary[op] = "Valid"))
    THEN slotName[op]
    ELSE "none"

TypeOK ==
    /\ hasSchemaDef \in BOOLEAN
    /\ schemaQueryTarget \in SchemaQueryTargets
    /\ hasSchemaExt \in BOOLEAN
    /\ extMutTarget \in ExtMutTargets
    /\ dupKind \in DupKinds
    /\ defaultQueryKind \in TypeKinds
    /\ defaultMutKind \in TypeKinds
    /\ defaultSubKind \in TypeKinds
    /\ mutExtKind \in TypeKinds
    /\ mutExtBuffered \in BOOLEAN
    /\ \A t \in TypeNames : typeKind[t] \in TypeKinds
    /\ rootState \in RootStates
    /\ \A op \in Ops : declaredState[op] \in DeclaredStates
    /\ \A op \in Ops : declaredFirst[op] \in RootNames
    /\ \A op \in Ops : declaredDup[op] \in RootNames
    /\ \A op \in Ops : slotStatus[op] \in SlotStatuses
    /\ \A op \in Ops : slotPrimary[op] \in PrimaryStatuses
    /\ \A op \in Ops : slotName[op] \in RootNames
    /\ \A op \in Ops : slotDupName[op] \in RootNames

\* Structural invariant: `RootState::Implicit` uses `[ExtRoot; 3]`, so no
\* `FromSchema` / `DuplicateFromSchema` state can exist before `schema { ... }`.
ImplicitHasNoSchemaBinding ==
    rootState = "Implicit" =>
        \A op \in Ops : declaredState[op] \in {"Unbound", "FromExt", "DuplicateFromExt"}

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

\* Rule 3 (MissingDeclaredRootClassified): An explicitly bound missing winner is
\* classified as `Missing` (or `Duplicate { first: Missing, .. }`) and never
\* exposed as a valid root.
MissingDeclaredRootClassified ==
    rootState = "Resolved" =>
        \A op \in Ops :
            (declaredState[op] # "Unbound" /\ typeKind[declaredFirst[op]] = "None") =>
                (/\ slotName[op] = declaredFirst[op]
                 /\ PublicRoot(op) = "none"
                 /\ IF IsDupDeclared(declaredState[op])
                    THEN slotStatus[op] = "Duplicate" /\ slotPrimary[op] = "Missing"
                    ELSE slotStatus[op] = "Missing")

\* Rule 4 (NonObjectDeclaredRootClassified): An explicitly bound non-Object
\* winner is classified as `NotObject` (or `Duplicate { first: NotObject, .. }`)
\* and never exposed as a valid root.
NonObjectDeclaredRootClassified ==
    rootState = "Resolved" =>
        \A op \in Ops :
            (declaredState[op] # "Unbound" /\ typeKind[declaredFirst[op]] = "NonObject") =>
                (/\ slotName[op] = declaredFirst[op]
                 /\ PublicRoot(op) = "none"
                 /\ IF IsDupDeclared(declaredState[op])
                    THEN slotStatus[op] = "Duplicate" /\ slotPrimary[op] = "NotObject"
                    ELSE slotStatus[op] = "NotObject")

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
\* `extend schema { mutation: ... }` or duplicate mutation extensions are present).
ImplicitQueryPreserved ==
    (rootState = "Resolved" /\ ~hasSchemaDef /\ defaultQueryKind = "Object") =>
        (slotStatus["Query"] = "Valid" /\ PublicRoot("Query") = "Query")

\* Rule 8 (SchemaExtensionRootPreserved): A single `extend schema { mutation: T }`
\* targeting a valid Object is never overwritten by default `type Mutation`.
SchemaExtensionRootPreserved ==
    (rootState = "Resolved" /\ hasSchemaExt /\ dupKind # "ExtMut" /\ typeKind[extMutTarget] = "Object") =>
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

\* Rule 12 (DuplicateSchemaQueryFirstWins): `schema { query: T }` always beats
\* `extend schema { query: DupQ }` in every document order (matching
\* `artemis-core`), marks the slot `Duplicate`, and never promotes `DupQ`.
DuplicateSchemaQueryFirstWins ==
    (rootState = "Resolved" /\ dupKind = "ExtQuery") =>
        /\ slotStatus["Query"] = "Duplicate"
        /\ slotName["Query"] = schemaQueryTarget
        /\ slotDupName["Query"] = "DupQ"
        /\ PublicRoot("Query") # "DupQ"

\* Rule 13 (DuplicateExtMutClassified): Two `extend schema { mutation: ... }`
\* bindings mark `Mutation` as `Duplicate` (first-wins) without letting default
\* `type Mutation` overwrite them or suppressing implicit `Query`.
DuplicateExtMutClassified ==
    (rootState = "Resolved" /\ dupKind = "ExtMut") =>
        /\ slotStatus["Mutation"] = "Duplicate"
        /\ slotName["Mutation"] \in {extMutTarget, "DupM"}
        /\ slotDupName["Mutation"] \in {extMutTarget, "DupM"}
        /\ slotName["Mutation"] # slotDupName["Mutation"]
        /\ PublicRoot("Mutation") # "Mutation"

\* Rule 14 (RepeatedSchemaIgnored): Roots of a repeated `schema { ... }` neither
\* bind an operation nor displace an `extend schema` root nor mark a duplicate.
RepeatedSchemaIgnored ==
    (rootState = "Resolved" /\ dupKind = "RepeatSchema") =>
        /\ slotName["Query"] = schemaQueryTarget
        /\ \A op \in Ops : slotStatus[op] # "Duplicate"
        /\ slotName["Mutation"] = IF hasSchemaExt THEN extMutTarget ELSE "none"

\* Reachability probes (ordered most-specific to least-specific; each MUST fail).
ProbeRepeatedSchemaBeforeExt ==
    ~(rootState = "Explicit" /\ dupKind = "RepeatSchema"
      /\ "repeatSchema" \notin pending /\ "schemaExt" \in pending)
ProbeRepeatedSchemaResolved ==
    ~(rootState = "Resolved" /\ dupKind = "RepeatSchema" /\ PublicRoot("Mutation") = "CustomM")
ProbeDupSchemaQueryValidFirst ==
    ~(rootState = "Resolved" /\ dupKind = "ExtQuery" /\ schemaQueryTarget = "CustomQ"
      /\ slotStatus["Query"] = "Duplicate" /\ PublicRoot("Query") = "CustomQ")
ProbeDupSchemaQueryMissingFirst ==
    ~(rootState = "Resolved" /\ dupKind = "ExtQuery" /\ schemaQueryTarget = "MissingQ"
      /\ slotStatus["Query"] = "Duplicate" /\ slotPrimary["Query"] = "Missing"
      /\ PublicRoot("Query") = "none")
ProbeDupSchemaQueryNonObjectFirst ==
    ~(rootState = "Resolved" /\ dupKind = "ExtQuery" /\ schemaQueryTarget = "BadKindQ"
      /\ slotStatus["Query"] = "Duplicate" /\ slotPrimary["Query"] = "NotObject"
      /\ PublicRoot("Query") = "none")
ProbeDupExtQueryBeforeSchema ==
    ~(rootState = "Implicit" /\ declaredState["Query"] = "FromExt" /\ "schemaDef" \in pending)
ProbeDupExtMutImplicit ==
    ~(rootState = "Resolved" /\ dupKind = "ExtMut" /\ slotStatus["Mutation"] = "Duplicate"
      /\ PublicRoot("Query") = "Query")
ProbeSharedRoot ==
    ~(rootState = "Resolved" /\ PublicRoot("Query") = "CustomQ" /\ PublicRoot("Mutation") = "CustomQ")
ProbeSchemaExtWithDefaultMut ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ dupKind = "None"
      /\ defaultMutKind = "Object" /\ defaultQueryKind = "Object"
      /\ PublicRoot("Query") = "Query" /\ PublicRoot("Mutation") = "CustomM")
ProbeMissingSchemaExtRoot ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ hasSchemaExt /\ dupKind = "None"
      /\ extMutTarget = "MissingM" /\ defaultQueryKind = "Object"
      /\ PublicRoot("Query") = "Query" /\ slotStatus["Mutation"] = "Missing")
ProbeExplicitSchemaWithDefaultSubIgnored ==
    ~(rootState = "Resolved" /\ hasSchemaDef /\ ~hasSchemaExt /\ dupKind = "None"
      /\ defaultSubKind = "Object" /\ PublicRoot("Query") = "CustomQ"
      /\ slotStatus["Subscription"] = "Unset")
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
    ~(rootState = "Implicit" /\ declaredState["Mutation"] = "FromExt")
ProbePlainDefaults ==
    ~(rootState = "Resolved" /\ ~hasSchemaDef /\ ~hasSchemaExt
      /\ PublicRoot("Query") = "Query" /\ PublicRoot("Mutation") = "Mutation"
      /\ PublicRoot("Subscription") = "Subscription")
=============================================================================
