----------------------------- MODULE Expansion -----------------------------
\* What one macro invocation reports and emits when something is wrong:
\* `function` and `resolvers` (`src/item/`), the six unified derives
\* (`src/derive/{simple_object,input_object,enumeration,scalar,union,interface,attrs}.rs`),
\* and code-first `#[object]` (`src/code_first/object.rs`).
\*
\* Four disjoint tables (`table` selector):
\*   1. "outcome": one row per kind of item (`fn`, `method`, `derive`,
\*      `object_method`) and set of independent problems (`argsSyntax`,
\*      `argsKey`, `targetErr`, `needsType`, `paramErr`, `schemaErr`, `sdlErr`,
\*      `planErr`) for each marker (`field`, `subscription`, `stream`).
\*      All six derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`,
\*      `Union`, `Interface`) are unified in `src/derive/` and load/check SDL
\*      consistently, emitting full fallback impls (including `Box<Self>`).
\*      `#[object]` likewise emits placeholder fallback trait impls on error
\*      for every unambiguous container mode (`emit_object_fallback`).
\*   2. "hint": `StreamHint`, a field resolver (no `stream`) returning
\*      `impl Stream` (`decide_stream_hint`, `misplaced_stream`).
\*   3. "derive_recovery": the unified-derive sub-lifecycles across all six
\*      derives — `Scalar` coercer pairing & unconditional built-in scalar
\*      rejection without early returns, `SimpleObject`/`InputObject` non-named
\*      field recovery into `load_schema_source`/`sdl_type`, `Interface` nested
\*      `field(...)`/`arg(...)` recovery & duplicate detection, `fallback()`
\*      `Box<Self>` parity, and `#[graphql(unchecked)]` consistency across
\*      `SimpleObject`/`InputObject`/`Union`/`Interface`.
\*   4. "attr_slot": 3-state `AttrSlot<T>` (`Unset | Valid(T) | Invalid`,
\*      `src/meta.rs`) used by derive `schema = ...` (`SchemaAttrState`),
\*      `rename_all = ...` (derives + `#[object]`), and `Interface`
\*      `field(...)`/`arg(...)` `ty` / `name` / `desc` (plus `#[object]` method
\*      `ty`). Distinguishing `Invalid` from `Unset` prevents crate-schema
\*      fallback on invalid explicit `schema`, detects duplicates after an
\*      invalid first value without overwriting, and suppresses spurious
\*      "requires `ty = ...`" diagnostics.
EXTENDS FiniteSets

Kinds == {"fn", "method", "derive", "object_method"}
Markers == {"field", "subscription", "stream"}
Fields == {"unknown", "list", "subscriptionRoot", "single"}
DeriveKinds == {"simple_object", "input_object", "union", "interface", "enum", "scalar"}
BoxDerives == {"simple_object", "input_object", "union", "interface"}
AttrDomains == {"schema", "rename_all", "interface_ty"}
AttrEvents == {"none", "valid", "invalid"}
AttrSlotStates == {"unset", "valid", "invalid"}

VARIABLES
    table, kind, marker, argsSyntax, argsKey, targetErr, needsType, paramErr,
    schemaErr, sdlErr, planErr, containerErr, reported, stripped, implEmitted, streamed, hint,
    \* Table 3: unified derive recovery (`src/derive/*.rs`)
    dKind, dBadShape, dHasSer, dHasParse, dIsBuiltin, dNestedErr, dLaterAttrErr,
    dDupField, dDupArg, dHasSchema, dSchemaErr, dContainerSdlErr, dHasUnchecked,
    dReported, dEmitsScalar, dSuccessHasBox, dFallbackHasBox, dUncheckedRequiresGraphQLType,
    \* Table 4: 3-state `AttrSlot<T>` (`src/meta.rs`, `src/derive/*.rs`, `src/code_first/object.rs`)
    aDomain, aFirst, aSecond, aCrateHasSchema,
    aSlot, aDupReported, aFellBackToCrate, aLoadedExplicit, aMissingRequiredReported

inputs == <<
    table, kind, marker, argsSyntax, argsKey, targetErr, needsType, paramErr,
    schemaErr, sdlErr, planErr, containerErr, streamed,
    dKind, dBadShape, dHasSer, dHasParse, dIsBuiltin, dNestedErr, dLaterAttrErr,
    dDupField, dDupArg, dHasSchema, dSchemaErr, dContainerSdlErr, dHasUnchecked,
    aDomain, aFirst, aSecond, aCrateHasSchema
>>
vars == <<
    inputs, reported, stripped, implEmitted, hint,
    dReported, dEmitsScalar, dSuccessHasBox, dFallbackHasBox, dUncheckedRequiresGraphQLType,
    aSlot, aDupReported, aFellBackToCrate, aLoadedExplicit, aMissingRequiredReported
>>

If(c, x) == IF c THEN {x} ELSE {}

\* ---------------------------------------------------------------------------
\* Table 1: Outcome (`src/item/`, `src/derive/*.rs`, `src/code_first/object.rs`)
\* ---------------------------------------------------------------------------
TargetKnown == ~argsSyntax /\ ~argsKey /\ ~targetErr
FnOutcome ==
    [reported |-> If(argsSyntax \/ argsKey, "args")
                  \cup If(targetErr /\ ~argsSyntax /\ ~argsKey, "target")
                  \cup If(paramErr, "param") \cup If(schemaErr, "schema")
                  \cup If(TargetKnown /\ ~schemaErr /\ sdlErr, "sdl")
                  \cup If(TargetKnown /\ planErr, "plan"),
     stripped |-> TRUE, implEmitted |-> TRUE]
MethodOutcome == FnOutcome

\* Unified derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
\* `Interface`): every problem is reported; without errors the real impls, with
\* errors full placeholder impls (`fallback`, including `Box<Self>`).
DeriveOutcome ==
    LET r == If(argsSyntax \/ argsKey, "args") \cup If(paramErr, "param") \cup If(schemaErr, "schema")
             \cup If(~schemaErr /\ sdlErr, "sdl")
    IN [reported |-> r, stripped |-> TRUE, implEmitted |-> TRUE]

\* `object_method` (`src/code_first/object.rs`): drains all method-level
\* macro attributes up front, strips parameter helpers on every path, and
\* emits placeholder fallback trait impls (`emit_object_fallback`) on error.
\* `containerErr` (`#[object(...)]` does not parse, its mode flags conflict, or
\* the self type has no name) leaves the promised traits unknown, so methods are
\* still checked but no fallback is guessed (`fallback_mode = None`).
ObjectMethodOutcome ==
    [reported |-> If(argsSyntax \/ argsKey, "args")
                  \cup If(targetErr /\ ~argsSyntax /\ ~argsKey, "target")
                  \cup If(paramErr, "param")
                  \cup If(TargetKnown /\ planErr, "plan")
                  \cup If(containerErr, "container"),
     stripped |-> TRUE, implEmitted |-> ~containerErr]

Outcome == CASE kind = "fn" -> FnOutcome
             [] kind = "method" -> MethodOutcome
             [] kind = "derive" -> DeriveOutcome
             [] kind = "object_method" -> ObjectMethodOutcome

\* ---------------------------------------------------------------------------
\* Table 2: StreamHint (`decide_stream_hint`, `misplaced_stream`)
\* ---------------------------------------------------------------------------
Hint == CASE streamed = "unknown" -> "either"
          [] streamed = "list" -> "addStream"
          [] streamed = "subscriptionRoot" -> "reported"
          [] streamed = "single" -> "oneValue"

\* ---------------------------------------------------------------------------
\* Table 3: Unified derive recovery (`src/derive/*.rs`)
\* ---------------------------------------------------------------------------
DeriveRecoveryReported ==
    If(dBadShape, "shape")
    \cup If(dKind = "scalar" /\ (dHasSer # dHasParse), "coercer")
    \cup If(dKind = "scalar" /\ dIsBuiltin, "builtin")
    \cup If(dKind = "interface" /\ dNestedErr, "nested")
    \cup If(dKind = "interface" /\ dLaterAttrErr, "later")
    \cup If(dKind = "interface" /\ dDupField, "dup_field")
    \cup If(dKind = "interface" /\ dDupArg, "dup_arg")
    \cup If(dHasSchema /\ dSchemaErr, "schema")
    \cup If(dHasSchema /\ ~dSchemaErr /\ ~dIsBuiltin /\ dContainerSdlErr, "sdl")

\* ---------------------------------------------------------------------------
\* Table 4: 3-state `AttrSlot<T>` (`AttrSlot::transition`, `load_schema_source`)
\* ---------------------------------------------------------------------------
AttrSlotStep(st, ev) ==
    IF ev = "none" THEN [slot |-> st, dup |-> FALSE]
    ELSE IF st = "unset" THEN
        IF ev = "valid" THEN [slot |-> "valid", dup |-> FALSE]
        ELSE [slot |-> "invalid", dup |-> FALSE]
    ELSE [slot |-> st, dup |-> TRUE]

AttrSlotOut ==
    LET s1 == AttrSlotStep("unset", aFirst)
        s2 == AttrSlotStep(s1.slot, aSecond)
    IN [slot |-> s2.slot,
        dup |-> s1.dup \/ s2.dup,
        fellBack |-> (table = "attr_slot" /\ aDomain = "schema" /\ s2.slot = "unset" /\ aCrateHasSchema),
        loadedExplicit |-> (table = "attr_slot" /\ aDomain = "schema" /\ s2.slot = "valid"),
        missingReq |-> (table = "attr_slot" /\ aDomain = "interface_ty" /\ s2.slot = "unset")]

Init ==
    /\ table \in {"outcome", "hint", "derive_recovery", "attr_slot"}
    /\ IF table = "outcome"
       THEN /\ kind \in Kinds /\ marker \in Markers
            /\ argsSyntax \in BOOLEAN /\ argsKey \in BOOLEAN /\ targetErr \in BOOLEAN
            /\ needsType \in BOOLEAN /\ paramErr \in BOOLEAN /\ schemaErr \in BOOLEAN
            /\ sdlErr \in BOOLEAN /\ planErr \in BOOLEAN /\ containerErr \in BOOLEAN
            /\ kind = "derive" => (~targetErr /\ ~needsType /\ marker = "field")
            /\ kind = "object_method" => (~schemaErr /\ ~sdlErr)
            /\ containerErr => kind = "object_method"
            /\ argsSyntax => ~argsKey
            /\ planErr => (kind # "derive" /\ marker \in {"subscription", "stream"})
            /\ streamed = "unknown"
       ELSE IF table = "hint"
       THEN /\ kind = "fn" /\ marker = "field" /\ streamed \in Fields
            /\ argsSyntax = FALSE /\ argsKey = FALSE /\ targetErr = FALSE /\ needsType = FALSE
            /\ paramErr = FALSE /\ schemaErr = FALSE /\ sdlErr = FALSE /\ planErr = FALSE
            /\ containerErr = FALSE
       ELSE /\ kind = "derive" /\ marker = "field" /\ streamed = "unknown"
            /\ argsSyntax = FALSE /\ argsKey = FALSE /\ targetErr = FALSE /\ needsType = FALSE
            /\ paramErr = FALSE /\ schemaErr = FALSE /\ sdlErr = FALSE /\ planErr = FALSE
            /\ containerErr = FALSE
    /\ reported = Outcome.reported /\ stripped = Outcome.stripped /\ implEmitted = Outcome.implEmitted
    /\ hint = IF table = "hint" THEN Hint ELSE "none"

    /\ IF table = "derive_recovery"
       THEN /\ dKind \in DeriveKinds
            /\ dBadShape \in BOOLEAN
            /\ dHasSer \in BOOLEAN
            /\ dHasParse \in BOOLEAN
            /\ dIsBuiltin \in BOOLEAN
            /\ dNestedErr \in BOOLEAN
            /\ dLaterAttrErr \in BOOLEAN
            /\ dDupField \in BOOLEAN
            /\ dDupArg \in BOOLEAN
            /\ dHasSchema \in BOOLEAN
            /\ dSchemaErr \in BOOLEAN
            /\ dContainerSdlErr \in BOOLEAN
            /\ dHasUnchecked \in BOOLEAN
            /\ (dKind # "scalar") => (~dHasSer /\ ~dHasParse /\ ~dIsBuiltin)
            /\ (dKind # "interface") => (~dNestedErr /\ ~dLaterAttrErr /\ ~dDupField /\ ~dDupArg)
            /\ (dKind \in {"enum", "scalar"}) => ~dHasUnchecked
            /\ ~dHasSchema => (~dSchemaErr /\ ~dContainerSdlErr)
            /\ dIsBuiltin => ~dContainerSdlErr
       ELSE /\ dKind = "simple_object" /\ dBadShape = FALSE /\ dHasSer = FALSE
            /\ dHasParse = FALSE /\ dIsBuiltin = FALSE /\ dNestedErr = FALSE
            /\ dLaterAttrErr = FALSE /\ dDupField = FALSE /\ dDupArg = FALSE
            /\ dHasSchema = FALSE /\ dSchemaErr = FALSE /\ dContainerSdlErr = FALSE
            /\ dHasUnchecked = FALSE
    /\ dReported = DeriveRecoveryReported
    /\ dEmitsScalar = (dKind = "scalar" /\ dReported = {})
    /\ dSuccessHasBox = (dKind \in BoxDerives)
    /\ dFallbackHasBox = (dKind \in BoxDerives)
    /\ dUncheckedRequiresGraphQLType = FALSE

    /\ IF table = "attr_slot"
       THEN /\ aDomain \in AttrDomains
            /\ aFirst \in AttrEvents
            /\ aSecond \in AttrEvents
            /\ (aFirst = "none") => (aSecond = "none")
            /\ aCrateHasSchema \in BOOLEAN
            /\ (aDomain # "schema") => ~aCrateHasSchema
       ELSE /\ aDomain = "schema" /\ aFirst = "none" /\ aSecond = "none" /\ aCrateHasSchema = FALSE
    /\ aSlot = AttrSlotOut.slot
    /\ aDupReported = AttrSlotOut.dup
    /\ aFellBackToCrate = AttrSlotOut.fellBack
    /\ aLoadedExplicit = AttrSlotOut.loadedExplicit
    /\ aMissingRequiredReported = AttrSlotOut.missingReq

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ kind \in Kinds
    /\ dKind \in DeriveKinds
    /\ aDomain \in AttrDomains
    /\ aSlot \in AttrSlotStates

Clean == ~argsSyntax /\ ~argsKey /\ ~targetErr /\ ~paramErr /\ ~schemaErr /\ ~sdlErr /\ ~planErr
         /\ ~containerErr

\* Table 1 rules
ArgsReported == (argsSyntax \/ argsKey) => "args" \in reported
ParamErrorsReported == paramErr => "param" \in reported
SchemaErrorsReported == schemaErr => "schema" \in reported
PlanErrorsReported == (planErr /\ TargetKnown) => "plan" \in reported
NoSpuriousTargetError == "target" \in reported => (targetErr /\ ~argsSyntax /\ ~argsKey)
HelpersStripped == stripped
ContainerErrorsReported == containerErr => "container" \in reported
ImplEmitted == ~containerErr => implEmitted
ObjectFallbackIffContainerKnown == kind = "object_method" => (implEmitted = ~containerErr)
CleanIsSilent == Clean => reported = {}

\* Table 2 rules (StreamHint)
HintAddStreamOnlyForLists == hint = "addStream" => streamed = "list"
HintOneValueOnlyForSingles == hint = "oneValue" => streamed = "single"
HintSpecificWhenKnown == (table = "hint" /\ streamed # "unknown") => hint # "either"
HintOneErrorOnSubscriptionRoot == streamed = "subscriptionRoot" => hint = "reported"

\* Table 3 rules (Unified derive recovery)
DeriveBuiltinScalarAlwaysRejected ==
    (table = "derive_recovery" /\ dKind = "scalar" /\ dIsBuiltin) => ("builtin" \in dReported /\ ~dEmitsScalar)
DeriveScalarCoercerPairingAlwaysReported ==
    (table = "derive_recovery" /\ dKind = "scalar" /\ (dHasSer # dHasParse)) => ("coercer" \in dReported)
DeriveSchemaErrAlwaysReported ==
    (table = "derive_recovery" /\ dHasSchema /\ dSchemaErr) => ("schema" \in dReported)
DeriveContainerSdlAlwaysReported ==
    (table = "derive_recovery" /\ dHasSchema /\ ~dSchemaErr /\ ~dIsBuiltin /\ dContainerSdlErr) => ("sdl" \in dReported)
DeriveInterfaceLaterAttrNotDropped ==
    (table = "derive_recovery" /\ dKind = "interface" /\ dLaterAttrErr) => ("later" \in dReported)
DeriveInterfaceDuplicatesRejected ==
    (table = "derive_recovery" /\ dKind = "interface") =>
        (/\ (dDupField => "dup_field" \in dReported)
         /\ (dDupArg => "dup_arg" \in dReported))
DeriveFallbackMatchesBoxImpls ==
    (table = "derive_recovery" /\ dReported # {} /\ dSuccessHasBox) => dFallbackHasBox
DeriveUncheckedDoesNotRequireGraphQLType ==
    (table = "derive_recovery" /\ dReported = {} /\ dHasUnchecked) => ~dUncheckedRequiresGraphQLType

\* Table 4 rules (3-state AttrSlot)
AttrSlotInvalidNeverFallsBackToCrate ==
    (table = "attr_slot" /\ aDomain = "schema" /\ (aFirst = "invalid" \/ aSecond = "invalid")) => ~aFellBackToCrate
AttrSlotDuplicateAlwaysReported ==
    (table = "attr_slot" /\ aFirst # "none" /\ aSecond # "none") => aDupReported
AttrSlotInvalidNotOverwritten ==
    (table = "attr_slot" /\ aFirst = "invalid") => (aSlot = "invalid" /\ ~aLoadedExplicit)
AttrSlotInterfaceInvalidTyNoSpuriousMissing ==
    (table = "attr_slot" /\ aDomain = "interface_ty" /\ aFirst # "none") => ~aMissingRequiredReported

\* Reachability probes (every probe must be REACHABLE)
ProbeClean == ~(table = "outcome" /\ Clean /\ kind = "method")
ProbeStreamClean == ~(table = "outcome" /\ Clean /\ marker = "stream" /\ kind = "method")
ProbePlanReported == ~(table = "outcome" /\ "plan" \in reported /\ marker = "stream")
ProbeHintAddStream == hint # "addStream"
ProbeHintEither == hint # "either"
ProbeSdlReported == ~(table = "outcome" /\ "sdl" \in reported /\ kind = "method")
ProbeDeriveError == ~(table = "outcome" /\ kind = "derive" /\ "param" \in reported)
ProbeObjectMethodError == ~(table = "outcome" /\ kind = "object_method" /\ "args" \in reported /\ "param" \in reported /\ stripped)
ProbeObjectContainerError == ~(table = "outcome" /\ kind = "object_method" /\ {"container", "param"} \subseteq reported /\ ~implEmitted)
ProbeTargetReported == ~(table = "outcome" /\ "target" \in reported /\ kind = "fn")
ProbeDeriveScalarClean == ~(table = "derive_recovery" /\ dKind = "scalar" /\ dEmitsScalar)
ProbeDeriveScalarBuiltinRejected == ~(table = "derive_recovery" /\ dKind = "scalar" /\ dIsBuiltin /\ "builtin" \in dReported)
ProbeDeriveStructBadShapeWithSchemaErr == ~(table = "derive_recovery" /\ dKind = "simple_object" /\ dBadShape /\ "schema" \in dReported)
ProbeDeriveInterfaceNestedAndLaterErr == ~(table = "derive_recovery" /\ dKind = "interface" /\ "nested" \in dReported /\ "later" \in dReported)
ProbeDeriveUnionUncheckedOk == ~(table = "derive_recovery" /\ dKind = "union" /\ dReported = {} /\ dHasUnchecked)
ProbeDeriveInterfaceUncheckedOk == ~(table = "derive_recovery" /\ dKind = "interface" /\ dReported = {} /\ dHasUnchecked)
ProbeDeriveFallbackBoxEmitted == ~(table = "derive_recovery" /\ dKind = "input_object" /\ dReported # {} /\ dFallbackHasBox)
ProbeAttrSlotSchemaCrateDefault == ~(table = "attr_slot" /\ aDomain = "schema" /\ aFirst = "none" /\ aFellBackToCrate)
ProbeAttrSlotSchemaInvalidNoFallback == ~(table = "attr_slot" /\ aDomain = "schema" /\ aFirst = "invalid" /\ aCrateHasSchema /\ ~aFellBackToCrate)
ProbeAttrSlotSchemaInvalidThenValidDup == ~(table = "attr_slot" /\ aDomain = "schema" /\ aFirst = "invalid" /\ aSecond = "valid" /\ aDupReported /\ aSlot = "invalid")
ProbeAttrSlotRenameInvalidThenValidDup == ~(table = "attr_slot" /\ aDomain = "rename_all" /\ aFirst = "invalid" /\ aSecond = "valid" /\ aDupReported /\ aSlot = "invalid")
ProbeAttrSlotInterfaceTyInvalidNoMissing == ~(table = "attr_slot" /\ aDomain = "interface_ty" /\ aFirst = "invalid" /\ ~aMissingRequiredReported)
=============================================================================
