----------------------------- MODULE Expansion -----------------------------
\* What one macro invocation reports and emits when something is wrong:
\* `function` and `resolvers` (`src/item.rs`), the six unified derives
\* (`src/derive/{simple_object,input_object,enumeration,scalar,union,interface,attrs}.rs`),
\* and code-first `#[object]` (`src/code_first/object.rs`).
\* The as-is models are `asis/ExpansionAsIs.tla`, `asis/ObjectAttrsAsIs.tla`,
\* and `asis/DeriveRecoveryAsIs.tla`.
\*
\* Three disjoint tables (`table` selector):
\*   1. "outcome": one row per kind of item (`fn`, `method`, `derive`,
\*      `object_method`) and set of independent problems (`argsSyntax`,
\*      `argsKey`, `targetErr`, `needsType`, `paramErr`, `schemaErr`, `sdlErr`,
\*      `planErr`) for each marker (`field`, `subscription`, `stream`).
\*      All six derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`,
\*      `Union`, `Interface`) are now unified in `src/derive/` and load/check
\*      SDL consistently, emitting full fallback impls (including `Box<Self>`).
\*   2. "hint": `StreamHint`, a field resolver (no `stream`) returning
\*      `impl Stream` (`decide_stream_hint`, `misplaced_stream`).
\*   3. "derive_recovery": the unified-derive sub-lifecycles across all six
\*      derives — `Scalar` coercer pairing & unconditional built-in scalar
\*      rejection without early returns, `SimpleObject`/`InputObject` non-named
\*      field recovery into `load_schema_source`/`sdl_type`, `Interface` nested
\*      `field(...)`/`arg(...)` recovery & duplicate detection, `fallback()`
\*      `Box<Self>` parity, and `#[graphql(unchecked)]` consistency across
\*      `SimpleObject`/`InputObject`/`Union`/`Interface`.
EXTENDS FiniteSets

Kinds == {"fn", "method", "derive", "object_method"}
Markers == {"field", "subscription", "stream"}
Fields == {"unknown", "list", "subscriptionRoot", "single"}
DeriveKinds == {"simple_object", "input_object", "union", "interface", "enum", "scalar"}
BoxDerives == {"simple_object", "input_object", "union", "interface"}

VARIABLES
    table, kind, marker, argsSyntax, argsKey, targetErr, needsType, paramErr,
    schemaErr, sdlErr, planErr, reported, stripped, implEmitted, streamed, hint,
    \* Table 3: unified derive recovery (`src/derive/*.rs`)
    dKind, dBadShape, dHasSer, dHasParse, dIsBuiltin, dNestedErr, dLaterAttrErr,
    dDupField, dDupArg, dHasSchema, dSchemaErr, dContainerSdlErr, dHasUnchecked,
    dReported, dEmitsScalar, dSuccessHasBox, dFallbackHasBox, dUncheckedRequiresGraphQLType

inputs == <<
    table, kind, marker, argsSyntax, argsKey, targetErr, needsType, paramErr,
    schemaErr, sdlErr, planErr, streamed,
    dKind, dBadShape, dHasSer, dHasParse, dIsBuiltin, dNestedErr, dLaterAttrErr,
    dDupField, dDupArg, dHasSchema, dSchemaErr, dContainerSdlErr, dHasUnchecked
>>
vars == <<
    inputs, reported, stripped, implEmitted, hint,
    dReported, dEmitsScalar, dSuccessHasBox, dFallbackHasBox, dUncheckedRequiresGraphQLType
>>

If(c, x) == IF c THEN {x} ELSE {}

\* ---------------------------------------------------------------------------
\* Table 1: Outcome (`src/item.rs`, `src/derive/*.rs`, `src/code_first/object.rs`)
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
\* macro attributes up front and strips parameter helpers on every path.
ObjectMethodOutcome ==
    [reported |-> If(argsSyntax \/ argsKey, "args")
                  \cup If(targetErr /\ ~argsSyntax /\ ~argsKey, "target")
                  \cup If(paramErr, "param")
                  \cup If(TargetKnown /\ planErr, "plan"),
     stripped |-> TRUE, implEmitted |-> TRUE]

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
\* - `scalar.rs`: no early return on `dBadShape`; `decide_scalar_coercer`
\*   always checks pairing; `is_builtin_scalar` always rejects built-ins
\*   regardless of `dHasSchema` or `dHasSer`; `load_schema_source` & `sdl_type`
\*   always run.
\* - `simple_object.rs` / `input_object.rs`: no early return on non-named
\*   fields; `load_schema_source` & container `sdl_type` always run.
\* - `interface.rs`: nested `field(...)`/`arg(...)` errors push to `Errors`
\*   without aborting outer `#[graphql(...)]`; duplicate field/arg names are
\*   rejected.
\* - `attrs.rs`: `fallback()` emits `BoxFromValue`/`BoxIntoValue` matching
\*   success impls; `#[graphql(unchecked)]` skips `GraphQLType`/`OutputType`
\*   requirements across `SimpleObject`, `InputObject`, `Union`, and `Interface`.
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

Init ==
    /\ table \in {"outcome", "hint", "derive_recovery"}
    /\ IF table = "outcome"
       THEN /\ kind \in Kinds /\ marker \in Markers
            /\ argsSyntax \in BOOLEAN /\ argsKey \in BOOLEAN /\ targetErr \in BOOLEAN
            /\ needsType \in BOOLEAN /\ paramErr \in BOOLEAN /\ schemaErr \in BOOLEAN
            /\ sdlErr \in BOOLEAN /\ planErr \in BOOLEAN
            /\ kind = "derive" => (~targetErr /\ ~needsType /\ marker = "field")
            /\ kind = "object_method" => (~schemaErr /\ ~sdlErr)
            /\ argsSyntax => ~argsKey
            /\ planErr => (kind # "derive" /\ marker \in {"subscription", "stream"})
            /\ streamed = "unknown"
       ELSE IF table = "hint"
       THEN /\ kind = "fn" /\ marker = "field" /\ streamed \in Fields
            /\ argsSyntax = FALSE /\ argsKey = FALSE /\ targetErr = FALSE /\ needsType = FALSE
            /\ paramErr = FALSE /\ schemaErr = FALSE /\ sdlErr = FALSE /\ planErr = FALSE
       ELSE /\ kind = "derive" /\ marker = "field" /\ streamed = "unknown"
            /\ argsSyntax = FALSE /\ argsKey = FALSE /\ targetErr = FALSE /\ needsType = FALSE
            /\ paramErr = FALSE /\ schemaErr = FALSE /\ sdlErr = FALSE /\ planErr = FALSE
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
            \* Scope derive-specific inputs to their derive kinds to keep table compact:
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

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ kind \in Kinds
    /\ dKind \in DeriveKinds

Clean == ~argsSyntax /\ ~argsKey /\ ~targetErr /\ ~paramErr /\ ~schemaErr /\ ~sdlErr /\ ~planErr

\* Table 1 rules
ArgsReported == (argsSyntax \/ argsKey) => "args" \in reported
ParamErrorsReported == paramErr => "param" \in reported
SchemaErrorsReported == schemaErr => "schema" \in reported
PlanErrorsReported == (planErr /\ TargetKnown) => "plan" \in reported
NoSpuriousTargetError == "target" \in reported => (targetErr /\ ~argsSyntax /\ ~argsKey)
HelpersStripped == stripped
ImplEmitted == implEmitted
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

\* Reachability probes (every probe must be REACHABLE)
ProbeClean == ~(table = "outcome" /\ Clean /\ kind = "method")
ProbeStreamClean == ~(table = "outcome" /\ Clean /\ marker = "stream" /\ kind = "method")
ProbePlanReported == ~(table = "outcome" /\ "plan" \in reported /\ marker = "stream")
ProbeHintAddStream == hint # "addStream"
ProbeHintEither == hint # "either"
ProbeSdlReported == ~(table = "outcome" /\ "sdl" \in reported /\ kind = "method")
ProbeDeriveError == ~(table = "outcome" /\ kind = "derive" /\ "param" \in reported)
ProbeObjectMethodError == ~(table = "outcome" /\ kind = "object_method" /\ "args" \in reported /\ "param" \in reported /\ stripped)
ProbeTargetReported == ~(table = "outcome" /\ "target" \in reported /\ kind = "fn")
ProbeDeriveScalarClean == ~(table = "derive_recovery" /\ dKind = "scalar" /\ dEmitsScalar)
ProbeDeriveScalarBuiltinRejected == ~(table = "derive_recovery" /\ dKind = "scalar" /\ dIsBuiltin /\ "builtin" \in dReported)
ProbeDeriveStructBadShapeWithSchemaErr == ~(table = "derive_recovery" /\ dKind = "simple_object" /\ dBadShape /\ "schema" \in dReported)
ProbeDeriveInterfaceNestedAndLaterErr == ~(table = "derive_recovery" /\ dKind = "interface" /\ "nested" \in dReported /\ "later" \in dReported)
ProbeDeriveUnionUncheckedOk == ~(table = "derive_recovery" /\ dKind = "union" /\ dReported = {} /\ dHasUnchecked)
ProbeDeriveInterfaceUncheckedOk == ~(table = "derive_recovery" /\ dKind = "interface" /\ dReported = {} /\ dHasUnchecked)
ProbeDeriveFallbackBoxEmitted == ~(table = "derive_recovery" /\ dKind = "input_object" /\ dReported # {} /\ dFallbackHasBox)
=============================================================================
