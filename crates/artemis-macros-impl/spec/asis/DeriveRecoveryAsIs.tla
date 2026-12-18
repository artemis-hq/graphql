------------------------- MODULE DeriveRecoveryAsIs -------------------------
\* As-is model of the unified derive error-recovery, `Scalar` built-in coercer,
\* `Interface` nested `field(...)`/`arg(...)` parsing, `fallback()` `Box<Self>`
\* parity, and `Union`/`Interface` `#[graphql(unchecked)]` lifecycles in
\* `crates/artemis-macros-impl/src/derive/*.rs` after PRs #148/#160.
\*
\* Disjoint `table` selector keeps each sub-lifecycle small and readable:
\*   1. "scalar":               `src/derive/scalar.rs:110-157, 205-221, 271-281`
\*   2. "struct_shape":         `src/derive/simple_object.rs:148-157`,
\*                              `src/derive/input_object.rs:114-123`
\*   3. "interface_meta":       `src/derive/interface.rs:94-203`
\*   4. "fallback_unchecked":   `src/derive/attrs.rs:303-373, 475-538`,
\*                              `src/derive/union.rs:103-161`,
\*                              `src/derive/interface.rs:226-237, 349-379`
EXTENDS FiniteSets

DeriveKinds == {"simple_object", "input_object", "union", "interface", "enum", "scalar"}
StructDerives == {"simple_object", "input_object"}
BoxDerives == {"simple_object", "input_object", "union", "interface"}

VARIABLES
    table,
    \* Table 1: scalar
    sBadShape, sHasSer, sHasParse, sIsBuiltin, sHasSchema, sSchemaErr, sSdlErr,
    sReported, sEmitsScalar,
    \* Table 2: struct_shape
    stKind, stNonNamed, stSchemaErr, stContainerSdlErr,
    stReported,
    \* Table 3: interface_meta
    iNestedErr, iLaterAttrErr, iDupField, iDupArg,
    iReported,
    \* Table 4: fallback_unchecked
    fKind, fHasErr, fHasUnchecked,
    fSuccessHasBox, fFallbackHasBox, fUncheckedRequiresGraphQLType

vars == <<
    table,
    sBadShape, sHasSer, sHasParse, sIsBuiltin, sHasSchema, sSchemaErr, sSdlErr,
    sReported, sEmitsScalar,
    stKind, stNonNamed, stSchemaErr, stContainerSdlErr,
    stReported,
    iNestedErr, iLaterAttrErr, iDupField, iDupArg,
    iReported,
    fKind, fHasErr, fHasUnchecked,
    fSuccessHasBox, fFallbackHasBox, fUncheckedRequiresGraphQLType
>>

If(c, x) == IF c THEN {x} ELSE {}

\* ---------------------------------------------------------------------------
\* Table 1: `Scalar` (`src/derive/scalar.rs:110-157`)
\* ---------------------------------------------------------------------------
\* Line 125: wrong field count returns BEFORE coercer pairing (129-137),
\* `load_schema_source` (139), and built-in scalar check (150-157)!
\* Lines 140-157: built-in scalar rejected ONLY when `loaded.schema.is_some()`
\* AND `serialize.is_some()`.
ScalarReported ==
    IF sBadShape THEN {"shape"}
    ELSE If(sHasSer # sHasParse, "coercer")
         \cup If(sHasSchema /\ sSchemaErr, "schema")
         \cup If(sHasSchema /\ ~sSchemaErr /\ ~sIsBuiltin /\ sSdlErr, "sdl")
         \cup If(sHasSchema /\ ~sSchemaErr /\ sIsBuiltin /\ sHasSer, "builtin")

\* ---------------------------------------------------------------------------
\* Table 2: `SimpleObject` / `InputObject` non-named fields
\* (`simple_object.rs:148-157`, `input_object.rs:114-123`)
\* ---------------------------------------------------------------------------
\* Early return before `load_schema_source` and `sdl_type`.
StructReported ==
    IF stNonNamed THEN {"shape"}
    ELSE If(stSchemaErr, "schema")
         \cup If(~stSchemaErr /\ stContainerSdlErr, "sdl")

\* ---------------------------------------------------------------------------
\* Table 3: `Interface` nested `field(...)` / `arg(...)` (`interface.rs:94-203`)
\* ---------------------------------------------------------------------------
\* `?` inside `parse_nested_meta` aborts remaining items in the same
\* `#[graphql(...)]` attribute; duplicate field/arg names are never checked.
InterfaceReported ==
    IF iNestedErr THEN {"nested"}
    ELSE If(iLaterAttrErr, "later")

\* ---------------------------------------------------------------------------
\* Table 4: `fallback()` `Box<Self>` parity & `#[graphql(unchecked)]`
\* (`attrs.rs:303-373, 475-538`, `union.rs:103-161`, `interface.rs:226-379`)
\* ---------------------------------------------------------------------------
FallbackSuccessHasBox == fKind \in BoxDerives
FallbackEmitsBox == FALSE
UncheckedNeedsGqlType ==
    fHasUnchecked /\ (fKind \in {"union", "interface"})

Init ==
    /\ table \in {"scalar", "struct_shape", "interface_meta", "fallback_unchecked"}
    /\ IF table = "scalar"
       THEN /\ sBadShape \in BOOLEAN
            /\ sHasSer \in BOOLEAN
            /\ sHasParse \in BOOLEAN
            /\ sIsBuiltin \in BOOLEAN
            /\ sHasSchema \in BOOLEAN
            /\ sSchemaErr \in BOOLEAN
            /\ sSdlErr \in BOOLEAN
            /\ ~sHasSchema => (~sSchemaErr /\ ~sSdlErr)
            /\ sIsBuiltin => ~sSdlErr
       ELSE /\ sBadShape = FALSE /\ sHasSer = FALSE /\ sHasParse = FALSE
            /\ sIsBuiltin = FALSE /\ sHasSchema = FALSE /\ sSchemaErr = FALSE
            /\ sSdlErr = FALSE
    /\ sReported = ScalarReported
    /\ sEmitsScalar = (sReported = {})

    /\ IF table = "struct_shape"
       THEN /\ stKind \in StructDerives
            /\ stNonNamed \in BOOLEAN
            /\ stSchemaErr \in BOOLEAN
            /\ stContainerSdlErr \in BOOLEAN
       ELSE /\ stKind = "simple_object" /\ stNonNamed = FALSE
            /\ stSchemaErr = FALSE /\ stContainerSdlErr = FALSE
    /\ stReported = StructReported

    /\ IF table = "interface_meta"
       THEN /\ iNestedErr \in BOOLEAN
            /\ iLaterAttrErr \in BOOLEAN
            /\ iDupField \in BOOLEAN
            /\ iDupArg \in BOOLEAN
       ELSE /\ iNestedErr = FALSE /\ iLaterAttrErr = FALSE
            /\ iDupField = FALSE /\ iDupArg = FALSE
    /\ iReported = InterfaceReported

    /\ IF table = "fallback_unchecked"
       THEN /\ fKind \in DeriveKinds
            /\ fHasErr \in BOOLEAN
            /\ fHasUnchecked \in BOOLEAN
            /\ (fKind \in {"enum", "scalar"}) => ~fHasUnchecked
       ELSE /\ fKind = "simple_object" /\ fHasErr = FALSE /\ fHasUnchecked = FALSE
    /\ fSuccessHasBox = FallbackSuccessHasBox
    /\ fFallbackHasBox = FallbackEmitsBox
    /\ fUncheckedRequiresGraphQLType = UncheckedNeedsGqlType

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ table \in {"scalar", "struct_shape", "interface_meta", "fallback_unchecked"}
    /\ fKind \in DeriveKinds

\* Intended rules (every one violated by the as-is code!):
BuiltinScalarAlwaysRejected ==
    (table = "scalar" /\ sIsBuiltin) => ("builtin" \in sReported /\ ~sEmitsScalar)

ScalarCoercerPairingAlwaysReported ==
    (table = "scalar" /\ (sHasSer # sHasParse)) => ("coercer" \in sReported)

ScalarSchemaErrAlwaysReported ==
    (table = "scalar" /\ sHasSchema /\ sSchemaErr) => ("schema" \in sReported)

StructSchemaErrAlwaysReported ==
    (table = "struct_shape" /\ stSchemaErr) => ("schema" \in stReported)

StructContainerSdlAlwaysReported ==
    (table = "struct_shape" /\ ~stSchemaErr /\ stContainerSdlErr) => ("sdl" \in stReported)

LaterAttrNotDroppedOnNestedErr ==
    (table = "interface_meta" /\ iLaterAttrErr) => ("later" \in iReported)

DuplicateInterfaceFieldRejected ==
    (table = "interface_meta" /\ iDupField) => ("dup_field" \in iReported)

DuplicateInterfaceArgRejected ==
    (table = "interface_meta" /\ iDupArg) => ("dup_arg" \in iReported)

FallbackMatchesBoxImpls ==
    (table = "fallback_unchecked" /\ fHasErr /\ fSuccessHasBox) => fFallbackHasBox

UncheckedDoesNotRequireGraphQLType ==
    (table = "fallback_unchecked" /\ ~fHasErr /\ fHasUnchecked) => ~fUncheckedRequiresGraphQLType

\* Reachability probes:
ProbeScalarClean == ~(table = "scalar" /\ ~sBadShape /\ ~sIsBuiltin /\ sReported = {})
ProbeStructClean == ~(table = "struct_shape" /\ ~stNonNamed /\ stReported = {})
ProbeInterfaceClean == ~(table = "interface_meta" /\ iReported = {} /\ ~iDupField /\ ~iDupArg)
ProbeSimpleUncheckedOk == ~(table = "fallback_unchecked" /\ fKind = "simple_object" /\ ~fHasErr /\ fHasUnchecked)
=============================================================================
