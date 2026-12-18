--------------------------- MODULE ObjectAttrs -----------------------------
\* Explicit state machines for `#[object]` container & method classification,
\* `Func` 3-way `Receiver`, `ArgDefault` (`default` vs `default_sdl`),
\* `InputObject` `FieldDefault` (`default` / `default = <expr>` / `default_sdl`
\* + `skip`), and `Directives` deprecation tracking:
\*   - `src/code_first/object.rs` (`decide_container`, `decide_method`,
\*     `prepare_method`)
\*   - `src/derive/input_object.rs` (`FieldDefault`, `FieldDefaultEvent`)
\*   - `src/derive/{union,interface}.rs` (`Union`, `Interface`)
\*   - `src/func.rs` (`Receiver`, `ReceiverMode`, `decide_receiver`)
\*   - `src/meta.rs` (`ArgDefault`, `DirectiveMask`, `Directives::add_rust_deprecated`)
\*
\* The pre-refactor as-is models are `asis/ObjectAttrsAsIs.tla` and
\* `asis/InputObjectDefaultsAsIs.tla`.
\* Pinned row by row by unit tests in `code_first::object::tests`,
\* `derive::tests::input_object_field_default_table_agrees_with_model`,
\* `func::tests::receiver_decision_table_agrees_with_model`, and `meta::tests`.
EXTENDS Integers, FiniteSets

ObjectModes == {"object", "complex", "extends", "subscription"}
MethodSites == {"resolver", "stream", "subscription", "entity_single", "entity_batch", "entity_loader"}
ReceiverVals == {"none", "self_arc", "parent"}
FieldDefaultVals == {"none", "trait", "expr", "sdl"}

VARIABLES
    table,
    \* Table 1: container (`decide_container` + duplicate keys + masked directives)
    cMode, cModeCount, cDesc, cImplements, cHasEntity, cDupKey, cBadDir, cSubDisallowedDir,
    cErr, cDescEmitted, cEntityRegistered, cImplsEmitted, cBadDirAccepted,
    \* Table 2: method classification & stripping (`decide_method` + `prepare_method`)
    mObjMode, mEntityCount, mHasSkip, mHasSubAttr, mHasStream, mHasOtherOpts,
    mHasLocalErr, mEntityParseErr, mHasMethodHelper, mHasParamHelper,
    mErr, mKind, mSite, mHelpersStripped, mLocalErrReported, mStreamHonoured,
    \* Table 3: 3-way Receiver (`decide_receiver` + `needs_arc_this`)
    rObjMode, rSite, rHasSelf, rIsSharedRef,
    rReceiver, rNeedsArcThis, rEmitsArcClone, rErr,
    \* Table 4: ArgDefault & Directives::add_rust_deprecated
    aHasDefault, aHasDefaultSdl, aHasExplicitDep, aHasRustDep, aDirectCallAddRustDep,
    aErr, aDefaultEmitted, aDepCount,
    \* Table 5: InputObject FieldDefault (`FieldDefault::apply` + `skip` span)
    iCur, iEvent, iSkip,
    iNext, iApplyErr, iSkipErr, iErr, iRuntimeDefault, iSdlDefault, iDefaultErrSpan

vars == <<
    table,
    cMode, cModeCount, cDesc, cImplements, cHasEntity, cDupKey, cBadDir, cSubDisallowedDir,
    cErr, cDescEmitted, cEntityRegistered, cImplsEmitted, cBadDirAccepted,
    mObjMode, mEntityCount, mHasSkip, mHasSubAttr, mHasStream, mHasOtherOpts,
    mHasLocalErr, mEntityParseErr, mHasMethodHelper, mHasParamHelper,
    mErr, mKind, mSite, mHelpersStripped, mLocalErrReported, mStreamHonoured,
    rObjMode, rSite, rHasSelf, rIsSharedRef,
    rReceiver, rNeedsArcThis, rEmitsArcClone, rErr,
    aHasDefault, aHasDefaultSdl, aHasExplicitDep, aHasRustDep, aDirectCallAddRustDep,
    aErr, aDefaultEmitted, aDepCount,
    iCur, iEvent, iSkip,
    iNext, iApplyErr, iSkipErr, iErr, iRuntimeDefault, iSdlDefault, iDefaultErrSpan
>>

\* ---------------------------------------------------------------------------
\* Table 1: Container (`decide_container` + dup checks + DirectiveMask)
\* ---------------------------------------------------------------------------
ContainerErr ==
    \/ cModeCount > 1
    \/ (cDesc /\ cMode \in {"complex", "extends"})
    \/ (cImplements /\ cMode = "subscription")
    \/ (cHasEntity /\ cMode = "subscription")
    \/ (cSubDisallowedDir /\ cMode = "subscription")
    \/ cDupKey
    \/ cBadDir

ContainerOut ==
    [err |-> ContainerErr,
     descEmitted |-> ~ContainerErr /\ cDesc /\ cMode \in {"object", "subscription"},
     entityRegistered |-> ~ContainerErr /\ cHasEntity,
     implsEmitted |-> ~ContainerErr /\ cImplements,
     badDirAccepted |-> FALSE]

\* ---------------------------------------------------------------------------
\* Table 2: Method classification (`decide_method` + unconditional stripping)
\* ---------------------------------------------------------------------------
MethodOut ==
    LET isSubMode == mObjMode = "subscription"
        hasOpts == mHasStream \/ mHasOtherOpts
    IN IF mHasSkip THEN
        LET err == mHasLocalErr \/ mEntityCount > 0 \/ hasOpts \/ mHasSubAttr
        IN [err |-> err,
            kind |-> "skip",
            site |-> "skipped",
            stripped |-> TRUE,
            localReported |-> TRUE,
            streamHonoured |-> TRUE]
    ELSE IF mEntityCount > 0 THEN
        LET err == mHasLocalErr \/ isSubMode \/ mEntityCount > 1 \/ mHasSubAttr
                   \/ hasOpts \/ mEntityParseErr
        IN [err |-> err,
            kind |-> "entity",
            site |-> IF mEntityParseErr THEN "none" ELSE "entity_single",
            stripped |-> TRUE,
            localReported |-> TRUE,
            streamHonoured |-> TRUE]
    ELSE
        LET isSub == isSubMode \/ mHasSubAttr
            chosenSite == IF isSub THEN "subscription"
                          ELSE IF mHasStream THEN "stream"
                          ELSE "resolver"
            err == mHasLocalErr \/ mHasSubAttr \/ (isSub /\ mHasStream)
        IN [err |-> err,
            kind |-> "field",
            site |-> chosenSite,
            stripped |-> TRUE,
            localReported |-> TRUE,
            streamHonoured |-> (~mHasStream \/ chosenSite = "stream")]

\* ---------------------------------------------------------------------------
\* Table 3: 3-way Receiver (`decide_receiver` + `needs_arc_this`)
\* ---------------------------------------------------------------------------
ReceiverOut ==
    LET mode == IF rObjMode = "complex" THEN "parent" ELSE "self_arc"
        dec == IF ~rHasSelf THEN [err |-> FALSE, rec |-> "none"]
               ELSE IF ~rIsSharedRef THEN [err |-> TRUE, rec |-> "none"]
               ELSE IF rSite = "entity_loader" THEN [err |-> TRUE, rec |-> "none"]
               ELSE IF mode = "self_arc" THEN [err |-> FALSE, rec |-> "self_arc"]
               ELSE IF rSite \in {"resolver", "stream"} THEN [err |-> FALSE, rec |-> "parent"]
               ELSE [err |-> TRUE, rec |-> "none"]
        needsArc == (dec.rec = "self_arc")
        emitsClone == ~dec.err /\ (dec.rec = "self_arc")
    IN [receiver |-> dec.rec,
        needsArcThis |-> needsArc,
        emitsArcClone |-> emitsClone,
        err |-> dec.err]

\* ---------------------------------------------------------------------------
\* Table 4: ArgDefault & Directives::add_rust_deprecated
\* ---------------------------------------------------------------------------
ArgDepOut ==
    LET err == aHasDefault /\ aHasDefaultSdl
        defEmitted == IF err THEN "none"
                      ELSE IF aHasDefaultSdl THEN "sdl"
                      ELSE IF aHasDefault THEN "expr"
                      ELSE "none"
        \* Directives::add_rust_deprecated checks self.has_deprecation() internally
        depCount == IF aHasExplicitDep \/ aHasRustDep THEN 1 ELSE 0
    IN [err |-> err,
        defEmitted |-> defEmitted,
        depCount |-> depCount]

\* ---------------------------------------------------------------------------
\* Table 5: InputObject FieldDefault (`FieldDefault::apply` + `skip` span)
\* ---------------------------------------------------------------------------
InputDefaultOut ==
    LET applyErr == iCur # "none" /\ iEvent # "none"
        nxt == IF iCur = "none" THEN iEvent ELSE iCur
        skipErr == iSkip /\ nxt # "none"
        err == applyErr \/ skipErr
        rt == IF iSkip THEN "trait"
              ELSE IF nxt \in {"trait", "expr"} THEN nxt
              ELSE "none"
        sdl == IF iSkip THEN "none"
               ELSE IF nxt \in {"expr", "sdl"} THEN nxt
               ELSE "none"
        errSpan == IF skipErr THEN "default_key" ELSE "none"
    IN [next |-> nxt,
        applyErr |-> applyErr,
        skipErr |-> skipErr,
        err |-> err,
        rt |-> rt,
        sdl |-> sdl,
        errSpan |-> errSpan]

Init ==
    /\ table \in {"container", "method", "receiver", "argdep", "input_default"}
    /\ IF table = "container"
       THEN /\ cMode \in ObjectModes
            /\ cModeCount \in 0..2
            /\ (cMode = "object") => (cModeCount = 0)
            /\ (cMode # "object") => (cModeCount \in 1..2)
            /\ cDesc \in BOOLEAN
            /\ cImplements \in BOOLEAN
            /\ cHasEntity \in BOOLEAN
            /\ cDupKey \in BOOLEAN
            /\ cBadDir \in BOOLEAN
            /\ cSubDisallowedDir \in BOOLEAN
       ELSE /\ cMode = "object" /\ cModeCount = 0 /\ cDesc = FALSE /\ cImplements = FALSE
            /\ cHasEntity = FALSE /\ cDupKey = FALSE /\ cBadDir = FALSE /\ cSubDisallowedDir = FALSE
    /\ cErr = ContainerOut.err
    /\ cDescEmitted = ContainerOut.descEmitted
    /\ cEntityRegistered = ContainerOut.entityRegistered
    /\ cImplsEmitted = ContainerOut.implsEmitted
    /\ cBadDirAccepted = ContainerOut.badDirAccepted

    /\ IF table = "method"
       THEN /\ mObjMode \in ObjectModes
            /\ mEntityCount \in 0..2
            /\ mHasSkip \in BOOLEAN
            /\ mHasSubAttr \in BOOLEAN
            /\ mHasStream \in BOOLEAN
            /\ mHasOtherOpts \in BOOLEAN
            /\ mHasLocalErr \in BOOLEAN
            /\ mEntityParseErr \in BOOLEAN
            /\ mHasMethodHelper \in BOOLEAN
            /\ mHasParamHelper \in BOOLEAN
            /\ (mEntityCount = 0) => ~mEntityParseErr
       ELSE /\ mObjMode = "object" /\ mEntityCount = 0 /\ mHasSkip = FALSE
            /\ mHasSubAttr = FALSE /\ mHasStream = FALSE /\ mHasOtherOpts = FALSE
            /\ mHasLocalErr = FALSE /\ mEntityParseErr = FALSE
            /\ mHasMethodHelper = FALSE /\ mHasParamHelper = FALSE
    /\ mErr = MethodOut.err
    /\ mKind = MethodOut.kind
    /\ mSite = MethodOut.site
    /\ mHelpersStripped = MethodOut.stripped
    /\ mLocalErrReported = MethodOut.localReported
    /\ mStreamHonoured = MethodOut.streamHonoured

    /\ IF table = "receiver"
       THEN /\ rObjMode \in ObjectModes
            /\ rSite \in MethodSites
            /\ rHasSelf \in BOOLEAN
            /\ rIsSharedRef \in BOOLEAN
            /\ ~rHasSelf => rIsSharedRef
            /\ (rObjMode = "complex") => (rSite # "subscription")
            /\ (rObjMode = "subscription") => (rSite \in {"subscription", "entity_single", "entity_batch", "entity_loader"})
            /\ (rObjMode \in {"object", "extends"}) => (rSite # "subscription")
       ELSE /\ rObjMode = "object" /\ rSite = "resolver" /\ rHasSelf = FALSE /\ rIsSharedRef = TRUE
    /\ rReceiver = ReceiverOut.receiver
    /\ rNeedsArcThis = ReceiverOut.needsArcThis
    /\ rEmitsArcClone = ReceiverOut.emitsArcClone
    /\ rErr = ReceiverOut.err

    /\ IF table = "argdep"
       THEN /\ aHasDefault \in BOOLEAN
            /\ aHasDefaultSdl \in BOOLEAN
            /\ aHasExplicitDep \in BOOLEAN
            /\ aHasRustDep \in BOOLEAN
            /\ aDirectCallAddRustDep \in BOOLEAN
       ELSE /\ aHasDefault = FALSE /\ aHasDefaultSdl = FALSE /\ aHasExplicitDep = FALSE
            /\ aHasRustDep = FALSE /\ aDirectCallAddRustDep = FALSE
    /\ aErr = ArgDepOut.err
    /\ aDefaultEmitted = ArgDepOut.defEmitted
    /\ aDepCount = ArgDepOut.depCount

    /\ IF table = "input_default"
       THEN /\ iCur \in FieldDefaultVals
            /\ iEvent \in FieldDefaultVals
            /\ iSkip \in BOOLEAN
       ELSE /\ iCur = "none" /\ iEvent = "none" /\ iSkip = FALSE
    /\ iNext = InputDefaultOut.next
    /\ iApplyErr = InputDefaultOut.applyErr
    /\ iSkipErr = InputDefaultOut.skipErr
    /\ iErr = InputDefaultOut.err
    /\ iRuntimeDefault = InputDefaultOut.rt
    /\ iSdlDefault = InputDefaultOut.sdl
    /\ iDefaultErrSpan = InputDefaultOut.errSpan

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* All intended rules — every one must hold.

TypeOK ==
    /\ rReceiver \in ReceiverVals
    /\ iCur \in FieldDefaultVals
    /\ iEvent \in FieldDefaultVals
    /\ iNext \in FieldDefaultVals

\* Container rules
DescNotSilentlyDropped == (table = "container" /\ cDesc /\ ~cErr) => cDescEmitted
SubscriptionRejectsEntity == (table = "container" /\ cMode = "subscription" /\ cHasEntity) => cErr
SubscriptionRejectsImplements == (table = "container" /\ cMode = "subscription" /\ cImplements) => cErr
SubscriptionRejectsDisallowedDir == (table = "container" /\ cMode = "subscription" /\ cSubDisallowedDir) => cErr
NoDuplicateContainerKey == (table = "container" /\ cDupKey) => cErr
NoInvalidContainerDirective == (table = "container" /\ cBadDir) => (~cBadDirAccepted /\ cErr)

\* Method rules
AllHelpersStripped == (table = "method") => mHelpersStripped
LocalErrorsNotDropped == (table = "method") => mLocalErrReported
StreamNotSilentlyDropped == (table = "method" /\ mHasStream /\ ~mHasSkip /\ mEntityCount = 0 /\ ~mErr) => mStreamHonoured
SkipRejectsConflicts == (table = "method" /\ mHasSkip /\ (mEntityCount > 0 \/ mHasSubAttr \/ mHasStream \/ mHasOtherOpts)) => mErr
EntityRejectsMultiple == (table = "method" /\ mEntityCount > 1) => mErr

\* Receiver rules
ArcCloneHasBinding == (table = "receiver" /\ rEmitsArcClone) => rNeedsArcThis
ComplexNeverSelfArc == (table = "receiver" /\ rObjMode = "complex") => (rReceiver # "self_arc")
ComplexEntityNoSelf == (table = "receiver" /\ rObjMode = "complex" /\ rSite \in {"entity_single", "entity_batch", "entity_loader"} /\ rHasSelf) => rErr
ParentOnlyOnComplexField == (table = "receiver" /\ rReceiver = "parent") => (rObjMode = "complex" /\ rSite \in {"resolver", "stream"})

\* Arg default & deprecation rules
DefaultAndDefaultSdlMutuallyExclusive == (table = "argdep" /\ aHasDefault /\ aHasDefaultSdl) => aErr
AtMostOneDeprecation == (table = "argdep") => (aDepCount <= 1)

\* InputObject FieldDefault rules
InputDefaultMutuallyExclusive == (table = "input_default" /\ iCur # "none" /\ iEvent # "none") => iApplyErr
InputRuntimeAndSdlDefaultsAgree ==
    (table = "input_default" /\ ~iErr /\ ~iSkip) =>
        (/\ (iRuntimeDefault = "expr" => iSdlDefault = "expr")
         /\ (iSdlDefault = "sdl" => iRuntimeDefault = "none"))
InputSkipRejectsDefaultOnKeySpan ==
    (table = "input_default" /\ iSkip /\ iNext # "none") => (iSkipErr /\ iDefaultErrSpan = "default_key")

\* Reachability probes (every probe must be REACHABLE)
ProbeContainerOk == ~(table = "container" /\ ~cErr /\ cMode = "object")
ProbeContainerComplexOk == ~(table = "container" /\ ~cErr /\ cMode = "complex")
ProbeContainerSubOk == ~(table = "container" /\ ~cErr /\ cMode = "subscription" /\ cDesc)
ProbeMethodEntityOk == ~(table = "method" /\ mEntityCount = 1 /\ ~mErr /\ mKind = "entity")
ProbeMethodFieldOk == ~(table = "method" /\ mEntityCount = 0 /\ ~mErr /\ mSite = "resolver")
ProbeMethodStreamOk == ~(table = "method" /\ mEntityCount = 0 /\ ~mErr /\ mSite = "stream")
ProbeMethodSkipOk == ~(table = "method" /\ ~mErr /\ mKind = "skip")
ProbeReceiverSelfArc == ~(table = "receiver" /\ rReceiver = "self_arc")
ProbeReceiverComplexField == ~(table = "receiver" /\ rObjMode = "complex" /\ rReceiver = "parent")
ProbeReceiverComplexEntityRejected == ~(table = "receiver" /\ rObjMode = "complex" /\ rSite = "entity_single" /\ rErr)
ProbeArgDefaultExpr == ~(table = "argdep" /\ aDefaultEmitted = "expr")
ProbeArgDefaultSdl == ~(table = "argdep" /\ aDefaultEmitted = "sdl")
ProbeArgDefaultConflict == ~(table = "argdep" /\ aErr)
ProbeInputDefaultNone == ~(table = "input_default" /\ ~iErr /\ ~iSkip /\ iNext = "none")
ProbeInputDefaultTrait == ~(table = "input_default" /\ ~iErr /\ ~iSkip /\ iNext = "trait")
ProbeInputDefaultExpr == ~(table = "input_default" /\ ~iErr /\ ~iSkip /\ iNext = "expr")
ProbeInputDefaultSdl == ~(table = "input_default" /\ ~iErr /\ ~iSkip /\ iNext = "sdl")
ProbeInputDefaultConflict == ~(table = "input_default" /\ iApplyErr /\ iCur = "trait" /\ iEvent = "sdl")
ProbeInputSkipDefaultErr == ~(table = "input_default" /\ iSkipErr /\ iDefaultErrSpan = "default_key")
=============================================================================
