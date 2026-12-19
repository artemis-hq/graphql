--------------------------- MODULE TypeRegistration ---------------------------
\* Model of per-type registration, augmentation, and finalization in
\* crates/artemis-server/src/schema/registry.rs after making the machine explicit.
\*
\* registry.rs replaces separate `seen`, `object_indices`, and
\* `pending_augmentations` structures with one map `types: HashMap<String, TypeEntry>`
\* whose phase is one of six explicit values:
\*   Absent            not in map
\*   Seen              begin_type called; awaiting definition
\*   PendingUnseen     non-empty augmentation queued; begin_type not yet called
\*   PendingSeen       begin_type called and non-empty augmentation queued
\*   DefinedObject     ObjectTypeDefinition at definitions[def_idx]
\*   DefinedNonObject  non-object TypeDefinition in definitions
\*
\* Every mutating method routes through the pure table `type_transition`
\* (= NextPhase / TransitionEffect below). Federation directive imports on
\* queued augmentations are deferred until the augmentation is actually emitted
\* (merged into DefinedObject or flushed as `extend type` at Finalize).
\*
\* Pinned to the code by:
\*   - registry::tests::type_transition_agrees_with_spec (all 30 pairs)
\*   - registry::tests::type_registry_conforms_to_spec (real TypeRegistry exhaustively)
EXTENDS Naturals

CONSTANTS MaxSteps

VARIABLES
    phase,                 \* TypePhase
    objectDefCount,        \* # of TypeDefinition::Object(T) in definitions
    nonObjectDefCount,     \* # of non-object TypeDefinition(T) in definitions
    extDefCount,           \* # of TypeExtension::Object(T) in definitions
    liveAugCount,          \* # of augmentations merged into DefinedObject
    liveAugHasFed,         \* whether live object holds an aug federation directive
    pendingAugCount,       \* # of augmentations queued in Pending*
    pendingAugHasFed,      \* whether pending queue holds an aug federation directive
    fedImportRecorded,     \* whether an aug federation import was recorded into federation_imports
    totalAugSubmitted,     \* model oracle: total non-empty augmentations submitted for T
    emittedAugCount,       \* augmentations present in finalized Document (object or flushed ext)
    emittedFedDirective,   \* whether an aug federation directive is present in finalized Document
    sawPending,            \* model-only probe helper: whether Pending* was ever entered
    sawDuplicateIgnored,   \* model-only probe helper: whether a duplicate/conflict was ignored
    sawPendingDiscarded,   \* model-only probe helper: whether pending aug was discarded on non-object
    finalized,             \* whether into_parts(self) has run
    steps                  \* model-only step counter

vars == <<phase, objectDefCount, nonObjectDefCount, extDefCount,
          liveAugCount, liveAugHasFed, pendingAugCount, pendingAugHasFed,
          fedImportRecorded, totalAugSubmitted, emittedAugCount,
          emittedFedDirective, sawPending, sawDuplicateIgnored,
          sawPendingDiscarded, finalized, steps>>

Phases == {"Absent", "Seen", "PendingUnseen", "PendingSeen", "DefinedObject", "DefinedNonObject"}

\* Derived predicate matching TypePhase::is_seen (and TypeRegistry::has_type).
IsSeen(p) == p \in {"Seen", "PendingSeen", "DefinedObject", "DefinedNonObject"}

\* Pure transition table matching `type_transition(phase, event)` in registry.rs.
NextPhase(p, ev) ==
    CASE ev = "BeginType" ->
            IF p = "Absent" THEN "Seen"
            ELSE IF p = "PendingUnseen" THEN "PendingSeen"
            ELSE p
      [] ev = "RegisterObject" ->
            IF p \in {"Absent", "Seen", "PendingUnseen", "PendingSeen"} THEN "DefinedObject"
            ELSE p
      [] ev = "AugmentObject" ->
            IF p = "Absent" THEN "PendingUnseen"
            ELSE IF p = "Seen" THEN "PendingSeen"
            ELSE p
      [] ev = "RegisterNonObject" ->
            IF p \in {"Absent", "Seen", "PendingUnseen", "PendingSeen"} THEN "DefinedNonObject"
            ELSE p
      [] ev = "Finalize" -> p

TransitionEffect(p, ev) ==
    CASE ev = "BeginType" ->
            IF p \in {"Absent", "PendingUnseen"} THEN "BeginAccepted" ELSE "BeginRejected"
      [] ev = "RegisterObject" ->
            IF p \in {"Absent", "Seen"} THEN "InsertObject"
            ELSE IF p \in {"PendingUnseen", "PendingSeen"} THEN "InsertObjectWithPending"
            ELSE "Ignore"
      [] ev = "AugmentObject" ->
            IF p \in {"Absent", "Seen"} THEN "QueuePending"
            ELSE IF p \in {"PendingUnseen", "PendingSeen"} THEN "AppendPending"
            ELSE IF p = "DefinedObject" THEN "ApplyAugmentationInPlace"
            ELSE "Ignore"
      [] ev = "RegisterNonObject" ->
            IF p \in {"Absent", "Seen"} THEN "InsertNonObject"
            ELSE IF p \in {"PendingUnseen", "PendingSeen"} THEN "InsertNonObjectDiscardPending"
            ELSE "Ignore"
      [] ev = "Finalize" ->
            IF p \in {"PendingUnseen", "PendingSeen"} THEN "FlushPendingAsExtension" ELSE "NoOp"

TypeOK ==
    /\ phase \in Phases
    /\ objectDefCount \in 0..MaxSteps
    /\ nonObjectDefCount \in 0..MaxSteps
    /\ extDefCount \in 0..(MaxSteps + 1)
    /\ liveAugCount \in 0..MaxSteps
    /\ liveAugHasFed \in BOOLEAN
    /\ pendingAugCount \in 0..MaxSteps
    /\ pendingAugHasFed \in BOOLEAN
    /\ fedImportRecorded \in BOOLEAN
    /\ totalAugSubmitted \in 0..MaxSteps
    /\ emittedAugCount \in 0..MaxSteps
    /\ emittedFedDirective \in BOOLEAN
    /\ sawPending \in BOOLEAN
    /\ sawDuplicateIgnored \in BOOLEAN
    /\ sawPendingDiscarded \in BOOLEAN
    /\ finalized \in BOOLEAN
    /\ steps \in 0..MaxSteps

Init ==
    /\ phase = "Absent"
    /\ objectDefCount = 0
    /\ nonObjectDefCount = 0
    /\ extDefCount = 0
    /\ liveAugCount = 0
    /\ liveAugHasFed = FALSE
    /\ pendingAugCount = 0
    /\ pendingAugHasFed = FALSE
    /\ fedImportRecorded = FALSE
    /\ totalAugSubmitted = 0
    /\ emittedAugCount = 0
    /\ emittedFedDirective = FALSE
    /\ sawPending = FALSE
    /\ sawDuplicateIgnored = FALSE
    /\ sawPendingDiscarded = FALSE
    /\ finalized = FALSE
    /\ steps = 0

CanAct == ~finalized /\ steps < MaxSteps    \* MaxSteps: model-only bound

\* TypeRegistry::begin_type(T)
BeginType ==
    /\ CanAct
    /\ LET eff == TransitionEffect(phase, "BeginType") IN
       /\ eff = "BeginAccepted"             \* BeginRejected is a pure no-op
       /\ phase' = NextPhase(phase, "BeginType")
    /\ steps' = steps + 1
    /\ UNCHANGED <<objectDefCount, nonObjectDefCount, extDefCount,
                   liveAugCount, liveAugHasFed, pendingAugCount, pendingAugHasFed,
                   fedImportRecorded, totalAugSubmitted, emittedAugCount,
                   emittedFedDirective, sawPending, sawDuplicateIgnored,
                   sawPendingDiscarded, finalized>>

\* TypeRegistry::register_object(T) and add_definition(Type(Object(T)))
RegisterObject ==
    /\ CanAct
    /\ LET eff == TransitionEffect(phase, "RegisterObject") IN
       /\ phase' = NextPhase(phase, "RegisterObject")
       /\ IF eff = "InsertObject" THEN
              /\ objectDefCount' = objectDefCount + 1
              /\ UNCHANGED <<liveAugCount, liveAugHasFed, pendingAugCount, pendingAugHasFed,
                             fedImportRecorded, sawDuplicateIgnored>>
          ELSE IF eff = "InsertObjectWithPending" THEN
              /\ objectDefCount' = objectDefCount + 1
              /\ liveAugCount' = pendingAugCount
              /\ liveAugHasFed' = pendingAugHasFed
              /\ fedImportRecorded' = (fedImportRecorded \/ pendingAugHasFed)
              /\ pendingAugCount' = 0
              /\ pendingAugHasFed' = FALSE
              /\ UNCHANGED sawDuplicateIgnored
          ELSE \* Ignore
              /\ sawDuplicateIgnored' = TRUE
              /\ UNCHANGED <<objectDefCount, liveAugCount, liveAugHasFed,
                             pendingAugCount, pendingAugHasFed, fedImportRecorded>>
    /\ steps' = steps + 1
    /\ UNCHANGED <<nonObjectDefCount, extDefCount, totalAugSubmitted,
                   emittedAugCount, emittedFedDirective, sawPending,
                   sawPendingDiscarded, finalized>>

\* TypeRegistry::augment_object(T, ...) (non-empty) / add_interface_impl(T, ...)
AugmentObject(hasFed) ==
    /\ CanAct
    /\ LET eff == TransitionEffect(phase, "AugmentObject") IN
       /\ phase' = NextPhase(phase, "AugmentObject")
       /\ IF eff = "QueuePending" \/ eff = "AppendPending" THEN
              /\ totalAugSubmitted' = totalAugSubmitted + 1
              /\ pendingAugCount' = pendingAugCount + 1
              /\ pendingAugHasFed' = (pendingAugHasFed \/ hasFed)
              /\ sawPending' = TRUE
              /\ UNCHANGED <<liveAugCount, liveAugHasFed, fedImportRecorded, sawDuplicateIgnored>>
          ELSE IF eff = "ApplyAugmentationInPlace" THEN
              /\ totalAugSubmitted' = totalAugSubmitted + 1
              /\ liveAugCount' = liveAugCount + 1
              /\ liveAugHasFed' = (liveAugHasFed \/ hasFed)
              /\ fedImportRecorded' = (fedImportRecorded \/ hasFed)
              /\ UNCHANGED <<pendingAugCount, pendingAugHasFed, sawPending, sawDuplicateIgnored>>
          ELSE \* Ignore (DefinedNonObject cannot be augmented as an object)
              /\ sawDuplicateIgnored' = TRUE
              /\ UNCHANGED <<totalAugSubmitted, liveAugCount, liveAugHasFed,
                             pendingAugCount, pendingAugHasFed, fedImportRecorded, sawPending>>
    /\ steps' = steps + 1
    /\ UNCHANGED <<objectDefCount, nonObjectDefCount, extDefCount,
                   emittedAugCount, emittedFedDirective, sawPendingDiscarded, finalized>>

\* TypeRegistry::register_{input_object,enum,union,interface,scalar} and
\* add_definition(Type(NonObject(T)))
RegisterNonObject ==
    /\ CanAct
    /\ LET eff == TransitionEffect(phase, "RegisterNonObject") IN
       /\ phase' = NextPhase(phase, "RegisterNonObject")
       /\ IF eff = "InsertNonObject" THEN
              /\ nonObjectDefCount' = nonObjectDefCount + 1
              /\ UNCHANGED <<pendingAugCount, pendingAugHasFed,
                             sawDuplicateIgnored, sawPendingDiscarded>>
          ELSE IF eff = "InsertNonObjectDiscardPending" THEN
              /\ nonObjectDefCount' = nonObjectDefCount + 1
              /\ pendingAugCount' = 0
              /\ pendingAugHasFed' = FALSE
              /\ sawPendingDiscarded' = TRUE
              /\ UNCHANGED sawDuplicateIgnored
          ELSE \* Ignore
              /\ sawDuplicateIgnored' = TRUE
              /\ UNCHANGED <<nonObjectDefCount, pendingAugCount, pendingAugHasFed,
                             sawPendingDiscarded>>
    /\ steps' = steps + 1
    /\ UNCHANGED <<objectDefCount, extDefCount, liveAugCount, liveAugHasFed,
                   fedImportRecorded, totalAugSubmitted, emittedAugCount,
                   emittedFedDirective, sawPending, finalized>>

\* TypeRegistry::register_object_extension(T)
RegisterObjectExtension ==
    /\ CanAct
    /\ extDefCount' = extDefCount + 1
    /\ steps' = steps + 1
    /\ UNCHANGED <<phase, objectDefCount, nonObjectDefCount,
                   liveAugCount, liveAugHasFed, pendingAugCount, pendingAugHasFed,
                   fedImportRecorded, totalAugSubmitted, emittedAugCount,
                   emittedFedDirective, sawPending, sawDuplicateIgnored,
                   sawPendingDiscarded, finalized>>

\* TypeRegistry::into_parts(self)
Finalize ==
    /\ ~finalized
    /\ finalized' = TRUE
    /\ LET eff == TransitionEffect(phase, "Finalize") IN
       IF eff = "FlushPendingAsExtension" THEN
           /\ extDefCount' = extDefCount + 1
           /\ emittedAugCount' = pendingAugCount
           /\ emittedFedDirective' = pendingAugHasFed
           /\ fedImportRecorded' = (fedImportRecorded \/ pendingAugHasFed)
           /\ pendingAugCount' = 0
           /\ pendingAugHasFed' = FALSE
       ELSE
           /\ emittedAugCount' = liveAugCount
           /\ emittedFedDirective' = liveAugHasFed
           /\ UNCHANGED <<extDefCount, fedImportRecorded, pendingAugCount, pendingAugHasFed>>
    /\ UNCHANGED <<phase, objectDefCount, nonObjectDefCount, liveAugCount, liveAugHasFed,
                   totalAugSubmitted, sawPending, sawDuplicateIgnored,
                   sawPendingDiscarded, steps>>

Terminated == finalized /\ UNCHANGED vars

Next ==
    \/ BeginType
    \/ RegisterObject
    \/ \E f \in BOOLEAN : AugmentObject(f)
    \/ RegisterNonObject
    \/ RegisterObjectExtension
    \/ Finalize
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Rules.

\* Rule R-1: Every defined type is seen (`has_type(T) = TRUE`).
HasTypeMatchesDefined == (objectDefCount + nonObjectDefCount > 0) => IsSeen(phase)

\* Rule R-2: At most one TypeDefinition named T is ever inserted.
AtMostOneTypeDef == (objectDefCount + nonObjectDefCount) <= 1

\* Rule R-3a: Live + pending augmentations never shrink for a non-conflicting type.
AugmentationsNeverOverwritten ==
    (nonObjectDefCount = 0 /\ ~finalized) => ((liveAugCount + pendingAugCount) = totalAugSubmitted)

\* Rule R-3b: Every augmentation submitted for a non-conflicting type T is
\* emitted in the finalized Document (either merged into `type T` or flushed
\* as `extend type T`).
AugmentationsPreserved ==
    (finalized /\ nonObjectDefCount = 0) => (emittedAugCount = totalAugSubmitted)

\* Rule R-4: Every federation import recorded from an augmentation corresponds
\* to an augmentation directive actually emitted in the finalized Document.
NoPhantomFederationImport ==
    (finalized /\ fedImportRecorded) => emittedFedDirective

\* Rule R-5: Structural coherence between explicit `phase` and definition/pending state.
PhaseCoherent ==
    /\ (phase = "DefinedObject") <=> (objectDefCount = 1)
    /\ (phase = "DefinedNonObject") <=> (nonObjectDefCount = 1)
    /\ (phase \in {"PendingUnseen", "PendingSeen"} /\ ~finalized) <=> (pendingAugCount > 0)
    /\ ~(phase = "DefinedObject" /\ pendingAugCount > 0)

\* Temporal monotonicity properties:
\* Once a type is marked seen, it stays seen.
SeenMonotonic == [][IsSeen(phase) => IsSeen(phase')]_vars
\* Once a type is defined (object or non-object), its phase never changes.
DefinedSticky == [][(phase \in {"DefinedObject", "DefinedNonObject"}) => (phase' = phase)]_vars

\* Reachability probes (every probe must be REACHABLE).
ProbeAugBeforeBeginThenRegister ==
    ~(finalized /\ phase = "DefinedObject" /\ emittedAugCount > 0 /\ sawPending /\ ~sawDuplicateIgnored)
ProbeRegisterThenAug ==
    ~(finalized /\ phase = "DefinedObject" /\ emittedAugCount > 0 /\ ~sawPending)
ProbeFlushedPendingExtension ==
    ~(finalized /\ phase \in {"PendingUnseen", "PendingSeen"} /\ emittedAugCount > 0 /\ extDefCount > 0)
ProbeDuplicateObjectIgnored ==
    ~(finalized /\ phase = "DefinedObject" /\ emittedAugCount > 0 /\ sawDuplicateIgnored)
ProbeNonObjectDiscardsPending ==
    ~(finalized /\ phase = "DefinedNonObject" /\ sawPendingDiscarded /\ ~fedImportRecorded)
ProbeSeenUnfinished ==
    ~(finalized /\ phase = "Seen")
ProbeExtensionOnly ==
    ~(finalized /\ phase = "Absent" /\ extDefCount > 0)
=============================================================================
