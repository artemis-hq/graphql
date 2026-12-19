---------------------------- MODULE SchemaEmission ----------------------------
\* Model of schema-level federation `@link` and `schema { ... }` emission in
\* crates/artemis-server/src/schema/registry.rs after making the machine explicit.
\*
\* registry.rs replaces `federation: Option<FederationVersion>` +
\* `suppress_federation_link: bool` with one explicit enum `FederationLinkMode`
\* (`Auto | Explicit(v) | Suppressed`), driven by the pure functions
\* `federation_link_transition` and `federation_link_emission`.
\* Root schema emission uses the pure decision function `schema_root_emission`,
\* which includes any registered default root object (`Query`, `Mutation`,
\* `Subscription`) whenever a custom root triggers an explicit `schema { ... }`.
\*
\* Pinned to the code by:
\*   - registry::tests::federation_link_agrees_with_spec
\*   - registry::tests::schema_root_emission_agrees_with_spec
EXTENDS Naturals

CONSTANTS MaxSteps

VARIABLES
    fedMode,              \* "Auto" | "ExplicitV2_3" | "ExplicitV2_7" | "Suppressed"
    hasImports,           \* BOOLEAN (!federation_imports.is_empty())
    lastExplicitFed,      \* model oracle: "none" | "enable" | "disable"
    lastFedVer,           \* model oracle: "v2_3" | "v2_7"
    querySlot,            \* "Unset" | "Default" | "Custom"
    mutationSlot,         \* "Unset" | "Default" | "Custom"
    subscriptionSlot,     \* "Unset" | "Default" | "Custom"
    regDefaultQuery,      \* has_object("Query")
    regDefaultMutation,   \* has_object("Mutation")
    regDefaultSub,        \* has_object("Subscription")
    emittedLink,          \* BOOLEAN
    emittedLinkVer,       \* "none" | "v2_3" | "v2_7"
    emittedSchemaDef,     \* BOOLEAN
    emittedQueryRoot,     \* BOOLEAN
    emittedMutationRoot,  \* BOOLEAN
    emittedSubRoot,       \* BOOLEAN
    sawReenableAfterDisable, \* model-only probe helper
    finalized,
    steps                 \* model-only step counter

vars == <<fedMode, hasImports, lastExplicitFed, lastFedVer,
          querySlot, mutationSlot, subscriptionSlot,
          regDefaultQuery, regDefaultMutation, regDefaultSub,
          emittedLink, emittedLinkVer, emittedSchemaDef,
          emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
          sawReenableAfterDisable, finalized, steps>>

FedModes == {"Auto", "ExplicitV2_3", "ExplicitV2_7", "Suppressed"}
RootSlots == {"Unset", "Default", "Custom"}

\* Pure transition function matching `federation_link_transition`.
FedNext(mode, ev) ==
    CASE ev = "SetV2_3"  -> "ExplicitV2_3"
      [] ev = "SetV2_7"  -> "ExplicitV2_7"
      [] ev = "Disable"  -> "Suppressed"

\* Pure decision function matching `federation_link_emission`.
FedEmitVer(mode, imports) ==
    CASE mode = "Auto"         -> IF imports THEN "v2_3" ELSE "none"
      [] mode = "ExplicitV2_3" -> "v2_3"
      [] mode = "ExplicitV2_7" -> "v2_7"
      [] mode = "Suppressed"   -> "none"

\* Pure decision function matching `schema_root_emission`.
NeedsSchemaDef(q, m, s) == (q = "Custom") \/ (m = "Custom") \/ (s = "Custom")
IncludeRoot(slot, hasDefault) == (slot /= "Unset") \/ hasDefault

TypeOK ==
    /\ fedMode \in FedModes
    /\ hasImports \in BOOLEAN
    /\ lastExplicitFed \in {"none", "enable", "disable"}
    /\ lastFedVer \in {"v2_3", "v2_7"}
    /\ querySlot \in RootSlots
    /\ mutationSlot \in RootSlots
    /\ subscriptionSlot \in RootSlots
    /\ regDefaultQuery \in BOOLEAN
    /\ regDefaultMutation \in BOOLEAN
    /\ regDefaultSub \in BOOLEAN
    /\ emittedLink \in BOOLEAN
    /\ emittedLinkVer \in {"none", "v2_3", "v2_7"}
    /\ emittedSchemaDef \in BOOLEAN
    /\ emittedQueryRoot \in BOOLEAN
    /\ emittedMutationRoot \in BOOLEAN
    /\ emittedSubRoot \in BOOLEAN
    /\ sawReenableAfterDisable \in BOOLEAN
    /\ finalized \in BOOLEAN
    /\ steps \in 0..MaxSteps

Init ==
    /\ fedMode = "Auto"
    /\ hasImports = FALSE
    /\ lastExplicitFed = "none"
    /\ lastFedVer = "v2_3"
    /\ querySlot = "Unset"
    /\ mutationSlot = "Unset"
    /\ subscriptionSlot = "Unset"
    /\ regDefaultQuery = FALSE
    /\ regDefaultMutation = FALSE
    /\ regDefaultSub = FALSE
    /\ emittedLink = FALSE
    /\ emittedLinkVer = "none"
    /\ emittedSchemaDef = FALSE
    /\ emittedQueryRoot = FALSE
    /\ emittedMutationRoot = FALSE
    /\ emittedSubRoot = FALSE
    /\ sawReenableAfterDisable = FALSE
    /\ finalized = FALSE
    /\ steps = 0

CanAct == ~finalized /\ steps < MaxSteps    \* MaxSteps: model-only bound

SetFederation(ver) ==
    /\ CanAct
    /\ fedMode' = FedNext(fedMode, IF ver = "v2_3" THEN "SetV2_3" ELSE "SetV2_7")
    /\ lastExplicitFed' = "enable"
    /\ lastFedVer' = ver
    /\ sawReenableAfterDisable' = (sawReenableAfterDisable \/ fedMode = "Suppressed")
    /\ steps' = steps + 1
    /\ UNCHANGED <<hasImports, querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot, finalized>>

DisableFederationLink ==
    /\ CanAct
    /\ fedMode' = FedNext(fedMode, "Disable")
    /\ lastExplicitFed' = "disable"
    /\ steps' = steps + 1
    /\ UNCHANGED <<hasImports, lastFedVer, querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

RecordFederationImport ==
    /\ CanAct
    /\ ~hasImports
    /\ hasImports' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

SetQueryType(kind) ==
    /\ CanAct
    /\ querySlot' = kind
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

SetMutationType(kind) ==
    /\ CanAct
    /\ mutationSlot' = kind
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

SetSubscriptionType(kind) ==
    /\ CanAct
    /\ subscriptionSlot' = kind
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

RegisterDefaultQuery ==
    /\ CanAct
    /\ ~regDefaultQuery
    /\ regDefaultQuery' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot, subscriptionSlot,
                   regDefaultMutation, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

RegisterDefaultMutation ==
    /\ CanAct
    /\ ~regDefaultMutation
    /\ regDefaultMutation' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultSub,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

RegisterDefaultSub ==
    /\ CanAct
    /\ ~regDefaultSub
    /\ regDefaultSub' = TRUE
    /\ steps' = steps + 1
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation,
                   emittedLink, emittedLinkVer, emittedSchemaDef,
                   emittedQueryRoot, emittedMutationRoot, emittedSubRoot,
                   sawReenableAfterDisable, finalized>>

Finalize ==
    /\ ~finalized
    /\ finalized' = TRUE
    /\ LET linkVer     == FedEmitVer(fedMode, hasImports)
           needsSchema == NeedsSchemaDef(querySlot, mutationSlot, subscriptionSlot)
       IN
       /\ emittedLink' = (linkVer /= "none")
       /\ emittedLinkVer' = linkVer
       /\ emittedSchemaDef' = needsSchema
       /\ emittedQueryRoot' = (needsSchema /\ IncludeRoot(querySlot, regDefaultQuery))
       /\ emittedMutationRoot' = (needsSchema /\ IncludeRoot(mutationSlot, regDefaultMutation))
       /\ emittedSubRoot' = (needsSchema /\ IncludeRoot(subscriptionSlot, regDefaultSub))
    /\ UNCHANGED <<fedMode, hasImports, lastExplicitFed, lastFedVer,
                   querySlot, mutationSlot, subscriptionSlot,
                   regDefaultQuery, regDefaultMutation, regDefaultSub,
                   sawReenableAfterDisable, steps>>

Terminated == finalized /\ UNCHANGED vars

Next ==
    \/ \E v \in {"v2_3", "v2_7"} : SetFederation(v)
    \/ DisableFederationLink
    \/ RecordFederationImport
    \/ \E k \in {"Default", "Custom"} : SetQueryType(k)
    \/ \E k \in {"Default", "Custom"} : SetMutationType(k)
    \/ \E k \in {"Default", "Custom"} : SetSubscriptionType(k)
    \/ RegisterDefaultQuery
    \/ RegisterDefaultMutation
    \/ RegisterDefaultSub
    \/ Finalize
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Rules.

ExplicitFederationHonored ==
    (finalized /\ lastExplicitFed = "enable") => (emittedLink /\ emittedLinkVer = lastFedVer)

DisableFederationHonored ==
    (finalized /\ lastExplicitFed = "disable") => ~emittedLink

AutoFederationHonored ==
    (finalized /\ lastExplicitFed = "none") =>
        (emittedLink <=> hasImports) /\ (emittedLink => emittedLinkVer = "v2_3")

SchemaDefPreservesRegisteredRoots ==
    (finalized /\ emittedSchemaDef) =>
        /\ ((regDefaultQuery \/ querySlot /= "Unset") => emittedQueryRoot)
        /\ ((regDefaultMutation \/ mutationSlot /= "Unset") => emittedMutationRoot)
        /\ ((regDefaultSub \/ subscriptionSlot /= "Unset") => emittedSubRoot)

SchemaDefIffCustomRoot ==
    finalized =>
        (emittedSchemaDef <=> NeedsSchemaDef(querySlot, mutationSlot, subscriptionSlot))

\* Reachability probes (every probe must be REACHABLE).
ProbeReenableAfterDisable == ~(finalized /\ sawReenableAfterDisable /\ emittedLink /\ emittedLinkVer = "v2_7")
ProbeAutoFedLink == ~(finalized /\ fedMode = "Auto" /\ emittedLink)
ProbeSuppressedWithImports == ~(finalized /\ fedMode = "Suppressed" /\ hasImports /\ ~emittedLink)
ProbeCustomMutationPreservesDefaultQuery ==
    ~(finalized /\ emittedSchemaDef /\ mutationSlot = "Custom" /\ querySlot = "Unset" /\ regDefaultQuery /\ emittedQueryRoot)
ProbeDefaultRootsNoSchemaDef == ~(finalized /\ ~emittedSchemaDef /\ regDefaultQuery)
=============================================================================
