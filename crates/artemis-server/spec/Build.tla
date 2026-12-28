-------------------------------- MODULE Build --------------------------------
\* Model of ServerBuilder::build (src/builder/build.rs) after its state was made
\* explicit.
\*
\* The build's state is one `Stage` (src/lifecycle.rs), advanced only by
\* `transition(stage, event)` (= Transition below):
\*   Loading --SourcesParsed{federated}--> Plain | Subgraph
\*   Loading --SourcesIncomplete(f)-----> Incomplete(f)          (terminal)
\*   Loading --PreTransformed-----------> Linked
\*   Subgraph --TransformSucceeded/Failed--> Linked | Unlinked   (Unlinked terminal)
\*   Plain | Linked --SchemaBuilt/Rejected--> Built{fed} | Rejected{fed}
\* Federation is decided by `decide_federation(mode, detection)` (= Decide),
\* where detection is Detected (a marker in what parsed), NotDetected (all
\* parsed, no marker) or Unknown (something did not parse, no marker). Every
\* check asks the stage what it knows (`federation`, `index_complete`,
\* `entities_known`, `builds_schema`, `directives` = FederationOf,
\* IndexComplete, EntitiesKnown, BuildsSchema, DirectivesOf).
\*
\* Inputs are abstracted: an input mode (`sdl`, or `transformed_subgraph` ok /
\* conflicting with SDL / combined with FederationMode::Off), two SDL sources,
\* a federation marker in the second, the mode, one registration of each
\* schema-dependent kind, and an optional `wire_schema` callback (`none`,
\* `fillsMissing`, `invalidCoord`, `fails`). The second source also declares
\* the subscription root `type Subscription { f: Int }`, and `sub` is how its
\* field is registered (the three subscription diagnostics; builder/verify.rs
\* `check_field_kind`, `check_subscription_root`, the event-resolver check
\* and `check_required`, all gated on `index_complete`):
\*   "ok"             subscription("f")
\*   "missing"        nothing (root fields are required by default)
\*   "resolverOnRoot" resolver("Subscription", "f") instead
\*   "eventOnly"      subscription_event("f") without a subscribe resolver
\*   "outside"        subscription("f") plus subscription_impl("Query", "q")
EXTENDS Naturals, FiniteSets

Loads == {"ok", "unreadable", "broken"}
Markers == {"none", "link", "renamedLink", "key"}
Modes == {"Auto", "Enabled", "Disabled"}
Entities == {"none", "fn", "namedOk", "namedWrongType"}
Wirings == {"none", "builtin", "incrementalOn", "incrementalOff", "declared", "undeclared"}
AllSubCases == {"ok", "missing", "resolverOnRoot", "eventOnly", "outside"}
AllInputCases == {"sdl", "preTransformedOk", "preTransformedConflict", "preTransformedFedOff"}
AllSchemaWireCases == {"none", "fillsMissing", "invalidCoord", "fails"}

\* The inputs a run explores:
\*   Build.cfg:              every entity and wiring case (SDL input, no wire_schema)
\*   BuildSubscriptions.cfg: every subscription case against every stage
\*   BuildWireSchema.cfg:    every preTransformed input and wire_schema case
\* Separate configs keep every run to minutes.
CONSTANTS EntityCases, WiringCases, SubCases, InputCases, SchemaWireCases
ASSUME EntityCases \subseteq Entities /\ WiringCases \subseteq Wirings
       /\ SubCases \subseteq AllSubCases
       /\ InputCases \subseteq AllInputCases
       /\ SchemaWireCases \subseteq AllSchemaWireCases
SubCodes == {"SubscriptionFieldResolver", "NotASubscriptionField", "MissingSubscribeResolver"}
Codes == {"SdlRead", "SdlSyntax", "ConflictingSchemaSource", "Federation", "UnknownType",
          "FederationDisabled", "MissingLoader", "NotAnEntityType",
          "MissingEntityResolver", "InvalidSchema", "SchemaWiringFailed",
          "UnknownDirective"} \cup SubCodes
Stages == {"Loading", "IncompleteOn", "IncompleteOff", "IncompleteUnknown",
           "Plain", "Subgraph", "Linked", "Unlinked",
           "BuiltPlain", "RejectedPlain", "BuiltSubgraph", "RejectedSubgraph"}
Events == {"ParsedPlain", "ParsedSubgraph", "IncompleteOn", "IncompleteOff",
           "IncompleteUnknown", "PreTransformed", "TransformSucceeded", "TransformFailed",
           "SchemaBuilt", "SchemaRejected"}

\* decide_federation(mode, detection)
Decide(m, d) ==
    CASE m = "Enabled"                     -> "On"
      [] m = "Disabled"                    -> "Off"
      [] m = "Auto" /\ d = "Detected"      -> "On"
      [] m = "Auto" /\ d = "NotDetected"   -> "Off"
      [] m = "Auto" /\ d = "Unknown"       -> "Unknown"

\* transition(stage, event); "None" for pairs the build never sends.
Transition(s, e) ==
    CASE s = "Loading" /\ e = "ParsedPlain"            -> "Plain"
      [] s = "Loading" /\ e = "ParsedSubgraph"         -> "Subgraph"
      [] s = "Loading" /\ e = "IncompleteOn"           -> "IncompleteOn"
      [] s = "Loading" /\ e = "IncompleteOff"          -> "IncompleteOff"
      [] s = "Loading" /\ e = "IncompleteUnknown"      -> "IncompleteUnknown"
      [] s = "Loading" /\ e = "PreTransformed"         -> "Linked"
      [] s = "Subgraph" /\ e = "TransformSucceeded"    -> "Linked"
      [] s = "Subgraph" /\ e = "TransformFailed"       -> "Unlinked"
      [] s = "Plain" /\ e = "SchemaBuilt"              -> "BuiltPlain"
      [] s = "Plain" /\ e = "SchemaRejected"           -> "RejectedPlain"
      [] s = "Linked" /\ e = "SchemaBuilt"             -> "BuiltSubgraph"
      [] s = "Linked" /\ e = "SchemaRejected"          -> "RejectedSubgraph"
      [] OTHER                                         -> "None"

FederationOf(s) ==
    CASE s \in {"Loading", "IncompleteUnknown"}                     -> "Unknown"
      [] s \in {"IncompleteOff", "Plain", "BuiltPlain", "RejectedPlain"} -> "Off"
      [] OTHER                                                       -> "On"
IndexComplete(s) == s \notin {"Loading", "IncompleteOn", "IncompleteOff", "IncompleteUnknown"}
EntitiesKnown(s) == s \in {"Linked", "BuiltSubgraph", "RejectedSubgraph"}
BuildsSchema(s) == s \in {"Plain", "Linked"}
DirectivesOf(s) ==
    CASE s \in {"BuiltPlain", "BuiltSubgraph"} -> "Schema"
      [] s \in {"Plain", "RejectedPlain"}      -> "Declared"
      [] OTHER                                 -> "Unknown"
Terminal == {"IncompleteOn", "IncompleteOff", "IncompleteUnknown", "Unlinked",
             "BuiltPlain", "RejectedPlain", "BuiltSubgraph", "RejectedSubgraph"}

VARIABLES inputKind, s1, s2, marker, mode, invalid, transformFails, bookResolver,
          entity, wiring, sub, schemaWire,
          phase, diags, heldSub, heldEntity, stage

inputs == <<inputKind, s1, s2, marker, mode, invalid, transformFails, bookResolver,
            entity, wiring, sub, schemaWire>>
vars == <<inputs, phase, diags, heldSub, heldEntity, stage>>

TypeOK ==
    /\ inputKind \in AllInputCases
    /\ s1 \in Loads /\ s2 \in Loads /\ marker \in Markers /\ mode \in Modes
    /\ invalid \in BOOLEAN /\ transformFails \in BOOLEAN /\ bookResolver \in BOOLEAN
    /\ entity \in Entities /\ wiring \in Wirings /\ sub \in AllSubCases
    /\ schemaWire \in AllSchemaWireCases
    /\ phase \in {"load", "transform", "verify", "build", "wireSchema", "wire", "done"}
    /\ diags \subseteq Codes
    /\ heldSub \in BOOLEAN /\ heldEntity \in BOOLEAN
    /\ stage \in Stages

AllParsed ==
    (inputKind = "sdl" /\ s1 = "ok" /\ s2 = "ok") \/ inputKind = "preTransformedOk"
TrulyFederated ==
    (inputKind = "sdl" /\ (mode = "Enabled" \/ (mode = "Auto" /\ marker /= "none")))
    \/ (inputKind /= "sdl" /\ mode /= "Disabled")
BookIsEntity == marker /= "none"

Init ==
    /\ inputKind \in InputCases
    /\ s1 \in (IF inputKind = "sdl" THEN Loads ELSE {"ok"})
    /\ s2 \in (IF inputKind = "sdl" THEN Loads ELSE {"ok"})
    /\ marker \in (IF inputKind = "sdl" THEN Markers ELSE {"link"})
    /\ mode \in (CASE inputKind = "preTransformedOk" -> {"Auto", "Enabled"}
                   [] inputKind = "preTransformedFedOff" -> {"Disabled"}
                   [] OTHER -> Modes)
    /\ invalid \in BOOLEAN
    /\ transformFails \in (IF inputKind = "sdl" THEN BOOLEAN ELSE {FALSE})
    /\ bookResolver \in BOOLEAN
    /\ entity \in EntityCases /\ wiring \in WiringCases /\ sub \in SubCases
    /\ schemaWire \in SchemaWireCases
    /\ phase = "load" /\ diags = {} /\ heldSub = FALSE /\ heldEntity = FALSE /\ stage = "Loading"

\* Every marker is detected under any link-directive name (sdl.rs
\* is_federation_link); only what parsed is seen.
Detection ==
    IF s2 = "ok" /\ marker /= "none" THEN "Detected"
    ELSE IF AllParsed THEN "NotDetected" ELSE "Unknown"

Load ==
    /\ phase = "load"
    /\ CASE inputKind = "sdl" ->
            /\ diags' = (IF s1 = "unreadable" \/ s2 = "unreadable" THEN {"SdlRead"} ELSE {})
                        \cup (IF s1 = "broken" \/ s2 = "broken" THEN {"SdlSyntax"} ELSE {})
            /\ LET f == Decide(mode, Detection)
                   e == IF AllParsed
                          THEN (IF f = "On" THEN "ParsedSubgraph" ELSE "ParsedPlain")
                          ELSE CASE f = "On" -> "IncompleteOn"
                                 [] f = "Off" -> "IncompleteOff"
                                 [] OTHER -> "IncompleteUnknown"
               IN stage' = Transition(stage, e)
         [] inputKind = "preTransformedOk" ->
            /\ diags' = {}
            /\ stage' = Transition(stage, "PreTransformed")
         [] inputKind = "preTransformedConflict" ->
            /\ diags' = {"ConflictingSchemaSource"}
                        \cup (IF mode = "Disabled" THEN {"FederationDisabled"} ELSE {})
            /\ stage' = Transition(stage, IF mode = "Disabled" THEN "IncompleteOff" ELSE "IncompleteOn")
         [] inputKind = "preTransformedFedOff" ->
            /\ diags' = {"FederationDisabled"}
            /\ stage' = Transition(stage, "IncompleteOff")
    /\ phase' = "transform"
    /\ UNCHANGED <<inputs, heldSub, heldEntity>>

Transform ==
    /\ phase = "transform"
    /\ IF stage = "Subgraph"
         THEN /\ stage' = Transition(stage, IF transformFails THEN "TransformFailed"
                                                       ELSE "TransformSucceeded")
              /\ diags' = diags \cup (IF transformFails THEN {"Federation"} ELSE {})
         ELSE UNCHANGED <<stage, diags>>
    /\ phase' = "verify"
    /\ UNCHANGED <<inputs, heldSub, heldEntity>>

Verify ==
    /\ phase = "verify"
    /\ LET known == IndexComplete(stage)
           off == FederationOf(stage) = "Off"
           defer == schemaWire /= "none"
           unknownBook == known /\ bookResolver /\ s2 /= "ok"
           fedOff == off /\ entity /= "none"
           wrongLoader == ~off /\ entity = "namedWrongType"
           notEntity == EntitiesKnown(stage) /\ entity /= "none" /\ ~BookIsEntity
           missingEntity == EntitiesKnown(stage) /\ entity = "none" /\ BookIsEntity
           missingSub == known /\ sub \in {"missing", "resolverOnRoot", "eventOnly"}
       IN /\ diags' = diags
               \cup (IF unknownBook THEN {"UnknownType"} ELSE {})
               \cup (IF fedOff THEN {"FederationDisabled"} ELSE {})
               \cup (IF wrongLoader THEN {"MissingLoader"} ELSE {})
               \cup (IF notEntity THEN {"NotAnEntityType"} ELSE {})
               \cup (IF missingEntity /\ ~defer THEN {"MissingEntityResolver"} ELSE {})
               \cup (IF known /\ sub = "resolverOnRoot" THEN {"SubscriptionFieldResolver"} ELSE {})
               \cup (IF known /\ sub = "outside" THEN {"NotASubscriptionField"} ELSE {})
               \cup (IF missingSub /\ ~defer THEN {"MissingSubscribeResolver"} ELSE {})
          /\ heldEntity' = (missingEntity /\ defer)
          /\ heldSub' = (missingSub /\ defer)
    /\ phase' = "build"
    /\ UNCHANGED <<inputs, stage>>

SchemaInvalid == invalid \/ s2 /= "ok"
Build ==
    /\ phase = "build"
    /\ IF BuildsSchema(stage)
         THEN /\ stage' = Transition(stage, IF SchemaInvalid THEN "SchemaRejected" ELSE "SchemaBuilt")
              /\ diags' = diags \cup (IF SchemaInvalid THEN {"InvalidSchema"} ELSE {})
         ELSE UNCHANGED <<stage, diags>>
    /\ phase' = "wireSchema"
    /\ UNCHANGED <<inputs, heldSub, heldEntity>>

\* Step 4a (`apply_schema_wirers`) + Step 4b (`report_held`).
\* Runs only when the executable schema was built; without a built schema
\* `wire_schema` does not run and held diagnostics are dropped.
WireSchema ==
    /\ phase = "wireSchema"
    /\ IF stage \in {"BuiltPlain", "BuiltSubgraph"}
         THEN LET fills == schemaWire = "fillsMissing"
                  wireDiags ==
                      (IF schemaWire = "invalidCoord" THEN {"UnknownType"} ELSE {})
                      \cup (IF schemaWire = "fails" THEN {"SchemaWiringFailed"} ELSE {})
                  keptEntity == IF heldEntity /\ ~fills THEN {"MissingEntityResolver"} ELSE {}
                  keptSub == IF heldSub /\ ~(fills /\ sub \in {"missing", "eventOnly"})
                             THEN {"MissingSubscribeResolver"} ELSE {}
              IN diags' = diags \cup wireDiags \cup keptEntity \cup keptSub
         ELSE UNCHANGED diags
    /\ heldSub' = FALSE /\ heldEntity' = FALSE
    /\ phase' = "wire"
    /\ UNCHANGED <<inputs, stage>>

Wire ==
    /\ phase = "wire"
    /\ LET k == DirectivesOf(stage)
           declared == (wiring = "declared" /\ s2 = "ok")
                       \/ (wiring \in {"builtin", "incrementalOn"} /\ k \in {"Schema", "Declared"})
       IN diags' = diags \cup (IF k /= "Unknown" /\ wiring /= "none" /\ ~declared
                                 THEN {"UnknownDirective"} ELSE {})
    /\ phase' = "done"
    /\ UNCHANGED <<inputs, heldSub, heldEntity, stage>>

Done == phase = "done"
Ok == Done /\ diags = {}
Terminated == Done /\ UNCHANGED vars

Next == Load \/ Transform \/ Verify \/ Build \/ WireSchema \/ Wire \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Load \/ Transform \/ Verify \/ Build \/ WireSchema \/ Wire)

-----------------------------------------------------------------------------
SchemaIndependent ==
    {"SdlRead", "SdlSyntax", "ConflictingSchemaSource", "MissingLoader"}
    \cup (IF mode = "Disabled" THEN {"FederationDisabled"} ELSE {})

\* Every step is a defined transition (the code's `advance` would panic).
NoUndefinedTransition == stage /= "None"
\* A finished build is in a terminal stage; a successful one is built.
DoneIsTerminal == Done => stage \in Terminal
OkMeansBuilt == Ok => stage \in {"BuiltPlain", "BuiltSubgraph"}
NoNoiseOnIncompleteSdl == (Done /\ ~AllParsed) => diags \subseteq SchemaIndependent
FederationDisabledIsTrue == "FederationDisabled" \in diags => ~TrulyFederated
WiringIsUndeclared == wiring \in {"undeclared", "incrementalOff"}
UnknownDirectiveIsTrue == "UnknownDirective" \in diags => WiringIsUndeclared
ServesWhatTheSdlIs == Ok => ((stage = "BuiltSubgraph") <=> TrulyFederated)
EntityLoaderVerified == Ok => entity /= "namedWrongType"
\* A complete SDL still gets every check. An undeclared wiring is only left
\* unreported when a subgraph failed to build (its linked directives are
\* unknown; the build fails anyway).
UndeclaredWiringReported ==
    (Done /\ AllParsed /\ WiringIsUndeclared /\ stage /= "RejectedSubgraph" /\ stage /= "Unlinked")
        => "UnknownDirective" \in diags
SchemaErrorsReported ==
    (Done /\ AllParsed /\ invalid /\ stage /= "Unlinked") => "InvalidSchema" \in diags
\* Entity registrations are checked against the entities when the
\* federation metadata is known.
EntitiesChecked ==
    (Done /\ EntitiesKnown(stage) /\ entity /= "none" /\ ~BookIsEntity) => "NotAnEntityType" \in diags

\* A complete SDL gets the subscription checks (except when `wire_schema`
\* supplied the missing subscribe resolver, or the schema failed to build
\* while missing diagnostics were held for `wire_schema`); a correct
\* registration gets none; a server that builds subscribes every root field.
SubscriptionMisuseReported ==
    (Done /\ AllParsed /\ sub /= "ok"
     /\ ~(schemaWire = "fillsMissing" /\ sub \in {"missing", "eventOnly"}
          /\ stage \in {"BuiltPlain", "BuiltSubgraph"})
     /\ ~(schemaWire /= "none" /\ sub \in {"missing", "eventOnly"}
          /\ stage \notin {"BuiltPlain", "BuiltSubgraph"}))
        => diags \cap SubCodes /= {}
SubscriptionOkIsQuiet == sub = "ok" => diags \cap SubCodes = {}
OkSubscribes ==
    Ok => (sub = "ok" \/ (schemaWire = "fillsMissing" /\ sub \in {"missing", "eventOnly"}))

\* PreTransformed & wire_schema invariants.
PreTransformedNeverUnlinked == (inputKind = "preTransformedOk") => stage /= "Unlinked"
ConflictIsIncomplete ==
    (inputKind \in {"preTransformedConflict", "preTransformedFedOff"} /\ Done)
        => (stage \in {"IncompleteOn", "IncompleteOff"} /\ ~Ok)
WireSchemaOnlyOnBuilt ==
    ("SchemaWiringFailed" \in diags) => stage \in {"BuiltPlain", "BuiltSubgraph"}
WireSchemaFillsMissingEntity ==
    (Done /\ schemaWire = "fillsMissing" /\ stage = "BuiltSubgraph"
     /\ entity = "none" /\ BookIsEntity)
        => "MissingEntityResolver" \notin diags
WireSchemaFillsMissingSub ==
    (Done /\ schemaWire = "fillsMissing" /\ stage \in {"BuiltPlain", "BuiltSubgraph"}
     /\ sub \in {"missing", "eventOnly"})
        => "MissingSubscribeResolver" \notin diags
WireSchemaInvalidCaught ==
    (Done /\ schemaWire = "invalidCoord" /\ stage \in {"BuiltPlain", "BuiltSubgraph"})
        => "UnknownType" \in diags
WireSchemaFailureCaught ==
    (Done /\ schemaWire = "fails" /\ stage \in {"BuiltPlain", "BuiltSubgraph"})
        => "SchemaWiringFailed" \in diags

Finishes == <>Done

ProbeBuiltSubgraph == ~(Ok /\ stage = "BuiltSubgraph")
ProbeBuiltRenamedLink == ~(Ok /\ stage = "BuiltSubgraph" /\ marker = "renamedLink" /\ mode = "Auto")
ProbeBuiltPlain == ~(Ok /\ stage = "BuiltPlain")
ProbeRejectedPlain == ~(Done /\ stage = "RejectedPlain")
ProbeRejectedSubgraph == ~(Done /\ stage = "RejectedSubgraph")
ProbeUnlinked == ~(Done /\ stage = "Unlinked")
ProbeIncompleteOn == ~(Done /\ stage = "IncompleteOn")
ProbeIncompleteOff == ~(Done /\ stage = "IncompleteOff")
ProbeIncompleteUnknown == ~(Done /\ stage = "IncompleteUnknown")
ProbeWrongLoaderCaught == ~(Done /\ "MissingLoader" \in diags)
ProbeSubscriptionCheckedOnRejected == ~(Done /\ stage = "RejectedPlain" /\ "SubscriptionFieldResolver" \in diags)
ProbeSubscriptionQuietOnIncomplete == ~(Done /\ ~AllParsed /\ sub = "resolverOnRoot")
ProbeBuiltinWiringOnRejected == ~(Done /\ stage = "RejectedPlain" /\ wiring = "builtin")
ProbeIncrementalWiringOnRejected == ~(Done /\ stage = "RejectedPlain" /\ wiring = "incrementalOn")
ProbeIncrementalOffRejected == ~(Done /\ stage = "RejectedPlain" /\ wiring = "incrementalOff" /\ "UnknownDirective" \in diags)
ProbePreTransformedBuilt == ~(Ok /\ inputKind = "preTransformedOk" /\ stage = "BuiltSubgraph")
ProbePreTransformedConflict == ~(Done /\ inputKind = "preTransformedConflict" /\ "ConflictingSchemaSource" \in diags)
ProbePreTransformedFedOff == ~(Done /\ inputKind = "preTransformedFedOff" /\ "FederationDisabled" \in diags)
ProbeWireSchemaFillsMissing == ~(Ok /\ schemaWire = "fillsMissing" /\ entity = "none" /\ sub = "missing" /\ stage = "BuiltSubgraph")
ProbeWireSchemaFillsEventOnly == ~(Ok /\ schemaWire = "fillsMissing" /\ sub = "eventOnly")
ProbeWireSchemaInvalid == ~(Done /\ schemaWire = "invalidCoord" /\ "UnknownType" \in diags)
ProbeWireSchemaFails == ~(Done /\ schemaWire = "fails" /\ "SchemaWiringFailed" \in diags)
ProbeWireSchemaSkippedOnRejected == ~(Done /\ schemaWire = "fails" /\ stage = "RejectedPlain" /\ "SchemaWiringFailed" \notin diags)
=============================================================================
