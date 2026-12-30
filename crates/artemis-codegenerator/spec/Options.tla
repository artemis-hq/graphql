---------------------------- MODULE Options ------------------------------
\* What the generator does with each `Config` option, per kind of type it
\* names (src/plan/ `validate_config`, `check_attribute_targets`,
\* `check_field_type_targets`, `build`; src/config.rs), plus the explicit
\* `Generator` output-target state machine (src/generator.rs `OutputTarget`,
\* `OutputTargetEvent`, `OutputTarget::transition`). Covered by
\* `tests/suite/implicit_states.rs` (`config_options_reject_invalid_targets`,
\* `config_options_later_replaces_earlier`,
\* `output_target_conflict_is_order_independent_and_absorbing`) and
\* `generator::tests::repeated_out_file_replaces_earlier_target`.
\*
\* Field modes (`resolver`, `resolver_async`, `property`) per field are the
\* Classification model; here `resolver` stands for "an option on a field
\* of this type".
\*
\* Section 1 (`option \in ConfigOptions`): one static row per option and target:
\*   missing         a name the schema does not have
\*   builtin         a built-in scalar (`Int`)
\*   scalar          a custom scalar (mapped with Config::scalar)
\*   enum, input, interface, union, object
\*   mappedInput     an input object mapped with Config::map_type
\*   mapped          an object type mapped with Config::map_type (property field)
\*   mappedResolved  an object type mapped with Config::map_type (resolved field)
\*   rootBare        the query root, all of whose fields are methods (no struct)
\*   rootStruct      a root type with a generated struct (e.g. referenced as a field type)
\*   subscription    the subscription root
\* plus:
\*   twice           whether the same option/key is given twice (for
\*                   `extra_field`, `field_type`, `arg_type`)
\*   propertyArg     for `arg_type`, whether the target field with arguments is
\*                   served by the default property resolver (`Config::property`)
\*
\* The outcome: "error" (reported), "effect" (the output changes as the
\* option says), "ignored" (accepted, output unchanged) or "both" (the
\* option given twice is emitted twice).
\*
\* Section 2 (`option = "output_target"`): bounded multi-step exploration
\* (up to `MaxSteps = 3` builder calls) of `OutputTarget::transition` for
\* `Generator::out_file` (`f1`, `f2`) and `Generator::write_to` (`p1`, `p2`)
\* in every order, including repeated calls and calls after entering `Both`.

EXTENDS Naturals

ConfigOptions == {"scalar", "map_type", "rename_type", "resolver", "extra_field",
                  "type_attribute", "subscription_event", "list_stream", "field_type",
                  "arg_type"}
Options == ConfigOptions \cup {"output_target"}
Targets == {"missing", "builtin", "scalar", "enum", "input", "mappedInput", "interface",
            "union", "object", "mapped", "mappedResolved", "rootBare", "rootStruct",
            "subscription"}
Objects == {"object", "mapped", "mappedResolved", "rootBare", "rootStruct", "subscription"}
MappedObjects == {"mapped", "mappedResolved"}

OutputTargets == {"Default", "OutFile", "WriteTo", "Both"}
OutFiles == {"f1", "f2"}
WritePaths == {"p1", "p2"}
MaxSteps == 3

VARIABLES
    \* Section 1 (`Config` options)
    option, target, twice, propertyArg, outcome,
    \* Section 2 (`Generator` `OutputTarget` state machine + history ghost vars)
    outTarget, outVal, seenOutFile, seenWriteTo, firstCall, lastVal, steps

vars == <<option, target, twice, propertyArg, outcome,
          outTarget, outVal, seenOutFile, seenWriteTo, firstCall, lastVal, steps>>

ConfigOutcome ==
    CASE target = "missing" -> "error"
      [] option = "scalar" -> IF target \in {"builtin", "scalar"} THEN "effect" ELSE "error"
      [] option = "map_type" -> IF target \in {"builtin", "scalar"} THEN "error" ELSE "effect"
      [] option = "rename_type" -> IF target = "builtin" THEN "error" ELSE "effect"
      [] option = "resolver" -> IF target \in Objects THEN "effect" ELSE "error"
      \* config.rs `extra_field`: the same (type, name) replaces the earlier
      [] option = "extra_field" ->
            IF target \in Objects \ MappedObjects THEN "effect" ELSE "error"
      \* `check_attribute_targets`: a type attribute needs a generated item to go on
      [] option = "type_attribute" ->
            IF target \in {"enum", "input", "interface", "union", "object", "rootStruct"}
            THEN "effect" ELSE "error"
      \* `validate_config`: a per-event step belongs to a subscription root field
      [] option = "subscription_event" -> IF target = "subscription" THEN "effect" ELSE "error"
      \* `validate_config`: a list stream is a list field of an object type
      \* other than the subscription root (the field's shape is the
      \* Classification model; here the field is a list)
      [] option = "list_stream" -> IF target \in Objects \ {"subscription"} THEN "effect" ELSE "error"
      \* `validate_config` + `check_field_type_targets`: applies to unmapped
      \* input-object fields, non-mapped object fields, roots, and mapped-object
      \* resolver/entity-key fields; rejected on mapped input objects and mapped
      \* object property fields.
      [] option = "field_type" ->
            IF target \in {"input", "object", "mappedResolved", "rootBare", "rootStruct", "subscription"}
            THEN "effect" ELSE "error"
      \* `validate_config`: applies to arguments of object resolver methods;
      \* rejected on non-objects and on fields served by the default property
      \* resolver (`Config::property` or `@external`).
      [] option = "arg_type" ->
            IF target \in Objects /\ ~propertyArg THEN "effect" ELSE "error"

InitConfig ==
    /\ option \in ConfigOptions
    /\ target \in Targets
    /\ twice \in BOOLEAN
    /\ propertyArg \in BOOLEAN
    /\ twice => option \in {"extra_field", "field_type", "arg_type"}
    /\ propertyArg => (option = "arg_type" /\ target \in {"object", "mapped", "mappedResolved"})
    /\ outcome = ConfigOutcome
    /\ outTarget = "Default"
    /\ outVal = "none"
    /\ seenOutFile = FALSE
    /\ seenWriteTo = FALSE
    /\ firstCall = "none"
    /\ lastVal = "none"
    /\ steps = 0

InitOutputTarget ==
    /\ option = "output_target"
    /\ target = "none"
    /\ twice = FALSE
    /\ propertyArg = FALSE
    /\ outcome = "effect"
    /\ outTarget = "Default"
    /\ outVal = "none"
    /\ seenOutFile = FALSE
    /\ seenWriteTo = FALSE
    /\ firstCall = "none"
    /\ lastVal = "none"
    /\ steps = 0

Init == InitConfig \/ InitOutputTarget

\* `OutputTarget::transition(self, OutputTargetEvent::SetOutFile(f))`
SetOutFile(f) ==
    /\ option = "output_target"
    /\ steps < MaxSteps
    /\ CASE outTarget = "Default" ->
                /\ outTarget' = "OutFile"
                /\ outVal' = f
                /\ outcome' = "effect"
         [] outTarget = "OutFile" ->
                /\ outTarget' = "OutFile"
                /\ outVal' = f
                /\ outcome' = "effect"
         [] outTarget = "WriteTo" ->
                /\ outTarget' = "Both"
                /\ outVal' = "none"
                /\ outcome' = "error"
         [] outTarget = "Both" ->
                /\ outTarget' = "Both"
                /\ outVal' = "none"
                /\ outcome' = "error"
    /\ seenOutFile' = TRUE
    /\ seenWriteTo' = seenWriteTo
    /\ firstCall' = IF firstCall = "none" THEN "out_file" ELSE firstCall
    /\ lastVal' = f
    /\ steps' = steps + 1
    /\ UNCHANGED <<option, target, twice, propertyArg>>

\* `OutputTarget::transition(self, OutputTargetEvent::SetWriteTo(p))`
SetWriteTo(p) ==
    /\ option = "output_target"
    /\ steps < MaxSteps
    /\ CASE outTarget = "Default" ->
                /\ outTarget' = "WriteTo"
                /\ outVal' = p
                /\ outcome' = "effect"
         [] outTarget = "WriteTo" ->
                /\ outTarget' = "WriteTo"
                /\ outVal' = p
                /\ outcome' = "effect"
         [] outTarget = "OutFile" ->
                /\ outTarget' = "Both"
                /\ outVal' = "none"
                /\ outcome' = "error"
         [] outTarget = "Both" ->
                /\ outTarget' = "Both"
                /\ outVal' = "none"
                /\ outcome' = "error"
    /\ seenOutFile' = seenOutFile
    /\ seenWriteTo' = TRUE
    /\ firstCall' = IF firstCall = "none" THEN "write_to" ELSE firstCall
    /\ lastVal' = p
    /\ steps' = steps + 1
    /\ UNCHANGED <<option, target, twice, propertyArg>>

Terminated ==
    /\ (option \in ConfigOptions \/ steps = MaxSteps)
    /\ UNCHANGED vars

Next ==
    \/ (\E f \in OutFiles : SetOutFile(f))
    \/ (\E p \in WritePaths : SetWriteTo(p))
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ option \in Options
    /\ target \in Targets \cup {"none"}
    /\ twice \in BOOLEAN
    /\ propertyArg \in BOOLEAN
    /\ outcome \in {"effect", "error", "ignored", "both"}
    /\ outTarget \in OutputTargets
    /\ outVal \in OutFiles \cup WritePaths \cup {"none"}
    /\ seenOutFile \in BOOLEAN
    /\ seenWriteTo \in BOOLEAN
    /\ firstCall \in {"none", "out_file", "write_to"}
    /\ lastVal \in OutFiles \cup WritePaths \cup {"none"}
    /\ steps \in 0..MaxSteps

\* Every option is applied or reported: none is accepted and dropped.
NoOptionIgnored == outcome # "ignored"
\* A setting given twice: the later replaces the earlier, as for every
\* other option (config.rs).
LaterReplacesEarlier == outcome # "both"

\* `OutputTarget` agrees with the call history in every order:
\* calling both `out_file` and `write_to` in either order (even followed by
\* more calls) always results in `Both`; calling only one stays in that
\* single-target state.
OutputTargetMatchesHistory ==
    option = "output_target" =>
        /\ (outTarget = "Default") <=> (~seenOutFile /\ ~seenWriteTo)
        /\ (outTarget = "OutFile") <=> (seenOutFile /\ ~seenWriteTo)
        /\ (outTarget = "WriteTo") <=> (~seenOutFile /\ seenWriteTo)
        /\ (outTarget = "Both") <=> (seenOutFile /\ seenWriteTo)

\* Repeated `out_file` or repeated `write_to` replaces the earlier target.
OutputTargetLaterReplacesEarlier ==
    (option = "output_target" /\ outTarget \in {"OutFile", "WriteTo"}) => outVal = lastVal

\* `OutputTarget::resolve`: `Both` is rejected with a configuration error; all non-conflicting states succeed.
OutputTargetOutcomeConsistent ==
    option = "output_target" => ((outTarget = "Both") <=> (outcome = "error"))

\* Once in `Both`, no subsequent `out_file` or `write_to` call can clear the conflict.
OutputTargetBothIsAbsorbing ==
    [][(option = "output_target" /\ outTarget = "Both") => outTarget' = "Both"]_vars

\* Reachability probes (ordered most-specific to least-specific; each MUST fail).
ProbeOutputTargetBothAfterThirdCall ==
    ~(option = "output_target" /\ outTarget = "Both" /\ steps = MaxSteps)
ProbeOutputTargetBothOutThenWrite ==
    ~(option = "output_target" /\ outTarget = "Both" /\ firstCall = "out_file")
ProbeOutputTargetBothWriteThenOut ==
    ~(option = "output_target" /\ outTarget = "Both" /\ firstCall = "write_to")
ProbeOutputTargetRepeatedOutFile ==
    ~(option = "output_target" /\ outTarget = "OutFile" /\ steps >= 2 /\ outVal = "f2")
ProbeOutputTargetRepeatedWriteTo ==
    ~(option = "output_target" /\ outTarget = "WriteTo" /\ steps >= 2 /\ outVal = "p2")
ProbeOutputTargetDefault ==
    ~(option = "output_target" /\ outTarget = "Default")
ProbeFieldTypeMappedError == ~(outcome = "error" /\ option = "field_type" /\ target = "mapped")
ProbeFieldTypeMappedInputError == ~(outcome = "error" /\ option = "field_type" /\ target = "mappedInput")
ProbeFieldTypeMappedResolved == ~(outcome = "effect" /\ option = "field_type" /\ target = "mappedResolved")
ProbeFieldTypeInput == ~(outcome = "effect" /\ option = "field_type" /\ target = "input")
ProbeArgTypePropertyError == ~(outcome = "error" /\ option = "arg_type" /\ propertyArg)
ProbeArgTypeMapped == ~(outcome = "effect" /\ option = "arg_type" /\ target = "mapped" /\ ~propertyArg)
ProbeListStreamSubscription == ~(outcome = "error" /\ option = "list_stream" /\ target = "subscription")
ProbeListStream == ~(outcome = "effect" /\ option = "list_stream" /\ target = "mapped")
ProbeEventStep == ~(outcome = "effect" /\ option = "subscription_event")
ProbeSubscription == ~(outcome = "effect" /\ target = "subscription")
ProbeEffect == ~(outcome = "effect" /\ option = "type_attribute")
ProbeError == outcome # "error"
=============================================================================
