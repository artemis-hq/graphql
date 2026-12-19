---------------------------- MODULE Options ------------------------------
\* What the generator does with each `Config` option, per kind of type it
\* names (src/plan.rs `validate_config`, `check_attribute_targets`,
\* `check_field_type_targets`, `build`; src/config.rs). Pinned by `tests/suite/implicit_states.rs`
\* `options_agree_with_the_model`, which renders every row with and without
\* the option and compares.
\* Field modes (`resolver`, `resolver_async`, `property`) per field are the
\* Classification model; here `resolver` stands for "an option on a field
\* of this type".
\*
\* One row per option and target:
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

Options == {"scalar", "map_type", "rename_type", "resolver", "extra_field", "type_attribute",
            "subscription_event", "list_stream", "field_type", "arg_type"}
Targets == {"missing", "builtin", "scalar", "enum", "input", "mappedInput", "interface",
            "union", "object", "mapped", "mappedResolved", "rootBare", "rootStruct",
            "subscription"}
Objects == {"object", "mapped", "mappedResolved", "rootBare", "rootStruct", "subscription"}
MappedObjects == {"mapped", "mappedResolved"}

VARIABLES option, target, twice, propertyArg, outcome
vars == <<option, target, twice, propertyArg, outcome>>

Outcome ==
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

Init ==
    /\ option \in Options /\ target \in Targets
    /\ twice \in BOOLEAN /\ propertyArg \in BOOLEAN
    /\ twice => option \in {"extra_field", "field_type", "arg_type"}
    /\ propertyArg => (option = "arg_type" /\ target \in {"object", "mapped", "mappedResolved"})
    /\ outcome = Outcome

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Every option is applied or reported: none is accepted and dropped.
NoOptionIgnored == outcome # "ignored"
\* A setting given twice: the later replaces the earlier, as for every
\* other option (config.rs).
LaterReplacesEarlier == outcome # "both"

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
