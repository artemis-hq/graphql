-------------------------- MODULE SubgraphBuilder --------------------------
\* Model of SubgraphBuilder's explicit schema-source state machine
\* (`SchemaSource`, `transition_schema_source`, `SchemaSource::resolve`) in
\* `crates/artemis-federation/src/subgraph.rs`.
\*
\* The builder's schema-source state is one `SchemaSource` enum:
\*   Empty                     no SDL, AST, or pre-transformed subgraph added
\*   Raw(docs)                 >= 1 valid SDL/AST docs, 0 parse errors, 0 transformed
\*   ParseFailed(errs)         >= 1 parse errors from add_sdl, 0 transformed
\*   Transformed(t)            1 pre-transformed subgraph, 0 SDL/AST
\*   DuplicateTransformed      >= 2 add_transformed calls, 0 SDL/AST
\*   MixedWithSdl(errs)        1 add_transformed + >= 1 SDL/AST (0+ parse errors)
\*   DuplicateAndMixedWithSdl(errs)
\*                             >= 2 add_transformed + >= 1 SDL/AST (0+ parse errors)
\*
\* `parseErrs` counts failed `add_sdl` calls, not diagnostics: one failed call
\* carries one or more diagnostics, and Rust keeps or drops them together.
\*
\* Every input method (`add_sdl`, `add_ast`, `add_transformed`) advances the
\* state solely through `transition_schema_source` (= `Transition` below), and
\* `build()` resolves the final state through `SchemaSource::resolve` (= `Build`).
\* Pinned row-by-row to Rust by
\* `subgraph::tests::schema_source_transition_table_matches_spec`.
EXTENDS Naturals

CONSTANTS MaxCalls

States == {
    "Empty",
    "Raw",
    "ParseFailed",
    "Transformed",
    "DuplicateTransformed",
    "MixedWithSdl",
    "DuplicateAndMixedWithSdl"
}

Events == {"Document", "ParseErrors", "Transformed"}

\* transition_schema_source(state, event) in src/subgraph.rs
Transition(s, e) ==
    CASE s = "Empty" /\ e = "Document"                       -> "Raw"
      [] s = "Empty" /\ e = "ParseErrors"                    -> "ParseFailed"
      [] s = "Empty" /\ e = "Transformed"                    -> "Transformed"
      [] s = "Raw" /\ e = "Document"                         -> "Raw"
      [] s = "Raw" /\ e = "ParseErrors"                      -> "ParseFailed"
      [] s = "Raw" /\ e = "Transformed"                      -> "MixedWithSdl"
      [] s = "ParseFailed" /\ e = "Document"                 -> "ParseFailed"
      [] s = "ParseFailed" /\ e = "ParseErrors"              -> "ParseFailed"
      [] s = "ParseFailed" /\ e = "Transformed"              -> "MixedWithSdl"
      [] s = "Transformed" /\ e = "Document"                 -> "MixedWithSdl"
      [] s = "Transformed" /\ e = "ParseErrors"              -> "MixedWithSdl"
      [] s = "Transformed" /\ e = "Transformed"              -> "DuplicateTransformed"
      [] s = "DuplicateTransformed" /\ e = "Document"        -> "DuplicateAndMixedWithSdl"
      [] s = "DuplicateTransformed" /\ e = "ParseErrors"     -> "DuplicateAndMixedWithSdl"
      [] s = "DuplicateTransformed" /\ e = "Transformed"     -> "DuplicateTransformed"
      [] s = "MixedWithSdl" /\ e = "Document"                -> "MixedWithSdl"
      [] s = "MixedWithSdl" /\ e = "ParseErrors"             -> "MixedWithSdl"
      [] s = "MixedWithSdl" /\ e = "Transformed"             -> "DuplicateAndMixedWithSdl"
      [] s = "DuplicateAndMixedWithSdl" /\ e = "Document"    -> "DuplicateAndMixedWithSdl"
      [] s = "DuplicateAndMixedWithSdl" /\ e = "ParseErrors" -> "DuplicateAndMixedWithSdl"
      [] s = "DuplicateAndMixedWithSdl" /\ e = "Transformed" -> "DuplicateAndMixedWithSdl"

VARIABLES
    \* Real SchemaSource state and variant-owned payloads
    source, docCount, parseErrs, transformedTag,
    \* Model-only caller history & build outcome oracle
    calls, rawAdded, parseErrCount, transformedCount,
    built, outcome, emittedParseErrs, emittedMixedConflict, emittedDupConflict,
    servedTransformed

vars == <<source, docCount, parseErrs, transformedTag,
          calls, rawAdded, parseErrCount, transformedCount,
          built, outcome, emittedParseErrs, emittedMixedConflict,
          emittedDupConflict, servedTransformed>>

TypeOK ==
    /\ source \in States
    /\ docCount \in 0..MaxCalls
    /\ parseErrs \in 0..MaxCalls
    /\ transformedTag \in {"none", "t1"}
    /\ calls \in 0..MaxCalls
    /\ rawAdded \in BOOLEAN
    /\ parseErrCount \in 0..MaxCalls
    /\ transformedCount \in 0..MaxCalls
    /\ built \in BOOLEAN
    /\ outcome \in {"pending", "fromDocs", "fromTransformed", "parseErr",
                    "conflictDup", "conflictMixed", "conflictBoth"}
    /\ emittedParseErrs \in 0..MaxCalls
    /\ emittedMixedConflict \in BOOLEAN
    /\ emittedDupConflict \in BOOLEAN
    /\ servedTransformed \in {"none", "t1"}

Init ==
    /\ source = "Empty"
    /\ docCount = 0
    /\ parseErrs = 0
    /\ transformedTag = "none"
    /\ calls = 0
    /\ rawAdded = FALSE
    /\ parseErrCount = 0
    /\ transformedCount = 0
    /\ built = FALSE
    /\ outcome = "pending"
    /\ emittedParseErrs = 0
    /\ emittedMixedConflict = FALSE
    /\ emittedDupConflict = FALSE
    /\ servedTransformed = "none"

\* add_sdl (parse_sdl -> Ok) or add_ast
AddDocument ==
    /\ ~built
    /\ calls < MaxCalls
    /\ LET next == Transition(source, "Document")
       IN /\ source' = next
          /\ docCount' = IF next = "Raw" THEN docCount + 1 ELSE 0
          /\ parseErrs' = IF next \in {"ParseFailed", "MixedWithSdl", "DuplicateAndMixedWithSdl"}
                            THEN parseErrs ELSE 0
          /\ transformedTag' = "none"
    /\ rawAdded' = TRUE
    /\ calls' = calls + 1
    /\ UNCHANGED <<parseErrCount, transformedCount, built, outcome,
                   emittedParseErrs, emittedMixedConflict, emittedDupConflict,
                   servedTransformed>>

\* add_sdl (parse_sdl -> Err)
AddParseErrors ==
    /\ ~built
    /\ calls < MaxCalls
    /\ LET next == Transition(source, "ParseErrors")
       IN /\ source' = next
          /\ docCount' = 0
          /\ parseErrs' = parseErrs + 1
          /\ transformedTag' = "none"
    /\ rawAdded' = TRUE
    /\ parseErrCount' = parseErrCount + 1
    /\ calls' = calls + 1
    /\ UNCHANGED <<transformedCount, built, outcome,
                   emittedParseErrs, emittedMixedConflict, emittedDupConflict,
                   servedTransformed>>

\* add_transformed
AddTransformed ==
    /\ ~built
    /\ calls < MaxCalls
    /\ LET next == Transition(source, "Transformed")
       IN /\ source' = next
          /\ docCount' = 0
          /\ parseErrs' = IF next \in {"MixedWithSdl", "DuplicateAndMixedWithSdl"}
                            THEN parseErrs ELSE 0
          /\ transformedTag' = IF next = "Transformed" THEN "t1" ELSE "none"
    /\ transformedCount' = transformedCount + 1
    /\ calls' = calls + 1
    /\ UNCHANGED <<rawAdded, parseErrCount, built, outcome,
                   emittedParseErrs, emittedMixedConflict, emittedDupConflict,
                   servedTransformed>>

\* SchemaSource::resolve in SubgraphBuilder::build
Build ==
    /\ ~built
    /\ built' = TRUE
    /\ CASE source = "Empty" ->
            /\ outcome' = "fromDocs"
            /\ emittedParseErrs' = 0
            /\ emittedMixedConflict' = FALSE
            /\ emittedDupConflict' = FALSE
            /\ servedTransformed' = "none"
         [] source = "Raw" ->
            /\ outcome' = "fromDocs"
            /\ emittedParseErrs' = 0
            /\ emittedMixedConflict' = FALSE
            /\ emittedDupConflict' = FALSE
            /\ servedTransformed' = "none"
         [] source = "ParseFailed" ->
            /\ outcome' = "parseErr"
            /\ emittedParseErrs' = parseErrs
            /\ emittedMixedConflict' = FALSE
            /\ emittedDupConflict' = FALSE
            /\ servedTransformed' = "none"
         [] source = "Transformed" ->
            /\ outcome' = "fromTransformed"
            /\ emittedParseErrs' = 0
            /\ emittedMixedConflict' = FALSE
            /\ emittedDupConflict' = FALSE
            /\ servedTransformed' = transformedTag
         [] source = "DuplicateTransformed" ->
            /\ outcome' = "conflictDup"
            /\ emittedParseErrs' = 0
            /\ emittedMixedConflict' = FALSE
            /\ emittedDupConflict' = TRUE
            /\ servedTransformed' = "none"
         [] source = "MixedWithSdl" ->
            /\ outcome' = "conflictMixed"
            /\ emittedParseErrs' = parseErrs
            /\ emittedMixedConflict' = TRUE
            /\ emittedDupConflict' = FALSE
            /\ servedTransformed' = "none"
         [] source = "DuplicateAndMixedWithSdl" ->
            /\ outcome' = "conflictBoth"
            /\ emittedParseErrs' = parseErrs
            /\ emittedMixedConflict' = TRUE
            /\ emittedDupConflict' = TRUE
            /\ servedTransformed' = "none"
    /\ UNCHANGED <<source, docCount, parseErrs, transformedTag, calls,
                   rawAdded, parseErrCount, transformedCount>>

Terminated == built /\ UNCHANGED vars

Next == AddDocument \/ AddParseErrors \/ AddTransformed \/ Build \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Build)

-----------------------------------------------------------------------------
\* Structural invariants. Rust's enum rules out payloads on the wrong variant;
\* that `Raw` and `ParseFailed` are never empty comes from the transitions.

DocsOnlyInRaw == (docCount > 0) <=> (source = "Raw")

ParseErrorsOnlyInErrorStates ==
    /\ (source \in {"Empty", "Raw", "Transformed", "DuplicateTransformed"} => parseErrs = 0)
    /\ (source = "ParseFailed" => parseErrs > 0)

TransformedOnlyInTransformed ==
    (transformedTag = "t1") <=> (source = "Transformed")

\* Behavioral invariants.

\* While the source is Raw, every call so far added a document; none was lost.
AllDocsPreserved == (source = "Raw") => docCount = calls

DuplicateTransformedFails ==
    (built /\ transformedCount > 1) => outcome \notin {"fromDocs", "fromTransformed"}

DuplicateTransformedReported ==
    (built /\ transformedCount > 1) => emittedDupConflict

MixedSourceReported ==
    (built /\ rawAdded /\ transformedCount >= 1)
        => (emittedMixedConflict /\ outcome \notin {"fromDocs", "fromTransformed"})

AllParseErrorsPreserved ==
    (built /\ parseErrCount > 0)
        => (emittedParseErrs = parseErrCount /\ outcome \notin {"fromDocs", "fromTransformed"})

SingleTransformedSucceeds ==
    (built /\ transformedCount = 1 /\ ~rawAdded)
        => (outcome = "fromTransformed" /\ servedTransformed = "t1"
            /\ ~emittedMixedConflict /\ ~emittedDupConflict /\ emittedParseErrs = 0)

CleanRawSdlSucceeds ==
    (built /\ transformedCount = 0 /\ parseErrCount = 0)
        => (outcome = "fromDocs"
            /\ ~emittedMixedConflict /\ ~emittedDupConflict /\ emittedParseErrs = 0)

NoSpuriousConflictDiagnostics ==
    /\ (emittedMixedConflict => (rawAdded /\ transformedCount >= 1))
    /\ (emittedDupConflict => transformedCount > 1)
    /\ (emittedParseErrs <= parseErrCount)

Finishes == <>built

\* Probes (mutually exclusive, so their order does not matter; all must be
\* REACHABLE).
ProbeDuplicateAndMixedWithParseErr ==
    ~(built /\ source = "DuplicateAndMixedWithSdl" /\ emittedParseErrs > 0 /\ emittedDupConflict /\ emittedMixedConflict)
ProbeDuplicateAndMixedValidSdl ==
    ~(built /\ source = "DuplicateAndMixedWithSdl" /\ emittedParseErrs = 0 /\ emittedDupConflict /\ emittedMixedConflict)
ProbeDuplicateTransformedOnly ==
    ~(built /\ source = "DuplicateTransformed" /\ emittedDupConflict /\ ~emittedMixedConflict)
ProbeMixedWithParseErr ==
    ~(built /\ source = "MixedWithSdl" /\ emittedMixedConflict /\ emittedParseErrs > 0)
ProbeMixedWithValidSdl ==
    ~(built /\ source = "MixedWithSdl" /\ emittedMixedConflict /\ emittedParseErrs = 0)
ProbeSingleTransformed ==
    ~(built /\ source = "Transformed" /\ outcome = "fromTransformed" /\ servedTransformed = "t1")
ProbeParseErrorWithValidSdl ==
    ~(built /\ source = "ParseFailed" /\ outcome = "parseErr" /\ emittedParseErrs > 0 /\ emittedParseErrs < calls)
ProbeParseErrorOnly ==
    ~(built /\ source = "ParseFailed" /\ outcome = "parseErr" /\ emittedParseErrs > 0 /\ emittedParseErrs = calls)
ProbeRawSdlBuild ==
    ~(built /\ source = "Raw" /\ docCount > 0 /\ outcome = "fromDocs")
ProbeEmptyBuild ==
    ~(built /\ source = "Empty" /\ calls = 0 /\ outcome = "fromDocs")
=============================================================================
