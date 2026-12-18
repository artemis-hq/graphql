----------------------- MODULE InputObjectDefaultsAsIs ----------------------
\* As-is model of `#[derive(InputObject)]` per-field defaulting and `skip`
\* validation (`crates/artemis-macros-impl/src/derive/input_object.rs:148-275,
\* 354-444`) after PRs #148/#160.
\*
\* Captures the regression from `ObjectAttrs.tla` (`ArgDefault`):
\*   - Two independent slots (`default: DefaultKind` and `default_sdl: Option`)
\*     with no mutual-exclusion guard, allowing both `default = <expr>` +
\*     `default_sdl = "..."` and `default` + `default_sdl = "..."`.
\*   - Runtime `FromValue` reads `f.default` while `GraphQLType::register`
\*     prefers `f.default_sdl`, causing runtime and SDL defaults to diverge.
\*   - `skip` + `default` reports its error on `span` (field ident or `name`
\*     literal span) instead of the `default` attribute key span.
EXTENDS FiniteSets

DefaultKinds == {"none", "trait", "expr"}

VARIABLES
    defaultKind, hasDefaultSdl, skip, hasNameOverride,
    err, runtimeDefault, sdlDefault, defaultErrSpan

vars == <<
    defaultKind, hasDefaultSdl, skip, hasNameOverride,
    err, runtimeDefault, sdlDefault, defaultErrSpan
>>

\* input_object.rs:161-193: `default` only checks `default != None`;
\* `default_sdl` only checks `default_sdl.is_some()`. Neither checks the other.
\* input_object.rs:216-246: `skip` rejects default, default_sdl, name, unchecked, directives.
AsIsErr ==
    skip /\ (defaultKind # "none" \/ hasDefaultSdl \/ hasNameOverride)

\* input_object.rs:350-388: `FromValue` uses `Default::default()` when `skip`,
\* `input_field_or_else` for `Trait`/`Expr`, and `input_field` otherwise.
AsIsRuntimeDefault ==
    IF skip THEN "trait"
    ELSE defaultKind

\* input_object.rs:425-440: `GraphQLType::register` prioritizes `default_sdl`
\* and silently drops `DefaultKind::Expr` when both are set.
AsIsSdlDefault ==
    IF skip THEN "none"
    ELSE IF hasDefaultSdl THEN "sdl"
    ELSE IF defaultKind = "expr" THEN "expr"
    ELSE "none"

\* input_object.rs:209-222: `skip` + `default` errors on `span` (which is the
\* `name = "..."` literal span if present, else `ident.span()`), NOT on the
\* `default` attribute key span.
AsIsDefaultErrSpan ==
    IF ~(skip /\ defaultKind # "none") THEN "none"
    ELSE IF hasNameOverride THEN "name_lit"
    ELSE "field_ident"

Init ==
    /\ defaultKind \in DefaultKinds
    /\ hasDefaultSdl \in BOOLEAN
    /\ skip \in BOOLEAN
    /\ hasNameOverride \in BOOLEAN
    /\ err = AsIsErr
    /\ runtimeDefault = AsIsRuntimeDefault
    /\ sdlDefault = AsIsSdlDefault
    /\ defaultErrSpan = AsIsDefaultErrSpan

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ defaultKind \in DefaultKinds
    /\ runtimeDefault \in {"none", "trait", "expr"}
    /\ sdlDefault \in {"none", "expr", "sdl"}
    /\ defaultErrSpan \in {"none", "default_key", "field_ident", "name_lit"}

\* Intended rules (all violated by the as-is code!):
DefaultAndDefaultSdlMutuallyExclusive ==
    (defaultKind # "none" /\ hasDefaultSdl) => err

RuntimeAndSdlDefaultsAgree ==
    (~err /\ ~skip) =>
        (/\ (runtimeDefault = "expr" => sdlDefault = "expr")
         /\ (sdlDefault = "sdl" => runtimeDefault = "none"))

SkipDefaultSpanOnKey ==
    (skip /\ defaultKind # "none") => defaultErrSpan = "default_key"

\* Reachability probes (all must be REACHABLE):
ProbeCleanNone == ~(~err /\ ~skip /\ defaultKind = "none" /\ ~hasDefaultSdl)
ProbeCleanTrait == ~(~err /\ ~skip /\ defaultKind = "trait" /\ ~hasDefaultSdl)
ProbeCleanExpr == ~(~err /\ ~skip /\ defaultKind = "expr" /\ ~hasDefaultSdl)
ProbeCleanSdl == ~(~err /\ ~skip /\ defaultKind = "none" /\ hasDefaultSdl)
ProbeCleanSkip == ~(~err /\ skip)
=============================================================================
