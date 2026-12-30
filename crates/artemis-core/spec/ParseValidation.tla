-------------------------- MODULE ParseValidation --------------------------
\* Explicit model of parse-chain validation attribution (`ParseResult`,
\* `ParseValidationState`, `ParseValidationPhase`, `ParseValidationEvent`,
\* `ParseValidationAction`, `parse_validation_transition`, `NextParse::run`,
\* and `run_parse_chain` in `src/instrumentation/`; `parse_request` and
\* `prepare_operation_parts` in `src/executor/mod.rs`).
\*
\* `ValidationTransition(p, ev)` is the exact 12-row transition table of
\* `parse_validation_transition` in `src/instrumentation/`, over every
\* `(ParseValidationPhase, ParseValidationEvent)` pair.
\*
\* The pre-fix model (git history) violated
\* `ErrorNeverLatchesValidated`, `UnvalidatedRunsCycleGuard`,
\* `UnvalidatedRunsBuiltInValidation`, `AttributedValidatorExact`, and
\* `ValidationHookDispatchExact`.
EXTENDS Integers, FiniteSets

Hooks == 0..2
NoHook == -1
HookOpt == Hooks \cup {NoHook}
Docs == {"docA", "docB"}
DocOpt == Docs \cup {"none"}

ValidationPhases == {"Unvalidated", "Validated", "Error"}
ValidationEvents == {
    "Unvalidated",
    "ValidatedSameDoc",
    "ValidatedNewDoc",
    "Error"
}

\* Exact mirror of `parse_validation_transition(phase, event)` in
\* src/instrumentation/.
ValidationTransition(p, ev) ==
    CASE p = "Unvalidated" /\ ev = "Unvalidated"
            -> <<"Unvalidated", "ClearToUnvalidated">>
      [] p = "Unvalidated" /\ ev = "ValidatedSameDoc"
            -> <<"Validated", "AttributeToHook">>
      [] p = "Unvalidated" /\ ev = "ValidatedNewDoc"
            -> <<"Validated", "AttributeToHook">>
      [] p = "Unvalidated" /\ ev = "Error"
            -> <<"Error", "ClearToError">>
      [] p = "Validated" /\ ev = "Unvalidated"
            -> <<"Unvalidated", "ClearToUnvalidated">>
      [] p = "Validated" /\ ev = "ValidatedSameDoc"
            -> <<"Validated", "PreserveAttribution">>
      [] p = "Validated" /\ ev = "ValidatedNewDoc"
            -> <<"Validated", "AttributeToHook">>
      [] p = "Validated" /\ ev = "Error"
            -> <<"Error", "ClearToError">>
      [] p = "Error" /\ ev = "Unvalidated"
            -> <<"Unvalidated", "ClearToUnvalidated">>
      [] p = "Error" /\ ev = "ValidatedSameDoc"
            -> <<"Validated", "AttributeToHook">>
      [] p = "Error" /\ ev = "ValidatedNewDoc"
            -> <<"Validated", "AttributeToHook">>
      [] p = "Error" /\ ev = "Error"
            -> <<"Error", "ClearToError">>

\* Mirror of `needs_cached_validate(i, ..., vb)`
\* for a hook `i` with VALIDATE phase and cacheability `isPerReq`.
NeedsCachedValidate(i, vb, isPerReq) ==
    /\ i # vb
    /\ (i < vb \/ isPerReq)

VARIABLES
    \* Execution phase of the parse -> prepare pipeline
    pc,               \* "down" | "up" | "prepare" | "done"
    \* Current hook index being entered ("down") or returned from ("up")
    cursor,           \* 0..3 (3 = default parser)
    \* Whether each hook delegated via `next.run(ctx)`
    delegated,        \* [Hooks -> BOOLEAN]
    \* Request's `validate: bool` flag
    validateFlag,     \* BOOLEAN
    \* Current `ParseResult` enum flowing upward:
    \* "none" | "Parsed" | "Validated" | "Errors".
    \* `Parsed` and `Validated` carry a document in `resDoc`; `Errors` carries
    \* no document, making `(Err, validated: true)` structurally unrepresentable.
    \* `resErrNonEmpty` tracks whether `Errors` carries >= 1 `GraphQLError`
    \* after `NextParse::run` normalizes empty `ParseResult::Errors(vec![])`.
    resKind,          \* "none" | "Parsed" | "Validated" | "Errors"
    resDoc,           \* DocOpt
    resErrNonEmpty,   \* BOOLEAN
    \* Explicit `ParseValidationState` representation:
    \* `valPhase = "Validated"` carries `(validatedBy, validatedDoc)`;
    \* `"Unvalidated"` and `"Error"` carry `(NoHook, "none")`.
    valPhase,         \* ValidationPhases
    validatedBy,      \* HookOpt
    validatedDoc,     \* DocOpt
    \* Ghost ground truth: which hook actually vouched for the current `resDoc`
    trueValidatedBy,  \* HookOpt
    trueDoc,          \* DocOpt
    \* Ghost flags for reachability probes
    sawDowngrade,     \* BOOLEAN
    sawReupgrade,     \* BOOLEAN
    sawErrRecover,    \* BOOLEAN
    sawEmptyErrNorm,  \* BOOLEAN
    \* Effects observed in `prepare_operation_parts`
    builtinRan,       \* BOOLEAN
    cycleGuardRan     \* BOOLEAN

vars == <<pc, cursor, delegated, validateFlag, resKind, resDoc, resErrNonEmpty,
          valPhase, validatedBy, validatedDoc, trueValidatedBy, trueDoc,
          sawDowngrade, sawReupgrade, sawErrRecover, sawEmptyErrNorm,
          builtinRan, cycleGuardRan>>

TypeOK ==
    /\ pc \in {"down", "up", "prepare", "done"}
    /\ cursor \in 0..3
    /\ delegated \in [Hooks -> BOOLEAN]
    /\ validateFlag \in BOOLEAN
    /\ resKind \in {"none", "Parsed", "Validated", "Errors"}
    /\ resDoc \in DocOpt
    /\ resErrNonEmpty \in BOOLEAN
    /\ valPhase \in ValidationPhases
    /\ validatedBy \in HookOpt
    /\ validatedDoc \in DocOpt
    /\ trueValidatedBy \in HookOpt
    /\ trueDoc \in DocOpt
    /\ sawDowngrade \in BOOLEAN
    /\ sawReupgrade \in BOOLEAN
    /\ sawErrRecover \in BOOLEAN
    /\ sawEmptyErrNorm \in BOOLEAN
    /\ builtinRan \in BOOLEAN
    /\ cycleGuardRan \in BOOLEAN

Init ==
    /\ pc = "down"
    /\ cursor = 0
    /\ delegated = [h \in Hooks |-> FALSE]
    /\ validateFlag \in BOOLEAN
    /\ resKind = "none"
    /\ resDoc = "none"
    /\ resErrNonEmpty = FALSE
    /\ valPhase = "Unvalidated"
    /\ validatedBy = NoHook
    /\ validatedDoc = "none"
    /\ trueValidatedBy = NoHook
    /\ trueDoc = "none"
    /\ sawDowngrade = FALSE
    /\ sawReupgrade = FALSE
    /\ sawErrRecover = FALSE
    /\ sawEmptyErrNorm = FALSE
    /\ builtinRan = FALSE
    /\ cycleGuardRan = FALSE

\* Exact mirror of `NextParse::run` + `ParseValidationState::on_hook_return`
\* in `src/instrumentation/`: normalize empty `ParseResult::Errors(vec![])`
\* via `ParseResult::normalize_empty_errors`, classify event, run
\* `ValidationTransition`, apply action.
ReturnFrame(idx, k, d, rawErrNonEmpty) ==
    LET ev ==
            IF k = "Errors" THEN "Error"
            ELSE IF k = "Parsed" THEN "Unvalidated"
            ELSE IF valPhase = "Validated" /\ validatedDoc = d THEN "ValidatedSameDoc"
            ELSE "ValidatedNewDoc"
        tr == ValidationTransition(valPhase, ev)
        nextP == tr[1]
        act == tr[2]
        \* `ParseResult::normalize_empty_errors`: inserts `"parse failed"` if
        \* `k = "Errors"` with an empty `Vec`.
        normErrNonEmpty == (k = "Errors")
    IN
    /\ resKind' = k
    /\ resDoc' = d
    /\ resErrNonEmpty' = normErrNonEmpty
    /\ valPhase' = nextP
    /\ CASE act = "ClearToUnvalidated" ->
                /\ validatedBy' = NoHook
                /\ validatedDoc' = "none"
         [] act = "ClearToError" ->
                /\ validatedBy' = NoHook
                /\ validatedDoc' = "none"
         [] act = "PreserveAttribution" ->
                /\ validatedBy' = validatedBy
                /\ validatedDoc' = validatedDoc
         [] act = "AttributeToHook" ->
                /\ validatedBy' = idx
                /\ validatedDoc' = d
    \* Ghost ground truth
    /\ IF k = "Validated" THEN
          IF trueValidatedBy # NoHook /\ trueDoc = d THEN
              /\ trueValidatedBy' = trueValidatedBy
              /\ trueDoc' = d
          ELSE
              /\ trueValidatedBy' = idx
              /\ trueDoc' = d
       ELSE
          /\ trueValidatedBy' = NoHook
          /\ trueDoc' = "none"
    \* Ghost probe markers
    /\ sawDowngrade' = (sawDowngrade \/ (valPhase = "Validated" /\ k = "Parsed"))
    /\ sawReupgrade' = (sawReupgrade \/ (sawDowngrade /\ valPhase = "Unvalidated" /\ k = "Validated"))
    /\ sawErrRecover' = (sawErrRecover \/ (valPhase = "Error" /\ k \in {"Parsed", "Validated"}))
    /\ sawEmptyErrNorm' = (sawEmptyErrNorm \/ (k = "Errors" /\ ~rawErrNonEmpty))
    /\ IF idx = 0 THEN
          /\ pc' = "prepare"
          /\ cursor' = 0
       ELSE
          /\ pc' = "up"
          /\ cursor' = idx - 1

\* Hook at `cursor` calls `next.run(ctx)`.
Delegate ==
    /\ pc = "down"
    /\ cursor \in Hooks
    /\ delegated' = [delegated EXCEPT ![cursor] = TRUE]
    /\ cursor' = cursor + 1
    /\ UNCHANGED <<pc, validateFlag, resKind, resDoc, resErrNonEmpty,
                   valPhase, validatedBy, validatedDoc, trueValidatedBy, trueDoc,
                   sawDowngrade, sawReupgrade, sawErrRecover, sawEmptyErrNorm,
                   builtinRan, cycleGuardRan>>

\* Default parser at `cursor = 3` (`ParseValidationState::on_default_parse`).
DefaultParseOk(d) ==
    LET tr == ValidationTransition(valPhase, "Unvalidated") IN
    /\ pc = "down"
    /\ cursor = 3
    /\ d \in Docs
    /\ pc' = "up"
    /\ cursor' = 2
    /\ resKind' = "Parsed"
    /\ resDoc' = d
    /\ resErrNonEmpty' = FALSE
    /\ valPhase' = tr[1]
    /\ validatedBy' = NoHook
    /\ validatedDoc' = "none"
    /\ UNCHANGED <<delegated, validateFlag, trueValidatedBy, trueDoc,
                   sawDowngrade, sawReupgrade, sawErrRecover, sawEmptyErrNorm,
                   builtinRan, cycleGuardRan>>

DefaultParseErr ==
    LET tr == ValidationTransition(valPhase, "Error") IN
    /\ pc = "down"
    /\ cursor = 3
    /\ pc' = "up"
    /\ cursor' = 2
    /\ resKind' = "Errors"
    /\ resDoc' = "none"
    /\ resErrNonEmpty' = TRUE
    /\ valPhase' = tr[1]
    /\ validatedBy' = NoHook
    /\ validatedDoc' = "none"
    /\ UNCHANGED <<delegated, validateFlag, trueValidatedBy, trueDoc,
                   sawDowngrade, sawReupgrade, sawErrRecover, sawEmptyErrNorm,
                   builtinRan, cycleGuardRan>>

\* Hook at `cursor` short-circuits without calling `next.run(ctx)`.
ShortCircuitParsed(d) ==
    /\ pc = "down"
    /\ cursor \in Hooks
    /\ d \in Docs
    /\ ReturnFrame(cursor, "Parsed", d, FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

ShortCircuitValidated(d) ==
    /\ pc = "down"
    /\ cursor \in Hooks
    /\ d \in Docs
    /\ ReturnFrame(cursor, "Validated", d, FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

ShortCircuitErr ==
    /\ pc = "down"
    /\ cursor \in Hooks
    /\ ReturnFrame(cursor, "Errors", "none", TRUE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

\* Hostile hook short-circuits with `ParseResult::Errors(vec![])`.
ShortCircuitEmptyErr ==
    /\ pc = "down"
    /\ cursor \in Hooks
    /\ ReturnFrame(cursor, "Errors", "none", FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

\* Delegating hook at `cursor` returns from `wrap_parse` after `next.run(ctx)`.
ReturnPassThrough ==
    /\ pc = "up"
    /\ cursor \in Hooks
    /\ delegated[cursor]
    /\ ReturnFrame(cursor, resKind, resDoc, resErrNonEmpty)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

ReturnParsed(d) ==
    /\ pc = "up"
    /\ cursor \in Hooks
    /\ delegated[cursor]
    /\ d \in Docs
    /\ ReturnFrame(cursor, "Parsed", d, FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

ReturnValidated(d) ==
    /\ pc = "up"
    /\ cursor \in Hooks
    /\ delegated[cursor]
    /\ d \in Docs
    /\ ReturnFrame(cursor, "Validated", d, FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

ReturnErr ==
    /\ pc = "up"
    /\ cursor \in Hooks
    /\ delegated[cursor]
    /\ ReturnFrame(cursor, "Errors", "none", TRUE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

\* Hostile delegating hook returns `ParseResult::Errors(vec![])`.
ReturnEmptyErr ==
    /\ pc = "up"
    /\ cursor \in Hooks
    /\ delegated[cursor]
    /\ ReturnFrame(cursor, "Errors", "none", FALSE)
    /\ UNCHANGED <<delegated, validateFlag, builtinRan, cycleGuardRan>>

\* `parse_request` + `prepare_operation_parts`.
Prepare ==
    /\ pc = "prepare"
    /\ pc' = "done"
    /\ IF resKind \in {"Parsed", "Validated"} THEN
          /\ builtinRan' = (validateFlag /\ validatedBy = NoHook)
          /\ cycleGuardRan' = (~validateFlag /\ validatedBy = NoHook)
       ELSE
          /\ builtinRan' = FALSE
          /\ cycleGuardRan' = FALSE
    /\ UNCHANGED <<cursor, delegated, validateFlag, resKind, resDoc, resErrNonEmpty,
                   valPhase, validatedBy, validatedDoc, trueValidatedBy, trueDoc,
                   sawDowngrade, sawReupgrade, sawErrRecover, sawEmptyErrNorm>>

Done ==
    /\ pc = "done"
    /\ UNCHANGED vars

Next ==
    \/ Delegate
    \/ \E d \in Docs : DefaultParseOk(d)
    \/ DefaultParseErr
    \/ \E d \in Docs : ShortCircuitParsed(d)
    \/ \E d \in Docs : ShortCircuitValidated(d)
    \/ ShortCircuitErr
    \/ ShortCircuitEmptyErr
    \/ ReturnPassThrough
    \/ \E d \in Docs : ReturnParsed(d)
    \/ \E d \in Docs : ReturnValidated(d)
    \/ ReturnErr
    \/ ReturnEmptyErr
    \/ Prepare
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants

\* 0a. Representation invariant: only `Validated` carries `(validatedBy, validatedDoc)`.
StateMatchesPhase ==
    /\ (valPhase = "Validated") <=> (validatedBy \in Hooks /\ validatedDoc \in Docs)
    /\ (valPhase \in {"Unvalidated", "Error"}) <=> (validatedBy = NoHook /\ validatedDoc = "none")

\* 0b. `ParseResult` enum invariant: only `Parsed`/`Validated` carry a document,
\*     and every `Errors` result leaving `NextParse::run` is non-empty.
ParseResultMatchesVariant ==
    /\ (resKind \in {"Parsed", "Validated"}) <=> (resDoc \in Docs)
    /\ (resKind \in {"none", "Errors"}) <=> (resDoc = "none")
    /\ (resKind = "Errors") <=> resErrNonEmpty

\* 1. At completion, `valPhase` and `validatedBy` agree unconditionally with `ParseResult`.
FinalFlagAgreesWithState ==
    pc \in {"prepare", "done"} =>
        /\ (resKind = "Validated" <=> (valPhase = "Validated" /\ validatedBy # NoHook))
        /\ (resKind = "Parsed" <=> (valPhase = "Unvalidated" /\ validatedBy = NoHook))
        /\ (resKind = "Errors" <=> (valPhase = "Error" /\ validatedBy = NoHook))

\* 2. An unvalidated document under `validate: true` MUST run built-in validation.
UnvalidatedRunsBuiltInValidation ==
    (pc = "done" /\ resKind = "Parsed" /\ validateFlag) => builtinRan

\* 3. An unvalidated document under `validate: false` MUST run the fragment-cycle guard.
UnvalidatedRunsCycleGuard ==
    (pc = "done" /\ resKind = "Parsed" /\ ~validateFlag) => cycleGuardRan

\* 4. Returning `Errors` must never leave `validatedBy` set (and `(Err, validated: true)`
\*    is structurally unrepresentable in the 3-variant `ParseResult` enum).
ErrorNeverLatchesValidated ==
    (pc \in {"up", "prepare", "done"} /\ resKind = "Errors") => (valPhase = "Error" /\ validatedBy = NoHook)

\* 4b. After `NextParse::run` normalization, an `Errors` result observed by
\*     `on_parse_end`, enclosing hooks, or `parse_request` is always non-empty.
ErrorResultAlwaysNonEmpty ==
    (pc \in {"up", "prepare", "done"} /\ resKind = "Errors") => resErrNonEmpty

\* 5. Attribution matches the exact hook that vouched for the final document.
AttributedValidatorExact ==
    (pc = "done" /\ resKind \in {"Parsed", "Validated"}) => (validatedBy = trueValidatedBy)

\* 6. When a hook supplied a validated document, its own `wrap_validate` is skipped,
\*    every outer hook runs, and every other `PerRequest` hook runs.
ValidationHookDispatchExact ==
    (pc = "done" /\ resKind = "Validated" /\ validateFlag) =>
        /\ validatedBy # NoHook
        /\ ~NeedsCachedValidate(trueValidatedBy, validatedBy, FALSE)
        /\ \A h \in Hooks : h < trueValidatedBy => NeedsCachedValidate(h, validatedBy, FALSE)
        /\ \A h \in Hooks : h # trueValidatedBy => NeedsCachedValidate(h, validatedBy, TRUE)

\* Reachability probes (each MUST be violated / REACHABLE).
ProbeValidatedPassThrough ==
    ~(pc = "done" /\ valPhase = "Validated" /\ validatedBy = 2 /\ delegated[0] /\ delegated[1])
ProbeUnvalidatedBuiltIn ==
    ~(pc = "done" /\ valPhase = "Unvalidated" /\ validateFlag /\ builtinRan)
ProbeUnvalidatedCycleGuard ==
    ~(pc = "done" /\ valPhase = "Unvalidated" /\ ~validateFlag /\ cycleGuardRan)
ProbeDowngradeValidated ==
    ~(pc = "done" /\ valPhase = "Unvalidated" /\ sawDowngrade /\ validateFlag /\ builtinRan)
ProbeDowngradeCycleGuard ==
    ~(pc = "done" /\ valPhase = "Unvalidated" /\ sawDowngrade /\ ~validateFlag /\ cycleGuardRan)
ProbeSwapDoc ==
    ~(pc = "done" /\ valPhase = "Validated" /\ delegated[0] /\ validatedBy = 0 /\ ~sawDowngrade)
ProbeThreeLayerReupgrade ==
    ~(pc = "done" /\ valPhase = "Validated" /\ sawReupgrade /\ validatedBy = 0)
ProbeErrorRecovered ==
    ~(pc = "done" /\ resKind \in {"Parsed", "Validated"} /\ sawErrRecover)
ProbeErrorTerminal ==
    ~(pc = "done" /\ valPhase = "Error")
ProbeEmptyErrorsNormalized ==
    ~(pc = "done" /\ resKind = "Errors" /\ sawEmptyErrNorm)
ProbeEmptyErrorsRecovered ==
    ~(pc = "done" /\ resKind \in {"Parsed", "Validated"} /\ sawEmptyErrNorm)
=============================================================================
