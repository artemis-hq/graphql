------------------------------ MODULE AttrArgs ------------------------------
\* Attribute-argument parsing (src/forms.rs, src/args.rs, src/derive/):
\* five decision tables over every argument list of a bounded alphabet,
\* one row per initial state.
\*
\* (1) `entity_fn` (`decide_entity_fn` in `src/forms.rs`): `#[entity(...)]` on
\*     a function/method: `T`, `T, batch` (or empty / `batch` with a default
\*     type); rejects `from_representation`, `loader`, `loader_name`, `key`.
\* (2) `entity_item` (`decide_entity_item` in `src/forms.rs`): declarative
\*     `#[entity(...)]` on an impl block or unit struct: `T, key = ..., loader = L`
\*     (optional `loader_name`) or `T, from_representation` (or without `T` when
\*     default_type is present); rejects `batch`.
\* (3) `entity_key` (`decide_entity_key` in `src/forms.rs`): `#[entity_key(...)]`
\*     on a function/method: `T, loader = L` (optional `loader_name`), or
\*     `loader = L` with a default type; rejects `batch` / `from_representation`
\*     as type names.
\* (4) Naming forms (`decide_stream` and `decide_naming` in `src/forms.rs`):
\*     `#[query]`/`#[mutation]`, `#[subscription]`, `#[resolver]` and parameter
\*     attributes `#[arg]`/`#[field]`/`#[loader]`/`#[parent]`.
\* (5) Derive options: an input field's `#[graphql(..)]` (`default`, `default = e`,
\*     `skip`, `name`) and two enum variants with one GraphQL name.
EXTENDS Integers, Sequences, FiniteSets

\* EntitySym: "T" (Ident), "batch" (Batch), "from_rep" (FromRepresentation), "other" (Other).
ESym == {"T", "batch", "from_rep", "other"}
ESeqs == {<<>>} \cup {<<a>> : a \in ESym} \cup {<<a, b>> : a, b \in ESym}
EKSeqs == {<<>>} \cup {<<a>> : a \in ESym} \cup {<<a, b>> : a, b \in ESym}

\* "query" stands for #[query] and #[mutation].
Markers == {"query", "subscription", "resolver", "helper"}
NSym == {"str", "T", "dot", "stream"}
NSeqs == {<<>>} \cup {<<a>> : a \in NSym} \cup {<<a, b>> : a, b \in NSym}

VARIABLES table, pos, loaderN, loaderNameN, keyN, dflt, marker, npos, nameN,
          entityFn, entityItem, entityKey, naming,
          defFlag, defExpr, skip, fieldNameN, collide, field

vars == <<table, pos, loaderN, loaderNameN, keyN, dflt, marker, npos, nameN,
          entityFn, entityItem, entityKey, naming,
          defFlag, defExpr, skip, fieldNameN, collide, field>>

InPos(x) == \E i \in 1..Len(pos) : pos[i] = x

EErr == [err |-> TRUE, ty |-> "none", mode |-> "none", nameUsed |-> FALSE]

\* (1) `decide_entity_fn` (src/forms.rs:239-270) + Args::check (max 2 positional, no dup keys)
EntityFnOutcome ==
    IF Len(pos) > 2 \/ loaderN > 1 \/ loaderNameN > 1 \/ keyN > 1 THEN EErr
    ELSE IF InPos("from_rep") \/ loaderN > 0 \/ loaderNameN > 0 \/ keyN > 0 THEN EErr
    ELSE LET form ==
            IF pos = <<>> THEN [ok |-> TRUE, ty |-> "none", batch |-> FALSE]
            ELSE IF pos = <<"batch">> THEN [ok |-> TRUE, ty |-> "none", batch |-> TRUE]
            ELSE IF pos = <<"T">> THEN [ok |-> TRUE, ty |-> "pos", batch |-> FALSE]
            ELSE IF pos = <<"T", "batch">> THEN [ok |-> TRUE, ty |-> "pos", batch |-> TRUE]
            ELSE [ok |-> FALSE, ty |-> "none", batch |-> FALSE]
         IN IF ~form.ok THEN EErr
            ELSE LET ty == IF form.ty # "none" THEN form.ty ELSE IF dflt THEN "D" ELSE "none"
                 IN IF ty = "none" THEN EErr
                    ELSE [err |-> FALSE, ty |-> ty,
                          mode |-> IF form.batch THEN "batch" ELSE "single",
                          nameUsed |-> FALSE]

\* (2) `decide_entity_item` (src/forms.rs:295-324) + Args::check
EntityItemOutcome ==
    IF Len(pos) > 2 \/ loaderN > 1 \/ loaderNameN > 1 \/ keyN > 1 THEN EErr
    ELSE IF InPos("batch") THEN EErr
    ELSE LET form ==
            IF pos = <<>> THEN [ok |-> TRUE, ty |-> "none", fr |-> FALSE]
            ELSE IF pos = <<"from_rep">> THEN [ok |-> TRUE, ty |-> "none", fr |-> TRUE]
            ELSE IF pos = <<"T">> THEN [ok |-> TRUE, ty |-> "pos", fr |-> FALSE]
            ELSE IF pos = <<"T", "from_rep">> THEN [ok |-> TRUE, ty |-> "pos", fr |-> TRUE]
            ELSE [ok |-> FALSE, ty |-> "none", fr |-> FALSE]
         IN IF ~form.ok THEN EErr
            ELSE LET ty == IF form.ty # "none" THEN form.ty ELSE IF dflt THEN "D" ELSE "none"
                 IN IF ty = "none" THEN EErr
                    ELSE IF form.fr THEN
                        IF loaderN > 0 \/ loaderNameN > 0 \/ keyN > 0 THEN EErr
                        ELSE [err |-> FALSE, ty |-> ty, mode |-> "from_rep", nameUsed |-> FALSE]
                    ELSE IF loaderN > 0 /\ keyN > 0 THEN
                        [err |-> FALSE, ty |-> ty, mode |-> "loader", nameUsed |-> loaderNameN > 0]
                    ELSE EErr

\* (3) `decide_entity_key` (src/forms.rs:339-358) + Args::check (max 1 positional, loader & loader_name)
EntityKeyOutcome ==
    IF Len(pos) > 1 \/ loaderN > 1 \/ loaderNameN > 1 THEN EErr
    ELSE LET form ==
            IF pos = <<>> THEN [ok |-> TRUE, ty |-> "none"]
            ELSE IF pos = <<"T">> THEN [ok |-> TRUE, ty |-> "pos"]
            ELSE [ok |-> FALSE, ty |-> "none"]
         IN IF ~form.ok THEN EErr
            ELSE LET ty == IF form.ty # "none" THEN form.ty ELSE IF dflt THEN "D" ELSE "none"
                 IN IF ty = "none" \/ loaderN = 0 THEN EErr
                    ELSE [err |-> FALSE, ty |-> ty, mode |-> "loader_key", nameUsed |-> loaderNameN > 0]

\* (4) `decide_stream` and `decide_naming`
NErr == [err |-> TRUE, src |-> "none", stream |-> FALSE, ty |-> "none"]
NOk(s, st, t) == [err |-> FALSE, src |-> s, stream |-> st, ty |-> t]

Streams(m) == m \in {"query", "resolver"}
MaxPos(m) == IF Streams(m) THEN 2 ELSE 1

Split ==
    IF npos = <<>> THEN [ok |-> TRUE, p1 |-> "none", stream |-> FALSE]
    ELSE IF npos = <<"stream">> THEN [ok |-> TRUE, p1 |-> "none", stream |-> TRUE]
    ELSE IF Len(npos) = 1 THEN [ok |-> TRUE, p1 |-> npos[1], stream |-> FALSE]
    ELSE IF npos[2] = "stream" /\ npos[1] # "stream"
         THEN [ok |-> TRUE, p1 |-> npos[1], stream |-> TRUE]
    ELSE IF npos[1] = "stream" /\ npos[2] # "stream"
         THEN [ok |-> TRUE, p1 |-> npos[2], stream |-> TRUE]
    ELSE [ok |-> FALSE, p1 |-> "none", stream |-> FALSE]

P1 == IF Streams(marker) THEN Split.p1
      ELSE IF npos = <<>> THEN "none"
      ELSE IF npos[1] = "stream" THEN "T" ELSE npos[1]

NamingOutcome ==
    IF nameN > 0 \/ Len(npos) > MaxPos(marker) THEN NErr
    ELSE IF Streams(marker) /\ ~Split.ok THEN NErr
    ELSE LET p1 == P1
             st == Streams(marker) /\ Split.stream IN
    CASE marker \in {"query", "subscription", "helper"} ->
            IF p1 = "str" THEN NOk("pos", st, "none")
            ELSE IF p1 \in {"T", "dot"} THEN NErr
            ELSE NOk("default", st, "none")
      [] marker = "resolver" ->
            LET t == IF p1 \in {"T", "dot"} THEN "pos" ELSE "default" IN
            IF p1 = "dot" THEN NOk("pos", st, t)
            ELSE IF p1 = "str" /\ dflt THEN NOk("pos", st, t)
            ELSE IF p1 = "str" THEN NErr
            ELSE IF p1 = "none" /\ ~dflt THEN NErr
            ELSE NOk("default", st, t)

\* (5) `input_object` / `enumeration` derive options
FieldOutcome ==
    IF collide THEN [err |-> TRUE, def |-> "none", nameUsed |-> FALSE]
    ELSE IF fieldNameN > 1 \/ defFlag > 1 \/ (defFlag > 0 /\ defExpr > 0)
         THEN [err |-> TRUE, def |-> "none", nameUsed |-> FALSE]
    ELSE IF skip /\ (defFlag > 0 \/ defExpr > 0 \/ fieldNameN > 0)
         THEN [err |-> TRUE, def |-> "none", nameUsed |-> FALSE]
    ELSE [err |-> FALSE,
          def |-> IF defExpr > 0 THEN "expr" ELSE IF defFlag > 0 THEN "flag" ELSE "none",
          nameUsed |-> ~skip /\ fieldNameN > 0]

Init ==
    /\ table \in {"entity_fn", "entity_item", "entity_key", "naming", "field"}
    /\ dflt \in BOOLEAN
    /\ IF table \in {"entity_fn", "entity_item"}
       THEN pos \in ESeqs /\ loaderN \in 0..2 /\ loaderNameN \in 0..2 /\ keyN \in 0..2
       ELSE IF table = "entity_key"
       THEN pos \in EKSeqs /\ loaderN \in 0..2 /\ loaderNameN \in 0..2 /\ keyN = 0
       ELSE pos = <<>> /\ loaderN = 0 /\ loaderNameN = 0 /\ keyN = 0
    /\ IF table = "naming" THEN marker \in Markers /\ npos \in NSeqs /\ nameN \in 0..2
       ELSE marker = "query" /\ npos = <<>> /\ nameN = 0
    /\ IF table = "field"
       THEN /\ defFlag \in 0..2 /\ defExpr \in 0..1 /\ skip \in BOOLEAN /\ fieldNameN \in 0..2
            /\ collide \in BOOLEAN
            /\ collide => (defFlag = 0 /\ defExpr = 0 /\ ~skip /\ fieldNameN = 0)
       ELSE defFlag = 0 /\ defExpr = 0 /\ skip = FALSE /\ fieldNameN = 0 /\ collide = FALSE
    /\ entityFn = EntityFnOutcome
    /\ entityItem = EntityItemOutcome
    /\ entityKey = EntityKeyOutcome
    /\ naming = NamingOutcome
    /\ field = FieldOutcome

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Entity rules (across all three decision tables)
BatchIsNeverAType ==
    /\ (table = "entity_fn" /\ ~entityFn.err /\ entityFn.ty = "pos") => pos[1] # "batch"
    /\ (table = "entity_item" /\ ~entityItem.err) => ~InPos("batch")
    /\ (table = "entity_key" /\ ~entityKey.err) => ~InPos("batch")
FromRepIsNeverAType ==
    /\ (table = "entity_fn" /\ ~entityFn.err) => ~InPos("from_rep")
    /\ (table = "entity_item" /\ ~entityItem.err /\ entityItem.ty = "pos") => pos[1] # "from_rep"
    /\ (table = "entity_key" /\ ~entityKey.err) => ~InPos("from_rep")
BatchHonoured == (table = "entity_fn" /\ ~entityFn.err /\ InPos("batch")) => entityFn.mode = "batch"
FromRepHonoured == (table = "entity_item" /\ ~entityItem.err /\ InPos("from_rep")) => entityItem.mode = "from_rep"
ItemLoaderRequiresKey == (table = "entity_item" /\ ~entityItem.err /\ entityItem.mode = "loader") => (loaderN = 1 /\ keyN = 1)
LoaderNameHonoured ==
    /\ (table = "entity_item" /\ ~entityItem.err /\ loaderNameN > 0) => entityItem.nameUsed
    /\ (table = "entity_key" /\ ~entityKey.err /\ loaderNameN > 0) => entityKey.nameUsed
FnRejectsLoaderAndKey == (table = "entity_fn" /\ (loaderN > 0 \/ loaderNameN > 0 \/ keyN > 0)) => entityFn.err
KeyRequiresLoader == (table = "entity_key" /\ loaderN = 0) => entityKey.err
NoDuplicateEntityKey ==
    /\ (table = "entity_fn" /\ (loaderN > 1 \/ loaderNameN > 1 \/ keyN > 1)) => entityFn.err
    /\ (table = "entity_item" /\ (loaderN > 1 \/ loaderNameN > 1 \/ keyN > 1)) => entityItem.err
    /\ (table = "entity_key" /\ (loaderN > 1 \/ loaderNameN > 1)) => entityKey.err

\* Naming rules
NoNameKey == (table = "naming" /\ nameN > 0) => naming.err
InNPos(x) == \E i \in 1..Len(npos) : npos[i] = x
StreamIsNeverAType == (table = "naming" /\ ~naming.err /\ marker = "resolver" /\ naming.ty = "pos") => (Split.p1 \in {"T", "dot"})
StreamHonoured == (table = "naming" /\ ~naming.err /\ Streams(marker) /\ InNPos("stream")) => naming.stream
StreamOnlyWhereItStreams == (table = "naming" /\ naming.stream) => Streams(marker)

\* Derive option rules
NoDuplicateFieldOption == (table = "field" /\ (defFlag > 1 \/ fieldNameN > 1 \/ (defFlag > 0 /\ defExpr > 0))) => field.err
FieldNameHonoured == (table = "field" /\ ~field.err /\ fieldNameN > 0) => field.nameUsed
NoCollidingVariants == (table = "field" /\ collide) => field.err

ProbeEntityFnSingle == ~(table = "entity_fn" /\ ~entityFn.err /\ entityFn.mode = "single")
ProbeEntityFnBatch == ~(table = "entity_fn" /\ ~entityFn.err /\ entityFn.mode = "batch")
ProbeEntityItemLoader == ~(table = "entity_item" /\ ~entityItem.err /\ entityItem.mode = "loader" /\ entityItem.nameUsed)
ProbeEntityItemFromRep == ~(table = "entity_item" /\ ~entityItem.err /\ entityItem.mode = "from_rep")
ProbeEntityKey == ~(table = "entity_key" /\ ~entityKey.err /\ entityKey.mode = "loader_key" /\ entityKey.nameUsed)
ProbeEntityDefaultType == ~(table = "entity_fn" /\ ~entityFn.err /\ entityFn.ty = "D")
ProbeEntityError == ~(table = "entity_fn" /\ entityFn.err)
ProbeNamePos == ~(table = "naming" /\ ~naming.err /\ naming.src = "pos")
ProbeResolverStrDefaultType == ~(table = "naming" /\ ~naming.err /\ marker = "resolver" /\ naming.src = "pos" /\ naming.ty = "default")
ProbeNameDefault == ~(table = "naming" /\ ~naming.err /\ naming.src = "default")
ProbeNameError == ~(table = "naming" /\ naming.err)
ProbeStreamRoot == ~(table = "naming" /\ ~naming.err /\ naming.stream /\ marker = "query" /\ naming.src = "pos")
ProbeStreamDefaultType == ~(table = "naming" /\ ~naming.err /\ naming.stream /\ marker = "resolver" /\ naming.ty = "default")
ProbeStreamDotted == ~(table = "naming" /\ ~naming.err /\ naming.stream /\ marker = "resolver" /\ naming.src = "pos")
ProbeSubscriptionStreamRejected == ~(table = "naming" /\ marker = "subscription" /\ npos = <<"stream">> /\ naming.err)
ProbeFieldDefaultExpr == ~(table = "field" /\ ~field.err /\ field.def = "expr")
ProbeFieldNamed == ~(table = "field" /\ ~field.err /\ field.nameUsed)
ProbeFieldError == ~(table = "field" /\ field.err)
=============================================================================
