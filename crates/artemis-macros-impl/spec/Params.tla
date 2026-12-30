------------------------------- MODULE Params -------------------------------
\* Parameter classification and the generated call (src/func.rs `parse`,
\* `role`, `Site::admits`, `Uses::take`, and `src/item/`
\* `plan_registration`).
\*
\* One row per (site, is_async, first parameter, second parameter), where a
\* parameter is a parameter attribute (or none) and a type form. `Classify` is
\* `role`; a classified parameter is then kept only if the site's generated
\* call passes it (`Admit`, `Site::admits`) and it does not use the context
\* or representation another parameter moves, or move one another parameter
\* uses (`Take`, `Uses::take`, applied in parameter order). A batch takes
\* exactly one keys parameter and a dataloader-backed entity cannot be async
\* (`plan_registration`, src/item/).
\*
\* `#[local]` reads a subtree-scoped local context value (`Role::Local`, the
\* same six forms as `#[data]`) or, for `LocalContext` / `&LocalContext`
\* (with or without `#[local]`), the full `LocalContext` map itself
\* (`Role::LocalContext`). Wrapped `LocalContext` forms under `#[local]`
\* (`Option<&LocalContext>`, `Option<LocalContext>`, `Arc<LocalContext>`,
\* `Option<Arc<LocalContext>>`) are rejected so they never silently look up
\* a `LocalContext` entry nested inside `LocalContext`. Extractions of
\* `Role::Local` and `Role::LocalContext` borrow `ctx` into locals before
\* any by-value `Ctx` move, so their `Use` is `None`.
\*
\* `#[extract] x: T` (`Role::Extract`) runs `FromCtx` / `FromEntityCtx`
\* synchronously into an owned local before the call (and before an `async`
\* future is built), so it never borrows and its `Use` is `None`; `&T` and
\* `Option<&T>` forms are rejected. `ContextData` (`Role::ContextData`, the
\* owned request + app data handle) is taken by value with or without
\* `#[data]`; `&ContextData` (bare or `#[data]`) and wrapped forms under
\* `#[data]` (`Option<ContextData>`, `Arc<ContextData>`, ...) are rejected.
\* `#[extract] data: ContextData` is an ordinary `Role::Extract` (its
\* `FromCtx` impl returns `ctx.context_data()`).
\*
\* `#[rep]` extracts an owned typed representation via `FromRepresentation`
\* (`Role::TypedRep` in `single` / `loader`, `Role::TypedReps` for `Vec<T>` in
\* `batch`), borrowing `__artemis_rep` before any move in `single` / `loader`
\* (so its `Use` is `None`) and moving the batch vector in `batch` (`Use` is
\* `MoveRep`). Rejected outside entity sites and when given reference types.
\*
\* Pinned by func::tests::classification_agrees_with_the_model (every
\* site x is_async x helper x type), func::tests::pairs_agree_with_the_model
\* (every parameter row), and
\* func::tests::receiver_decision_table_agrees_with_the_model
\* (every site x receiver_mode x has_receiver x is_shared_ref row).
\*
\* rustc type errors on a role's own extraction (e.g. `#[arg] x: Ctx<'_>`,
\* which has no `FromValue`) are spanned on the parameter's type and not
\* modelled.
EXTENDS Integers, Sequences, FiniteSets

Sites == {"resolver", "subscription", "stream", "single", "batch", "loader"}
ReceiverModes == {"free_fn", "self_arc", "parent"}
Helpers == {"none", "arg", "field", "data", "extract", "local", "loader", "parent", "rep"}
\* CtxV `Ctx<'_>`, CtxR `&Ctx<'_>`, ECtx `EntityCtx<'_>` (Copy), RepV
\* `Representation`, RepR `&Representation`, VecRep `Vec<Representation>`,
\* DL `DataLoader<K, L>`, VecK `Vec<K>`, Plain `T`, RefPlain `&T`,
\* OptRefPlain `Option<&T>`, LCtxV `LocalContext`, LCtxR `&LocalContext`,
\* OptLCtxR `Option<&LocalContext>`, ArcLCtx `Arc<LocalContext>` (also
\* represents `Option<LocalContext>` and `Option<Arc<LocalContext>>`),
\* CDatV `ContextData`, CDatR `&ContextData`, ArcCDat `Arc<ContextData>`.
Types == {
    "CtxV", "CtxR", "ECtx", "RepV", "RepR", "VecRep", "DL", "VecK",
    "Plain", "RefPlain", "OptRefPlain",
    "LCtxV", "LCtxR", "OptLCtxR", "ArcLCtx",
    "CDatV", "CDatR", "ArcCDat"
}
Refs == {"CtxR", "RepR", "RefPlain", "LCtxR", "CDatR"}
DataRefs == Refs \cup {"OptRefPlain", "OptLCtxR"}
WrappedLCtx == {"OptLCtxR", "ArcLCtx"}
WrappedCDat == {"CDatR", "ArcCDat"}
Params == Helpers \X Types

VARIABLES table, site, is_async, p1, p2, r1, r2, accepted,
          rMode, hasRecv, isSharedRef, recv

vars == <<table, site, is_async, p1, p2, r1, r2, accepted,
          rMode, hasRecv, isSharedRef, recv>>

IsEntity(s) == s \notin {"resolver", "subscription", "stream"}

\* `context`.
Context(s, a, t) ==
    IF t \in {"CtxV", "CtxR"} THEN (IF IsEntity(s) \/ a THEN "err" ELSE t)
    ELSE IF t = "ECtx" THEN (IF ~IsEntity(s) \/ a THEN "err" ELSE "ECtx")
    ELSE "err"

\* `input` (the closure): references are rejected.
Input(t) == IF t \in Refs THEN "err" ELSE "Input"
\* `batch_input`: the keys must be a `Vec`.
BatchInput(t) == IF t \in {"VecK", "VecRep"} THEN "Input" ELSE "err"

Classify(s, a, h, t) ==
    IF s = "loader" /\ h \notin {"none", "field", "rep"} THEN "err"
    ELSE CASE h \in {"arg", "field"} ->
                IF (h = "arg" /\ IsEntity(s)) \/ (h = "field" /\ ~IsEntity(s)) THEN "err"
                ELSE IF s = "batch" THEN BatchInput(t) ELSE Input(t)
           [] h = "data" ->
                IF t = "CDatV" THEN "CDat"
                ELSE IF t \in WrappedCDat THEN "err"
                ELSE IF a /\ t \in DataRefs THEN "err"
                ELSE IF t \in DataRefs THEN "DataRef" ELSE "DataOwned"
           [] h = "extract" ->
                IF t \in DataRefs THEN "err" ELSE "Extract"
           [] h = "local" ->
                IF t \in {"LCtxV", "LCtxR"} THEN (IF a /\ t = "LCtxR" THEN "err" ELSE t)
                ELSE IF t \in WrappedLCtx THEN "err"
                ELSE IF a /\ t \in DataRefs THEN "err"
                ELSE IF t \in DataRefs THEN "LocalRef" ELSE "LocalOwned"
           [] h = "loader" -> IF t = "DL" THEN "Loader" ELSE "err"
           [] h = "parent" ->
                IF IsEntity(s) THEN "err"
                ELSE IF t \in Refs THEN "ParentRef" ELSE "ParentOwned"
           [] h = "rep" ->
                IF ~IsEntity(s) THEN "err"
                ELSE IF s = "batch" THEN (IF t \in {"VecK", "VecRep"} THEN "TypedReps" ELSE "err")
                ELSE IF t \in Refs THEN "err" ELSE "TypedRep"
           [] h = "none" ->
                IF t \in {"CtxV", "CtxR", "ECtx"} THEN Context(s, a, t)
                ELSE IF t \in {"LCtxV", "LCtxR"} THEN (IF a /\ t = "LCtxR" THEN "err" ELSE t)
                ELSE IF t = "CDatV" THEN "CDat"
                ELSE IF t = "CDatR" THEN "err"
                ELSE IF t = "DL" THEN "Loader"
                ELSE IF IsEntity(s) /\ t \in {"RepV", "RepR"}
                     THEN (IF s = "batch" \/ (a /\ t = "RepR") THEN "err" ELSE t)
                ELSE IF s = "batch" /\ t = "VecRep" THEN "Reps"
                ELSE IF s = "batch" THEN BatchInput(t)
                ELSE Input(t)

Keys(a, b) ==
    (IF a \in {"Input", "Reps", "TypedReps"} THEN 1 ELSE 0)
    + (IF b \in {"Input", "Reps", "TypedReps"} THEN 1 ELSE 0)

\* `plan_registration`: a batch takes exactly one keys parameter; a loader
\* entity cannot be async.
SiteOk(s, a, r_a, r_b) == (s /= "batch" \/ Keys(r_a, r_b) = 1) /\ (s /= "loader" \/ ~a)

\* Site::admits: an `#[entity_key]` (`loader`) closure receives key fields
\* and/or `&Representation`; a subscribe resolver has no parent value.
Admit(s, r) ==
    IF r = "err"
       \/ (s = "loader" /\ r \notin {"Input", "RepR", "TypedRep"})
       \/ (s = "subscription" /\ r \in {"ParentRef", "ParentOwned"})
    THEN "err" ELSE r

\* `decide_receiver` (src/func.rs): maps (site, receiver_mode, has_receiver,
\* is_shared_ref) to the 3-way `Receiver` enum (`none | self_arc | parent`)
\* or `"err"`.
DecideReceiver(s, m, hr, sr) ==
    IF ~hr THEN "none"
    ELSE IF ~sr THEN "err"
    ELSE IF s = "loader" THEN "err"
    ELSE CASE m = "free_fn" -> "err"
           [] m = "self_arc" -> "self_arc"
           [] m = "parent" -> IF s \in {"resolver", "stream"} THEN "parent" ELSE "err"

\* Use::of and Uses::take: the uses so far are, per value, "none",
\* "borrowed" or "moved"; a value is moved only if unused, and used only
\* if not moved.
UseOf(r) == CASE r = "CtxV" -> <<"ctx", "move">> [] r = "CtxR" -> <<"ctx", "borrow">>
              [] r \in {"RepV", "Reps", "TypedReps"} -> <<"rep", "move">> [] r = "RepR" -> <<"rep", "borrow">>
              [] OTHER -> <<"none", "none">>
NoUses == [v \in {"ctx", "rep"} |-> "none"]
Step(prev, how) == IF prev = "none" THEN (IF how = "move" THEN "moved" ELSE "borrowed")
                   ELSE IF prev = "borrowed" /\ how = "borrow" THEN "borrowed"
                   ELSE "conflict"
Take(u, r) == LET k == UseOf(r) IN
              IF k[1] = "none" THEN u ELSE [u EXCEPT ![k[1]] = Step(u[k[1]], k[2])]
Conflicts(u) == \E v \in {"ctx", "rep"} : u[v] = "conflict"

\* parse: a rejected parameter takes no use, so the second parameter is
\* checked against the first one's uses only if the first was kept.
Kept1 == Admit(site, r1)
U1 == IF Kept1 = "err" THEN NoUses ELSE Take(NoUses, Kept1)
Kept2 == LET a == Admit(site, r2) IN
         IF a = "err" \/ Conflicts(Take(U1, a)) THEN "err" ELSE a

Accept(s, a, k1, k2) == k1 /= "err" /\ k2 /= "err" /\ SiteOk(s, a, k1, k2)

Init ==
    /\ table \in {"params", "receiver"}
    /\ site \in Sites
    /\ IF table = "params"
       THEN /\ is_async \in {FALSE, TRUE}
            /\ p1 \in Params
            /\ p2 \in Params
            /\ rMode = "self_arc" /\ hasRecv = FALSE /\ isSharedRef = TRUE
       ELSE /\ is_async = FALSE
            /\ p1 = <<"none", "Plain">> /\ p2 = <<"none", "Plain">>
            /\ rMode \in ReceiverModes
            /\ hasRecv \in BOOLEAN
            /\ isSharedRef \in BOOLEAN
    /\ r1 = Classify(site, is_async, p1[1], p1[2])
    /\ r2 = Classify(site, is_async, p2[1], p2[2])
    /\ accepted = Accept(site, is_async, Kept1, Kept2)
    /\ recv = DecideReceiver(site, rMode, hasRecv, isSharedRef)

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* The roles the generated call passes as arguments at each site.
Supplied(s) ==
      CASE s = "loader" -> {"Input", "RepR", "TypedRep"}
      [] s = "subscription" -> {
            "Input", "CtxV", "CtxR",
            "DataRef", "DataOwned", "CDat", "Extract",
            "LocalRef", "LocalOwned", "LCtxV", "LCtxR", "Loader"
         }
      [] s \in {"resolver", "stream"} -> {
            "Input", "CtxV", "CtxR",
            "DataRef", "DataOwned", "CDat", "Extract",
            "LocalRef", "LocalOwned", "LCtxV", "LCtxR",
            "Loader", "ParentRef", "ParentOwned"
         }
      [] s = "single" -> {
            "Input", "ECtx", "RepV", "RepR", "TypedRep",
            "DataRef", "DataOwned", "CDat", "Extract",
            "LocalRef", "LocalOwned", "LCtxV", "LCtxR", "Loader"
         }
      [] s = "batch" -> {
            "Input", "ECtx", "Reps", "TypedReps",
            "DataRef", "DataOwned", "CDat", "Extract",
            "LocalRef", "LocalOwned", "LCtxV", "LCtxR", "Loader"
         }

\* Roles that borrow from the request context and cannot cross an async
\* `'static` future boundary. Typed `#[parent] p: &T` extracts an owned
\* `Arc<T>` in async functions and borrows from it inside `async move`, so
\* `ParentRef` (for non-`Value` types without a field name) is valid in async.
BorrowingRoles == {"CtxV", "CtxR", "ECtx", "RepR", "LCtxR", "DataRef", "LocalRef"}

\* Uses of the closure's context / representation(s) in the call. A
\* by-value use moves a non-Copy value (`Ctx`, `Representation`,
\* `Vec<Representation>`); `EntityCtx` is Copy.
Moves(r) == IF r = "CtxV" THEN {"ctx"} ELSE IF r \in {"RepV", "Reps", "TypedReps"} THEN {"rep"} ELSE {}
Borrows(r) == IF r = "CtxR" THEN {"ctx"} ELSE IF r = "RepR" THEN {"rep"} ELSE {}
UsesOf(r) == Moves(r) \cup Borrows(r)

\* Every parameter of an accepted function gets an argument (r1, r2: the
\* roles `role` gave).
EveryParamSupplied == accepted => (r1 \in Supplied(site) /\ r2 \in Supplied(site))
\* A moved value is used by no other parameter (else the generated call
\* does not borrow-check, with the error on the macro).
MovedAtMostOnce == accepted => (Moves(r1) \cap UsesOf(r2) = {} /\ Moves(r2) \cap UsesOf(r1) = {})
\* An async function returns a `'static` future, so no accepted parameter
\* may borrow from the request context.
NoBorrowInAsync == (accepted /\ is_async) => (r1 \notin BorrowingRoles /\ r2 \notin BorrowingRoles)
\* Wrapped `LocalContext` forms under `#[local]` are never accepted as a
\* nested `Role::Local` lookup.
LocalContextNotNestedInLocal ==
    accepted => (~(p1[1] = "local" /\ p1[2] \in WrappedLCtx) /\ ~(p2[1] = "local" /\ p2[2] \in WrappedLCtx))
\* `LocalContext` / `&LocalContext` behave identically with or without
\* `#[local]` at every site and async mode.
LocalContextHelperMatchesBare ==
    (table = "params") =>
        \A t \in {"LCtxV", "LCtxR"} :
            Admit(site, Classify(site, is_async, "local", t)) = Admit(site, Classify(site, is_async, "none", t))
\* `ContextData` / `&ContextData` behave identically with or without
\* `#[data]` at every site and async mode.
ContextDataHelperMatchesBare ==
    (table = "params") =>
        \A t \in {"CDatV", "CDatR"} :
            Admit(site, Classify(site, is_async, "data", t)) = Admit(site, Classify(site, is_async, "none", t))
\* Wrapped `ContextData` forms under `#[data]` are never accepted (as a
\* nested `Role::Data` lookup of a `ContextData` entry).
ContextDataNotWrappedUnderData ==
    accepted => (~(p1[1] = "data" /\ p1[2] \in WrappedCDat) /\ ~(p2[1] = "data" /\ p2[2] \in WrappedCDat))
\* `#[extract]` always produces an owned value: no accepted `#[extract]`
\* parameter is a reference form.
ExtractIsOwned ==
    accepted => (~(p1[1] = "extract" /\ p1[2] \in DataRefs) /\ ~(p2[1] = "extract" /\ p2[2] \in DataRefs))
\* `#[rep]` is only accepted in entity sites (`single`, `batch`, `loader`).
TypedRepOnlyInEntity ==
    accepted => (~(p1[1] = "rep" /\ ~IsEntity(site)) /\ ~(p2[1] = "rep" /\ ~IsEntity(site)))
\* `#[rep]` always produces owned values (references are rejected).
TypedRepIsOwned ==
    accepted => (~(p1[1] = "rep" /\ p1[2] \in Refs) /\ ~(p2[1] = "rep" /\ p2[2] \in Refs))
\* Every accepted receiver is actually supplied by the enclosing container and site.
EveryReceiverSupplied ==
    (table = "receiver") =>
        /\ (recv = "self_arc") => (rMode = "self_arc" /\ site # "loader")
        /\ (recv = "parent") => (rMode = "parent" /\ site \in {"resolver", "stream"})
        /\ (hasRecv /\ ~isSharedRef) => (recv = "err")
        /\ (hasRecv /\ site = "loader") => (recv = "err")

Probe(s) == ~(table = "params" /\ accepted /\ site = s)
ProbeTwoBorrows == ~(table = "params" /\ accepted /\ r1 = "CtxR" /\ r2 = "CtxR")
ProbeCtxMoveAndLocalRef == ~(table = "params" /\ accepted /\ ~is_async /\ r1 = "CtxV" /\ r2 = "LocalRef")
ProbeCtxMoveAndLCtxRef == ~(table = "params" /\ accepted /\ ~is_async /\ r1 = "CtxV" /\ r2 = "LCtxR")
ProbeRepAndInput == ~(table = "params" /\ accepted /\ r1 = "RepV" /\ r2 = "Input")
ProbeLoaderTwoKeys == ~(table = "params" /\ accepted /\ site = "loader" /\ r1 = "Input" /\ r2 = "Input")
ProbeLoaderRepR == ~(table = "params" /\ accepted /\ site = "loader" /\ r1 = "RepR" /\ r2 = "Input")
ProbeLocalSync == ~(table = "params" /\ accepted /\ ~is_async /\ r1 = "LocalRef" /\ r2 = "LCtxR")
ProbeLocalAsync == ~(table = "params" /\ accepted /\ is_async /\ r1 = "LocalOwned" /\ r2 = "LCtxV")
ProbeSubscriptionLocal == ~(table = "params" /\ accepted /\ site = "subscription" /\ is_async /\ r1 = "LocalOwned" /\ r2 = "LCtxV")
ProbeBatchLocal == ~(table = "params" /\ accepted /\ site = "batch" /\ r1 = "LCtxV" /\ r2 = "Input")
ProbeStreamParent == ~(table = "params" /\ accepted /\ site = "stream" /\ r1 \in {"ParentRef", "ParentOwned"})
ProbeRejectedSubscriptionParent == ~(table = "params" /\ site = "subscription" /\ r1 \in {"ParentRef", "ParentOwned"} /\ ~accepted)
ProbeRejectedLoaderCtx == ~(table = "params" /\ site = "loader" /\ ~is_async /\ r1 = "ECtx" /\ r2 = "Input" /\ ~accepted)
ProbeRejectedLoaderLCtx == ~(table = "params" /\ site = "loader" /\ ~is_async /\ r1 = "LCtxV" /\ r2 = "Input" /\ ~accepted)
ProbeRejectedDoubleMove == ~(table = "params" /\ r1 = "CtxR" /\ r2 = "CtxV" /\ ~accepted /\ Kept1 /= "err")
ProbeRejectedAsyncLocalRef == ~(table = "params" /\ is_async /\ p1[1] = "local" /\ p1[2] = "OptRefPlain" /\ ~accepted)
ProbeRejectedAsyncLCtxRef == ~(table = "params" /\ is_async /\ p1[1] = "none" /\ p1[2] = "LCtxR" /\ ~accepted)
ProbeRejectedWrappedLCtx == ~(table = "params" /\ ~is_async /\ p1[1] = "local" /\ p1[2] = "ArcLCtx" /\ ~accepted)
ProbeExtractAsync == ~(table = "params" /\ accepted /\ is_async /\ site = "resolver" /\ r1 = "Extract" /\ r2 = "Input")
ProbeCtxMoveAndExtract == ~(table = "params" /\ accepted /\ ~is_async /\ r1 = "CtxV" /\ r2 = "Extract")
ProbeBatchExtract == ~(table = "params" /\ accepted /\ site = "batch" /\ is_async /\ r1 = "Extract" /\ r2 = "Input")
ProbeSubscriptionCDat == ~(table = "params" /\ accepted /\ site = "subscription" /\ is_async /\ r1 = "CDat" /\ r2 = "Extract")
ProbeRejectedExtractRef == ~(table = "params" /\ p1[1] = "extract" /\ p1[2] = "OptRefPlain" /\ ~accepted)
ProbeRejectedWrappedCDat == ~(table = "params" /\ ~is_async /\ p1[1] = "data" /\ p1[2] = "ArcCDat" /\ ~accepted)
ProbeRejectedLoaderCDat == ~(table = "params" /\ site = "loader" /\ ~is_async /\ r1 = "CDat" /\ r2 = "Input" /\ ~accepted)
ProbeReceiverSelfArc == ~(table = "receiver" /\ recv = "self_arc")
ProbeReceiverParent == ~(table = "receiver" /\ recv = "parent")
ProbeRejectedComplexEntitySelf == ~(table = "receiver" /\ rMode = "parent" /\ site = "single" /\ hasRecv /\ recv = "err")
ProbeRejectedLoaderSelf == ~(table = "receiver" /\ rMode = "self_arc" /\ site = "loader" /\ hasRecv /\ recv = "err")
ProbeRejectedFreeFnSelf == ~(table = "receiver" /\ rMode = "free_fn" /\ hasRecv /\ recv = "err")
ProbeRepSingle == ~(table = "params" /\ accepted /\ site = "single" /\ r1 = "TypedRep")
ProbeRepBatch == ~(table = "params" /\ accepted /\ site = "batch" /\ r1 = "TypedReps")
ProbeRepLoader == ~(table = "params" /\ accepted /\ site = "loader" /\ r1 = "TypedRep")
ProbeRepAndRepMove == ~(table = "params" /\ accepted /\ site = "single" /\ r1 = "TypedRep" /\ r2 = "RepV")
ProbeRejectedRepResolver == ~(table = "params" /\ site = "resolver" /\ p1[1] = "rep" /\ ~accepted)
ProbeRejectedRepRef == ~(table = "params" /\ site = "single" /\ p1[1] = "rep" /\ p1[2] = "RefPlain" /\ ~accepted)
ProbeRejectedRepBatchNonVec == ~(table = "params" /\ site = "batch" /\ p1[1] = "rep" /\ p1[2] = "Plain" /\ ~accepted)
ProbeResolver == Probe("resolver")
ProbeSubscription == Probe("subscription")
ProbeStream == Probe("stream")
ProbeSingle == Probe("single")
ProbeBatch == Probe("batch")
ProbeLoader == Probe("loader")
=============================================================================
