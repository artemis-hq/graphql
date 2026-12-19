---------------------- MODULE SubscriptionEventLocal ----------------------
\* Explicit state machine for subscription event `LocalContext` routing:
\*   - crates/artemis-core/src/subscription.rs (`RootEventMode`, `EventTreeShape`,
\*     `EventLocalPlan`, `event_local_plan`, `RoutedEventLocal::route`,
\*     `Subscription::execute_event_direct`, `Subscription::execute_event_with_hooks`,
\*     `SubscriptionRunner::Compiled` vs `Dynamic`)
\*   - crates/artemis-core/src/executor/ (`RootFieldLocal::for_default_field`
\*     at all 4 depth-1 default-resolver sites: `AllDefault` /
\*     `AllDefaultWithTypename`, `HybridCustomAndDefault`, `execute_field_step`,
\*     and `WrappedFieldBase::resolve`)
\*
\* `RoutePlan(mode, shape)` is the exact 8-row transition table of
\* `event_local_plan` in `src/subscription.rs`, over all 8
\* `(RootEventMode, EventTreeShape)` pairs.
\*
\* Bounds:
\*   - 2 concrete Rust TypeIds ("A", "B")
\*   - Value domain {0..4}: 0=absent, 1=subLocal, 2=event node update,
\*     3=event per-item update, 4=wrapper/resolver update
\*   - 2 list items (indices 1..2)
\*   - MaxEvents = 2 sequential source events on the same subscription
\*     (also checked at MaxEvents = 3)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxEvents

Keys == {"A", "B"}
Vals == {0, 1, 2, 3, 4}
Items == {1, 2}

EmptyCtx == [k \in Keys |-> 0]
SubCtx   == [A |-> 1, B |-> 1]

Dom(m) == {k \in Keys : m[k] # 0}

\* LocalContextUpdate constructors
ExtOne(k, v) == [kind |-> "ExtendOne",  key |-> k, val |-> v, entries |-> EmptyCtx, ctx |-> EmptyCtx]
ExtMany(m)   == [kind |-> "ExtendMany", key |-> "A", val |-> 0, entries |-> m, ctx |-> EmptyCtx]
Repl(c)      == [kind |-> "Replace",    key |-> "A", val |-> 0, entries |-> EmptyCtx, ctx |-> c]
NoUpd        == [kind |-> "None",       key |-> "A", val |-> 0, entries |-> EmptyCtx, ctx |-> EmptyCtx]

\* LocalContextTree constructors (depth-1 list items)
NoTree                  == [kind |-> "None",   update |-> NoUpd, hasItems |-> FALSE, items |-> <<>>]
ScopedNoItems(u)        == [kind |-> "Scoped", update |-> u,     hasItems |-> FALSE, items |-> <<>>]
ScopedWithItems(u, its) == [kind |-> "Scoped", update |-> u,     hasItems |-> TRUE,  items |-> its]
ListTree(its)           == [kind |-> "List",   update |-> NoUpd, hasItems |-> TRUE,  items |-> its]

\* Item-level subtrees
ItemUpd      == ScopedNoItems(ExtOne("B", 3))
ItemsReal    == <<ItemUpd, NoTree>>
ItemsAllNone == <<NoTree, NoTree>>

\* Finite set of source-event trees (4 canonical shapes + non-canonical trees
\* constructible via ResolvedValue::with_tree).
EventTrees == {
    NoTree,
    ScopedNoItems(ExtOne("A", 2)),
    ScopedNoItems(Repl(EmptyCtx)),
    ScopedNoItems(Repl([A |-> 0, B |-> 2])),
    ScopedNoItems(ExtMany(EmptyCtx)),              \* non-canonical empty ExtendMany
    ListTree(ItemsReal),
    ListTree(ItemsAllNone),                        \* non-canonical all-None List
    ScopedWithItems(ExtOne("A", 2), ItemsReal),
    ScopedWithItems(Repl(EmptyCtx), ItemsReal),
    ScopedWithItems(ExtOne("A", 2), ItemsAllNone)  \* non-canonical all-None items
}

WrapperUpd == ExtOne("A", 4)
WrapperOps == {"PassThrough", "ApplyOnTop", "OuterScope", "Clear"}
ExecPaths  == {"AllDefault", "Hybrid", "FieldStep", "Wrapped"}
Modes      == {"EventIsValue", "CustomRootResolver"}
Shapes     == {"None", "ScopedOnly", "ListOnly", "ScopedList"}
Plans      == {"InheritOnly", "ApplyNodeOnly", "InheritWithRootItems", "ApplyNodeWithRootItems"}

PrimaryField == "items"
SiblingField == "other"

\* ---------------------------------------------------------------------------
\* CANONICAL LOCAL CONTEXT TREE OPERATIONS (from PR #73, src/local_context.rs)
\* ---------------------------------------------------------------------------

ApplyUpd(c, u) ==
    IF u.kind = "None" THEN c
    ELSE IF u.kind = "ExtendOne" THEN [c EXCEPT ![u.key] = u.val]
    ELSE IF u.kind = "ExtendMany" THEN
        [k \in Keys |-> IF u.entries[k] # 0 THEN u.entries[k] ELSE c[k]]
    ELSE u.ctx

CanonicalExtendMap(m) ==
    LET d == Dom(m) IN
    IF Cardinality(d) = 0 THEN NoUpd
    ELSE IF Cardinality(d) = 1 THEN
        LET k == CHOOSE x \in d : TRUE IN ExtOne(k, m[k])
    ELSE ExtMany(m)

CanonicalizeUpdate(u) ==
    IF u.kind = "ExtendMany" THEN CanonicalExtendMap(u.entries)
    ELSE u

ComposeUpd(inner, outer) ==
    IF inner.kind = "None" THEN CanonicalizeUpdate(outer)
    ELSE IF outer.kind = "None" THEN CanonicalizeUpdate(inner)
    ELSE IF outer.kind = "Replace" THEN outer
    ELSE IF inner.kind = "Replace" THEN Repl(ApplyUpd(inner.ctx, outer))
    ELSE IF inner.kind = "ExtendOne" /\ outer.kind = "ExtendOne" THEN
        IF inner.key = outer.key THEN outer
        ELSE ExtMany([k \in Keys |->
            IF k = outer.key THEN outer.val
            ELSE IF k = inner.key THEN inner.val
            ELSE 0])
    ELSE IF inner.kind = "ExtendOne" /\ outer.kind = "ExtendMany" THEN
        IF Dom(outer.entries) = {} THEN inner
        ELSE CanonicalExtendMap([k \in Keys |->
            IF outer.entries[k] # 0 THEN outer.entries[k]
            ELSE IF k = inner.key THEN inner.val
            ELSE 0])
    ELSE IF inner.kind = "ExtendMany" /\ outer.kind = "ExtendOne" THEN
        IF Dom(inner.entries) = {} THEN outer
        ELSE CanonicalExtendMap([inner.entries EXCEPT ![outer.key] = outer.val])
    ELSE
        CanonicalExtendMap([k \in Keys |->
            IF outer.entries[k] # 0 THEN outer.entries[k]
            ELSE inner.entries[k]])

HasAnyItem(its) == \E i \in 1..Len(its) : its[i].kind # "None"

CanonicalizeTree(t) ==
    IF t.kind = "None" THEN NoTree
    ELSE IF t.kind = "List" THEN
        IF HasAnyItem(t.items) THEN ListTree(t.items) ELSE NoTree
    ELSE \* Scoped
        LET cu == CanonicalizeUpdate(t.update)
            keepItems == t.hasItems /\ HasAnyItem(t.items)
        IN IF cu.kind # "None" THEN
            IF keepItems THEN ScopedWithItems(cu, t.items)
            ELSE ScopedNoItems(cu)
        ELSE
            IF keepItems THEN ListTree(t.items)
            ELSE NoTree

SplitForValue(t, base) ==
    IF t.kind = "None" THEN
        [local |-> base, hasItems |-> FALSE, items |-> <<>>]
    ELSE IF t.kind = "Scoped" THEN
        [local |-> ApplyUpd(base, t.update), hasItems |-> t.hasItems, items |-> t.items]
    ELSE \* List
        [local |-> base, hasItems |-> TRUE, items |-> t.items]

PushExtendToItem(it, ext) ==
    IF it.kind = "None" THEN NoTree
    ELSE
        IF ext.kind = "ExtendOne" /\ it.update.kind = "ExtendOne" /\ it.update.key = ext.key
        THEN NoTree
        ELSE it

ApplyWrapperToTree(t, op) ==
    LET ct == CanonicalizeTree(t) IN
    IF op = "PassThrough" THEN ct
    ELSE IF op = "Clear" THEN ScopedNoItems(Repl(EmptyCtx))
    ELSE IF op = "ApplyOnTop" THEN
        IF ct.kind = "None" THEN ScopedNoItems(WrapperUpd)
        ELSE IF ct.kind = "List" THEN
            LET pushed == [i \in 1..Len(ct.items) |-> PushExtendToItem(ct.items[i], WrapperUpd)]
            IN IF HasAnyItem(pushed) THEN ScopedWithItems(WrapperUpd, pushed)
               ELSE ScopedNoItems(WrapperUpd)
        ELSE IF ~ct.hasItems THEN ScopedNoItems(ComposeUpd(ct.update, WrapperUpd))
        ELSE
            LET pushed == [i \in 1..Len(ct.items) |-> PushExtendToItem(ct.items[i], WrapperUpd)]
            IN IF HasAnyItem(pushed) THEN ScopedWithItems(ComposeUpd(ct.update, WrapperUpd), pushed)
               ELSE ScopedNoItems(ComposeUpd(ct.update, WrapperUpd))
    ELSE \* OuterScope (rv.wrap_update(WrapperUpd))
        IF ct.kind = "None" THEN ScopedNoItems(WrapperUpd)
        ELSE IF ct.kind = "List" THEN ScopedWithItems(WrapperUpd, ct.items)
        ELSE IF ~ct.hasItems THEN ScopedNoItems(ComposeUpd(WrapperUpd, ct.update))
        ELSE ScopedWithItems(ComposeUpd(WrapperUpd, ct.update), ct.items)

EvalNode(t, base) ==
    SplitForValue(t, base).local

EvalItem(t, base, i) ==
    LET sp == SplitForValue(t, base) IN
    IF sp.hasItems /\ i <= Len(sp.items) THEN
        EvalNode(sp.items[i], sp.local)
    ELSE
        sp.local

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE (src/subscription.rs::event_local_plan)
\* ---------------------------------------------------------------------------

TreeShapeOf(canon) ==
    IF canon.kind = "None" THEN "None"
    ELSE IF canon.kind = "List" THEN "ListOnly"
    ELSE IF ~canon.hasItems THEN "ScopedOnly"
    ELSE "ScopedList"

\* Exact 8-row transition table of `event_local_plan`.
RoutePlan(mode, shape) ==
    IF mode = "EventIsValue" /\ shape = "None" THEN "InheritOnly"
    ELSE IF mode = "EventIsValue" /\ shape = "ScopedOnly" THEN "ApplyNodeOnly"
    ELSE IF mode = "EventIsValue" /\ shape = "ListOnly" THEN "InheritWithRootItems"
    ELSE IF mode = "EventIsValue" /\ shape = "ScopedList" THEN "ApplyNodeWithRootItems"
    ELSE IF mode = "CustomRootResolver" /\ shape = "None" THEN "InheritOnly"
    ELSE IF mode = "CustomRootResolver" /\ shape = "ScopedOnly" THEN "ApplyNodeOnly"
    ELSE IF mode = "CustomRootResolver" /\ shape = "ListOnly" THEN "InheritOnly"
    ELSE "ApplyNodeOnly" \* CustomRootResolver /\ ScopedList

\* RoutedEventLocal::route(subscription_local, mode, event_tree)
RouteEventLocal(subLocal, mode, evTree) ==
    LET canon == CanonicalizeTree(evTree)
        shape == TreeShapeOf(canon)
        plan  == RoutePlan(mode, shape)
    IN
    IF plan = "InheritOnly" THEN
        [plan |-> plan, envLocal |-> subLocal, hasRootFieldLocal |-> FALSE,
         rootFieldTarget |-> "", rootFieldTree |-> NoTree]
    ELSE IF plan = "ApplyNodeOnly" THEN
        [plan |-> plan, envLocal |-> ApplyUpd(subLocal, canon.update),
         hasRootFieldLocal |-> FALSE, rootFieldTarget |-> "", rootFieldTree |-> NoTree]
    ELSE IF plan = "InheritWithRootItems" THEN
        [plan |-> plan, envLocal |-> subLocal, hasRootFieldLocal |-> TRUE,
         rootFieldTarget |-> PrimaryField, rootFieldTree |-> ListTree(canon.items)]
    ELSE \* ApplyNodeWithRootItems
        [plan |-> plan, envLocal |-> ApplyUpd(subLocal, canon.update),
         hasRootFieldLocal |-> TRUE,
         rootFieldTarget |-> PrimaryField, rootFieldTree |-> ListTree(canon.items)]

\* RootFieldLocal::for_default_field(opt, field_name, field_depth) (src/executor/path.rs)
ForDefaultField(hasRf, targetName, rfTree, fieldName, depth) ==
    IF hasRf /\ targetName = fieldName /\ depth = 1 THEN rfTree
    ELSE NoTree

\* ---------------------------------------------------------------------------
\* STATE VARIABLES
\* ---------------------------------------------------------------------------

VARIABLES
    rootEventMode,      \* "EventIsValue" | "CustomRootResolver"
    runner,             \* "Compiled" | "Dynamic"
    hasExecuteHooks,    \* execute_event_with_hooks vs execute_event_direct
    execPath,           \* "AllDefault" | "Hybrid" | "FieldStep" | "Wrapped"
    wrapperOp,          \* "PassThrough" | "ApplyOnTop" | "OuterScope" | "Clear"
    hasSiblingField,    \* unvalidated multi-root-field subscription with default `other`
    subLocal,           \* Subscription::local_context

    eventCount,         \* 0..MaxEvents (model-only bound)
    lastEventTree,      \* input event.local_context
    routedPlan,         \* EventLocalPlan chosen for the last event
    envLocal,           \* OperationEnv::local_context
    hasRootFieldLocal,  \* OperationEnv::root_field_local.is_some()
    rootFieldTarget,    \* RootFieldLocal::field_name
    rootFieldTree,      \* RootFieldLocal::tree
    rootHookLocal,      \* LocalContext seen by root on_field_start/on_field_end/FieldWrapper
    childNodeLocal,     \* LocalContext seen by child field on root object
    item1Local,         \* LocalContext seen by list item 1
    item2Local,         \* LocalContext seen by list item 2
    siblingLocalTree,   \* LocalContextTree attached to sibling depth-1 default field `other`
    sameNameDepth2Tree, \* LocalContextTree attached to depth-2 field named "items"
    sawEvent1Clean      \* TRUE when event 2 had NoTree after a scoped event 1

vars == <<rootEventMode, runner, hasExecuteHooks, execPath, wrapperOp,
          hasSiblingField, subLocal, eventCount, lastEventTree, routedPlan,
          envLocal, hasRootFieldLocal, rootFieldTarget, rootFieldTree,
          rootHookLocal, childNodeLocal, item1Local, item2Local,
          siblingLocalTree, sameNameDepth2Tree, sawEvent1Clean>>

Init ==
    /\ rootEventMode \in Modes
    /\ runner \in {"Compiled", "Dynamic"}
    /\ hasExecuteHooks \in {TRUE, FALSE}
    /\ execPath \in ExecPaths
    /\ wrapperOp \in WrapperOps
    /\ hasSiblingField \in {TRUE, FALSE}
    /\ (runner = "Compiled") =>
           (rootEventMode = "EventIsValue" /\ ~hasExecuteHooks /\ execPath = "AllDefault" /\ ~hasSiblingField)
    /\ (execPath # "Wrapped") => (wrapperOp = "PassThrough")
    /\ (execPath = "Hybrid") => (rootEventMode = "CustomRootResolver" /\ hasSiblingField)
    /\ (execPath = "AllDefault") => (rootEventMode = "EventIsValue")
    /\ subLocal = SubCtx
    /\ eventCount = 0
    /\ lastEventTree = NoTree
    /\ routedPlan = "InheritOnly"
    /\ envLocal = SubCtx
    /\ hasRootFieldLocal = FALSE
    /\ rootFieldTarget = ""
    /\ rootFieldTree = NoTree
    /\ rootHookLocal = SubCtx
    /\ childNodeLocal = SubCtx
    /\ item1Local = SubCtx
    /\ item2Local = SubCtx
    /\ siblingLocalTree = NoTree
    /\ sameNameDepth2Tree = NoTree
    /\ sawEvent1Clean = FALSE

ProcessEvent(evTree) ==
    /\ eventCount < MaxEvents
    /\ eventCount' = eventCount + 1
    /\ lastEventTree' = evTree
    /\ sawEvent1Clean' = (eventCount = 1 /\ lastEventTree.kind # "None" /\ evTree.kind = "None")
    /\ IF runner = "Compiled" THEN
           /\ routedPlan' = "InheritOnly"
           /\ envLocal' = subLocal
           /\ hasRootFieldLocal' = FALSE
           /\ rootFieldTarget' = ""
           /\ rootFieldTree' = NoTree
           /\ rootHookLocal' = subLocal
           /\ childNodeLocal' = subLocal
           /\ item1Local' = subLocal
           /\ item2Local' = subLocal
           /\ siblingLocalTree' = NoTree
           /\ sameNameDepth2Tree' = NoTree
       ELSE
           LET r == RouteEventLocal(subLocal, rootEventMode, evTree)
               primaryDefaultTree ==
                   ForDefaultField(r.hasRootFieldLocal, r.rootFieldTarget, r.rootFieldTree, PrimaryField, 1)
               primaryTree ==
                   IF rootEventMode = "EventIsValue" THEN
                       IF execPath = "Wrapped" THEN ApplyWrapperToTree(primaryDefaultTree, wrapperOp)
                       ELSE primaryDefaultTree
                   ELSE
                       IF execPath = "Wrapped" THEN ApplyWrapperToTree(NoTree, wrapperOp)
                       ELSE NoTree
               sibTree ==
                   IF hasSiblingField THEN
                       ForDefaultField(r.hasRootFieldLocal, r.rootFieldTarget, r.rootFieldTree, SiblingField, 1)
                   ELSE NoTree
               depth2Tree ==
                   ForDefaultField(r.hasRootFieldLocal, r.rootFieldTarget, r.rootFieldTree, PrimaryField, 2)
           IN
           /\ routedPlan' = r.plan
           /\ envLocal' = r.envLocal
           /\ hasRootFieldLocal' = r.hasRootFieldLocal
           /\ rootFieldTarget' = r.rootFieldTarget
           /\ rootFieldTree' = r.rootFieldTree
           /\ rootHookLocal' = r.envLocal
           /\ childNodeLocal' = EvalNode(primaryTree, r.envLocal)
           /\ item1Local' = EvalItem(primaryTree, r.envLocal, 1)
           /\ item2Local' = EvalItem(primaryTree, r.envLocal, 2)
           /\ siblingLocalTree' = sibTree
           /\ sameNameDepth2Tree' = depth2Tree
    /\ UNCHANGED <<rootEventMode, runner, hasExecuteHooks, execPath, wrapperOp,
                   hasSiblingField, subLocal>>

Terminated ==
    /\ eventCount = MaxEvents
    /\ UNCHANGED vars

Next ==
    \/ \E t \in EventTrees : ProcessEvent(t)
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* INVARIANTS
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ rootEventMode \in Modes
    /\ runner \in {"Compiled", "Dynamic"}
    /\ hasExecuteHooks \in {TRUE, FALSE}
    /\ execPath \in ExecPaths
    /\ wrapperOp \in WrapperOps
    /\ hasSiblingField \in {TRUE, FALSE}
    /\ routedPlan \in Plans
    /\ eventCount \in 0..MaxEvents

RootWrapperOuterScopeConsistent ==
    (eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue"
        /\ execPath = "Wrapped" /\ wrapperOp = "OuterScope") =>
        childNodeLocal = ApplyUpd(EvalNode(lastEventTree, subLocal), WrapperUpd)

RootHookSeesEventNodeLocal ==
    (eventCount > 0 /\ runner = "Dynamic") =>
        rootHookLocal = EvalNode(lastEventTree, subLocal)

CustomResolverNoRootFieldLocal ==
    (eventCount > 0 /\ rootEventMode = "CustomRootResolver") =>
        (~hasRootFieldLocal /\ rootFieldTree.kind = "None")

NoForeignRootFieldLeak ==
    (eventCount > 0) =>
        (siblingLocalTree.kind = "None" /\ sameNameDepth2Tree.kind = "None")

RootFieldLocalCanonical ==
    (eventCount > 0) =>
        (IF hasRootFieldLocal THEN
             rootFieldTree.kind = "List" /\ HasAnyItem(rootFieldTree.items)
         ELSE
             rootFieldTree.kind = "None")

ChildAndItemsExact ==
    (eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue" /\ wrapperOp = "PassThrough") =>
        /\ childNodeLocal = EvalNode(lastEventTree, subLocal)
        /\ item1Local = EvalItem(lastEventTree, subLocal, 1)
        /\ item2Local = EvalItem(lastEventTree, subLocal, 2)

WrapperApplyOnTopAndClearExact ==
    (eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue" /\ execPath = "Wrapped") =>
        /\ (wrapperOp = "ApplyOnTop" =>
               /\ childNodeLocal = ApplyUpd(EvalNode(lastEventTree, subLocal), WrapperUpd)
               /\ item1Local = ApplyUpd(EvalItem(lastEventTree, subLocal, 1), WrapperUpd)
               /\ item2Local = ApplyUpd(EvalItem(lastEventTree, subLocal, 2), WrapperUpd))
        /\ (wrapperOp = "Clear" =>
               /\ childNodeLocal = EmptyCtx
               /\ item1Local = EmptyCtx
               /\ item2Local = EmptyCtx)

NoCrossEventLeakage ==
    (sawEvent1Clean /\ wrapperOp = "PassThrough") =>
        /\ envLocal = subLocal
        /\ ~hasRootFieldLocal
        /\ rootHookLocal = subLocal
        /\ childNodeLocal = subLocal
        /\ item1Local = subLocal
        /\ item2Local = subLocal

NoUnusedAllocOnIdentity ==
    (eventCount > 0 /\ runner = "Dynamic" /\ TreeShapeOf(CanonicalizeTree(lastEventTree)) \in {"None", "ListOnly"}) =>
        routedPlan \in {"InheritOnly", "InheritWithRootItems"}

\* ---------------------------------------------------------------------------
\* REACHABILITY PROBES (every plan, mode, wrapper op, runner, and clean Event 2)
\* ---------------------------------------------------------------------------

ProbePlanInheritOnly ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ routedPlan = "InheritOnly")

ProbePlanApplyNodeOnly ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ routedPlan = "ApplyNodeOnly")

ProbePlanInheritWithRootItems ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ routedPlan = "InheritWithRootItems")

ProbePlanApplyNodeWithRootItems ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ routedPlan = "ApplyNodeWithRootItems")

ProbeCustomScopedList ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "CustomRootResolver"
        /\ lastEventTree = ScopedWithItems(ExtOne("A", 2), ItemsReal))

ProbeWrapperOuterScopeOnScopedList ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue"
        /\ execPath = "Wrapped" /\ wrapperOp = "OuterScope"
        /\ lastEventTree = ScopedWithItems(ExtOne("A", 2), ItemsReal))

ProbeWrapperApplyOnTopOnScopedList ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue"
        /\ execPath = "Wrapped" /\ wrapperOp = "ApplyOnTop"
        /\ lastEventTree = ScopedWithItems(ExtOne("A", 2), ItemsReal))

ProbeWrapperClearOnScopedList ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue"
        /\ execPath = "Wrapped" /\ wrapperOp = "Clear"
        /\ lastEventTree = ScopedWithItems(ExtOne("A", 2), ItemsReal))

ProbeNonCanonicalCollapsed ==
    ~(eventCount > 0 /\ runner = "Dynamic" /\ rootEventMode = "EventIsValue"
        /\ lastEventTree = ScopedWithItems(ExtOne("A", 2), ItemsAllNone)
        /\ routedPlan = "ApplyNodeOnly")

ProbeSecondEventClean ==
    ~sawEvent1Clean

ProbeCompiled ==
    ~(eventCount > 0 /\ runner = "Compiled")

=============================================================================
