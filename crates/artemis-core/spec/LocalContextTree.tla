-------------------------- MODULE LocalContextTree --------------------------
\* Explicit canonical state machine for `LocalContextUpdate`, `LocalContextTree`,
\* `ResolvedValue`, and `WithLocal::into_resolve_output`:
\*   - crates/artemis-core/src/local_context.rs (`tree_transition_plan`,
\*     `LocalContextTree::transition`, `LocalContextTree::canonicalize`,
\*     `LocalContextUpdate::compose`, `LocalContextUpdate::and_with_arc`)
\*   - crates/artemis-server/src/local.rs (`WithLocal::into_resolve_output`,
\*     `WithLocal::with_update`)
\*
\* `TransitionPlan(state, mode, updKind)` is the exact 24-row transition table
\* of `tree_transition_plan` in `src/local_context.rs`, over every
\* `(TreeStateKind, TreeComposeMode, UpdateKind)` triple.
\*
\* Algebraic structure:
\*   - `(Option<LocalContextUpdate>, compose_opt, None)` is a monoid.
\*   - `Option<LocalContextTree>` is a bimodule over that monoid:
\*       * Left action (`OuterScope`):  eval(u . T, base, p) = eval(T, base.apply(u), p)
\*       * Right action (`ApplyOnTop`): eval(T . u, base, p) = eval(T, base, p).apply(u)
\*
\* Bounds:
\*   - 2 concrete Rust TypeIds ("A", "B")
\*   - Value domain {0, 1, 2, 3} where 0 = absent, 1 = base request value,
\*     2 = initial/inner value, 3 = applied/outer value
\*   - 2 list items (indices 1..2)
\*   - Up to MaxSteps = 2 sequential operations (also verified at MaxSteps = 3)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxSteps

Keys == {"A", "B"}
Vals == {0, 1, 2, 3}
EmptyCtx == [k \in Keys |-> 0]
BaseCtx  == [A |-> 1, B |-> 1]

Dom(m) == {k \in Keys : m[k] # 0}

\* Constructors matching LocalContextUpdate variants.
ExtOne(k, v)  == [kind |-> "ExtendOne",  key |-> k, val |-> v, entries |-> EmptyCtx, ctx |-> EmptyCtx]
ExtMany(m)    == [kind |-> "ExtendMany", key |-> "A", val |-> 0, entries |-> m, ctx |-> EmptyCtx]
Repl(c)       == [kind |-> "Replace",    key |-> "A", val |-> 0, entries |-> EmptyCtx, ctx |-> c]
NoUpd         == [kind |-> "None",       key |-> "A", val |-> 0, entries |-> EmptyCtx, ctx |-> EmptyCtx]

ActionUpdates == {
    ExtOne("A", 3),
    ExtOne("B", 3),
    ExtMany([A |-> 3, B |-> 3]),
    ExtMany([A |-> 3, B |-> 0]),   \* 1-entry ExtendMany (must canonicalize to ExtendOne)
    ExtMany([A |-> 0, B |-> 0]),   \* 0-entry empty ExtendMany (must canonicalize to Noop/None)
    Repl(EmptyCtx),                \* clear_local() / WithLocal::clear()
    Repl([A |-> 0, B |-> 3])       \* replace_local(fresh) / WithLocal::replace_with()
}

\* Constructors matching Option<Box<LocalContextTree>>.
NoTree                  == [kind |-> "None",   update |-> NoUpd, hasItems |-> FALSE, items |-> <<>>]
ScopedNoItems(u)        == [kind |-> "Scoped", update |-> u,     hasItems |-> FALSE, items |-> <<>>]
ScopedWithItems(u, its) == [kind |-> "Scoped", update |-> u,     hasItems |-> TRUE,  items |-> its]
ListTree(its)           == [kind |-> "List",   update |-> NoUpd, hasItems |-> TRUE,  items |-> its]

\* ---------------------------------------------------------------------------
\* CANONICAL UPDATE OPERATIONS (src/local_context.rs)
\* ---------------------------------------------------------------------------

\* canonical_extend_map(entries) -> Option<LocalContextUpdate>
CanonicalExtendMap(m) ==
    LET d == Dom(m) IN
    IF Cardinality(d) = 0 THEN NoUpd
    ELSE IF Cardinality(d) = 1 THEN
        LET k == CHOOSE x \in d : TRUE IN ExtOne(k, m[k])
    ELSE ExtMany(m)

\* LocalContextUpdate::canonicalize(u) -> Option<LocalContextUpdate>
CanonicalizeUpdate(u) ==
    IF u.kind = "ExtendMany" THEN CanonicalExtendMap(u.entries)
    ELSE u

\* LocalContextUpdate::update_kind(&self)
UpdateKindOf(u) ==
    IF u.kind = "ExtendOne" THEN "Extend"
    ELSE IF u.kind = "ExtendMany" THEN
        IF Dom(u.entries) = {} THEN "Noop" ELSE "Extend"
    ELSE "Replace"

\* LocalContextUpdate::contains_type_id(&self, k)
UpdateContainsKey(u, k) ==
    IF u.kind = "ExtendOne" THEN u.key = k
    ELSE IF u.kind = "ExtendMany" THEN u.entries[k] # 0
    ELSE FALSE

\* LocalContext::apply(c, u)
ApplyUpd(c, u) ==
    IF u.kind = "None" THEN c
    ELSE IF u.kind = "ExtendOne" THEN [c EXCEPT ![u.key] = u.val]
    ELSE IF u.kind = "ExtendMany" THEN
        [k \in Keys |-> IF u.entries[k] # 0 THEN u.entries[k] ELSE c[k]]
    ELSE u.ctx

\* LocalContextUpdate::compose(inner, outer)
Compose(inner, outer) ==
    IF outer.kind = "Replace" THEN
        outer
    ELSE IF inner.kind = "Replace" THEN
        Repl(ApplyUpd(inner.ctx, outer))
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
    ELSE \* ExtendMany + ExtendMany
        LET merged == [k \in Keys |->
            IF outer.entries[k] # 0 THEN outer.entries[k]
            ELSE inner.entries[k]]
            canon == CanonicalExtendMap(merged)
        IN IF canon.kind = "None" THEN ExtMany(EmptyCtx) ELSE canon

\* LocalContextUpdate::and_with_arc(prev, k, v)
AndWith(prev, k, v) ==
    IF prev.kind = "ExtendOne" THEN
        IF prev.key = k THEN ExtOne(k, v)
        ELSE ExtMany([x \in Keys |-> IF x = k THEN v ELSE IF x = prev.key THEN prev.val ELSE 0])
    ELSE IF prev.kind = "ExtendMany" THEN
        CanonicalExtendMap([prev.entries EXCEPT ![k] = v])
    ELSE \* Replace
        Repl([prev.ctx EXCEPT ![k] = v])

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE (tree_transition_plan in src/local_context.rs)
\* ---------------------------------------------------------------------------

TreeStateKindOf(t) ==
    IF t.kind = "None" THEN "None"
    ELSE IF t.kind = "List" THEN "ListOnly"
    ELSE IF t.hasItems THEN "ScopedList"
    ELSE "ScopedOnly"

\* Exact 24-row transition table over (TreeStateKind, TreeComposeMode, UpdateKind).
TransitionPlan(state, mode, updKind) ==
    IF updKind = "Noop" THEN
        IF state \in {"None", "ScopedOnly"}
        THEN [node |-> "Keep", items |-> "Drop"]
        ELSE [node |-> "Keep", items |-> "Preserve"]
    ELSE IF mode = "OuterScope" THEN
        IF state = "None" THEN [node |-> "UseIncoming", items |-> "Drop"]
        ELSE IF state = "ListOnly" THEN [node |-> "UseIncoming", items |-> "Preserve"]
        ELSE IF state = "ScopedOnly" THEN [node |-> "ComposeOuterOverInner", items |-> "Drop"]
        ELSE [node |-> "ComposeOuterOverInner", items |-> "Preserve"]
    ELSE \* mode = "ApplyOnTop"
        IF updKind = "Replace" THEN
            [node |-> "UseIncoming", items |-> "Drop"]
        ELSE \* updKind = "Extend"
            IF state = "None" THEN [node |-> "UseIncoming", items |-> "Drop"]
            ELSE IF state = "ScopedOnly" THEN [node |-> "ComposeInnerThenIncoming", items |-> "Drop"]
            ELSE IF state = "ListOnly" THEN [node |-> "UseIncoming", items |-> "PushExtend"]
            ELSE [node |-> "ComposeInnerThenIncoming", items |-> "PushExtend"]

\* ---------------------------------------------------------------------------
\* CANONICAL TREE OPERATIONS (src/local_context.rs)
\* ---------------------------------------------------------------------------

CanonicalizeLeaf(t) ==
    IF t.kind = "None" THEN NoTree
    ELSE
        LET u == CanonicalizeUpdate(t.update) IN
        IF u.kind = "None" THEN NoTree ELSE ScopedNoItems(u)

CanonicalizeItems(its) ==
    LET mapped == [i \in 1..Len(its) |-> CanonicalizeLeaf(its[i])] IN
    IF \E i \in 1..Len(mapped) : mapped[i].kind # "None"
    THEN [has |-> TRUE, items |-> mapped]
    ELSE [has |-> FALSE, items |-> <<>>]

CanonicalizeTree(t) ==
    IF t.kind = "None" THEN NoTree
    ELSE IF t.kind = "List" THEN
        LET ci == CanonicalizeItems(t.items) IN
        IF ci.has THEN ListTree(ci.items) ELSE NoTree
    ELSE \* Scoped
        LET cu == CanonicalizeUpdate(t.update)
            ci == IF t.hasItems THEN CanonicalizeItems(t.items) ELSE [has |-> FALSE, items |-> <<>>]
        IN IF cu.kind # "None" THEN
               IF ci.has THEN ScopedWithItems(cu, ci.items) ELSE ScopedNoItems(cu)
           ELSE IF ci.has THEN ListTree(ci.items)
           ELSE NoTree

ListFixed(its) ==
    LET ci == CanonicalizeItems(its) IN
    IF ci.has THEN ListTree(ci.items) ELSE NoTree

\* apply_extend_to_child on leaf items (src/local_context.rs). `ext` is
\* re-layered on top of a surviving child because `T` and `Arc<T>` are separate
\* keys that both answer lookups of `T` (order between them is checked in
\* tests/local_context/states.rs, not here, where keys are independent).
PushExtendLeaf(child, ext) ==
    IF child.kind = "None" THEN NoTree
    ELSE IF child.update.kind = "Replace" THEN
        ScopedNoItems(Repl(ApplyUpd(child.update.ctx, ext)))
    ELSE IF child.update.kind = "ExtendOne" THEN
        IF UpdateContainsKey(ext, child.update.key) THEN NoTree
        ELSE ScopedNoItems(Compose(child.update, ext))
    ELSE \* ExtendMany
        IF \A k \in Dom(child.update.entries) : UpdateContainsKey(ext, k) THEN NoTree
        ELSE ScopedNoItems(Compose(child.update, ext))

PushExtendItems(its, ext) ==
    LET mapped == [i \in 1..Len(its) |-> PushExtendLeaf(its[i], ext)] IN
    IF \E i \in 1..Len(mapped) : mapped[i].kind # "None"
    THEN [has |-> TRUE, items |-> mapped]
    ELSE [has |-> FALSE, items |-> <<>>]

\* LocalContextTree::transition(tree, mode, update)
Transition(t, mode, u) ==
    LET ct       == CanonicalizeTree(t)
        state    == TreeStateKindOf(ct)
        updKind  == UpdateKindOf(u)
        plan     == TransitionPlan(state, mode, updKind)
        incoming == CanonicalizeUpdate(u)
        nextItems ==
            IF plan.items = "Drop" THEN [has |-> FALSE, items |-> <<>>]
            ELSE IF plan.items = "Preserve" THEN [has |-> ct.hasItems, items |-> ct.items]
            ELSE \* PushExtend
                PushExtendItems(ct.items, incoming)
        nextUpd ==
            IF plan.node = "Keep" THEN ct.update
            ELSE IF plan.node = "UseIncoming" THEN incoming
            ELSE IF plan.node = "ComposeOuterOverInner" THEN Compose(incoming, ct.update)
            ELSE \* ComposeInnerThenIncoming
                Compose(ct.update, incoming)
    IN IF nextUpd.kind # "None" THEN
           IF nextItems.has THEN ScopedWithItems(nextUpd, nextItems.items)
           ELSE ScopedNoItems(nextUpd)
       ELSE IF nextItems.has THEN ListTree(nextItems.items)
       ELSE NoTree

\* Evaluation (LocalContextTree::split_for_value).
EvalTreeNode(t, b) ==
    IF t.kind = "Scoped" THEN ApplyUpd(b, t.update) ELSE b

EvalTreeItem(t, b, i) ==
    LET nodeCtx == EvalTreeNode(t, b) IN
    IF t.hasItems /\ i <= Len(t.items)
    THEN EvalTreeNode(t.items[i], nodeCtx)
    ELSE nodeCtx

\* Reference semantics for arbitrary interleavings of OuterScope & ApplyOnTop.
RECURSIVE EvalRefNode(_, _, _)
EvalRefNode(initT, opSeq, b) ==
    IF Len(opSeq) = 0 THEN EvalTreeNode(initT, b)
    ELSE
        LET last == opSeq[Len(opSeq)]
            prev == SubSeq(opSeq, 1, Len(opSeq) - 1)
        IN IF last.op = "WithLocalWrap"
           THEN EvalRefNode(initT, prev, ApplyUpd(b, last.u))
           ELSE ApplyUpd(EvalRefNode(initT, prev, b), last.u)

RECURSIVE EvalRefItem(_, _, _, _)
EvalRefItem(initT, opSeq, b, i) ==
    IF Len(opSeq) = 0 THEN EvalTreeItem(initT, b, i)
    ELSE
        LET last == opSeq[Len(opSeq)]
            prev == SubSeq(opSeq, 1, Len(opSeq) - 1)
        IN IF last.op = "WithLocalWrap"
           THEN EvalRefItem(initT, prev, ApplyUpd(b, last.u), i)
           ELSE ApplyUpd(EvalRefItem(initT, prev, b, i), last.u)

\* Canonical predicates.
IsCanonicalUpdate(u) ==
    u.kind = "ExtendMany" => Cardinality(Dom(u.entries)) >= 2

IsCanonicalLeaf(t) ==
    \/ t.kind = "None"
    \/ (t.kind = "Scoped" /\ ~t.hasItems /\ t.update.kind # "None" /\ IsCanonicalUpdate(t.update))

IsCanonicalTree(t) ==
    IF t.kind = "None" THEN ~t.hasItems
    ELSE IF t.kind = "List" THEN
        /\ t.hasItems
        /\ Len(t.items) > 0
        /\ \E i \in 1..Len(t.items) : t.items[i].kind # "None"
        /\ \A i \in 1..Len(t.items) : IsCanonicalLeaf(t.items[i])
    ELSE \* Scoped
        /\ t.update.kind # "None"
        /\ IsCanonicalUpdate(t.update)
        /\ t.hasItems =>
            (/\ Len(t.items) > 0
             /\ \E i \in 1..Len(t.items) : t.items[i].kind # "None"
             /\ \A i \in 1..Len(t.items) : IsCanonicalLeaf(t.items[i]))

\* ---------------------------------------------------------------------------
\* STATE MACHINE
\* ---------------------------------------------------------------------------

InitTrees == {
    NoTree,
    ScopedNoItems(ExtOne("A", 2)),
    ScopedNoItems(Repl(EmptyCtx)),
    ListFixed(<<ScopedNoItems(ExtOne("A", 2)), NoTree>>),
    ListFixed(<<ScopedNoItems(Repl(EmptyCtx)), ScopedNoItems(ExtOne("B", 2))>>),
    ListFixed(<<ScopedNoItems(ExtMany(EmptyCtx)), NoTree>>)
}

VARIABLES
    initTree,   \* initial canonical tree before ops
    tree,       \* current LocalContextTree
    ops,        \* sequence of operations applied
    step        \* model-only step bound (0..MaxSteps)

vars == <<initTree, tree, ops, step>>

Init ==
    /\ initTree \in InitTrees
    /\ tree = initTree
    /\ ops = <<>>
    /\ step = 0

\* ResolvedValue::with_update / with_local / replace_local / clear_local
RvWithUpdate(u) ==
    /\ step < MaxSteps
    /\ tree' = Transition(tree, "ApplyOnTop", u)
    /\ ops' = Append(ops, [op |-> "RvUpdate", u |-> u])
    /\ step' = step + 1
    /\ UNCHANGED initTree

\* WithLocal<T>::into_resolve_output / LocalContextTree::compose_outer
WrapWithLocal(u) ==
    /\ step < MaxSteps
    /\ tree' = Transition(tree, "OuterScope", u)
    /\ ops' = Append(ops, [op |-> "WithLocalWrap", u |-> u])
    /\ step' = step + 1
    /\ UNCHANGED initTree

\* LocalContextUpdate::and_with_arc on a Scoped non-list node
UpdateAndWith(k) ==
    /\ step < MaxSteps
    /\ tree.kind = "Scoped" /\ ~tree.hasItems
    /\ tree' = ScopedNoItems(AndWith(tree.update, k, 3))
    /\ ops' = Append(ops, [op |-> "AndWith", u |-> ExtOne(k, 3)])
    /\ step' = step + 1
    /\ UNCHANGED initTree

Done ==
    /\ step = MaxSteps
    /\ UNCHANGED vars

Next ==
    \/ \E u \in ActionUpdates : RvWithUpdate(u)
    \/ \E u \in ActionUpdates : WrapWithLocal(u)
    \/ \E k \in Keys : UpdateAndWith(k)
    \/ Done

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* INVARIANTS
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ step \in 0..MaxSteps
    /\ Len(ops) = step
    /\ tree.kind \in {"None", "Scoped", "List"}

\* LocalContextUpdate::compose matches sequential LocalContext::apply, is
\* canonical whenever non-empty, and agrees with and_with_arc.
UpdateAlgebraicLaws ==
    step = 0 =>
        (/\ \A u1 \in ActionUpdates : \A u2 \in ActionUpdates :
                LET c == Compose(u1, u2) IN
                /\ ApplyUpd(BaseCtx, c) = ApplyUpd(ApplyUpd(BaseCtx, u1), u2)
                /\ ((UpdateKindOf(u1) # "Noop" \/ UpdateKindOf(u2) # "Noop")
                    => IsCanonicalUpdate(c))
         /\ \A u \in ActionUpdates : \A k \in Keys :
                LET a == AndWith(u, k, 3) IN
                /\ IsCanonicalUpdate(a)
                /\ ApplyUpd(BaseCtx, a) = ApplyUpd(ApplyUpd(BaseCtx, u), ExtOne(k, 3)))

\* Associativity of LocalContextUpdate::compose over every triple.
UpdateComposeAssociative ==
    step = 0 =>
        \A u1 \in ActionUpdates : \A u2 \in ActionUpdates : \A u3 \in ActionUpdates :
            ApplyUpd(BaseCtx, Compose(Compose(u1, u2), u3)) =
            ApplyUpd(BaseCtx, Compose(u1, Compose(u2, u3)))

ClearLocalClearsItems ==
    (Len(ops) > 0 /\ ops[Len(ops)].op = "RvUpdate" /\ ops[Len(ops)].u = Repl(EmptyCtx))
        => (/\ EvalTreeNode(tree, BaseCtx) = EmptyCtx
            /\ \A i \in 1..2 : EvalTreeItem(tree, BaseCtx, i) = EmptyCtx)

ReplaceLocalReplacesItems ==
    (Len(ops) > 0 /\ ops[Len(ops)].op = "RvUpdate" /\ ops[Len(ops)].u.kind = "Replace")
        => (/\ EvalTreeNode(tree, BaseCtx) = ops[Len(ops)].u.ctx
            /\ \A i \in 1..2 : EvalTreeItem(tree, BaseCtx, i) = ops[Len(ops)].u.ctx)

NodeSemanticsMatch ==
    EvalTreeNode(tree, BaseCtx) = EvalRefNode(initTree, ops, BaseCtx)

ItemSemanticsMatch ==
    \A i \in 1..2 : EvalTreeItem(tree, BaseCtx, i) = EvalRefItem(initTree, ops, BaseCtx, i)

TreeCanonical == IsCanonicalTree(tree)

\* ---------------------------------------------------------------------------
\* REACHABILITY PROBES (every probe must be reached!)
\* ---------------------------------------------------------------------------

ProbeRvClearOnList           == ~(initTree.kind = "List" /\ Len(ops) = 1 /\ ops[1].op = "RvUpdate" /\ ops[1].u = Repl(EmptyCtx) /\ ~tree.hasItems)
ProbeRvReplaceOnList         == ~(initTree.kind = "List" /\ Len(ops) = 1 /\ ops[1].op = "RvUpdate" /\ ops[1].u = Repl([A |-> 0, B |-> 3]) /\ ~tree.hasItems)
ProbeRvExtendDropsItems      == ~(initTree = ListFixed(<<ScopedNoItems(ExtOne("A", 2)), NoTree>>) /\ Len(ops) = 1 /\ ops[1].op = "RvUpdate" /\ ops[1].u = ExtOne("A", 3) /\ ~tree.hasItems)
ProbeRvExtendOnItemClear     == ~(initTree = ListFixed(<<ScopedNoItems(Repl(EmptyCtx)), ScopedNoItems(ExtOne("B", 2))>>) /\ Len(ops) = 1 /\ ops[1].op = "RvUpdate" /\ ops[1].u = ExtOne("A", 3) /\ tree.hasItems)
ProbeNestedWithLocalObj      == ~(initTree = ScopedNoItems(ExtOne("A", 2)) /\ Len(ops) = 1 /\ ops[1].op = "WithLocalWrap" /\ ops[1].u = ExtOne("A", 3))
ProbeNestedWithLocalList     == ~(initTree.kind = "List" /\ Len(ops) = 1 /\ ops[1].op = "WithLocalWrap" /\ ops[1].u = ExtOne("A", 3) /\ tree.hasItems)
ProbeNoopPreservesNone       == ~(initTree = NoTree /\ Len(ops) = 1 /\ ops[1].u = ExtMany(EmptyCtx) /\ tree = NoTree)
ProbeInterleavedBimodule     == ~(Len(ops) = 2 /\ ops[1].op = "WithLocalWrap" /\ ops[2].op = "RvUpdate" /\ initTree.kind = "List")
ProbeAndWith                 == ~(Len(ops) > 0 /\ ops[Len(ops)].op = "AndWith")
ProbeScopedList              == ~(tree.kind = "Scoped" /\ tree.hasItems)
ProbeScopedObject            == ~(tree.kind = "Scoped" /\ ~tree.hasItems)
ProbeListOnly                == tree.kind # "List"
ProbeNoneTree                == tree.kind # "None"
=============================================================================
