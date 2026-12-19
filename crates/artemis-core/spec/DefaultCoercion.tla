-------------------------- MODULE DefaultCoercion --------------------------
\* Model of the explicit 3-state DFS default-value coercion machine in
\* crates/artemis-core/src/schema_builder/mod.rs (`DefaultCoercionState` +
\* `resolve_input_field_default_by_idx`).
\*
\* Explores all possible directed dependency graphs over two input-object fields
\* {1, 2} (including empty, chains, self-loops, and mutual 2-cycles) plus
\* unrelated extra InputObject types in the schema.
\*
\* Rerun: see crates/artemis-core/spec/README.md.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Fields,         \* e.g. {1, 2}
    MaxExtraInputs  \* unrelated InputObject types (e.g. 0..2)

VARIABLES
    \* Non-deterministic schema topology chosen in Init:
    \*   dep[f] = 0 means field f's default does not depend on any other field;
    \*   dep[f] = g (g \in Fields) means coercing f's default omits field g and
    \*   requires g's coerced default.
    dep,            \* [f \in Fields -> Fields \cup {0}]
    extraInputs,    \* unrelated InputObject definitions in the schema

    \* ---- Explicit DefaultCoercionState (src/schema_builder/mod.rs) ----
    \*   "Pending" | "InProgress" | "ResolvedOk" | "ResolvedErr"
    state,          \* [f \in Fields -> state]
    valueDepth,     \* [f \in Fields -> Nat] coerced nesting depth (0 for base, 1+dep for DAG)
    evalCount,      \* [f \in Fields -> Nat] number of times f transitioned Pending -> InProgress
    stack,          \* active DFS call stack of fields
    nextRoot,       \* outer loop cursor iterating over Fields
    done            \* TRUE once coerce_schema_defaults finishes

vars == <<dep, extraInputs, state, valueDepth, evalCount, stack, nextRoot, done>>

StepDep(x) == IF x = 0 THEN 0 ELSE dep[x]

\* True iff following dep edges from f eventually cycles (exact for |Fields| <= 3).
HasCycleFrom(f) ==
    LET s1 == StepDep(f)
        s2 == StepDep(s1)
        s3 == StepDep(s2)
    IN s1 # 0 /\ s2 # 0 /\ s3 # 0

Init ==
    /\ dep \in [Fields -> Fields \cup {0}]
    /\ extraInputs \in 0..MaxExtraInputs
    /\ state = [f \in Fields |-> "Pending"]
    /\ valueDepth = [f \in Fields |-> 0]
    /\ evalCount = [f \in Fields |-> 0]
    /\ stack = <<>>
    /\ nextRoot = 1
    /\ done = FALSE

\* Outer loop starts DFS on nextRoot if still Pending, or advances cursor if already Resolved.
StartRoot ==
    /\ ~done
    /\ stack = <<>>
    /\ IF nextRoot > Cardinality(Fields)
       THEN /\ done' = TRUE
            /\ UNCHANGED <<dep, extraInputs, state, valueDepth, evalCount, stack, nextRoot>>
       ELSE IF state[nextRoot] = "Pending"
            THEN /\ state' = [state EXCEPT ![nextRoot] = "InProgress"]
                 /\ evalCount' = [evalCount EXCEPT ![nextRoot] = evalCount[nextRoot] + 1]
                 /\ stack' = <<nextRoot>>
                 /\ UNCHANGED <<dep, extraInputs, valueDepth, nextRoot, done>>
            ELSE \* Already Resolved: O(1) cache hit, advance cursor
                 /\ nextRoot' = nextRoot + 1
                 /\ UNCHANGED <<dep, extraInputs, state, valueDepth, evalCount, stack, done>>

\* Step top of DFS stack: inspect dep[top] per DefaultCoercionState
StepStack ==
    /\ ~done
    /\ Len(stack) > 0
    /\ LET f == stack[Len(stack)]
           d == dep[f]
       IN
       IF d = 0
       THEN \* Leaf default: resolves immediately with depth 0
            /\ state' = [state EXCEPT ![f] = "ResolvedOk"]
            /\ valueDepth' = [valueDepth EXCEPT ![f] = 0]
            /\ stack' = SubSeq(stack, 1, Len(stack) - 1)
            /\ nextRoot' = IF Len(stack) = 1 THEN nextRoot + 1 ELSE nextRoot
            /\ UNCHANGED <<dep, extraInputs, evalCount, done>>
       ELSE CASE state[d] = "Pending" ->
                   \* Push dependency onto stack: Pending -> InProgress
                   /\ state' = [state EXCEPT ![d] = "InProgress"]
                   /\ evalCount' = [evalCount EXCEPT ![d] = evalCount[d] + 1]
                   /\ stack' = Append(stack, d)
                   /\ UNCHANGED <<dep, extraInputs, valueDepth, nextRoot, done>>
              [] state[d] = "InProgress" ->
                   \* Cycle detected immediately! Resolve f with Err.
                   /\ state' = [state EXCEPT ![f] = "ResolvedErr"]
                   /\ stack' = SubSeq(stack, 1, Len(stack) - 1)
                   /\ nextRoot' = IF Len(stack) = 1 THEN nextRoot + 1 ELSE nextRoot
                   /\ UNCHANGED <<dep, extraInputs, valueDepth, evalCount, done>>
              [] state[d] = "ResolvedOk" ->
                   \* Dependency already coerced cleanly: finish f with depth 1 + dep depth.
                   /\ state' = [state EXCEPT ![f] = "ResolvedOk"]
                   /\ valueDepth' = [valueDepth EXCEPT ![f] = valueDepth[d] + 1]
                   /\ stack' = SubSeq(stack, 1, Len(stack) - 1)
                   /\ nextRoot' = IF Len(stack) = 1 THEN nextRoot + 1 ELSE nextRoot
                   /\ UNCHANGED <<dep, extraInputs, evalCount, done>>
              [] state[d] = "ResolvedErr" ->
                   \* Dependency failed (circular): propagate error without re-entering.
                   /\ state' = [state EXCEPT ![f] = "ResolvedErr"]
                   /\ stack' = SubSeq(stack, 1, Len(stack) - 1)
                   /\ nextRoot' = IF Len(stack) = 1 THEN nextRoot + 1 ELSE nextRoot
                   /\ UNCHANGED <<dep, extraInputs, valueDepth, evalCount, done>>

Terminated ==
    /\ done
    /\ UNCHANGED vars

Next ==
    \/ StartRoot
    \/ StepStack
    \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(StartRoot) /\ WF_vars(StepStack)

----------------------------------------------------------------------------
\* Safety & liveness invariants

TypeOK ==
    /\ \A f \in Fields : state[f] \in {"Pending", "InProgress", "ResolvedOk", "ResolvedErr"}

\* Every field transitions Pending -> InProgress AT MOST ONCE (strictly O(V + E)).
AtMostOncePerField ==
    \A f \in Fields : evalCount[f] <= 1

\* Depth is bounded by |Fields| - 1 and NEVER grows with unrelated InputObjects.
BoundedAndIndependentOfUnrelated ==
    \A f \in Fields : valueDepth[f] < Cardinality(Fields)

\* Every field whose default reaches a cycle is rejected with ResolvedErr;
\* every acyclic field succeeds with ResolvedOk.
ExactCycleClassification ==
    done => \A f \in Fields :
        IF HasCycleFrom(f)
        THEN state[f] = "ResolvedErr"
        ELSE state[f] = "ResolvedOk"

\* No field remains InProgress once coercion completes.
NoStuckInProgress ==
    done => \A f \in Fields : state[f] \in {"ResolvedOk", "ResolvedErr"}

EventuallyDone == <>done

----------------------------------------------------------------------------
\* Reachability probes (each MUST fail)
ProbeMutualCycle == ~(done /\ dep[1] = 2 /\ dep[2] = 1 /\ state[1] = "ResolvedErr" /\ state[2] = "ResolvedErr")
ProbeSelfCycle   == ~(done /\ dep[1] = 1 /\ state[1] = "ResolvedErr")
ProbeDagChain    == ~(done /\ dep[1] = 2 /\ dep[2] = 0 /\ state[1] = "ResolvedOk" /\ valueDepth[1] = 1)
ProbeExtraInputs == ~(done /\ extraInputs = MaxExtraInputs /\ dep[1] = 1 /\ state[1] = "ResolvedErr")
=============================================================================
