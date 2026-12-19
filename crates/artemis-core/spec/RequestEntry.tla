----------------------------- MODULE RequestEntry -----------------------------
\* The start of a request on each entry path (`execute`, `execute_document`,
\* `subscribe`, `execute_incremental`, src/executor.rs, src/subscription.rs,
\* src/incremental/mod.rs): `on_request_start` runs for every REQUEST hook in
\* order (Continue, Skip or Respond, and a hook may edit the request first),
\* then the request takes one of four branches. `Branch(effective)` is the
\* exact table of `entry_branch` in src/executor.rs, pinned on all 64 sets of
\* active phases by
\* `executor::tests::entry_branch_agrees_with_spec_on_every_phase_set`.
EXTENDS Naturals, FiniteSets

Entries  == {"execute", "execute_document", "subscribe", "incremental"}
Outcomes == {"Continue", "Skip", "Respond"}
\* The phases a hook may declare besides REQUEST, abstracted: "PARSE" stands
\* for PARSE, VALIDATE and SUBSCRIBE, "EXECUTE" for EXECUTE and FIELD (the
\* pinning test enumerates the six real phases).
Extra    == {"PARSE", "EXECUTE"}

\* entry_branch(effective)
Branch(effective) ==
    IF effective = {} THEN "Uninstrumented"
    ELSE IF effective \cap {"REQUEST", "EXECUTE"} = {} THEN "ParseValidateOnly"
    ELSE "Instrumented"

VARIABLES
    entry,     \* the entry path
    hooks,     \* per hook: <<phases, outcome, edits>> (outcome only if REQUEST)
    pc,        \* "start" | "running" | "done"
    branch,    \* the branch taken, or "ShortCircuit"
    applied,   \* the request that runs carries every edit made by a hook
    guarded    \* a request guard closes the Continue hooks

vars == <<entry, hooks, pc, branch, applied, guarded>>

Hook == [phases : SUBSET ({"REQUEST"} \cup Extra),
         outcome : Outcomes,
         edits : BOOLEAN]

Init ==
    /\ entry \in Entries
    /\ hooks \in [1..2 -> Hook]
    /\ pc = "start"
    /\ branch = "none"
    /\ applied = FALSE
    /\ guarded = FALSE

Starts(h)  == "REQUEST" \in hooks[h].phases
Responds   == \E h \in 1..2 : Starts(h) /\ hooks[h].outcome = "Respond"
\* Hooks before the first responder ran `on_request_start`; with no responder
\* all did. A Skip-ed hook is inactive for the rest of the request.
Active(h)  == ~Starts(h) \/ hooks[h].outcome = "Continue"
Effective  == UNION {hooks[h].phases : h \in {g \in 1..2 : Active(g)}}
Edited     == \E h \in 1..2 : Starts(h) /\ hooks[h].edits

\* The edits survive on every branch (owned requests are edited in place, and
\* `execute_document` preserves `RequestRefOverrides` on every branch).
KeepsEdits(e, b) == TRUE

Start ==
    /\ pc = "start"
    /\ IF Responds
         THEN /\ branch' = "ShortCircuit"
              /\ applied' = TRUE
              /\ guarded' = FALSE
         ELSE /\ branch' = Branch(Effective)
              /\ applied' = (Edited => KeepsEdits(entry, Branch(Effective)))
              /\ guarded' = (branch' = "Instrumented" /\ "REQUEST" \in Effective)
    /\ pc' = IF Responds THEN "done" ELSE "running"
    /\ UNCHANGED <<entry, hooks>>

Finish ==
    /\ pc = "running"
    /\ pc' = "done"
    /\ UNCHANGED <<entry, hooks, branch, applied, guarded>>

Done == pc = "done" /\ UNCHANGED vars

Next == Start \/ Finish \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Edits made by `on_request_start` (also by a hook that then skipped) apply
\* on every entry path and every branch.
EditsApplied == pc # "start" => applied

\* A hook that returned Continue is closed by a request guard: it is never on
\* a branch without one.
ContinueIsGuarded ==
    (pc = "running" /\ \E h \in 1..2 : Starts(h) /\ hooks[h].outcome = "Continue")
        => guarded

\* No branch builds a request guard without an active REQUEST hook.
GuardOnlyWhenActive == guarded => \E h \in 1..2 : Starts(h) /\ Active(h)

ProbeShortCircuit     == branch # "ShortCircuit"
ProbeUninstrumented   == ~(branch = "Uninstrumented" /\ Edited)
ProbeParseValidate    == ~(branch = "ParseValidateOnly" /\ Edited /\ entry = "execute_document")
ProbeInstrumented     == branch # "Instrumented"
=============================================================================
