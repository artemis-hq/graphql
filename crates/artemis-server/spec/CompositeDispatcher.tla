------------------------ MODULE CompositeDispatcher ------------------------
\* Model of `CompositeDispatchFuture` in crates/artemis-server/src/composite.rs.
\*
\* Pure transition table mirroring `composite_transition` 1-to-1:
\*   States: BothPending, FirstPending, SecondPending, Done
\*   Events: PollEntered, BothReady, FirstReadySecondPending,
\*           SecondReadyFirstPending, FirstOnlyReady, SecondOnlyReady,
\*           StillPending
\*
\* Unwind & drop safety:
\*   `Future::poll` moves the active state onto the stack and sets `phase = Done`
\*   BEFORE polling either child future. A panic unwind or drop leaves `phase`
\*   in `Done` with neither child retained.

EXTENDS Naturals

Phases == {"BothPending", "FirstPending", "SecondPending", "Done"}
Events == {
    "PollEntered",
    "BothReady",
    "FirstReadySecondPending",
    "SecondReadyFirstPending",
    "FirstOnlyReady",
    "SecondOnlyReady",
    "StillPending"
}
Actions == {
    "PollBoth",
    "PollFirst",
    "PollSecond",
    "TransitionFirstPending",
    "TransitionSecondPending",
    "FinishReady",
    "KeepPending",
    "Trap"
}

Transition(p, e) ==
    CASE p = "BothPending" /\ e = "PollEntered"             -> <<"BothPending", "PollBoth">>
      [] p = "BothPending" /\ e = "BothReady"               -> <<"Done", "FinishReady">>
      [] p = "BothPending" /\ e = "FirstReadySecondPending" -> <<"SecondPending", "TransitionSecondPending">>
      [] p = "BothPending" /\ e = "SecondReadyFirstPending" -> <<"FirstPending", "TransitionFirstPending">>
      [] p = "BothPending" /\ e = "StillPending"            -> <<"BothPending", "KeepPending">>
      [] p = "FirstPending" /\ e = "PollEntered"            -> <<"FirstPending", "PollFirst">>
      [] p = "FirstPending" /\ e = "FirstOnlyReady"         -> <<"Done", "FinishReady">>
      [] p = "FirstPending" /\ e = "StillPending"           -> <<"FirstPending", "KeepPending">>
      [] p = "SecondPending" /\ e = "PollEntered"           -> <<"SecondPending", "PollSecond">>
      [] p = "SecondPending" /\ e = "SecondOnlyReady"       -> <<"Done", "FinishReady">>
      [] p = "SecondPending" /\ e = "StillPending"          -> <<"SecondPending", "KeepPending">>
      [] p = "Done" /\ e = "PollEntered"                    -> <<"Done", "Trap">>
      [] OTHER                                              -> <<"Invalid", "None">>

VARIABLES phase, firstLive, secondLive, trapped

vars == <<phase, firstLive, secondLive, trapped>>

Init ==
    /\ phase = "BothPending"
    /\ firstLive = TRUE
    /\ secondLive = TRUE
    /\ trapped = FALSE

StepBoth(outcome) ==
    /\ phase = "BothPending"
    /\ firstLive /\ secondLive
    /\ Transition(phase, "PollEntered") = <<phase, "PollBoth">>
    /\ LET res == Transition(phase, outcome)
       IN /\ phase' = res[1]
          /\ firstLive' = (outcome \in {"SecondReadyFirstPending", "StillPending"})
          /\ secondLive' = (outcome \in {"FirstReadySecondPending", "StillPending"})
          /\ UNCHANGED trapped

StepFirst(outcome) ==
    /\ phase = "FirstPending"
    /\ firstLive /\ ~secondLive
    /\ Transition(phase, "PollEntered") = <<phase, "PollFirst">>
    /\ LET res == Transition(phase, outcome)
       IN /\ phase' = res[1]
          /\ firstLive' = (outcome = "StillPending")
          /\ secondLive' = FALSE
          /\ UNCHANGED trapped

StepSecond(outcome) ==
    /\ phase = "SecondPending"
    /\ ~firstLive /\ secondLive
    /\ Transition(phase, "PollEntered") = <<phase, "PollSecond">>
    /\ LET res == Transition(phase, outcome)
       IN /\ phase' = res[1]
          /\ firstLive' = FALSE
          /\ secondLive' = (outcome = "StillPending")
          /\ UNCHANGED trapped

\* Panic unwind or future drop leaves `Done` with zero live child futures.
UnwindOrDrop ==
    /\ phase /= "Done"
    /\ phase' = "Done"
    /\ firstLive' = FALSE
    /\ secondLive' = FALSE
    /\ UNCHANGED trapped

RepollDone ==
    /\ phase = "Done"
    /\ Transition(phase, "PollEntered") = <<"Done", "Trap">>
    /\ trapped' = TRUE
    /\ UNCHANGED <<phase, firstLive, secondLive>>

Next ==
    \/ StepBoth("BothReady")
    \/ StepBoth("FirstReadySecondPending")
    \/ StepBoth("SecondReadyFirstPending")
    \/ StepBoth("StillPending")
    \/ StepFirst("FirstOnlyReady")
    \/ StepFirst("StillPending")
    \/ StepSecond("SecondOnlyReady")
    \/ StepSecond("StillPending")
    \/ UnwindOrDrop
    \/ RepollDone

Spec == Init /\ [][Next]_vars

\* Invariants:
TypeOK ==
    /\ phase \in Phases
    /\ firstLive \in BOOLEAN
    /\ secondLive \in BOOLEAN
    /\ trapped \in BOOLEAN

DoneOwnsNoFutures == phase = "Done" => (~firstLive /\ ~secondLive)
SinglePendingMatchesPhase ==
    /\ (phase = "FirstPending" => (firstLive /\ ~secondLive))
    /\ (phase = "SecondPending" => (~firstLive /\ secondLive))
    /\ (phase = "BothPending" => (firstLive /\ secondLive))
NeverRepollsFinishedChild == trapped => (~firstLive /\ ~secondLive)

\* Reachability probes: each is supposed to be reported as violated.
ProbeFirstPending == phase /= "FirstPending"
ProbeSecondPending == phase /= "SecondPending"
ProbeRepollTrapped == ~trapped

=============================================================================
