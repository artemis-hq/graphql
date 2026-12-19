----------------------------- MODULE FieldTiming -----------------------------
\* Explicit model of FieldTimingInstrumentation (src/instrumentation/field_timing.rs) shared
\* by concurrent executions. Each execution has its own session keyed by its
\* ExecutionId; Transition(p, ev) is the exact table of `timing_transition`
\* (8 (TimingPhase, TimingEvent) pairs).
\* The environment: any interleaving of the executions' hooks, and cancellation
\* (future dropped), which ExecuteHooks (src/instrumentation/runners.rs) turns
\* into on_execute_cancelled. The pre-fix model (git history: one shared
\* buffer) violated NoForeignSamples and NoLostSamples.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Execs   \* execution ids sharing one instrumentation instance

\* fields each execution resolves (execution 1 resolves two, others one)
Fields == [e \in Execs |-> IF e = 1 THEN 2 ELSE 1]

Phases  == {"Absent", "Recording"}
Events  == {"ExecuteStart", "FieldEnd", "ExecuteEnd", "ExecuteCancelled"}
Actions == {"Open", "Record", "Publish", "Discard", "Ignore"}

\* timing_transition(phase, event) -> (phase', action)
Transition(p, ev) ==
    CASE ev = "ExecuteStart"                          -> <<"Recording", "Open">>
      [] p = "Recording" /\ ev = "FieldEnd"           -> <<"Recording", "Record">>
      [] p = "Recording" /\ ev = "ExecuteEnd"         -> <<"Absent", "Publish">>
      [] p = "Recording" /\ ev = "ExecuteCancelled"   -> <<"Absent", "Discard">>
      [] p = "Absent" /\ ev \in {"FieldEnd", "ExecuteCancelled"} -> <<"Absent", "Ignore">>
      [] p = "Absent" /\ ev = "ExecuteEnd"            -> <<"Absent", "Publish">>

VARIABLES
    sessions,  \* [e -> samples] for executions with a session (TimingSessions.recording)
    last,      \* TimingSessions.last_finished (what timings() returns)
    exec,      \* per-execution environment: "idle" | "running" | "ended" | "cancelled"
    pending,   \* per-execution: fields whose on_field_end has not fired yet
    attached   \* per-execution: samples attached to that response's tracing

vars == <<sessions, last, exec, pending, attached>>

Phase(e) == IF e \in DOMAIN sessions THEN "Recording" ELSE "Absent"

TypeOK ==
    /\ DOMAIN sessions \subseteq Execs
    /\ \A e \in DOMAIN sessions : sessions[e] \in Seq(Execs)
    /\ last \in Seq(Execs)
    /\ exec \in [Execs -> {"idle", "running", "ended", "cancelled"}]
    /\ pending \in [Execs -> Nat]
    /\ attached \in [Execs -> Seq(Execs)]

Init ==
    /\ sessions = [e \in {} |-> <<>>]
    /\ last = <<>>
    /\ exec = [e \in Execs |-> "idle"]
    /\ pending = [e \in Execs |-> Fields[e]]
    /\ attached = [e \in Execs |-> <<>>]

Remove(f, e) == [x \in DOMAIN f \ {e} |-> f[x]]

\* TimingSessions::apply: the only writer of `sessions` and `last`.
Apply(e, ev) ==
    LET act == Transition(Phase(e), ev)[2] IN
    CASE act = "Open"    -> /\ sessions' = [x \in DOMAIN sessions \cup {e} |->
                                              IF x = e THEN <<>> ELSE sessions[x]]
                            /\ UNCHANGED last
      [] act = "Record"  -> /\ sessions' = [sessions EXCEPT ![e] = Append(@, e)]
                            /\ UNCHANGED last
      [] act = "Publish" -> /\ last' = IF e \in DOMAIN sessions THEN sessions[e] ELSE <<>>
                            /\ sessions' = Remove(sessions, e)
      [] act = "Discard" -> /\ sessions' = Remove(sessions, e)
                            /\ UNCHANGED last
      [] act = "Ignore"  -> UNCHANGED <<sessions, last>>

ExecuteStart(e) ==
    /\ exec[e] = "idle"
    /\ exec' = [exec EXCEPT ![e] = "running"]
    /\ Apply(e, "ExecuteStart")
    /\ UNCHANGED <<pending, attached>>

FieldEnd(e) ==
    /\ exec[e] = "running"
    /\ pending[e] > 0
    /\ pending' = [pending EXCEPT ![e] = @ - 1]
    /\ Apply(e, "FieldEnd")
    /\ UNCHANGED <<exec, attached>>

\* on_execute_end attaches `last_finished` right after publishing, under the lock.
ExecuteEnd(e) ==
    /\ exec[e] = "running"
    /\ pending[e] = 0
    /\ exec' = [exec EXCEPT ![e] = "ended"]
    /\ Apply(e, "ExecuteEnd")
    /\ attached' = [attached EXCEPT ![e] = last']
    /\ UNCHANGED pending

Cancel(e) ==
    /\ exec[e] = "running"
    /\ exec' = [exec EXCEPT ![e] = "cancelled"]
    /\ Apply(e, "ExecuteCancelled")
    /\ UNCHANGED <<pending, attached>>

Done == /\ \A e \in Execs : exec[e] \in {"ended", "cancelled"}
        /\ UNCHANGED vars

Next == Done \/ \E e \in Execs :
    ExecuteStart(e) \/ FieldEnd(e) \/ ExecuteEnd(e) \/ Cancel(e)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
Count(s, e) == Cardinality({i \in 1..Len(s) : s[i] = e})

\* Properties.
NoForeignSamples ==
    \A e \in Execs : \A i \in 1..Len(attached[e]) : attached[e][i] = e
NoLostSamples ==
    \A e \in Execs : exec[e] = "ended" => Count(attached[e], e) = Fields[e]
\* New: a session exists exactly while its execution runs (no leak on cancel).
SessionIffRunning ==
    \A e \in Execs : (e \in DOMAIN sessions) <=> (exec[e] = "running")
\* timings() only ever returns one execution's samples.
LastIsOneExecution ==
    \E e \in Execs : \A i \in 1..Len(last) : last[i] = e

ProbeEnded       == ~(\A e \in Execs : exec[e] = "ended")
ProbeCancelled   == \A e \in Execs : exec[e] # "cancelled"
ProbeOverlap     == ~(\A e \in Execs : e \in DOMAIN sessions /\ sessions[e] # <<>>)
ProbeEndAfterOtherCancelled ==
    ~(\E e, f \in Execs : exec[e] = "ended" /\ exec[f] = "cancelled")
=============================================================================
