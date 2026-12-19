-------------------------- MODULE OperationMetadata --------------------------
\* Explicit model of the request span's operation metadata
\* (`OpenTelemetryInstrumentation::operation_name`, src/instrumentation.rs):
\* one `OnceLock<Option<StringValue>>` per request, filled by
\* `get_or_init(|| apply_operation_metadata(..))`. std's OnceLock runs one
\* initialiser; every other caller blocks until it has finished, then reads
\* the value. The cell's phases are its own: Empty, Initialising(c), Full.
\* Callers run concurrently (artemis-core does not do that today; the
\* pre-fix model, in git history, violated EveryCallerGetsName when they do).
EXTENDS Naturals

CONSTANTS Callers

VARIABLES
    cell,     \* "empty" | "initialising" | "full"
    owner,    \* the caller running the initialiser, or "none"
    pc,       \* per caller: "idle" | "init" | "waiting" | "done"
    got,      \* per caller: "none" | "name"
    applied   \* times the span attributes were written

vars == <<cell, owner, pc, got, applied>>

TypeOK ==
    /\ cell \in {"empty", "initialising", "full"}
    /\ owner \in Callers \cup {"none"}
    /\ pc \in [Callers -> {"idle", "init", "waiting", "done"}]
    /\ got \in [Callers -> {"none", "name"}]
    /\ applied \in 0..3

Init ==
    /\ cell = "empty" /\ owner = "none" /\ applied = 0
    /\ pc = [c \in Callers |-> "idle"] /\ got = [c \in Callers |-> "none"]

\* get_or_init: the first caller on an empty cell becomes the initialiser;
\* on a full cell it returns the value; otherwise it waits.
Call(c) ==
    /\ pc[c] = "idle"
    /\ CASE cell = "empty" ->
              /\ cell' = "initialising" /\ owner' = c
              /\ pc' = [pc EXCEPT ![c] = "init"]
              /\ UNCHANGED got
         [] cell = "full" ->
              /\ got' = [got EXCEPT ![c] = "name"]
              /\ pc' = [pc EXCEPT ![c] = "done"]
              /\ UNCHANGED <<cell, owner>>
         [] cell = "initialising" ->
              /\ pc' = [pc EXCEPT ![c] = "waiting"]
              /\ UNCHANGED <<cell, owner, got>>
    /\ UNCHANGED applied

\* apply_operation_metadata runs, then the cell is published.
Initialise(c) ==
    /\ pc[c] = "init"
    /\ applied' = applied + 1
    /\ cell' = "full" /\ owner' = "none"
    /\ got' = [got EXCEPT ![c] = "name"]
    /\ pc' = [pc EXCEPT ![c] = "done"]

Wake(c) ==
    /\ pc[c] = "waiting" /\ cell = "full"
    /\ got' = [got EXCEPT ![c] = "name"]
    /\ pc' = [pc EXCEPT ![c] = "done"]
    /\ UNCHANGED <<cell, owner, applied>>

Done == (\A c \in Callers : pc[c] = "done") /\ UNCHANGED vars

Next == Done \/ \E c \in Callers : Call(c) \/ Initialise(c) \/ Wake(c)

Spec == Init /\ [][Next]_vars /\ \A c \in Callers : WF_vars(Initialise(c)) /\ WF_vars(Wake(c))

----------------------------------------------------------------------------
EveryCallerGetsName == \A c \in Callers : pc[c] = "done" => got[c] = "name"
AppliedAtMostOnce == applied <= 1
OneInitialiser == cell = "initialising" <=> owner # "none"
\* No caller waits forever (std OnceLock: the initialiser always finishes or
\* unwinds; an unwinding initialiser leaves the cell empty, not modelled).
WaitersWake == \A c \in Callers : pc[c] = "waiting" ~> pc[c] = "done"

ProbeAllDone == ~(\A c \in Callers : pc[c] = "done")
ProbeWaiter  == ~(\E c \in Callers : pc[c] = "waiting")
=============================================================================
