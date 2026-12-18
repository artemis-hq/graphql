-------------------------- MODULE ResponseHeaders --------------------------
\* Explicit model of ResponseHeaders / ResponseHeaderSink / ResponseHeadersHandle
\* (src/headers.rs) and `run_initial_body` (src/incremental/exec.rs).
\*
\* Two pure transition tables match the Rust code row-for-row and are pinned on
\* every pair by unit tests in `headers::tests`:
\*   1. `EntryDecision(op, valid)`  <-> `header_entry_decision` (4 pairs)
\*   2. `SinkTransition(p, ev)`     <-> `sink_transition`       (21 pairs)
\*
\* Compare spec/asis/ResponseHeadersAsIs.tla, which violates
\* InvalidWriteNeverErasesValid, NoInvalidEntriesStored,
\* InvalidWriteDoesNotAllocate, NoOrphanedWritesAfterClose, and
\* InitialCompletePreservesHeaders.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxOps

ValidVals == {"nostore", "pub60"}
HeaderOps == {"Set", "Append"}
Validities == {"Valid", "Invalid"}

SinkPhases == {"Unallocated", "Open", "Closed"}
SinkEvents == {
    "SinkWriteValid", "SinkWriteInvalid", "AcquireHandle",
    "HandleWriteValid", "HandleWriteInvalid", "Drain", "DropSink"
}
SinkActions == {
    "InitAndWrite", "InitHandle", "Write", "CloneHandle",
    "DrainEmpty", "DrainAndClose", "CloseAndDrop", "CloseUnallocated", "Ignore"
}

\* header_entry_decision(op, validity) -> action
EntryDecision(op, valid) ==
    CASE op = "Set"    /\ valid = "Valid" -> "ReplaceAndPush"
      [] op = "Append" /\ valid = "Valid" -> "PushAppend"
      [] valid = "Invalid"                -> "Reject"

\* sink_transition(phase, event) -> <<phase', action>>
SinkTransition(p, ev) ==
    CASE p = "Unallocated" /\ ev = "SinkWriteValid"   -> <<"Open", "InitAndWrite">>
      [] p = "Unallocated" /\ ev = "SinkWriteInvalid" -> <<"Unallocated", "Ignore">>
      [] p = "Unallocated" /\ ev = "AcquireHandle"    -> <<"Open", "InitHandle">>
      [] p = "Unallocated" /\ ev \in {"HandleWriteValid", "HandleWriteInvalid"} -> <<"Unallocated", "Ignore">>
      [] p = "Unallocated" /\ ev = "Drain"            -> <<"Closed", "DrainEmpty">>
      [] p = "Unallocated" /\ ev = "DropSink"         -> <<"Closed", "CloseUnallocated">>
      [] p = "Open" /\ ev \in {"SinkWriteValid", "HandleWriteValid"}     -> <<"Open", "Write">>
      [] p = "Open" /\ ev \in {"SinkWriteInvalid", "HandleWriteInvalid"} -> <<"Open", "Ignore">>
      [] p = "Open" /\ ev = "AcquireHandle"           -> <<"Open", "CloneHandle">>
      [] p = "Open" /\ ev = "Drain"                   -> <<"Closed", "DrainAndClose">>
      [] p = "Open" /\ ev = "DropSink"                -> <<"Closed", "CloseAndDrop">>
      [] p = "Closed"                                 -> <<"Closed", "Ignore">>

Modes == {"normal", "initial_complete", "initial_pending"}

VARIABLES
    mode,
    phase,          \* explicit SinkPhase: "Unallocated" | "Open" | "Closed"
    allocated,      \* OnceLock::get().is_some() (TRUE while Open, or while Closed with live handle)
    handleIssued,   \* at least one ResponseHeadersHandle clone exists
    finished,       \* sink completed via Drain (not DropSink)
    sinkBuf,        \* ResponseHeaders entries inside SinkStorage::Open (always <<>> outside Open)
    drained,        \* ResponseHeaders attached to ExecutionResponse
    expectedValid,  \* oracle: valid writes performed before sink closed
    orphanedWrite,  \* TRUE iff a write mutated sinkBuf while phase = "Closed"
    rejectedOnValid,       \* reachability witness: invalid Set rejected while valid entry existed
    handleIgnoredAfterDrain, \* reachability witness: handle write ignored after Drain
    handleIgnoredAfterDrop,  \* reachability witness: handle write ignored after DropSink
    ops             \* model-only bound on write operations

vars == <<mode, phase, allocated, handleIssued, finished, sinkBuf, drained,
          expectedValid, orphanedWrite, rejectedOnValid,
          handleIgnoredAfterDrain, handleIgnoredAfterDrop, ops>>

ApplyEntry(buf, op, valid, v) ==
    LET dec == EntryDecision(op, valid) IN
    CASE dec = "ReplaceAndPush" -> <<v>>
      [] dec = "PushAppend"     -> Append(buf, v)
      [] dec = "Reject"         -> buf

TypeOK ==
    /\ mode \in Modes
    /\ phase \in SinkPhases
    /\ allocated \in BOOLEAN
    /\ handleIssued \in BOOLEAN
    /\ finished \in BOOLEAN
    /\ sinkBuf \in Seq(ValidVals)
    /\ drained \in Seq(ValidVals)
    /\ expectedValid \in Seq(ValidVals)
    /\ orphanedWrite \in BOOLEAN
    /\ rejectedOnValid \in BOOLEAN
    /\ handleIgnoredAfterDrain \in BOOLEAN
    /\ handleIgnoredAfterDrop \in BOOLEAN
    /\ ops \in 0..MaxOps

Init ==
    /\ mode \in Modes
    /\ phase = "Unallocated"
    /\ allocated = FALSE
    /\ handleIssued = FALSE
    /\ finished = FALSE
    /\ sinkBuf = <<>>
    /\ drained = <<>>
    /\ expectedValid = <<>>
    /\ orphanedWrite = FALSE
    /\ rejectedOnValid = FALSE
    /\ handleIgnoredAfterDrain = FALSE
    /\ handleIgnoredAfterDrop = FALSE
    /\ ops = 0

SinkWriteValid(op, v) ==
    /\ phase # "Closed"
    /\ ops < MaxOps
    /\ LET tr == SinkTransition(phase, "SinkWriteValid") IN
       /\ phase' = tr[1]
       /\ allocated' = TRUE
       /\ sinkBuf' = ApplyEntry(sinkBuf, op, "Valid", v)
       /\ expectedValid' = ApplyEntry(expectedValid, op, "Valid", v)
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, finished, drained, orphanedWrite,
                   rejectedOnValid, handleIgnoredAfterDrain, handleIgnoredAfterDrop>>

SinkWriteInvalid(op) ==
    /\ phase # "Closed"
    /\ ops < MaxOps
    /\ LET tr == SinkTransition(phase, "SinkWriteInvalid") IN
       /\ phase' = tr[1]
       /\ UNCHANGED <<allocated, sinkBuf, expectedValid>>
    /\ rejectedOnValid' = (rejectedOnValid \/ (op = "Set" /\ Len(sinkBuf) > 0))
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, finished, drained, orphanedWrite,
                   handleIgnoredAfterDrain, handleIgnoredAfterDrop>>

AcquireHandle ==
    /\ phase # "Closed"
    /\ ~handleIssued
    /\ LET tr == SinkTransition(phase, "AcquireHandle") IN
       /\ phase' = tr[1]
       /\ allocated' = TRUE
       /\ handleIssued' = TRUE
    /\ UNCHANGED <<mode, finished, sinkBuf, drained, expectedValid, orphanedWrite,
                   rejectedOnValid, handleIgnoredAfterDrain, handleIgnoredAfterDrop, ops>>

HandleWriteValid(op, v) ==
    /\ handleIssued
    /\ ops < MaxOps
    /\ LET tr == SinkTransition(phase, "HandleWriteValid")
           act == tr[2]
       IN
       /\ phase' = tr[1]
       /\ IF act = "Write" THEN
            /\ sinkBuf' = ApplyEntry(sinkBuf, op, "Valid", v)
            /\ expectedValid' = ApplyEntry(expectedValid, op, "Valid", v)
            /\ orphanedWrite' = (orphanedWrite \/ phase = "Closed")
            /\ UNCHANGED <<handleIgnoredAfterDrain, handleIgnoredAfterDrop>>
          ELSE
            /\ UNCHANGED <<sinkBuf, expectedValid, orphanedWrite>>
            /\ handleIgnoredAfterDrain' = (handleIgnoredAfterDrain \/ (phase = "Closed" /\ finished))
            /\ handleIgnoredAfterDrop'  = (handleIgnoredAfterDrop  \/ (phase = "Closed" /\ ~finished))
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, allocated, handleIssued, finished, drained, rejectedOnValid>>

HandleWriteInvalid(op) ==
    /\ handleIssued
    /\ ops < MaxOps
    /\ LET tr == SinkTransition(phase, "HandleWriteInvalid") IN
       /\ phase' = tr[1]
       /\ UNCHANGED <<sinkBuf, expectedValid, orphanedWrite>>
    /\ rejectedOnValid' = (rejectedOnValid \/ (op = "Set" /\ Len(sinkBuf) > 0))
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, allocated, handleIssued, finished, drained,
                   handleIgnoredAfterDrain, handleIgnoredAfterDrop>>

\* ResponseHeaderSink::into_headers (and run_initial_body for initial_complete / initial_pending)
FinishSink ==
    /\ phase # "Closed"
    /\ LET tr == SinkTransition(phase, "Drain")
           act == tr[2]
       IN
       /\ phase' = tr[1]
       /\ finished' = TRUE
       /\ sinkBuf' = <<>>
       /\ drained' =
            IF act = "DrainEmpty" \/ mode = "initial_pending" THEN <<>>
            ELSE sinkBuf
    /\ UNCHANGED <<mode, allocated, handleIssued, expectedValid, orphanedWrite,
                   rejectedOnValid, handleIgnoredAfterDrain, handleIgnoredAfterDrop, ops>>

\* Drop for ResponseHeaderSink (cancellation, panic unwind, or deferred/stream unit)
DropSink ==
    /\ phase # "Closed"
    /\ LET tr == SinkTransition(phase, "DropSink") IN
       /\ phase' = tr[1]
       /\ sinkBuf' = <<>>
    /\ UNCHANGED <<mode, allocated, handleIssued, finished, drained, expectedValid,
                   orphanedWrite, rejectedOnValid, handleIgnoredAfterDrain,
                   handleIgnoredAfterDrop, ops>>

Done == /\ phase = "Closed"
        /\ (~handleIssued \/ ops = MaxOps)
        /\ UNCHANGED vars

Next ==
    \/ Done
    \/ (\E op \in HeaderOps, v \in ValidVals : SinkWriteValid(op, v) \/ HandleWriteValid(op, v))
    \/ (\E op \in HeaderOps : SinkWriteInvalid(op) \/ HandleWriteInvalid(op))
    \/ AcquireHandle
    \/ FinishSink
    \/ DropSink

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Safety & action properties:

NoInvalidEntriesStored ==
    /\ \A i \in 1..Len(sinkBuf) : sinkBuf[i] \in ValidVals
    /\ \A i \in 1..Len(drained) : drained[i] \in ValidVals

InvalidWriteNeverErasesValid ==
    /\ (phase # "Closed" => sinkBuf = expectedValid)
    /\ (finished /\ mode \in {"normal", "initial_complete"} => drained = expectedValid)

NoOrphanedWritesAfterClose ==
    phase = "Closed" => (sinkBuf = <<>> /\ ~orphanedWrite)

InitialCompletePreservesHeaders ==
    (finished /\ mode = "initial_complete") => drained = expectedValid

InitialPendingDropsHeaders ==
    (finished /\ mode = "initial_pending") => drained = <<>>

InvalidWriteDoesNotAllocate ==
    (expectedValid = <<>> /\ ~handleIssued) => ~allocated

StorageMatchesPhase ==
    /\ (phase = "Unallocated" => (~allocated /\ sinkBuf = <<>> /\ ~handleIssued))
    /\ (phase = "Open"        => allocated)
    /\ (phase = "Closed"      => sinkBuf = <<>>)

ClosedStaysClosed ==
    [][phase = "Closed" => phase' = "Closed"]_vars

\* Reachability probes (all must be REACHABLE):
ProbeUnallocatedDrained             == ~(finished /\ ~allocated /\ drained = <<>>)
ProbeNormalDrained                  == ~(finished /\ mode = "normal" /\ Len(drained) > 0)
ProbeInitialCompleteDrained         == ~(finished /\ mode = "initial_complete" /\ Len(drained) > 0)
ProbeInitialPendingDropped          == ~(finished /\ mode = "initial_pending" /\ Len(expectedValid) > 0 /\ drained = <<>>)
ProbeInvalidRejectedPreservingValid == ~rejectedOnValid
ProbeHandleWriteOpen                == ~(phase = "Open" /\ handleIssued /\ Len(sinkBuf) > 0)
ProbeHandleWriteAfterDrainIgnored   == ~handleIgnoredAfterDrain
ProbeHandleWriteAfterDropIgnored    == ~handleIgnoredAfterDrop
ProbeDropUnallocated                == ~(phase = "Closed" /\ ~finished /\ ~allocated)
=============================================================================
