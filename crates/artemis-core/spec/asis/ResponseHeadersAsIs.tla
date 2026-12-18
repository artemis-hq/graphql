------------------------ MODULE ResponseHeadersAsIs ------------------------
\* As-is model (before the fix) of ResponseHeaders / ResponseHeaderSink /
\* ResponseHeadersHandle (src/headers.rs) and `run_initial_body`
\* (src/incremental/exec.rs:799).
\*
\* Captures the exact as-is state & missing guards:
\* 1. `ResponseHeaders::insert` unconditionally calls `vec.retain(...)` without
\*    validating HTTP header name/value (headers.rs:136-152), so an invalid Set
\*    erases a prior valid header (e.g. `Cache-Control: no-store`).
\* 2. `ResponseHeaders::append` accepts invalid names/values and allocates
\*    storage (headers.rs:156-169).
\* 3. `ResponseHeaderSink::into_headers` falls back to `std::mem::take` when
\*    a `ResponseHeadersHandle` clone outlives the sink (headers.rs:345),
\*    leaving the shared `Mutex<ResponseHeaders>` open to unobserved allocations
\*    (and `Drop` does not close it either).
\* 4. `run_initial_body` (incremental/exec.rs:799) builds
\*    `ExecutionResponse::new(Some(data), errors)` instead of draining
\*    `unit.ctx.response_headers.into_headers()`, dropping resolver headers
\*    even on `FinalPayload::InitialComplete`.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxOps

ValidVals == {"nostore", "pub60"}
AllVals   == {"nostore", "pub60", "invalid"}

VARIABLES
    mode,          \* "normal" | "initial_complete"
    allocated,     \* OnceLock::get().is_some()
    handleIssued,  \* at least one ResponseHeadersHandle clone exists
    sinkAlive,     \* sink has not been drained or dropped yet
    finished,      \* sink completed via into_headers / run_initial_body (not dropped)
    sinkBuf,       \* Vec<ResponseHeader> inside Mutex<ResponseHeaders> (single header name)
    drained,       \* headers attached to ExecutionResponse
    expectedValid, \* oracle: sequence of valid entries that should survive (transport-filtered)
    orphanedWrite, \* TRUE if a handle wrote into sinkBuf after sink closed/dropped
    ops            \* model-only bound on write operations

vars == <<mode, allocated, handleIssued, sinkAlive, finished,
          sinkBuf, drained, expectedValid, orphanedWrite, ops>>

RECURSIVE FilterValid(_)
FilterValid(s) ==
    IF s = <<>> THEN <<>>
    ELSE IF Head(s) \in ValidVals THEN <<Head(s)>> \o FilterValid(Tail(s))
    ELSE FilterValid(Tail(s))

TypeOK ==
    /\ mode \in {"normal", "initial_complete"}
    /\ allocated \in BOOLEAN
    /\ handleIssued \in BOOLEAN
    /\ sinkAlive \in BOOLEAN
    /\ finished \in BOOLEAN
    /\ sinkBuf \in Seq(AllVals)
    /\ drained \in Seq(AllVals)
    /\ expectedValid \in Seq(ValidVals)
    /\ orphanedWrite \in BOOLEAN
    /\ ops \in 0..MaxOps

Init ==
    /\ mode \in {"normal", "initial_complete"}
    /\ allocated = FALSE
    /\ handleIssued = FALSE
    /\ sinkAlive = TRUE
    /\ finished = FALSE
    /\ sinkBuf = <<>>
    /\ drained = <<>>
    /\ expectedValid = <<>>
    /\ orphanedWrite = FALSE
    /\ ops = 0

\* headers.rs:315 -> headers.rs:136 ResponseHeaderSink::insert (valid value)
SinkSetValid(v) ==
    /\ sinkAlive
    /\ ops < MaxOps
    /\ allocated' = TRUE
    /\ sinkBuf' = <<v>>
    /\ expectedValid' = <<v>>
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, sinkAlive, finished, drained, orphanedWrite>>

\* headers.rs:315 -> headers.rs:136 ResponseHeaderSink::insert (invalid value)
\* BUG: allocates and unconditionally calls `vec.retain(...)`, erasing prior valid entries!
SinkSetInvalid ==
    /\ sinkAlive
    /\ ops < MaxOps
    /\ allocated' = TRUE
    /\ sinkBuf' = <<"invalid">>
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, sinkAlive, finished, drained, expectedValid, orphanedWrite>>

\* headers.rs:320 -> headers.rs:156 ResponseHeaderSink::append (valid value)
SinkAppendValid(v) ==
    /\ sinkAlive
    /\ ops < MaxOps
    /\ allocated' = TRUE
    /\ sinkBuf' = Append(sinkBuf, v)
    /\ expectedValid' = Append(expectedValid, v)
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, sinkAlive, finished, drained, orphanedWrite>>

\* headers.rs:320 -> headers.rs:156 ResponseHeaderSink::append (invalid value)
\* BUG: allocates and stores invalid value!
SinkAppendInvalid ==
    /\ sinkAlive
    /\ ops < MaxOps
    /\ allocated' = TRUE
    /\ sinkBuf' = Append(sinkBuf, "invalid")
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, handleIssued, sinkAlive, finished, drained, expectedValid, orphanedWrite>>

\* headers.rs:326 ResponseHeaderSink::handle
AcquireHandle ==
    /\ sinkAlive
    /\ ~handleIssued
    /\ allocated' = TRUE
    /\ handleIssued' = TRUE
    /\ UNCHANGED <<mode, sinkAlive, finished, sinkBuf, drained, expectedValid, orphanedWrite, ops>>

\* headers.rs:276 ResponseHeadersHandle::insert (valid value)
\* BUG: no closed check when ~sinkAlive -> writes into orphaned buffer!
HandleSetValid(v) ==
    /\ handleIssued
    /\ ops < MaxOps
    /\ sinkBuf' = <<v>>
    /\ expectedValid' = IF sinkAlive THEN <<v>> ELSE expectedValid
    /\ orphanedWrite' = (orphanedWrite \/ ~sinkAlive)
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, allocated, handleIssued, sinkAlive, finished, drained>>

\* headers.rs:276 ResponseHeadersHandle::insert (invalid value)
HandleSetInvalid ==
    /\ handleIssued
    /\ ops < MaxOps
    /\ sinkBuf' = <<"invalid">>
    /\ orphanedWrite' = (orphanedWrite \/ ~sinkAlive)
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, allocated, handleIssued, sinkAlive, finished, drained, expectedValid>>

\* headers.rs:281 ResponseHeadersHandle::append (valid value)
HandleAppendValid(v) ==
    /\ handleIssued
    /\ ops < MaxOps
    /\ sinkBuf' = Append(sinkBuf, v)
    /\ expectedValid' = IF sinkAlive THEN Append(expectedValid, v) ELSE expectedValid
    /\ orphanedWrite' = (orphanedWrite \/ ~sinkAlive)
    /\ ops' = ops + 1
    /\ UNCHANGED <<mode, allocated, handleIssued, sinkAlive, finished, drained>>

\* headers.rs:339 ResponseHeaderSink::into_headers (normal)
\* vs incremental/exec.rs:799 run_initial_body (initial_complete: discards sink!)
FinishSink ==
    /\ sinkAlive
    /\ sinkAlive' = FALSE
    /\ finished' = TRUE
    /\ IF mode = "normal" THEN
         /\ drained' = sinkBuf
         /\ sinkBuf' = <<>>
       ELSE
         \* BUG (incremental/exec.rs:799): unit.ctx.response_headers dropped!
         /\ drained' = <<>>
         /\ sinkBuf' = <<>>
    /\ UNCHANGED <<mode, allocated, handleIssued, expectedValid, orphanedWrite, ops>>

\* Sink dropped without draining (cancellation / panic / deferred unit).
\* BUG: if handleIssued, shared Mutex<ResponseHeaders> is NOT cleared or closed.
DropSink ==
    /\ sinkAlive
    /\ sinkAlive' = FALSE
    /\ IF ~handleIssued THEN sinkBuf' = <<>> ELSE UNCHANGED sinkBuf
    /\ UNCHANGED <<mode, allocated, handleIssued, finished, drained, expectedValid, orphanedWrite, ops>>

Done == /\ ~sinkAlive
        /\ (~handleIssued \/ ops = MaxOps)
        /\ UNCHANGED vars

Next ==
    \/ Done
    \/ (\E v \in ValidVals : SinkSetValid(v) \/ SinkAppendValid(v) \/ HandleSetValid(v) \/ HandleAppendValid(v))
    \/ SinkSetInvalid \/ SinkAppendInvalid
    \/ AcquireHandle
    \/ HandleSetInvalid
    \/ FinishSink
    \/ DropSink

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Properties (intended rules):

\* RH-1: Invalid header names/values must never enter ResponseHeaders.
NoInvalidEntriesStored ==
    /\ \A i \in 1..Len(sinkBuf) : sinkBuf[i] \in ValidVals
    /\ \A i \in 1..Len(drained) : drained[i] \in ValidVals

\* RH-2: An invalid Set must never erase a prior valid header (transport-visible view matches expectedValid).
InvalidWriteNeverErasesValid ==
    /\ (sinkAlive => FilterValid(sinkBuf) = expectedValid)
    /\ (finished /\ mode = "normal" => FilterValid(drained) = expectedValid)

\* RH-3: Once sink is drained or dropped, no orphaned buffer entries or post-close writes exist.
NoOrphanedWritesAfterClose ==
    ~sinkAlive => (sinkBuf = <<>> /\ ~orphanedWrite)

\* RH-4: FinalPayload::InitialComplete must preserve resolver headers (not discard them).
InitialCompletePreservesHeaders ==
    (finished /\ mode = "initial_complete") => FilterValid(drained) = expectedValid

\* RH-5: Invalid writes alone must not allocate backing storage.
InvalidWriteDoesNotAllocate ==
    (expectedValid = <<>> /\ ~handleIssued) => ~allocated

\* Probes:
ProbeNormalDrained == ~(finished /\ mode = "normal" /\ Len(expectedValid) > 0)
ProbeInitialCompleteDrained == ~(finished /\ mode = "initial_complete" /\ Len(expectedValid) > 0)
ProbeHandleUsed == ~handleIssued
ProbeDropped == ~(~sinkAlive /\ ~finished)
=============================================================================
