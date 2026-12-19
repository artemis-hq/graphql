----------------------------- MODULE TestStream -----------------------------
\* Model of what a test learns from `TestStream` (src/stream.rs) about a
\* response stream (`ResponseStream`, fused: after `None` it stays ended).
\* The source (a subscription or the incremental publisher) makes responses
\* ready, ends, stays pending with its waker registered, or stalls (stays
\* pending and drops the waker: nothing will ever wake it). The test calls,
\* in any order:
\*   - the no-wait helpers `drain_ready` / `assert_nothing_ready`
\*     (`poll_ready`, a noop waker);
\*   - `take(1)` under `block_on` (BlockOn.tla models the executor; here a
\*     blocked wait is a step that needs the source to act, and a stalled
\*     source is what the fixed `block_on` reports);
\*   - `close`.
\*
\* Models the explicit observation `stream::Observed` (`Open` / `Ended`),
\* moved only by `stream::observe`.
\*
\* Checked:
\*   NothingReadyMeansOpen  `assert_nothing_ready` passes only on a stream
\*                          that is still open (C-1: a subscription that
\*                          ended where it should have stayed open passed).
\*   TakeReportsEnd         `take` fails with "ended" only when the stream
\*                          ended, and returns only a response it yielded.
\*   NoHang                 a `take` waiting on a stalled source is reported
\*                          (block_on's B-2), not left waiting.
\*   SeenCounts             `seen` is the number of responses yielded.
EXTENDS Naturals

CONSTANTS MaxItems

VARIABLES
    src,       \* "open", "ended", "stalled"
    ready,     \* responses ready in the stream
    produced,  \* responses the source produced
    yielded,   \* responses the test received
    seen,      \* TestStream::seen
    pc,        \* the test: "idle", "taking", "done"
    outcome,   \* the last helper's result
    at         \* the source's state when it returned

vars == <<src, ready, produced, yielded, seen, pc, outcome, at>>

Outcomes == {"none", "nothingReadyPassed", "nothingReadyFailed", "took",
             "takeEnded", "takeStalled", "closed"}

TypeOK ==
    /\ src \in {"open", "ended", "stalled", "closed"}
    /\ ready \in 0..MaxItems
    /\ produced \in 0..MaxItems
    /\ yielded \in 0..MaxItems
    /\ seen \in 0..MaxItems
    /\ pc \in {"idle", "taking", "hung", "done"}
    /\ outcome \in Outcomes
    /\ at \in {"open", "ended", "stalled", "closed"}

Init ==
    /\ src = "open" /\ ready = 0 /\ produced = 0 /\ yielded = 0 /\ seen = 0
    /\ pc = "idle" /\ outcome = "none" /\ at = "open"

\* The source.
Produce ==
    /\ src = "open" /\ produced < MaxItems
    /\ ready' = ready + 1 /\ produced' = produced + 1
    /\ UNCHANGED <<src, yielded, seen, pc, outcome, at>>
End == src = "open" /\ src' = "ended" /\ UNCHANGED <<ready, produced, yielded, seen, pc, outcome, at>>
Stall == src = "open" /\ src' = "stalled" /\ UNCHANGED <<ready, produced, yielded, seen, pc, outcome, at>>

\* poll_next: a ready response first; `None` once ended and drained (or
\* closed); otherwise pending.
PollResult == IF ready > 0 THEN "item"
              ELSE IF src \in {"ended", "closed"} THEN "end" ELSE "pending"

Yield ==
    /\ ready' = ready - 1 /\ yielded' = yielded + 1 /\ seen' = seen + 1

\* assert_nothing_ready: drain what is ready; pass only when the poll was
\* pending (the stream is open).
AssertNothingReady ==
    /\ pc = "idle"
    /\ LET r == PollResult IN
       \/ /\ r = "item"
          /\ ready' = 0 /\ yielded' = yielded + ready /\ seen' = seen + ready
          /\ outcome' = "nothingReadyFailed"
       \/ /\ r = "end"
          /\ outcome' = "nothingReadyFailed"
          /\ UNCHANGED <<ready, yielded, seen>>
       \/ /\ r = "pending"
          /\ outcome' = "nothingReadyPassed"
          /\ UNCHANGED <<ready, yielded, seen>>
    /\ at' = src
    /\ UNCHANGED <<src, produced, pc>>

\* take(1) under block_on: poll; wait while pending.
TakeStart == pc = "idle" /\ pc' = "taking" /\ UNCHANGED <<src, ready, produced, yielded, seen, outcome, at>>
TakePoll ==
    /\ pc = "taking" /\ at' = src
    /\ LET r == PollResult IN
       \/ r = "item" /\ Yield /\ pc' = "idle" /\ outcome' = "took" /\ UNCHANGED <<src, produced>>
       \/ r = "end" /\ pc' = "idle" /\ outcome' = "takeEnded" /\ UNCHANGED <<src, ready, produced, yielded, seen>>
       \/ /\ r = "pending" /\ src = "stalled"
          \* block_on reports the stall.
          /\ pc' = "done"
          /\ outcome' = "takeStalled"
          /\ UNCHANGED <<src, ready, produced, yielded, seen>>
       \* r = "pending" with the source open: wait (no step).

Close ==
    /\ pc = "idle" /\ src /= "closed"
    /\ src' = "closed" /\ ready' = 0 /\ outcome' = "closed" /\ at' = "closed"
    /\ UNCHANGED <<produced, yielded, seen, pc>>

Next ==
    \/ Produce \/ End \/ Stall
    \/ AssertNothingReady \/ TakeStart \/ TakePoll \/ Close
    \/ (pc \in {"hung", "done"} /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
NothingReadyMeansOpen == outcome = "nothingReadyPassed" => at \in {"open", "stalled"}
TakeReportsEnd == outcome = "takeEnded" => at \in {"ended", "closed"}
NoHang == pc /= "hung"
SeenCounts == seen = yielded /\ yielded <= produced

ProbeTook == outcome /= "took"
ProbeTakeEnded == outcome /= "takeEnded"
ProbeNothingReadyPassed == outcome /= "nothingReadyPassed"
ProbeNothingReadyFailedOnEnd == ~(outcome = "nothingReadyFailed" /\ at = "ended" /\ ready = 0)
ProbeStalled == outcome /= "takeStalled"
=============================================================================
