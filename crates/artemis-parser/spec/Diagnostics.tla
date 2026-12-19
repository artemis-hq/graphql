----------------------------- MODULE Diagnostics -----------------------------
\* Model of the parser's diagnostics (error list) lifecycle after making it
\* explicit.
\*
\* src/diagnostics.rs: Diagnostics { errors, cap } is the only writer of the
\* error list. Its phase is derived, never stored:
\*   Clean       errors empty
\*   Collecting  0 < len < cap
\*   Saturated   len >= cap
\* and every raised error goes through one pure table, `on_raise`
\* (= RaiseNext / RaiseDisposition below): Keep while not Saturated, Drop once
\* Saturated. An error is BUILT (ParseError + its O(position) Location) only
\* when the table says Keep: the parser calls Diagnostics::raise with a
\* closure, and the lexer's `report` flag mirrors `wants()` (re-synced after
\* every raise, the only event that changes the phase; debug builds assert it
\* before each lexeme that can fail), so the lexer returns `None` instead of
\* building an error the list would drop.
\* cap = max(max_errors, 1): the first error is always kept, so a failed parse
\* is never reported as a success.
EXTENDS Naturals

CONSTANTS MaxCap, MaxEvents

VARIABLES cap, stored, aborted, done, raised, built

vars == <<cap, stored, aborted, done, raised, built>>

Phases == {"Clean", "Collecting", "Saturated"}

EffCap == IF cap = 0 THEN 1 ELSE cap                 \* Diagnostics::new

Phase == IF stored = 0 THEN "Clean"
         ELSE IF stored < EffCap THEN "Collecting" ELSE "Saturated"

\* on_raise(phase, fills_last_slot) -> (phase', disposition)
RaiseNext(p, fillsLast) ==
    CASE p = "Saturated" -> "Saturated"
      [] fillsLast        -> "Saturated"
      [] OTHER            -> "Collecting"
RaiseDisposition(p) == IF p = "Saturated" THEN "Drop" ELSE "Keep"

TypeOK ==
    /\ cap \in 0..MaxCap
    /\ stored \in 0..(MaxEvents + 1)
    /\ aborted \in {"none", "token", "comment"}
    /\ done \in BOOLEAN
    /\ raised \in 0..(MaxEvents + 1)
    /\ built \in 0..(MaxEvents + 1)
    /\ Phase \in Phases

Init ==
    /\ cap \in 0..MaxCap
    /\ stored = 0 /\ aborted = "none" /\ done = FALSE
    /\ raised = 0 /\ built = 0

\* Diagnostics::raise: the one transition every writer uses.
Raise ==
    LET keep == RaiseDisposition(Phase) = "Keep" IN
    /\ raised' = raised + 1
    /\ stored' = IF keep THEN stored + 1 ELSE stored
    /\ built'  = IF keep THEN built + 1 ELSE built

CanRaise == ~done /\ raised < MaxEvents     \* MaxEvents: model-only bound

ParserError ==                \* Parser::push_error / error_unexpected
    /\ CanRaise /\ Raise
    /\ UNCHANGED <<cap, aborted, done>>

LexError ==                   \* any lex_* error, via Diagnostics::record
    /\ CanRaise /\ aborted = "none" /\ Raise
    /\ UNCHANGED <<cap, aborted, done>>

TokenLimitAbort ==            \* Lexer::token_limit_exceeded
    /\ CanRaise /\ aborted = "none" /\ Raise
    /\ aborted' = "token"
    /\ UNCHANGED <<cap, done>>

CommentLimitAbort ==          \* skip_comment's limit path
    /\ CanRaise /\ aborted = "none" /\ Raise
    /\ aborted' = "comment"
    /\ UNCHANGED <<cap, done>>

Finish(emptyDoc) ==           \* parse_document returns
    /\ ~done
    /\ done' = TRUE
    /\ IF emptyDoc /\ stored = 0 THEN Raise ELSE UNCHANGED <<raised, stored, built>>
    /\ UNCHANGED <<cap, aborted>>

Terminated == done /\ UNCHANGED vars

Next ==
    \/ ParserError \/ LexError \/ TokenLimitAbort \/ CommentLimitAbort
    \/ \E e \in BOOLEAN : Finish(e)
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties.
FailureIsVisible == (done /\ raised > 0) => stored > 0
AbortIsVisible == (done /\ aborted /= "none") => stored > 0
StoredWithinCap == stored <= EffCap
WorkBoundedByStored == built <= stored

\* The phase only moves forward: Clean -> Collecting -> Saturated.
PhaseOrder(p) == CASE p = "Clean" -> 0 [] p = "Collecting" -> 1 [] OTHER -> 2
PhaseMonotonic == [][PhaseOrder(Phase') >= PhaseOrder(Phase)]_vars

\* Every raise moves the derived phase exactly as the on_raise table says.
PhaseFollowsTable ==
    [][raised' > raised => Phase' = RaiseNext(Phase, stored + 1 >= EffCap)]_vars

ProbeSaturatedDropping == ~(Phase = "Saturated" /\ raised > stored)
ProbeCollecting == Phase /= "Collecting"
ProbeTokenAbort == ~(done /\ aborted = "token")
ProbeCommentAbort == ~(done /\ aborted = "comment")
ProbeFailedDone == ~(done /\ stored > 0)
ProbeCleanDone == ~(done /\ raised = 0)
=============================================================================
