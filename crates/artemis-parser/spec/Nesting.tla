------------------------------ MODULE Nesting ------------------------------
\* Model of the parser's nesting-depth guard: Parser.depth, max_depth, and the
\* skip_balanced fallback used when the limit is hit.
\*
\* As it was (04049f1) the machine was implicit in a counter written at eight
\* places: enter_recursion/leave_recursion (parser.rs:590-615) called in
\* matched pairs by parse_selection_set (973-1015), parse_list_value
\* (1277-1302), parse_object_value (1309-1332) and parse_list_type
\* (1375-1384), with `saturating_sub` in leave_recursion masking any unmatched
\* leave. That model passed (the pairs were balanced on every path); the
\* refactor names the pair Parser::enter_nested / Parser::leave_nested, the
\* only writers of `depth`: enter_nested records the error and runs
\* `skip_balanced` itself when the limit is hit, and leave_nested asserts it
\* is paired instead of saturating. The transitions are unchanged.
\*
\* Tokens are abstract: "open" ({ [ for the construct being parsed), "close"
\* (its matching } ]), "x" (anything else). One nesting kind is enough:
\* skip_balanced only counts its own kind, and the four constructs share
\* enter_nested / leave_nested.
EXTENDS Naturals, Sequences

CONSTANTS MaxLen, MaxDepthLimit

Toks == {"open", "close", "x"}
Sources == UNION { [1..n -> Toks] : n \in 0..MaxLen }

VARIABLES
    src, maxDepth,   \* fixed per run
    i,               \* index of the current token (Len(src)+1 = EOF)
    depth,           \* Parser.depth
    stack,           \* native call frames: "set" (inside nested) | "skip"
    skipN,           \* skip_balanced's local depth (top frame is "skip")
    limitErrs,       \* RecursionLimitExceeded errors recorded
    done

vars == <<src, maxDepth, i, depth, stack, skipN, limitErrs, done>>

AtEof == i > Len(src)
Cur == src[i]
Sets == Len(SelectSeq(stack, LAMBDA f : f = "set"))

TypeOK ==
    /\ src \in Sources
    /\ maxDepth \in 0..MaxDepthLimit
    /\ i \in 1..(MaxLen + 1)
    /\ depth \in 0..MaxLen
    /\ stack \in Seq({"set", "skip"})
    /\ skipN \in 0..MaxLen
    /\ limitErrs \in 0..MaxLen
    /\ done \in BOOLEAN

Init ==
    /\ src \in Sources /\ maxDepth \in 0..MaxDepthLimit
    /\ i = 1 /\ depth = 0 /\ stack = <<>> /\ skipN = 0
    /\ limitErrs = 0 /\ done = FALSE

Top == stack[Len(stack)]
InSkip == stack /= <<>> /\ Top = "skip"
Pop == stack' = SubSeq(stack, 1, Len(stack) - 1)

\* `open` seen where an item may start (document level or inside a set):
\* Parser::enter_nested. Below the limit: depth += 1 and parse the body; at the
\* limit: record RecursionLimitExceeded and skip_balanced from depth 1.
Open ==
    /\ ~done /\ ~InSkip /\ ~AtEof /\ Cur = "open"
    /\ i' = i + 1
    /\ IF depth >= maxDepth
         THEN /\ limitErrs' = limitErrs + 1
              /\ stack' = Append(stack, "skip") /\ skipN' = 1
              /\ UNCHANGED depth
         ELSE /\ depth' = depth + 1
              /\ stack' = Append(stack, "set")
              /\ UNCHANGED <<limitErrs, skipN>>
    /\ UNCHANGED <<src, maxDepth, done>>

\* Any other token where an item may start: consumed (an item, or
\* recover_until / recover_top_level skipping it).
Item ==
    /\ ~done /\ ~InSkip /\ ~AtEof /\ Cur /= "open"
    /\ (stack = <<>> \/ Cur = "x")
    /\ i' = i + 1
    /\ UNCHANGED <<src, maxDepth, depth, stack, skipN, limitErrs, done>>

\* `close` inside a set, or EOF (expect(close) fails): leave the body;
\* Parser::leave_nested restores depth.
Close ==
    /\ ~done /\ stack /= <<>> /\ Top = "set"
    /\ IF AtEof THEN TRUE ELSE Cur = "close"
    /\ i' = IF AtEof THEN i ELSE i + 1
    /\ Pop /\ depth' = depth - 1
    /\ UNCHANGED <<src, maxDepth, skipN, limitErrs, done>>

\* skip_balanced (parser.rs:2442-2457).
Skip ==
    /\ ~done /\ InSkip
    /\ IF AtEof
         THEN /\ Pop /\ skipN' = 0 /\ UNCHANGED i
         ELSE /\ i' = i + 1
              /\ CASE Cur = "open" -> skipN' = skipN + 1 /\ UNCHANGED stack
                   [] Cur = "close" -> /\ skipN' = skipN - 1
                                       /\ IF skipN = 1 THEN Pop ELSE UNCHANGED stack
                   [] OTHER -> UNCHANGED <<skipN, stack>>
    /\ UNCHANGED <<src, maxDepth, depth, limitErrs, done>>

Finish ==
    /\ ~done /\ stack = <<>> /\ AtEof
    /\ done' = TRUE
    /\ UNCHANGED <<src, maxDepth, i, depth, stack, skipN, limitErrs>>

Terminated == done /\ UNCHANGED vars

Next == Open \/ Item \/ Close \/ Skip \/ Finish \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Open \/ Item \/ Close \/ Skip \/ Finish)

-----------------------------------------------------------------------------
\* depth is exactly the number of nested bodies being parsed.
DepthIsNesting == depth = Sets

\* Native recursion is bounded by max_depth: never more nested bodies than the
\* limit, and at most one skip_balanced frame, on top.
NativeStackBounded ==
    /\ Sets <= maxDepth
    /\ \A k \in 1..Len(stack) : stack[k] = "skip" => k = Len(stack)

\* No depth leaks from one top-level definition into the next.
DepthZeroBetweenDefinitions == stack = <<>> => depth = 0

\* At most one RecursionLimitExceeded per `open` token (one per too-deep group).
LimitErrorsBounded == limitErrs <= Len(src)

Finishes == <>done

ProbeLimitHit == limitErrs = 0
ProbeAtMaxDepth == ~(maxDepth = 2 /\ depth = 2)
ProbeEofInSkip == ~(InSkip /\ AtEof)
ProbeEofInSet == ~(stack /= <<>> /\ Top = "set" /\ AtEof)
ProbeTwoLimitErrors == limitErrs < 2
=============================================================================
