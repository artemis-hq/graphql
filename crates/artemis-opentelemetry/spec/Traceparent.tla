----------------------------- MODULE Traceparent -----------------------------
\* The `traceparent` scanner of W3cTraceContextPropagator
\* (src/propagation.rs): one phase per field with the number of lowercase
\* hex digits read so far, one transition per byte class. Transition(p, c)
\* is the exact table of `traceparent_step` (174
\* (TraceparentPhase, TraceparentByte) pairs).
\*
\* The environment feeds any sequence of byte classes up to MaxLen. The
\* model keeps, beside the scanner's phase, an independent positional
\* statement of the W3C Trace Context syntax (`prefixOk`: every byte so far
\* is the class its position requires), and checks that the scanner accepts
\* exactly the well-formed headers: `2HEXDIG "-" 32HEXDIG "-" 16HEXDIG "-"
\* 2HEXDIG`, optionally followed by `"-"` and anything (future versions).
\* The value rules (version ff invalid, version 00 without extension,
\* all-zero ids invalid) are applied to the parsed values after the scan and
\* are covered by the unit tests in tests/suite/implicit_states.rs.
\* The pre-fix model (git history: the split-and-`from_str_radix` parser)
\* accepted short fields and a leading '+'.
EXTENDS Naturals

CONSTANT MaxLen   \* bytes fed; >= 57 reaches the extension

Classes == {"Hex", "Dash", "Other"}

Phases ==
    [field : {"Version"}, n : 0..2] \cup [field : {"TraceId"}, n : 0..32]
    \cup [field : {"ParentId"}, n : 0..16] \cup [field : {"Flags"}, n : 0..2]
    \cup [field : {"Extension", "Reject"}, n : {0}]

P(f, k) == [field |-> f, n |-> k]

\* traceparent_step(phase, byte)
Transition(p, c) ==
    CASE p.field = "Version"  /\ c = "Hex"  /\ p.n < 2  -> P("Version", p.n + 1)
      [] p.field = "Version"  /\ c = "Dash" /\ p.n = 2  -> P("TraceId", 0)
      [] p.field = "TraceId"  /\ c = "Hex"  /\ p.n < 32 -> P("TraceId", p.n + 1)
      [] p.field = "TraceId"  /\ c = "Dash" /\ p.n = 32 -> P("ParentId", 0)
      [] p.field = "ParentId" /\ c = "Hex"  /\ p.n < 16 -> P("ParentId", p.n + 1)
      [] p.field = "ParentId" /\ c = "Dash" /\ p.n = 16 -> P("Flags", 0)
      [] p.field = "Flags"    /\ c = "Hex"  /\ p.n < 2  -> P("Flags", p.n + 1)
      [] p.field = "Flags"    /\ c = "Dash" /\ p.n = 2  -> P("Extension", 0)
      [] p.field = "Extension"                          -> P("Extension", 0)
      [] OTHER                                          -> P("Reject", 0)

\* The W3C syntax by position (1-based): the class byte i must have.
Expected(i) ==
    IF i \in {3, 36, 53, 56} THEN {"Dash"}
    ELSE IF i <= 55 THEN {"Hex"}
    ELSE Classes

VARIABLES phase, len, prefixOk

vars == <<phase, len, prefixOk>>

TypeOK == phase \in Phases /\ len \in 0..MaxLen /\ prefixOk \in BOOLEAN

Init == phase = P("Version", 0) /\ len = 0 /\ prefixOk = TRUE

Feed(c) ==
    /\ len < MaxLen
    /\ phase' = Transition(phase, c)
    /\ len' = len + 1
    /\ prefixOk' = (prefixOk /\ c \in Expected(len + 1))

Done == len = MaxLen /\ UNCHANGED vars

Next == (\E c \in Classes : Feed(c)) \/ Done

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* extract_span_context accepts the scan at end of input in these phases.
Accepting(p) == p = P("Flags", 2) \/ p = P("Extension", 0)

\* The scanner accepts exactly the well-formed headers.
AcceptsIffWellFormed == Accepting(phase) <=> (prefixOk /\ len >= 55)
\* It rejects as soon as a byte is out of place, and never before.
RejectsIffMalformed == (phase = P("Reject", 0)) <=> ~prefixOk
\* Reject and Extension are absorbing (the scan loop stops on them).
Terminal == {P("Reject", 0), P("Extension", 0)}
Absorbing == [][(phase \in Terminal) => (phase' = phase)]_vars

ProbeComplete  == phase # P("Flags", 2)
ProbeExtension == phase # P("Extension", 0)
ProbeRejectShortTraceId == ~(phase = P("Reject", 0) /\ len = 6)
ProbeFullTraceId == phase # P("TraceId", 32)
=============================================================================
