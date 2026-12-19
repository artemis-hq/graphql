------------------------------ MODULE StringScan ------------------------------
\* Model of the single-line string literal scanner after making it explicit.
\*
\* src/lexer.rs: lex_string_slow holds one `StringScan` value,
\*   Clean               no error met yet
\*   Poisoned(first)     an error met; `first` is what the literal reports
\* and decides every lexeme with the pure table `string_scan_transition`
\* (= ScanNext below) over the events
\*   Error   a bad escape                             (keep scanning)
\*   Close   the closing `"`                          (finish)
\*   End     a line terminator, `\` at end of line, or end of input (finish)
\* An event's error is BUILT only in Clean (`StringScan::builds`); in Poisoned
\* the escape validators are called with report = false and build nothing.
EXTENDS Naturals, Sequences

CONSTANTS MaxLen

Lexemes == {"safe", "close", "nl", "escOk", "escBad", "escEol"}
Bodies == UNION { [1..n -> Lexemes] : n \in 0..MaxLen }
Errors == {"esc", "unterminated"}

\* string_scan_transition(phase, event) -> "Clean" | "Poisoned" | "Accept" | "Reject"
ScanNext(p, e) ==
    CASE e = "Error" -> "Poisoned"
      [] e = "Close" -> IF p = "Clean" THEN "Accept" ELSE "Reject"
      [] e = "End"   -> "Reject"
Builds(p) == p = "Clean"

VARIABLES src, i, phase, first, result, raised, firstSeen, built

vars == <<src, i, phase, first, result, raised, firstSeen, built>>

TypeOK ==
    /\ src \in Bodies
    /\ i \in 1..(MaxLen + 1)
    /\ phase \in {"Clean", "Poisoned"}
    /\ first \in {"none"} \cup Errors
    /\ result \in {"scanning", "ok"} \cup Errors
    /\ raised \in 0..(MaxLen + 1)
    /\ firstSeen \in {"none"} \cup Errors
    /\ built \in 0..(MaxLen + 1)

Init ==
    /\ src \in Bodies
    /\ i = 1 /\ phase = "Clean" /\ first = "none" /\ result = "scanning"
    /\ raised = 0 /\ firstSeen = "none" /\ built = 0

Scanning == result = "scanning"

\* Apply one event whose error (if any) is of kind k.
Apply(e, k) ==
    LET nxt == ScanNext(phase, e) IN
    /\ built' = IF e /= "Close" /\ Builds(phase) THEN built + 1 ELSE built
    /\ raised' = IF e = "Close" THEN raised ELSE raised + 1
    /\ firstSeen' = IF e /= "Close" /\ firstSeen = "none" THEN k ELSE firstSeen
    /\ first' = IF e /= "Close" /\ phase = "Clean" THEN k ELSE first
    /\ CASE nxt \in {"Clean", "Poisoned"} -> phase' = nxt /\ UNCHANGED result
         [] nxt = "Accept" -> result' = "ok" /\ UNCHANGED phase
         [] nxt = "Reject" -> /\ result' = IF phase = "Clean" THEN k ELSE first
                              /\ UNCHANGED phase

Step ==
    /\ Scanning /\ i <= Len(src)
    /\ i' = i + 1 /\ UNCHANGED src
    /\ LET c == src[i] IN
       CASE c \in {"safe", "escOk"} ->
              UNCHANGED <<phase, first, result, raised, firstSeen, built>>
         [] c = "close"  -> Apply("Close", "none")
         [] c = "nl"     -> Apply("End", "unterminated")
         [] c = "escEol" -> Apply("End", "unterminated")
         [] c = "escBad" -> Apply("Error", "esc")

EndOfInput ==
    /\ Scanning /\ i > Len(src)
    /\ Apply("End", "unterminated")
    /\ UNCHANGED <<src, i>>

Terminated == ~Scanning /\ UNCHANGED vars

Next == Step \/ EndOfInput \/ Terminated

Spec == Init /\ [][Next]_vars /\ WF_vars(Step \/ EndOfInput)

-----------------------------------------------------------------------------
\* Properties.
OkIffClean == (result = "ok") <=> (~Scanning /\ raised = 0)
ReportsFirstError == (~Scanning /\ result /= "ok") => result = firstSeen
OneErrorBuilt == built <= 1
Finishes == <>(~Scanning)

\* Poisoned is absorbing while scanning.
PoisonedSticks == [][phase = "Poisoned" => phase' = "Poisoned"]_vars

ProbeOk == result /= "ok"
ProbeEscErr == result /= "esc"
ProbeUnterminated == result /= "unterminated"
ProbePoisonedThenMore == ~(Scanning /\ raised >= 2)
\* A poisoned literal that still closes: reports its first error, not a token.
ProbePoisonedClose == IF result = "esc" /\ i > 1 THEN src[i - 1] /= "close" ELSE TRUE
=============================================================================
