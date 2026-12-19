---------------------------- MODULE Naming ------------------------------
\* Type-name planning: `decide_type_names` (src/naming.rs), called by
\* src/plan.rs `name_types`. Every schema type gets a Rust name: its
\* `Config::rename_type` name, or its generated `PascalCase` name
\* (keywords already escaped, `Self_`). The names the user chose are
\* decided first: a rename that is a keyword, a reserved name
\* (`Resolvers`, `ResolverFuture`), another rename, or the generated name
\* of a type that is not renamed is an error. Then the renames are
\* claimed, and the other types claim their generated names in GraphQL-name
\* order with `Namer::claim` (the name if free, otherwise the first free
\* `{stem}{n}`, n = 2, 3, ...).
\*
\* One row per schema of three types t1, t2, t3: each type's generated name
\* (two can collide after case conversion: `FooBar` and `foo_bar`) and its
\* rename, if any (another type's generated name, a suffixed name, a fresh
\* name, a reserved name, a keyword). The claim order is every permutation
\* of the three: GraphQL names sort in an order unrelated to the names
\* they are given.

EXTENDS Naturals

Types == {"t1", "t2", "t3"}
Bases == {"A", "B"}
Renames == {"none", "A", "A2", "B", "C", "R", "kw"}
Reserved == {"R"}
Keywords == {"kw"}

\* `{stem}{n}` for the names the model can produce.
Suf(n, j) ==
    CASE n = "A" -> (CASE j = 2 -> "A2" [] j = 3 -> "A3" [] j = 4 -> "A4")
      [] n = "A2" -> (CASE j = 2 -> "A22" [] j = 3 -> "A23" [] j = 4 -> "A24")
      [] n = "B" -> (CASE j = 2 -> "B2" [] j = 3 -> "B3" [] j = 4 -> "B4")
      [] n = "C" -> (CASE j = 2 -> "C2" [] j = 3 -> "C3" [] j = 4 -> "C4")
      [] n = "R" -> (CASE j = 2 -> "R2" [] j = 3 -> "R3" [] j = 4 -> "R4")
      [] n = "kw" -> (CASE j = 2 -> "kw2" [] j = 3 -> "kw3" [] j = 4 -> "kw4")

\* naming.rs `Namer::claim`.
Claim(taken, n) ==
    IF n \notin taken THEN n
    ELSE Suf(n, CHOOSE j \in 2..4 : Suf(n, j) \notin taken
                                  /\ \A k \in 2..(j - 1) : Suf(n, k) \in taken)

Orders == {<<a, b, c>> \in Types \X Types \X Types : {a, b, c} = Types}

VARIABLES base, rename
vars == <<base, rename>>

Renamed(t) == rename[t] # "none"
Want(t) == IF Renamed(t) THEN rename[t] ELSE base[t]

\* `decide_type_names` over claim order `o`: [name |-> .., err |-> ..].
Errors ==
    {t \in Types :
        /\ Renamed(t)
        /\ \/ rename[t] \in Keywords \cup Reserved
           \/ \E u \in Types \ {t} : Want(u) = rename[t]}
Outcome(o) ==
    LET renames == {rename[t] : t \in {u \in Types : Renamed(u)}}
        claim(taken, t) == IF Renamed(t) THEN rename[t] ELSE Claim(taken, base[t])
        t1 == o[1]  t2 == o[2]  t3 == o[3]
        n1 == claim(Reserved \cup renames, t1)
        n2 == claim(Reserved \cup renames \cup {n1}, t2)
        n3 == claim(Reserved \cup renames \cup {n1, n2}, t3)
        name == [t \in Types |-> IF t = t1 THEN n1 ELSE IF t = t2 THEN n2 ELSE n3]
    IN [name |-> name, err |-> Errors]

Canonical == Outcome(<<"t1", "t2", "t3">>)

Init == base \in [Types -> Bases] /\ rename \in [Types -> Renames]
Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Whether the configuration is accepted, and every name the user chose,
\* do not depend on how the GraphQL names happen to sort.
OrderIndependent ==
    \A o1, o2 \in Orders :
        LET r1 == Outcome(o1)  r2 == Outcome(o2)
        IN /\ (r1.err = {}) = (r2.err = {})
           /\ r1.err = {} => \A t \in Types : Renamed(t) => r1.name[t] = r2.name[t]
\* An accepted rename is the type's name.
RenameHonoured ==
    Canonical.err = {} => \A t \in Types : Renamed(t) => Canonical.name[t] = rename[t]
\* A type without a rename gets a suffix only for colliding with another
\* generated name, never because a rename took its name.
NoSilentSuffixFromRename ==
    Canonical.err = {} =>
        \A t \in Types :
            (~Renamed(t) /\ Canonical.name[t] # base[t])
                => \E u \in Types \ {t} : ~Renamed(u) /\ base[u] = base[t]
\* Accepted names are distinct Rust identifiers.
Distinct ==
    Canonical.err = {} =>
        \A t, u \in Types : t # u => Canonical.name[t] # Canonical.name[u]
ValidIdent == Canonical.err = {} => \A t \in Types : Canonical.name[t] \notin Keywords \cup Reserved

ProbeSuffixed == ~(Canonical.err = {} /\ \E t \in Types : Canonical.name[t] = "A2" /\ base[t] = "A")
ProbeRejected == Canonical.err = {}
ProbeAllRenamed == ~(Canonical.err = {} /\ \A t \in Types : Renamed(t))
=============================================================================
