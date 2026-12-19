---------------------------- MODULE InputFields ----------------------------
\* Argument and input-field compatibility: `check::input` (src/check.rs,
\* top level) decides at compile time whether a Rust parameter or
\* `#[derive(InputObject)]` field can receive a GraphQL input; the
\* generated code then converts at run time with `input_field` (absent:
\* `FromValue::absent`, `None` for `Option`, else an error),
\* `input_field_or_else` (absent: the Rust default) or `Ctx::arg` (the
\* same as `input_field`).
\*
\* One row per: SDL type non-null or nullable, SDL default or not, Rust
\* type `Option<T>` or `T`, Rust default (`#[graphql(default)]`) or not.
\* artemis-core coerces first: an absent input with an SDL default arrives
\* as the default, so `absent` reaches the code only without one; an
\* explicit `null` only for a nullable type.
EXTENDS Integers

VARIABLES nonNull, sdlDefault, option, rustDefault, accepted

vars == <<nonNull, sdlDefault, option, rustDefault, accepted>>

\* check::input
Accept == nonNull \/ option \/ sdlDefault \/ rustDefault

Init ==
    /\ nonNull \in BOOLEAN /\ sdlDefault \in BOOLEAN /\ option \in BOOLEAN
    /\ rustDefault \in BOOLEAN
    /\ accepted = Accept

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Inputs == {"absent", "null", "value"}
Reaches(i) == CASE i = "absent" -> ~nonNull /\ ~sdlDefault
                [] i = "null" -> ~nonNull
                [] i = "value" -> TRUE
Converts(i) == CASE i = "absent" -> option \/ rustDefault
                 [] i = "null" -> option
                 [] i = "value" -> TRUE

\* Accepted: a nullable input with a default (SDL or Rust) received as a
\* non-`Option` (documented: "a non-`Option` for a nullable argument
\* *without a default*" is the compile error). An explicit `null` is then
\* a BAD_USER_INPUT field error naming the argument, not a panic.
AcceptedNullGap == ~nonNull /\ ~option /\ (sdlDefault \/ rustDefault)

\* Every input that can arrive converts, but for the accepted gap's null.
AcceptedConverts ==
    accepted => \A i \in Inputs : (Reaches(i) /\ ~(i = "null" /\ AcceptedNullGap)) => Converts(i)
\* Rejected means some input that can arrive does not convert.
RejectedForAReason == ~accepted => \E i \in Inputs : Reaches(i) /\ ~Converts(i)

ProbeAcceptedGap == ~(accepted /\ AcceptedNullGap)
ProbeRejected == accepted
ProbeOptional == ~(accepted /\ option /\ ~nonNull)
=============================================================================
