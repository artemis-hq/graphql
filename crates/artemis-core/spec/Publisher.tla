------------------------------ MODULE Publisher ------------------------------
\* Model of the incremental publisher (src/incremental/publisher.rs): the
\* graph of deferred fragments, deferred grouped field sets and streams
\* (`Graph`), the payload loop (`publish`) and the consumer (the response
\* stream, `IncrementalStream`), under every order in which execution units
\* finish.
\*
\* The graph operations are written as recursive operators that mirror the
\* Rust functions one to one (`add_records`, `add_group`, `add_stream`,
\* `attach`, `attach_fragment`, `release_fragment`, `start_group`,
\* `release_stream`, `check_complete`, `fail_fragment`, `cancel_fragment`,
\* `cancel_descendants`, `cancel_group`, `cancel_stream`, `group_done`,
\* `stream_done`, `task_future`), each taking and returning the whole graph
\* `G`. One graph operation runs synchronously inside one `poll`, so each
\* is one atomic step of the model; what can interleave is the loop's
\* points of suspension.
\*
\* `RT(p, e)` is `record_transition` (src/incremental/lifecycle.rs), pinned
\* row by row by `lifecycle::tests::record_table_is_pinned`. Every record
\* phase change goes through it; a pair the table does not define (the
\* code's `expect`/`panic!`) sets `G.err` (a panic in the publisher).
\*
\* Key invariants enforced by the graph machine:
\*   I-1  tasks of records cancelled after they were started are not run;
\*   I-2  `cancel_descendants` only cancels streams not yet announced;
\*   I-3  the best id for a grouped field set is a fragment still executing;
\*   I-4  `add_records` links every grouped field set to its fragments before
\*        attaching any;
\*   I-5  a fragment that fails before it is announced enters
\*        `RecordPhase::Failed` and is announced and completed with errors once
\*        its parent completes, as graphql-js does ("Announces a nested
\*        fragment before completing its shared failure").
\*
\* PR #42 (re-derived for this model, PR #43):
\*   - `start_and_poll_task` starts a released unit and polls it once in
\*     the same poll; resolver-free deferred grouped field sets and stream
\*     batches whose items complete synchronously finish right there,
\*     without a future (`start_group_step`, `start_stream_batch`), and the
\*     publisher's poll first polls the units already running, then starts
\*     the new ones in `to_start` order. That is `StartAndPoll` below: the
\*     units that finish are handled in `running` order, then started
\*     order, and a unit that finished when it was started never enters
\*     `running` (`inl` records that it happened: `ProbeFinishedWhenStarted`).
\*     A stream batch whose source was already polled pending is not
\*     polled a second time; it finishes in a later step like any running
\*     unit. Inline units record nothing (no nested `@defer` or `@stream`
\*     runs in them); a boxed unit whose work is synchronous also finishes
\*     in its first poll, records and all, so any started unit may finish
\*     in the step that starts it, as before.
\*   - `Emitter::emit_with` changes the publisher phase (`PT`,
\*     `publisher_transition`) and hands a non-terminal (`hasNext: true`)
\*     payload over under one lock, suspending on `YieldOnce` until the
\*     consumer polls again (`EmitPayload`, `Take`).
\*   - Terminal emission (`InitialComplete`, `LastPayload`) returns the final
\*     payload from `publish`, closes `OwnedRequestHooks` (`on_request_end`),
\*     and transitions directly to `Completed` via `Emitter::finish_with`
\*     without `YieldOnce` (`FinishPayload`), so `IncrementalStream::poll_next`
\*     finishes the publisher future and yields the final payload in the same
\*     poll. Dropping the stream after receiving `hasNext: false` (or the
\*     single `InitialComplete` payload) therefore sees `Completed` and
\*     already-ended hooks (`DropAfterDone`), never `on_request_cancelled`
\*     (`NoCancelAfterLastPayload`, `HookAgrees`). `PT` is pinned row by row
\*     across all 30 `(PublisherPhase, PublisherEvent)` pairs by
\*     `lifecycle::tests::publisher_table_is_pinned`; `PhaseAgrees` checks
\*     the phase against the loop.
\*   - The fragment table is keyed by name here; the code's dense
\*     `Vec<Option<Fragment>>` indexed by discovery key (filled out of key
\*     order when a unit that recorded a fragment finishes after a later
\*     one) is pinned by `tests/incremental_equivalence.rs`
\*     (`fragments_recorded_out_of_key_order`).
\*
\* Scenarios. `sc` is chosen once, in Init, among query shapes that each
\* exercise one part of the graph (fragments, groups and streams are named
\* after the query; `Disc(u)` is what unit `u` records, in the order the
\* executor records it: `execute_selection` records fragments, then the
\* grouped field sets of `plan.deferred` in field order, then the fields
\* executed in the unit record theirs):
\*   "nested"   { ... @defer(P) { ... @defer(F) { b } a } }: F's fields
\*              come first. gP may fail.
\*   "shared"   { ... @defer(P) { a ... @defer(F) { b c } } ... @defer(F2) { b } }:
\*              gB = {F, F2} is shared and may fail; gC = {F}.
\*   "stream"   { ... @defer(A) { list @stream { x } } ... @defer(B) { list @stream { x } bad } }:
\*              gL = {A, B} records stream s (parents A, B); gBad may fail.
\*   "bestid"   { a { b } ... @defer(F1) { a { b } } a { ... @defer(F2) { b c } } }:
\*              gB = {F1, F2} at [a], F2's path is longer; gC = {F2} may fail.
\*   "mixed"    { ... @defer(Q) { list2 @stream } list @stream { ... @defer(D) { y } } }:
\*              s (async, released with the initial result) records D and
\*              gD in its first batch; gQ records s2 (parents Q). gQ and gD
\*              may fail.
\*   "orphan"   { ... @defer(A) { list @stream bad } }: gL = {A} records s
\*              (parents A); gBad may fail, cancelling s before it is
\*              announced.
\*   "single"   { child { ... @defer { name } } } where `child` is null (or
\*              `@stream(initialCount: ...)` covers the whole list): initial
\*              result has nothing pending (`InitialComplete`).
\* Every stream is an async list; each batch is one item that may be the
\* last (`MaxBatches`), the end, or an error (an erroring item and an
\* erroring source end the stream alike).
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxBatches

AllFrags == {"P", "F", "F2", "A", "B", "D", "Q", "F1"}
AllGroups == {"gP", "gF", "gA", "gB", "gC", "gL", "gBad", "gD", "gQ"}
AllStreams == {"s", "s2"}
Scenarios == {"nested", "shared", "stream", "bestid", "mixed", "orphan", "single"}
Units == {"init"} \cup AllGroups \cup AllStreams

FR(n) == [t |-> "F", n |-> n]
GR(n) == [t |-> "G", n |-> n]
SR(n) == [t |-> "S", n |-> n]

\* The AST parent of a fragment (`DeferUsage::parent`), "none" at the root.
Parent(sc, f) ==
    CASE sc = "nested" /\ f = "F" -> "P"
      [] sc = "shared" /\ f = "F" -> "P"
      [] OTHER -> "none"

\* Path lengths (`subPath` = the group's path past the best fragment's).
FLen(sc, f) == IF sc = "bestid" /\ f = "F2" THEN 1 ELSE 0

\* A grouped field set's fragments, sorted by key (discovery order).
GF(sc, g) ==
    CASE g = "gP" -> <<"P">>
      [] g = "gF" -> <<"F">>
      [] g = "gA" -> <<"P">>
      [] g = "gB" /\ sc = "shared" -> <<"F", "F2">>
      [] g = "gB" -> <<"F1", "F2">>
      [] g = "gC" /\ sc = "shared" -> <<"F">>
      [] g = "gC" -> <<"F2">>
      [] g = "gL" /\ sc = "stream" -> <<"A", "B">>
      [] g = "gL" -> <<"A">>
      [] g = "gBad" /\ sc = "stream" -> <<"B">>
      [] g = "gBad" -> <<"A">>
      [] g = "gD" -> <<"D">>
      [] g = "gQ" -> <<"Q">>
      [] OTHER -> <<>>

Disc(sc, u) ==
    CASE sc = "nested" /\ u = "init" -> <<FR("P"), FR("F"), GR("gF"), GR("gP")>>
      [] sc = "shared" /\ u = "init" ->
            <<FR("P"), FR("F"), FR("F2"), GR("gA"), GR("gB"), GR("gC")>>
      [] sc = "stream" /\ u = "init" -> <<FR("A"), FR("B"), GR("gL"), GR("gBad")>>
      [] sc = "stream" /\ u = "gL" -> <<SR("s")>>
      [] sc = "bestid" /\ u = "init" -> <<FR("F1"), FR("F2"), GR("gB"), GR("gC")>>
      [] sc = "mixed" /\ u = "init" -> <<FR("Q"), GR("gQ"), SR("s")>>
      [] sc = "mixed" /\ u = "gQ" -> <<SR("s2")>>
      [] sc = "mixed" /\ u = "s" -> <<FR("D"), GR("gD")>>
      [] sc = "orphan" /\ u = "init" -> <<FR("A"), GR("gL"), GR("gBad")>>
      [] sc = "orphan" /\ u = "gL" -> <<SR("s")>>
      [] OTHER -> <<>>

MayFail(sc) ==
    CASE sc = "nested" -> {"gP"}
      [] sc = "shared" -> {"gB"}
      [] sc = "stream" -> {"gBad"}
      [] sc = "bestid" -> {"gC"}
      [] sc = "mixed" -> {"gQ", "gD"}
      [] sc = "orphan" -> {"gBad"}
      [] OTHER -> {}

\* ---------------------------------------------------------------------------
\* record_transition (src/incremental/lifecycle.rs); "invalid" is None.

RT(p, e) ==
    CASE p = "Pending" /\ e = "Release" -> "Executing"
      [] p = "Executing" /\ e = "Settle" -> "Settled"
      [] p \in {"Executing", "Settled"} /\ e = "Deliver" -> "Delivered"
      [] p = "Executing" /\ e = "Fail" -> "Errored"
      [] p = "Pending" /\ e = "Fail" -> "Failed"
      [] p = "Failed" /\ e = "Release" -> "Errored"
      [] p \in {"Pending", "Executing", "Settled"} /\ e = "Cancel" -> "Cancelled"
      [] p = "Failed" /\ e = "Cancel" -> "Cancelled"
      [] p \in {"Delivered", "Errored", "Cancelled"} /\ e = "Cancel" -> p
      [] OTHER -> "invalid"

\* publisher_transition (src/incremental/lifecycle.rs); "invalid" is None
\* (`emit_with` / `finish_with` / `Drop` panic on it). `Panic` is also modeled
\* in `HookClose.tla`.
PT(p, e) ==
    CASE p = "Initial" /\ e = "InitialWithPending" -> "Outstanding"
      [] p = "Outstanding" /\ e = "Payload" -> "Outstanding"
      [] p = "Initial" /\ e = "InitialComplete" -> "Completed"
      [] p = "Outstanding" /\ e = "LastPayload" -> "Completed"
      [] p \in {"Initial", "Outstanding"} /\ e = "Cancel" -> "Cancelled"
      [] p \in {"Initial", "Outstanding"} /\ e = "Panic" -> "Failed"
      [] p \in {"Completed", "Cancelled", "Failed"} /\ e \in {"Cancel", "Panic"} -> p
      [] OTHER -> "invalid"

\* RecordPhase::is_live. A Failed fragment (I-5) runs nothing and holds no
\* work, but still owes the client its announcement (`HasNext`).
Live(p) == p \in {"Pending", "Executing", "Settled"}

\* ---------------------------------------------------------------------------
\* The graph (`Graph` and the payload being built, `PayloadBuilder`).

None == "none"
NoEntry == [k |-> "-", r |-> "-", via |-> "-", err |-> FALSE]
Entry(k, r, via, err) == [k |-> k, r |-> r, via |-> via, err |-> err]

EmptyGraph == [
    fph |-> [f \in AllFrags |-> None],
    att |-> [f \in AllFrags |-> FALSE],
    par |-> [f \in AllFrags |-> None],
    fgroups |-> [f \in AllFrags |-> <<>>],
    pend |-> [f \in AllFrags |-> 0],
    kids |-> [f \in AllFrags |-> <<>>],
    kstr |-> [f \in AllFrags |-> <<>>],
    id |-> [r \in AllFrags \cup AllStreams |-> FALSE],
    gph |-> [x \in AllGroups |-> None],
    grec |-> [x \in AllGroups |-> FALSE],
    gres |-> [x \in AllGroups |-> FALSE],
    sph |-> [x \in AllStreams |-> None],
    srec |-> [x \in AllStreams |-> FALSE],
    spar |-> [x \in AllStreams |-> <<>>],
    nb |-> [x \in AllStreams |-> 0],
    toStart |-> <<>>,
    resume |-> <<>>,
    pl |-> <<>>,
    err |-> FALSE
]

Emit(G, e) == [G EXCEPT !.pl = Append(@, e)]

StepF(G, f, e) ==
    IF RT(G.fph[f], e) = "invalid" THEN [G EXCEPT !.err = TRUE]
    ELSE [G EXCEPT !.fph[f] = RT(G.fph[f], e)]
StepG(G, x, e) ==
    IF RT(G.gph[x], e) = "invalid" THEN [G EXCEPT !.err = TRUE]
    ELSE [G EXCEPT !.gph[x] = RT(G.gph[x], e)]
StepS(G, x, e) ==
    IF RT(G.sph[x], e) = "invalid" THEN [G EXCEPT !.err = TRUE]
    ELSE [G EXCEPT !.sph[x] = RT(G.sph[x], e)]

Known(G, f) == G.fph[f] /= None
SeqSet(s) == {s[i] : i \in 1..Len(s)}

\* Graph::has_next
HasNext(G) ==
    \/ \E f \in AllFrags : G.att[f] /\ (Live(G.fph[f]) \/ G.fph[f] = "Failed")
    \/ \E x \in AllStreams : Live(G.sph[x])

Task(t, n) == [t |-> t, n |-> n]
\* Graph::task_live
TaskLive(G, k) ==
    IF k.t = "G" THEN G.gph[k.n] = "Executing" ELSE G.sph[k.n] = "Executing"

RECURSIVE AddFrags(_, _, _, _),
          LinkGroups(_, _, _), PlaceRest(_, _, _, _), PlaceGroup(_, _, _),
          LinkGroup(_, _, _), LinkFrags(_, _, _), AttachAll(_, _, _),
          AddStream(_, _, _, _), StreamParents(_, _, _),
          Attach(_, _, _), Promote(_, _, _), AttachFragment(_, _, _, _),
          ReleaseFragment(_, _, _), StartGroups(_, _, _), CheckComplete(_, _, _),
          DeliverSettled(_, _, _, _), BestId(_, _, _, _, _, _),
          ReleaseKids(_, _, _), ReleaseKidStreams(_, _, _),
          FailFragment(_, _, _), CancelFragment(_, _, _), CancelDescendants(_, _, _),
          CancelKids(_, _, _), CancelKidStreams(_, _, _), CancelGroups(_, _, _),
          FailAll(_, _, _), DecPend(_, _, _), CheckAll(_, _, _),
          AnyLive(_, _), AnyIs(_, _, _)

AnyLive(G, fs) == IF fs = <<>> THEN FALSE
                  ELSE (Known(G, Head(fs)) /\ Live(G.fph[Head(fs)])) \/ AnyLive(G, Tail(fs))
AnyIs(G, fs, p) == IF fs = <<>> THEN FALSE
                   ELSE G.fph[Head(fs)] = p \/ AnyIs(G, Tail(fs), p)

\* add_records: fragments first (detached), then every grouped field set is
\* linked (I-4), then the grouped field sets are placed and the streams added,
\* in their original order.
AddRecords(sc, G, recs, owner) ==
    LET ownerFrags == IF owner = None THEN <<>> ELSE GF(sc, owner)
        G1 == AddFrags(sc, G, recs, ownerFrags)
    IN PlaceRest(sc, LinkGroups(sc, G1, recs), recs, ownerFrags)

AddFrags(sc, G, recs, ownerFrags) ==
    IF recs = <<>> THEN G
    ELSE LET r == Head(recs)
             G1 == IF r.t = "F"
                   THEN [G EXCEPT !.fph[r.n] = "Pending",
                                  !.par[r.n] = IF Parent(sc, r.n) /= None THEN Parent(sc, r.n)
                                               ELSE IF ownerFrags = <<>> THEN None
                                               ELSE ownerFrags[1]]
                   ELSE G
         IN AddFrags(sc, G1, Tail(recs), ownerFrags)

\* add_group's first half: push the group, count it on its fragments.
LinkGroup(sc, G, x) ==
    LinkFrags(sc, [G EXCEPT !.gph[x] = "Pending", !.grec[x] = TRUE, !.gres[x] = FALSE], <<x, GF(sc, x)>>)
LinkFrags(sc, G, xs) ==
    LET x == xs[1] IN
    IF xs[2] = <<>> THEN G
    ELSE LET f == Head(xs[2])
             G1 == IF Known(G, f)
                   THEN [G EXCEPT !.fgroups[f] = Append(@, x), !.pend[f] = @ + 1]
                   ELSE G
         IN LinkFrags(sc, G1, <<x, Tail(xs[2])>>)

\* add_group's second half: attach the fragments, then start or cancel.
PlaceGroup(sc, G, x) ==
    LET fs == GF(sc, x)
        G1 == AttachAll(sc, G, fs)
    IN IF G1.gph[x] /= "Pending" THEN G1
       ELSE IF ~AnyLive(G1, fs) THEN [StepG(G1, x, "Cancel") EXCEPT !.grec[x] = FALSE, !.gres[x] = FALSE]
       ELSE IF AnyIs(G1, fs, "Executing")
            THEN [StepG(G1, x, "Release") EXCEPT !.toStart = Append(@, Task("G", x))]
            ELSE G1

LinkGroups(sc, G, recs) ==
    IF recs = <<>> THEN G
    ELSE LinkGroups(sc, IF Head(recs).t = "G" THEN LinkGroup(sc, G, Head(recs).n) ELSE G, Tail(recs))
PlaceRest(sc, G, recs, ownerFrags) ==
    IF recs = <<>> THEN G
    ELSE LET r == Head(recs)
             G1 == CASE r.t = "G" -> PlaceGroup(sc, G, r.n)
                     [] r.t = "S" -> AddStream(sc, G, r.n, ownerFrags)
                     [] OTHER -> G
         IN PlaceRest(sc, G1, Tail(recs), ownerFrags)

AttachAll(sc, G, fs) ==
    IF fs = <<>> THEN G ELSE AttachAll(sc, Attach(sc, G, Head(fs)), Tail(fs))

\* release_stream
ReleaseStream(G, x) ==
    [Emit(StepS(G, x, "Release"), Entry("pending", x, "-", FALSE))
        EXCEPT !.id[x] = TRUE, !.toStart = Append(@, Task("S", x))]

\* add_stream
AddStream(sc, G, x, parents) ==
    LET G1 == [G EXCEPT !.sph[x] = "Pending", !.srec[x] = TRUE, !.spar[x] = parents]
    IN IF parents = <<>> THEN ReleaseStream(G1, x)
       ELSE LET G2 == StreamParents(G1, x, parents)
            IN IF AnyIs(G2, parents, "Delivered") THEN ReleaseStream(G2, x)
               ELSE IF ~AnyLive(G2, parents) THEN [StepS(G2, x, "Cancel") EXCEPT !.srec[x] = FALSE]
               ELSE G2
StreamParents(G, x, ps) ==
    IF ps = <<>> THEN G
    ELSE StreamParents(IF Known(G, Head(ps)) THEN [G EXCEPT !.kstr[Head(ps)] = Append(@, x)] ELSE G,
                       x, Tail(ps))

\* attach: walk up past fragments without grouped field sets.
Promote(sc, G, p) ==
    IF p = None THEN None
    ELSE IF Known(G, p) /\ G.fgroups[p] = <<>> THEN Promote(sc, G, G.par[p])
    ELSE p
Attach(sc, G, f) ==
    IF ~Known(G, f) \/ G.att[f] THEN G
    ELSE LET G1 == [G EXCEPT !.att[f] = TRUE]
             p == Promote(sc, G1, G1.par[f])
         IN IF p = None THEN ReleaseFragment(sc, G1, f)
            ELSE AttachFragment(sc, Attach(sc, G1, p), f, p)

\* attach_fragment
AttachFragment(sc, G, child, parent) ==
    LET pp == G.fph[parent] IN
    IF pp \in {"Pending", "Executing", "Settled"}
    THEN [G EXCEPT !.kids[parent] = Append(@, child)]
    ELSE IF pp = "Delivered"
         THEN IF G.fph[child] \in {"Pending", "Failed"} THEN ReleaseFragment(sc, G, child) ELSE G
         ELSE CancelFragment(sc, G, child)

\* release_fragment. With I-5 a Failed fragment is announced and completed
\* with its errors (and its descendants were cancelled when it failed).
ReleaseFragment(sc, G, f) ==
    IF G.fph[f] = "Failed"
    THEN Emit(Emit([StepF(G, f, "Release") EXCEPT !.id[f] = TRUE],
                   Entry("pending", f, "-", FALSE)), Entry("completed", f, "-", TRUE))
    ELSE LET G1 == Emit([StepF(G, f, "Release") EXCEPT !.id[f] = TRUE], Entry("pending", f, "-", FALSE))
             G2 == StartGroups(sc, G1, G1.fgroups[f])
         IN CheckComplete(sc, G2, f)

StartGroups(sc, G, xs) ==
    IF xs = <<>> THEN G
    ELSE StartGroups(sc,
            IF G.gph[Head(xs)] = "Pending"
            THEN [StepG(G, Head(xs), "Release") EXCEPT !.toStart = Append(@, Task("G", Head(xs)))]
            ELSE G,
            Tail(xs))

\* _getBestIdAndSubPath: the released fragment with the longest path (ties
\* keep the completing fragment). I-3: only fragments still executing.
BestId(sc, G, fs, key, best, len) ==
    IF fs = <<>> THEN best
    ELSE LET o == Head(fs)
             ok == o /= key /\ Known(G, o) /\ G.id[o] /\ FLen(sc, o) > len
                   /\ G.fph[o] = "Executing"
         IN IF ok THEN BestId(sc, G, Tail(fs), key, o, FLen(sc, o))
            ELSE BestId(sc, G, Tail(fs), key, best, len)

DeliverSettled(sc, G, xs, key) ==
    IF xs = <<>> THEN G
    ELSE LET x == Head(xs)
             G1 == IF G.gph[x] /= "Settled" THEN G
                   ELSE Emit([StepG(G, x, "Deliver") EXCEPT !.gres[x] = FALSE],
                             Entry("data", x, BestId(sc, G, GF(sc, x), key, key, FLen(sc, key)), FALSE))
         IN DeliverSettled(sc, G1, Tail(xs), key)

ReleaseKids(sc, G, ks) ==
    IF ks = <<>> THEN G
    ELSE ReleaseKids(sc,
            IF G.fph[Head(ks)] \in {"Pending", "Failed"}
            THEN ReleaseFragment(sc, G, Head(ks)) ELSE G,
            Tail(ks))
ReleaseKidStreams(sc, G, ks) ==
    IF ks = <<>> THEN G
    ELSE ReleaseKidStreams(sc, IF G.sph[Head(ks)] = "Pending" THEN ReleaseStream(G, Head(ks)) ELSE G, Tail(ks))

\* check_complete
CheckComplete(sc, G, f) ==
    IF ~Known(G, f) \/ G.fph[f] /= "Executing" \/ G.pend[f] > 0 THEN G
    ELSE LET G1 == DeliverSettled(sc, G, G.fgroups[f], f)
             kids == G1.kids[f]
             strs == G1.kstr[f]
             G2 == Emit([StepF(G1, f, "Deliver") EXCEPT !.kids[f] = <<>>, !.kstr[f] = <<>>],
                        Entry("completed", f, "-", FALSE))
         IN ReleaseKidStreams(sc, ReleaseKids(sc, G2, kids), strs)

\* fail_fragment
FailFragment(sc, G, f) ==
    IF ~Known(G, f) THEN G
    ELSE IF G.fph[f] = "Executing"
         THEN CancelDescendants(sc, Emit(StepF(G, f, "Fail"), Entry("completed", f, "-", TRUE)), f)
    ELSE IF G.fph[f] = "Pending"
         THEN CancelDescendants(sc, StepF(G, f, "Fail"), f)
    ELSE G

\* cancel_fragment
CancelFragment(sc, G, f) ==
    IF ~Known(G, f) \/ ~(Live(G.fph[f]) \/ G.fph[f] = "Failed") THEN G
    ELSE CancelDescendants(sc, StepF(G, f, "Cancel"), f)

\* cancel_descendants
CancelDescendants(sc, G, f) ==
    LET kids == G.kids[f]
        strs == G.kstr[f]
        G1 == [G EXCEPT !.kids[f] = <<>>, !.kstr[f] = <<>>]
        G2 == CancelKids(sc, G1, kids)
        G3 == CancelKidStreams(sc, G2, strs)
    IN CancelGroups(sc, G3, G3.fgroups[f])
CancelKids(sc, G, ks) ==
    IF ks = <<>> THEN G ELSE CancelKids(sc, CancelFragment(sc, G, Head(ks)), Tail(ks))
CancelKidStreams(sc, G, ks) ==
    IF ks = <<>> THEN G
    ELSE LET x == Head(ks)
             cancel == ~AnyLive(G, G.spar[x]) /\ G.sph[x] = "Pending"
         IN CancelKidStreams(sc,
                IF cancel /\ Live(G.sph[x]) THEN [StepS(G, x, "Cancel") EXCEPT !.srec[x] = FALSE] ELSE G,
                Tail(ks))
CancelGroups(sc, G, xs) ==
    IF xs = <<>> THEN G
    ELSE LET x == Head(xs)
         IN CancelGroups(sc,
                IF ~AnyLive(G, GF(sc, x)) /\ Live(G.gph[x])
                THEN [StepG(G, x, "Cancel") EXCEPT !.grec[x] = FALSE, !.gres[x] = FALSE]
                ELSE G,
                Tail(xs))

FailAll(sc, G, fs) == IF fs = <<>> THEN G ELSE FailAll(sc, FailFragment(sc, G, Head(fs)), Tail(fs))
DecPend(sc, G, fs) ==
    IF fs = <<>> THEN G
    ELSE DecPend(sc, IF Known(G, Head(fs)) THEN [G EXCEPT !.pend[Head(fs)] = @ - 1] ELSE G, Tail(fs))
CheckAll(sc, G, fs) == IF fs = <<>> THEN G ELSE CheckAll(sc, CheckComplete(sc, G, Head(fs)), Tail(fs))

\* group_done (ok = the group's data is not None)
GroupDone(sc, G, x, ok) ==
    IF G.gph[x] /= "Executing" THEN G
    ELSE IF ~ok THEN FailAll(sc, StepG(G, x, "Fail"), GF(sc, x))
    ELSE LET G1 == [StepG(G, x, "Settle") EXCEPT !.gres[x] = TRUE]
             G2 == AddRecords(sc, G1, Disc(sc, x), x)
             G3 == CheckAll(sc, DecPend(sc, G2, GF(sc, x)), GF(sc, x))
         IN IF G3.gph[x] = "Settled" /\ ~AnyLive(G3, GF(sc, x))
            THEN [StepG(G3, x, "Cancel") EXCEPT !.grec[x] = FALSE, !.gres[x] = FALSE]
            ELSE G3

\* stream_done: "item" (BatchEnd::More), "end" (Exhausted), "error" (Failed).
\* Records found in items are added with the first batch that has items.
StreamDone(sc, G, x, oc) ==
    IF G.sph[x] /= "Executing" THEN G
    ELSE LET G1 == IF oc = "item" THEN Emit(G, Entry("items", x, "-", FALSE)) ELSE G
             G2 == IF oc = "item" /\ G.nb[x] = 0
                   THEN AddRecords(sc, G1, Disc(sc, x), None) ELSE G1
             G3 == [G2 EXCEPT !.nb[x] = @ + 1]
         IN CASE oc = "item" -> [G3 EXCEPT !.srec[x] = TRUE, !.resume = Append(@, x)]
              [] oc = "end" -> Emit(StepS(G3, x, "Deliver"), Entry("completed", x, "-", FALSE))
              [] OTHER -> Emit(StepS(G3, x, "Fail"), Entry("completed", x, "-", TRUE))

Done(sc, G, k, oc) ==
    IF k.t = "G" THEN GroupDone(sc, G, k.n, oc = "ok") ELSE StreamDone(sc, G, k.n, oc)

\* task_future takes the record (`expect`: a missing record panics).
TakeRecord(G, k) ==
    IF k.t = "G"
    THEN IF G.grec[k.n] THEN [G EXCEPT !.grec[k.n] = FALSE] ELSE [G EXCEPT !.err = TRUE]
    ELSE IF G.srec[k.n] THEN [G EXCEPT !.srec[k.n] = FALSE] ELSE [G EXCEPT !.err = TRUE]

RECURSIVE TakeAll(_, _), HandleAll(_, _, _, _)
TakeAll(G, ks) == IF ks = <<>> THEN G ELSE TakeAll(TakeRecord(G, Head(ks)), Tail(ks))
HandleAll(sc, G, ds, ocs) ==
    IF ds = <<>> THEN G ELSE HandleAll(sc, Done(sc, G, Head(ds), Head(ocs)), Tail(ds), Tail(ocs))

\* ---------------------------------------------------------------------------
\* The loop (`publish`) and its consumer.
\*
\* pc: "init"     the initial unit runs;
\*     "start"    `while !to_start.is_empty()`: start released work, poll
\*                every running unit once (any subset finishes now);
\*     "decide"   emit a payload, resume streams, or wait;
\*     "wait"     `NextCompletions` under the DispatchDriver: wait until a
\*                nonempty subset of the running units finishes;
\*     "emitted"  `emit_with` handed a non-terminal (`hasNext: true`) payload
\*                over (YieldOnce): the publisher is suspended until the
\*                consumer polls again;
\*     "done"     `publish` returned the terminal payload, `owned_hooks.finish`
\*                ran `on_request_end`, and `finish_with` handed it over
\*                synchronously (`Completed`);
\*     "dropped"  the consumer dropped the stream before completion (`Cancelled`).

VARIABLE s
vars == <<s>>

Outcomes == {"ok", "fail", "item", "end", "error"}
ValidOutcome(sc, G, k, oc) ==
    IF k.t = "G" THEN oc = "ok" \/ (oc = "fail" /\ k.n \in MayFail(sc))
    ELSE IF G.nb[k.n] + 1 >= MaxBatches THEN oc \in {"end", "error"}
    ELSE oc \in {"item", "end", "error"}

\* `log`: every entry sent, tagged with the number of the payload it is in.
Tag(es, n) == [i \in 1..Len(es) |-> [es[i] EXCEPT !.pn = n]]
Untagged(e) == [k |-> e.k, r |-> e.r, via |-> e.via, err |-> e.err, pn |-> 0]

\* Hand a non-terminal (`hasNext: true`) payload over: its entries go to the
\* log and the publisher suspends on `YieldOnce` until the consumer polls again.
EmitPayload(G, ev) ==
    LET n == s.payloads + 1
        es == [i \in 1..Len(G.pl) |-> Untagged(G.pl[i])]
        ph == PT(s.ph, ev)
    IN s' = [s EXCEPT !.G = [G EXCEPT !.pl = <<>>, !.err = @ \/ ph = "invalid"],
                      !.log = @ \o Tag(es, n),
                      !.payloads = n, !.hasNext = Append(@, TRUE),
                      !.pc = "emitted", !.ph = ph]

\* Hand the terminal payload (`InitialComplete` or `LastPayload`) over
\* synchronously: `owned_hooks.finish(None)` closes request hooks with
\* `on_request_end` and `finish_with` transitions directly to `Completed`
\* without `YieldOnce`, so `IncrementalStream::poll_next` completes the
\* publisher future and yields the final payload in the same poll.
FinishPayload(G, ev) ==
    LET n == s.payloads + 1
        es == [i \in 1..Len(G.pl) |-> Untagged(G.pl[i])]
        ph == PT(s.ph, ev)
    IN s' = [s EXCEPT !.G = [G EXCEPT !.pl = <<>>, !.err = @ \/ ph = "invalid" \/ s.hook /= "Open"],
                      !.log = @ \o Tag(es, n),
                      !.payloads = n, !.hasNext = Append(@, FALSE),
                      !.pc = "done", !.ph = ph, !.hook = "Ended"]

Init ==
    \E sc \in Scenarios :
        s = [sc |-> sc, G |-> EmptyGraph, pc |-> "init",
             running |-> <<>>, log |-> <<>>, payloads |-> 0, hasNext |-> <<>>,
             ph |-> "Initial", hook |-> "Open", dropped |-> FALSE, inl |-> FALSE]

\* run_initial finished: add its records, then the single result or the
\* initial payload.
InitialDone ==
    /\ s.pc = "init"
    /\ LET G == AddRecords(s.sc, EmptyGraph, Disc(s.sc, "init"), None)
       IN IF HasNext(G) THEN EmitPayload(G, "InitialWithPending")
          ELSE FinishPayload(G, "InitialComplete")

\* The consumer polls again after a `hasNext: true` payload (YieldOnce resumes).
Take ==
    /\ s.pc = "emitted"
    /\ s' = [s EXCEPT !.pc = "top"]

\* Top of the loop: resumed streams whose record still executes restart.
Top ==
    /\ s.pc = "top"
    /\ LET G == s.G
           rs == SelectSeq(G.resume, LAMBDA x : G.sph[x] = "Executing")
       IN s' = [s EXCEPT !.G = [G EXCEPT !.resume = <<>>,
                                         !.toStart = @ \o [i \in 1..Len(rs) |-> Task("S", rs[i])]],
                         !.pc = "start"]

\* Units that finish in this poll, in `running` order, with their outcomes;
\* the rest stay. Then `running.retain(task_live)`.
Finish(G, run, sel, oc) ==
    LET idx == SelectSeq([i \in 1..Len(run) |-> i], LAMBDA i : i \in sel)
        ds == [j \in 1..Len(idx) |-> run[idx[j]]]
        os == [j \in 1..Len(idx) |-> oc[idx[j]]]
        rest == SelectSeq([i \in 1..Len(run) |-> i], LAMBDA i : i \notin sel)
        G1 == HandleAll(s.sc, G, ds, os)
        left == [j \in 1..Len(rest) |-> run[rest[j]]]
    IN [G |-> G1, running |-> SelectSeq(left, LAMBDA k : TaskLive(G1, k))]

\* `for task in to_start: running.push(task_future(task))` (I-1: skip tasks
\* whose record is no longer executing), then `poll_once`.
StartAndPoll ==
    /\ s.pc = "start"
    /\ s.G.toStart /= <<>>
    /\ LET G0 == s.G
           ks == SelectSeq(G0.toStart, LAMBDA k : TaskLive(G0, k))
           G1 == [TakeAll(G0, ks) EXCEPT !.toStart = <<>>]
           run == s.running \o ks
       IN \E sel \in SUBSET (1..Len(run)) :
          \E oc \in [sel -> Outcomes] :
             /\ \A i \in sel : ValidOutcome(s.sc, G1, run[i], oc[i])
             /\ LET r == Finish(G1, run, sel, oc)
                IN s' = [s EXCEPT !.G = r.G, !.running = r.running,
                                  !.inl = @ \/ \E i \in sel : i > Len(s.running)]

StartDone ==
    /\ s.pc = "start" /\ s.G.toStart = <<>> /\ ~s.G.err
    /\ s' = [s EXCEPT !.pc = "decide"]

Decide ==
    /\ s.pc = "decide"
    /\ LET G == s.G IN
       IF G.pl /= <<>> \/ ~HasNext(G)
       THEN IF HasNext(G) THEN EmitPayload(G, "Payload")
            ELSE FinishPayload(G, "LastPayload")
       ELSE IF G.resume /= <<>> THEN s' = [s EXCEPT !.pc = "top"]
       ELSE IF s.running = <<>>
            THEN s' = [s EXCEPT !.G.err = TRUE]   \* assert!: pending but nothing runs
            ELSE s' = [s EXCEPT !.pc = "wait"]

\* NextCompletions under the driver: some nonempty subset finishes.
Wait ==
    /\ s.pc = "wait"
    /\ \E sel \in (SUBSET (1..Len(s.running))) \ {{}} :
       \E oc \in [sel -> Outcomes] :
          /\ \A i \in sel : ValidOutcome(s.sc, s.G, s.running[i], oc[i])
          /\ LET r == Finish(s.G, s.running, sel, oc)
             IN s' = [s EXCEPT !.G = r.G, !.running = r.running, !.pc = "top"]

\* The consumer drops the response stream before completion: the publisher
\* future, every running unit, every record, and `OwnedRequestHooks`
\* (`on_request_cancelled`) go with it.
Drop ==
    /\ s.pc \notin {"done", "dropped"}
    /\ s' = [s EXCEPT !.pc = "dropped", !.running = <<>>, !.ph = PT(@, "Cancel"),
                      !.hook = IF @ = "Open" THEN "Cancelled" ELSE @,
                      !.dropped = TRUE,
                      !.G = [EmptyGraph EXCEPT !.err = s.G.err \/ PT(s.ph, "Cancel") = "invalid"]]

\* The consumer drops the response stream right after reading the terminal
\* payload (`hasNext: false` / `InitialComplete`) without polling again for
\* `None`: `publisher` is already `None`, `OwnedRequestHooks` already ran
\* `on_request_end`, and `PT("Completed", "Cancel") = "Completed"`.
DropAfterDone ==
    /\ s.pc = "done" /\ ~s.dropped /\ ~s.G.err
    /\ s' = [s EXCEPT !.dropped = TRUE, !.ph = PT(@, "Cancel"),
                      !.G.err = @ \/ PT(s.ph, "Cancel") = "invalid"]

Finished == (s.pc \in {"done", "dropped"} \/ s.G.err) /\ UNCHANGED vars

Next ==
    \/ ~s.G.err /\ (InitialDone \/ Take \/ Top \/ StartAndPoll \/ StartDone \/ Decide \/ Wait)
    \/ Drop \/ DropAfterDone \/ Finished

\* Units finish and the consumer keeps polling (it may also drop).
Spec == Init /\ [][Next]_vars
        /\ WF_vars(InitialDone) /\ WF_vars(Take) /\ WF_vars(Top) /\ WF_vars(StartAndPoll)
        /\ WF_vars(StartDone) /\ WF_vars(Decide) /\ WF_vars(Wait)

-----------------------------------------------------------------------------
\* Properties. `log` is the wire output: pending / data (a grouped field
\* set's data, delivered under id `via`) / items / completed (`err`).

TypeOK ==
    /\ s.sc \in Scenarios
    /\ s.pc \in {"init", "top", "start", "decide", "wait", "emitted", "done", "dropped"}
    /\ s.payloads \in 0..12
    /\ s.ph \in {"Initial", "Outstanding", "Completed", "Cancelled", "Failed", "invalid"}
    /\ s.hook \in {"Open", "Ended", "Cancelled"}
    /\ s.dropped \in BOOLEAN
    /\ s.inl \in BOOLEAN
    /\ \A f \in AllFrags : s.G.fph[f] \in {None, "Pending", "Executing", "Delivered", "Errored", "Cancelled", "Failed"}
    /\ \A x \in AllGroups : s.G.gph[x] \in {None, "Pending", "Executing", "Settled", "Delivered", "Errored", "Cancelled"}
    /\ \A x \in AllStreams : s.G.sph[x] \in {None, "Pending", "Executing", "Delivered", "Errored", "Cancelled"}

L == s.log
Idx == 1..Len(L)
Refs(e) == IF e.k = "data" THEN e.via ELSE e.r
Ended == s.pc = "done"

\* The publisher never panics (no `expect` / `assert!` / undefined
\* transition fails).
NoPanic == ~s.G.err

\* Every id is announced exactly once, in the same or an earlier payload
\* than any entry referring to it.
AnnouncedOnce ==
    \A i, j \in Idx : L[i].k = "pending" /\ L[j].k = "pending" /\ L[i].r = L[j].r => i = j
AnnouncedBeforeUse ==
    \A i \in Idx : L[i].k \in {"data", "items", "completed"} =>
        \E j \in Idx : L[j].k = "pending" /\ L[j].r = Refs(L[i]) /\ L[j].pn <= L[i].pn

\* At most one `completed` per id; none when it was never announced.
CompletedOnce ==
    \A i, j \in Idx : L[i].k = "completed" /\ L[j].k = "completed" /\ L[i].r = L[j].r => i = j

\* No data or items for an id in a payload after the one with its
\* `completed`. (Within one payload `incremental` precedes `completed`: a
\* fragment can take shared data and fail in the same payload, as in
\* graphql-js, whose best id is picked the same way.)
NoDataAfterCompleted ==
    \A i, j \in Idx :
        (L[i].k \in {"data", "items"} /\ L[j].k = "completed" /\ L[j].r = Refs(L[i]))
            => L[j].pn >= L[i].pn

\* Every announced id gets its `completed` by the last payload.
EveryAnnouncedCompletes ==
    Ended => \A i \in Idx : L[i].k = "pending" =>
                 \E j \in Idx : L[j].k = "completed" /\ L[j].r = L[i].r

\* A grouped field set's data is delivered at most once, and (no gaps) a
\* fragment that completed without errors had all of its grouped field
\* sets delivered.
DataOnce ==
    \A i, j \in Idx : L[i].k = "data" /\ L[j].k = "data" /\ L[i].r = L[j].r => i = j
NoGaps ==
    \A i \in Idx : (L[i].k = "completed" /\ ~L[i].err /\ L[i].r \in AllFrags) =>
        \A x \in AllGroups :
            (s.G.gph[x] /= None /\ L[i].r \in SeqSet(GF(s.sc, x)))
                => \E j \in Idx : L[j].k = "data" /\ L[j].r = x /\ L[j].pn <= L[i].pn

\* Parents before children: a nested fragment is announced only in or
\* after the payload where its (non-empty) parent completed without
\* errors.
ParentFirst ==
    \A i \in Idx : (L[i].k = "pending" /\ L[i].r \in AllFrags /\ Parent(s.sc, L[i].r) /= None) =>
        \E j \in Idx : L[j].k = "completed" /\ L[j].r = Parent(s.sc, L[i].r)
                       /\ ~L[j].err /\ L[j].pn <= L[i].pn

\* hasNext is true on every payload but the last, false on the last, and
\* nothing follows it (the stream is fused: `done` is final).
HasNextLastOnly ==
    \A n \in 1..Len(s.hasNext) : s.hasNext[n] = FALSE => n = Len(s.hasNext)
EndedMeansLast == Ended => Len(s.hasNext) > 0 /\ s.hasNext[Len(s.hasNext)] = FALSE

\* Only the last payload may be empty.
NoEmptyPayload ==
    \A n \in 1..s.payloads :
        (n > 1 /\ s.hasNext[n]) => \E i \in Idx : L[i].pn = n

\* Work whose record left `Executing` (cancelled by a failure, or settled)
\* does not keep running: retain drops it (and with it an async item
\* stream) in the same step.
RunningAreLive ==
    s.pc \in {"decide", "wait", "emitted"} => \A i \in 1..Len(s.running) : TaskLive(s.G, s.running[i])
\* A cancelled stream or group holds no record (an async item stream
\* is dropped when it is cancelled).
CancelledHoldsNothing ==
    /\ \A x \in AllStreams : s.G.sph[x] \in {"Cancelled", "Delivered", "Errored"} => ~s.G.srec[x]
    /\ \A x \in AllGroups : s.G.gph[x] \in {"Cancelled", "Delivered", "Errored"} => ~s.G.grec[x] /\ ~s.G.gres[x]
\* Dropped: nothing is owned any more.
DroppedOwnsNothing ==
    s.pc = "dropped" => s.running = <<>> /\ \A x \in AllStreams : ~s.G.srec[x]

\* I-5 (graphql-js "Announces a nested fragment before completing its
\* shared failure"): a fragment whose grouped field set failed reports the
\* failure once its parent completed, whatever the order of completion.
FailureReported ==
    Ended =>
        \A f \in AllFrags :
            (/\ s.G.fph[f] /= None
             /\ \E x \in AllGroups : s.G.gph[x] = "Errored" /\ f \in SeqSet(GF(s.sc, x))
             /\ (Parent(s.sc, f) = None \/
                   \E j \in Idx : L[j].k = "completed" /\ L[j].r = Parent(s.sc, f) /\ ~L[j].err))
            => \E j \in Idx : L[j].k = "completed" /\ L[j].r = f /\ L[j].err

\* The response always finishes (consumer polling, units finishing).
Terminates == <>(s.pc \in {"done", "dropped"} \/ s.G.err)

\* Probes (must be reported as violated).
ProbeNestedAnnouncedLater ==
    ~(s.sc = "nested" /\ \E i, j \in Idx : L[i].k = "pending" /\ L[i].r = "F" /\ L[j].k = "pending"
                                          /\ L[j].r = "P" /\ L[i].pn > L[j].pn)
ProbeSharedFailureBothCompleted ==
    ~(s.sc = "shared" /\ \E i, j \in Idx : L[i].k = "completed" /\ L[i].r = "F" /\ L[i].err
                                          /\ L[j].k = "completed" /\ L[j].r = "F2" /\ L[j].err)
ProbeSharedDataDeliveredOnce ==
    ~(s.sc = "shared" /\ Ended /\ \E i \in Idx : L[i].k = "data" /\ L[i].r = "gB")
ProbeStreamInDeferItems ==
    ~(s.sc = "stream" /\ \E i \in Idx : L[i].k = "items" /\ L[i].r = "s")
ProbeStreamAfterSiblingFailed ==
    ~(s.sc = "stream" /\ Ended /\ \E i, j \in Idx :
         L[i].k = "completed" /\ L[i].r = "B" /\ L[i].err /\ L[j].k = "completed" /\ L[j].r = "s")
ProbeBestIdSubPath ==
    ~(s.sc = "bestid" /\ \E i \in Idx : L[i].k = "data" /\ L[i].via = "F2")
ProbeDeferInStreamDelivered ==
    ~(s.sc = "mixed" /\ \E i \in Idx : L[i].k = "data" /\ L[i].r = "gD")
ProbeStreamInDeferErrored ==
    ~(s.sc = "mixed" /\ \E i \in Idx : L[i].k = "completed" /\ L[i].r = "s2" /\ L[i].err)
ProbeOrphanCancelled ==
    ~(s.sc = "orphan" /\ Ended /\ s.G.sph["s"] = "Cancelled")
ProbeDroppedMidStream ==
    ~(s.pc = "dropped" /\ s.payloads > 1)
ProbeWaited == s.pc /= "wait"
\* A unit finished in the poll that started it (inline, PR #42).
ProbeFinishedWhenStarted == ~s.inl
ProbeDroppedAfterInitialComplete == ~(s.sc = "single" /\ Ended /\ s.dropped)
ProbeInitialComplete == ~(s.sc = "single" /\ Ended /\ ~s.dropped /\ s.payloads = 1)
ProbeDroppedAfterLast == ~(s.sc /= "single" /\ Ended /\ s.dropped)

\* The publisher phase (`emit_with`, `finish_with`, `publisher_transition`)
\* follows the loop: Initial before the first payload, Outstanding while
\* `hasNext: true`, Completed once the last payload is handed over, Cancelled
\* once dropped before completion.
PhaseAgrees ==
    CASE s.pc = "init" -> s.ph = "Initial"
      [] s.pc = "done" -> s.ph = "Completed"
      [] s.pc = "dropped" -> s.ph = "Cancelled"
      [] OTHER -> s.ph = "Outstanding"

\* `OwnedRequestHooks` agrees with the publisher lifecycle: Open while the
\* stream is still active, Ended once the terminal payload was delivered (even
\* if dropped without polling `None`), Cancelled only when dropped early.
HookAgrees ==
    CASE s.pc = "done" -> s.hook = "Ended"
      [] s.pc = "dropped" -> s.hook = "Cancelled"
      [] OTHER -> s.hook = "Open"

\* Once `hasNext: false` (or `InitialComplete`) has been delivered, hooks are
\* ended and never cancelled, even if the consumer drops the stream immediately.
NoCancelAfterLastPayload ==
    (Len(s.hasNext) > 0 /\ s.hasNext[Len(s.hasNext)] = FALSE)
        => (s.hook = "Ended" /\ s.ph = "Completed")
\* The last payload is never empty either (`{"hasNext":false}` alone): the
\* last unit to finish always puts its `completed` in it.
LastPayloadNotEmpty ==
    (Ended /\ s.payloads > 1) => \E i \in Idx : L[i].pn = s.payloads
=============================================================================
