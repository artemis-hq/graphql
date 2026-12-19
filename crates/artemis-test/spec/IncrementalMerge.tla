-------------------------- MODULE IncrementalMerge --------------------------
\* Model of `merge_incremental` (src/incremental.rs) as a protocol checker:
\* a hostile server sends any sequence of incremental delivery payloads
\* (one entry at a time, in the order the payload struct holds them:
\* `pending`, then `incremental`, then `completed`), the checker processes
\* them, and the collector stops after any payload. Two verdicts are kept
\* side by side:
\*   - `chk`: the explicit checker machine (`incremental::Checker`);
\*   - `ref`: the protocol, written independently from the wire rules
\*     artemis-core's publisher is checked against (crates/artemis-core/spec/
\*     Publisher.tla: AnnouncedOnce, AnnouncedBeforeUse, CompletedOnce,
\*     NoDataAfterCompleted, EveryAnnouncedCompletes, DataOnce, ParentFirst,
\*     HasNextLastOnly, EndedMeansLast) and the response format
\*     (artemis-core src/incremental/wire.rs: the initial payload carries
\*     `data` and `pending` only; a subsequent payload has no `data` and no
\*     top-level `errors`).
\* Checked (when the collector stops):
\*   CheckerSound     the checker accepts only valid sequences.
\*   CheckerComplete  the checker accepts every valid sequence (no false
\*                    alarm; tests/suite/merge_agreement.rs also runs the real
\*                    publisher's payloads, for Publisher.tla's scenario
\*                    shapes, through it).
\*
\* Abstraction: an id's path is its `parent` ("root", or inside the object
\* another deferred id delivered); `kind` says whether the path is an
\* object (a deferred fragment) or a list (a stream), which the checker
\* only learns when it navigates there; deferred data is one key, from
\* `Keys`, merged into the object at the id's path, where "k0" is already
\* present (sent in the initial payload) and "k1" is new.
EXTENDS Naturals, FiniteSets

CONSTANTS Ids, MaxPayloads, MaxEntries

Keys == {"k0", "k1"}
Parents == {"root"} \cup Ids
Kinds == {"defer", "stream"}

VARIABLES
    pn,       \* payloads started
    sub,      \* the current payload's section: "pending", "incremental", "completed", "end"
    entries,  \* entries in the current payload
    lastNext, \* hasNext of the last finished payload (TRUE before the first)
    stopped,  \* the collector stopped (the stream ended)
    \* What the server announced (the ground truth the checker navigates).
    annKind,  \* id -> "none" or its kind
    annPar,   \* id -> its parent
    annIn,    \* id -> payload that (last) announced it
    \* The protocol (ref).
    rWhy, rDone, rDelivered, rKeys, rAnnounced,
    \* The checker (chk).
    cBad, cState, cKeys

vars == <<pn, sub, entries, lastNext, stopped, annKind, annPar, annIn,
          rWhy, rDone, rDelivered, rKeys, rAnnounced, cBad, cState, cKeys>>

\* The reasons a sequence is invalid (`ref`), named after the rules.
Why == {"afterLast", "initialWithoutData", "laterData", "laterErrors", "announcedTwice",
        "resultInInitial", "unknownId", "afterCompleted", "wrongKind", "deliveredTwice",
        "completedTwice", "orphanPath", "noPayload", "lastHasNext", "neverCompleted"}
R(S) == {p[1] : p \in {q \in S : q[2]}}
\* Only the first rule a sequence breaks is kept (enough to tell why it is
\* invalid, and it keeps the state space small).
First(w, new) == IF w /= "none" \/ new = {} THEN w ELSE CHOOSE x \in new : TRUE
rBad == rWhy /= "none"

\* Where deferred data lands: the root object, or the object inside an id.
Target(id) == annPar[id]
Targets == Parents

TypeOK ==
    /\ pn \in 0..MaxPayloads
    /\ sub \in {"pending", "incremental", "completed", "end"}
    /\ entries \in 0..MaxEntries
    /\ lastNext \in BOOLEAN /\ stopped \in BOOLEAN
    /\ annKind \in [Ids -> {"none"} \cup Kinds]
    /\ annPar \in [Ids -> Parents]
    /\ rWhy \in Why \cup {"none"} /\ cBad \in BOOLEAN
    /\ rDone \in [Ids -> BOOLEAN]
    /\ rDelivered \in [Ids -> BOOLEAN]
    /\ rKeys \in [Targets -> SUBSET Keys]
    /\ rAnnounced \in [Ids -> BOOLEAN]
    /\ cState \in [Ids -> {"unknown", "pending", "completed"}]
    /\ cKeys \in [Targets -> SUBSET Keys]

Init ==
    /\ pn = 0 /\ sub = "end" /\ entries = 0 /\ lastNext = TRUE /\ stopped = FALSE
    /\ annKind = [i \in Ids |-> "none"] /\ annPar = [i \in Ids |-> "root"]
    /\ annIn = [i \in Ids |-> 0]
    /\ rWhy = "none" /\ rDone = [i \in Ids |-> FALSE]
    /\ rDelivered = [i \in Ids |-> FALSE]
    /\ rKeys = [t \in Targets |-> {"k0"}] /\ rAnnounced = [i \in Ids |-> FALSE]
    /\ cBad = FALSE /\ cState = [i \in Ids |-> "unknown"]
    /\ cKeys = [t \in Targets |-> {"k0"}]

Frozen == <<annKind, annPar, annIn, rDone, rDelivered, rKeys, rAnnounced, cState, cKeys>>

\* A payload starts: the first carries `data` (`hasData`); `topErrors`:
\* top-level `errors`.
StartPayload(hasData, topErrors) ==
    /\ ~stopped /\ sub = "end" /\ pn < MaxPayloads
    /\ pn' = pn + 1 /\ sub' = "pending" /\ entries' = 0
    /\ rWhy' = First(rWhy, R({<<"afterLast", ~lastNext>>, <<"initialWithoutData", pn = 0 /\ ~hasData>>,
                            <<"laterData", pn > 0 /\ hasData>>, <<"laterErrors", pn > 0 /\ topErrors>>}))
    /\ cBad' = (cBad \/ ~lastNext \/ (pn = 0 /\ ~hasData) \/ (pn > 0 /\ hasData) \/ (pn > 0 /\ topErrors))
    /\ UNCHANGED <<lastNext, stopped>> /\ UNCHANGED Frozen

Room == entries < MaxEntries /\ ~stopped

\* `pending`: announce id with its kind and parent.
Pend(id, kind, par) ==
    /\ Room /\ sub = "pending" /\ par /= id
    /\ entries' = entries + 1
    /\ annKind' = [annKind EXCEPT ![id] = kind]
    /\ annPar' = [annPar EXCEPT ![id] = par]
    /\ annIn' = [annIn EXCEPT ![id] = pn]
    /\ rWhy' = First(rWhy, R({<<"announcedTwice", rAnnounced[id]>>}))
    /\ rAnnounced' = [rAnnounced EXCEPT ![id] = TRUE]
    /\ cBad' = (cBad \/ cState[id] \in {"pending", "completed"})
    /\ cState' = [cState EXCEPT ![id] = "pending"]
    /\ UNCHANGED <<pn, sub, lastNext, stopped, rDone, rDelivered, rKeys, cKeys>>

\* `incremental`: deferred data (key k) or stream items for id.
Data(id, k) ==
    /\ Room /\ sub \in {"pending", "incremental"}
    /\ sub' = "incremental" /\ entries' = entries + 1
    /\ rWhy' = First(rWhy, R({<<"resultInInitial", pn = 1>>, <<"unknownId", ~rAnnounced[id]>>,
                            <<"afterCompleted", rDone[id]>>, <<"wrongKind", annKind[id] /= "defer">>,
                            <<"deliveredTwice", k \in rKeys[Target(id)]>>}))
    /\ rKeys' = [rKeys EXCEPT ![Target(id)] = @ \cup {k}]
    /\ rDelivered' = [rDelivered EXCEPT ![id] = TRUE]
    /\ cBad' = (cBad \/ cState[id] /= "pending" \/ annKind[id] /= "defer" \/ pn = 1 \/ k \in cKeys[Target(id)])
    /\ cKeys' = [cKeys EXCEPT ![Target(id)] = @ \cup {k}]
    /\ UNCHANGED <<pn, lastNext, stopped, annKind, annPar, annIn, rDone, rAnnounced, cState>>

Items(id) ==
    /\ Room /\ sub \in {"pending", "incremental"}
    /\ sub' = "incremental" /\ entries' = entries + 1
    /\ rWhy' = First(rWhy, R({<<"resultInInitial", pn = 1>>, <<"unknownId", ~rAnnounced[id]>>,
                            <<"afterCompleted", rDone[id]>>, <<"wrongKind", annKind[id] /= "stream">>}))
    /\ cBad' = (cBad \/ cState[id] /= "pending" \/ annKind[id] /= "stream" \/ pn = 1)
    /\ UNCHANGED <<pn, lastNext, stopped, annKind, annPar, annIn, rDone, rDelivered, rKeys,
                   rAnnounced, cState, cKeys>>

\* `completed` for id (with or without errors: the checker treats both
\* alike; they only add errors).
Done(id) ==
    /\ Room /\ sub /= "end"
    /\ sub' = "completed" /\ entries' = entries + 1
    /\ rWhy' = First(rWhy, R({<<"resultInInitial", pn = 1>>, <<"unknownId", ~rAnnounced[id]>>,
                            <<"completedTwice", rDone[id]>>}))
    /\ rDone' = [rDone EXCEPT ![id] = TRUE]
    /\ cBad' = (cBad \/ cState[id] /= "pending" \/ pn = 1)
    /\ cState' = [cState EXCEPT ![id] = IF @ = "pending" THEN "completed" ELSE @]
    /\ UNCHANGED <<pn, lastNext, stopped, annKind, annPar, annIn, rDelivered, rKeys, rAnnounced, cKeys>>

\* The payload ends with hasNext. ParentFirst: an id announced in this
\* payload sits under the root or under data delivered by now.
EndPayload(hasNext) ==
    /\ ~stopped /\ sub /= "end"
    /\ sub' = "end" /\ lastNext' = hasNext
    /\ LET orphan == \E i \in Ids : annIn[i] = pn /\ annPar[i] /= "root" /\ ~rDelivered[annPar[i]]
       IN /\ rWhy' = First(rWhy, R({<<"orphanPath", orphan>>}))
          /\ cBad' = (cBad \/ orphan)
    /\ UNCHANGED <<pn, entries, stopped>> /\ UNCHANGED Frozen

\* The stream ends: the collector merges what it got.
Stop ==
    /\ ~stopped /\ sub = "end"
    /\ stopped' = TRUE
    /\ rWhy' = First(rWhy, R({<<"noPayload", pn = 0>>, <<"lastHasNext", pn > 0 /\ lastNext>>,
                            <<"neverCompleted", \E i \in Ids : rAnnounced[i] /\ ~rDone[i]>>}))
    /\ cBad' = (cBad \/ pn = 0 \/ lastNext \/ \E i \in Ids : cState[i] = "pending")
    /\ UNCHANGED <<pn, sub, entries, lastNext>> /\ UNCHANGED Frozen

Next ==
    \/ \E d, e \in BOOLEAN : StartPayload(d, e)
    \/ \E id \in Ids : \/ \E kind \in Kinds, par \in Parents : Pend(id, kind, par)
                       \/ \E k \in Keys : Data(id, k)
                       \/ Items(id)
                       \/ Done(id)
    \/ \E h \in BOOLEAN : EndPayload(h)
    \/ Stop
    \/ (stopped /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
CheckerSound == stopped => (~cBad => ~rBad)
\* One per rule (each implies CheckerSound).
Accepted == stopped /\ ~cBad
LetThrough(w) == ~(Accepted /\ rWhy = w)
NoReuseAccepted == LetThrough("announcedTwice")
NoResultInInitialAccepted == LetThrough("resultInInitial")
NoDoubleDeliveryAccepted == LetThrough("deliveredTwice")
NoLaterErrorsAccepted == LetThrough("laterErrors")
NoOrphanPathAccepted == LetThrough("orphanPath")
NoOtherAccepted == ~(Accepted /\ rBad /\ rWhy \notin {"announcedTwice", "resultInInitial",
                                                         "deliveredTwice", "laterErrors", "orphanPath"})
CheckerComplete == stopped => (~rBad => ~cBad)

ProbeValidDeferAndStream ==
    ~(stopped /\ ~rBad /\ \E i, j \in Ids : annKind[i] = "defer" /\ annKind[j] = "stream")
ProbeValidNested == ~(stopped /\ ~rBad /\ \E i \in Ids : annPar[i] /= "root")
ProbeRejected == ~(stopped /\ rBad)
=============================================================================
