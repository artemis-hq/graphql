------------------------------ MODULE PersistedApq ------------------------------
\* Automatic persisted queries across requests (src/persisted.rs): the APQ
\* registry for one document, the `DocumentCache` beside it (src/cache.rs),
\* and the validate chain that decides which hooks run on a cache hit
\* (`needs_cached_validate`, src/instrumentation.rs).
\*
\* Requests, in any order and any number: a plain query (`Plain`), an APQ
\* registration (`query` + matching `sha256Hash`, `Register`) and a hash-only
\* lookup (`HashOnly`). A registration's `PersistedState::PendingApqRegister`
\* is admitted in `PersistedOperations::wrap_validate` only after the inner
\* validate chain passed and the document is within `max_depth`.
\*
\* The environment chooses, once: whether the document is valid (built-in
\* rules), whether a caller's DocumentOnly validator `V` accepts it, whether
\* it is within the depth limit, and the instrumentation order: the
\* server's (`["persisted", "cache", "V"]`) or any order a caller of
\* `artemis-core` may pass (`Order`). A `DocumentCache` entry or an APQ entry
\* can be evicted at any time.
\*
\* `PersistedOperations::validation_cacheability` is `"PerRequest"`, so APQ
\* admission runs even when `DocumentCache` serves a cached document.
EXTENDS Naturals, Sequences, FiniteSets

Hooks == {"persisted", "cache", "V"}
Orders == {o \in [1..3 -> Hooks] : \A i, j \in 1..3 : i # j => o[i] # o[j]}

Cacheability(h) ==
    CASE h = "persisted" -> "PerRequest"
      [] h = "cache"     -> "DocumentOnly"
      [] h = "V"         -> "DocumentOnly"

VARIABLES
    order,     \* instrumentation order (index 1 is outermost)
    valid,     \* the document passes the built-in rules
    vOk,       \* the DocumentOnly validator V accepts it
    shallow,   \* within max_depth
    apq,       \* the APQ registry holds the digest
    cached,    \* the DocumentCache holds the source
    last,      \* outcome of the last request
    registered \* a registration request was answered with data

vars == <<order, valid, vOk, shallow, apq, cached, last, registered>>

Init ==
    /\ order \in Orders
    /\ valid \in BOOLEAN
    /\ vOk \in BOOLEAN
    /\ shallow \in BOOLEAN
    /\ apq = FALSE
    /\ cached = FALSE
    /\ last = "none"
    /\ registered = FALSE

Pos(h) == CHOOSE i \in 1..3 : order[i] = h

\* The parse chain: the outermost hook that returns ParseResult::validated
\* wins (`validated_by`). `persisted` answers from its registry (a
\* registration whose digest is already registered is served from it); the
\* cache answers when the source is present (never on a hash-only request,
\* whose source is empty).
ValidatedBy(kind) ==
    LET servers == {h \in {"persisted", "cache"} :
                       \/ (h = "persisted" /\ kind \in {"HashOnly", "Register"} /\ apq)
                       \/ (h = "cache" /\ kind # "HashOnly" /\ cached)}
    IN IF servers = {} THEN "none"
       ELSE CHOOSE h \in servers : \A g \in servers : Pos(h) <= Pos(g)

\* needs_cached_validate(index, validated_by)
Runs(h, vb) ==
    \/ vb = "none"
    \/ /\ h # vb
       /\ (Pos(h) < Pos(vb) \/ Cacheability(h) = "PerRequest")

\* The validate chain result on the request, and whether persisted's
\* wrap_validate ran with the inner chain passing (the admission point).
ChainOk(vb) ==
    /\ (vb = "none" => valid)          \* built-in rules run only on a miss
    /\ (Runs("V", vb) => vOk)
\* Inner to `persisted`: what its `next.run` returns.
InnerOk(vb) ==
    /\ (vb = "none" => valid)
    /\ ((Runs("V", vb) /\ Pos("V") > Pos("persisted")) => vOk)

\* `DocumentCache::wrap_validate` stores on a miss when its inner chain passed.
CacheInnerOk(vb) ==
    /\ valid
    /\ (Pos("V") > Pos("cache") => vOk)

Plain ==
    LET vb == ValidatedBy("Plain") IN
    /\ last' = IF ChainOk(vb) /\ shallow THEN "data" ELSE "error"
    /\ cached' = (cached \/ (vb = "none" /\ CacheInnerOk(vb)))
    /\ UNCHANGED <<order, valid, vOk, shallow, apq, registered>>

Register ==
    LET vb == ValidatedBy("Register") IN
    /\ last' = IF ChainOk(vb) /\ shallow THEN "data" ELSE "error"
    /\ apq' = (apq \/ (Runs("persisted", vb) /\ InnerOk(vb) /\ shallow))
    /\ cached' = (cached \/ (vb = "none" /\ CacheInnerOk(vb)))
    /\ registered' = (registered \/ (ChainOk(vb) /\ shallow))
    /\ UNCHANGED <<order, valid, vOk, shallow>>

HashOnly ==
    LET vb == ValidatedBy("HashOnly") IN
    /\ last' = IF ~apq THEN "not_found"
               ELSE IF ChainOk(vb) /\ shallow THEN "data" ELSE "error"
    /\ UNCHANGED <<order, valid, vOk, shallow, apq, cached, registered>>

EvictApq ==
    /\ apq
    /\ apq' = FALSE
    /\ registered' = FALSE
    /\ UNCHANGED <<order, valid, vOk, shallow, cached, last>>

EvictCache ==
    /\ cached
    /\ cached' = FALSE
    /\ UNCHANGED <<order, valid, vOk, shallow, apq, last, registered>>

Next == Plain \/ Register \/ HashOnly \/ EvictApq \/ EvictCache

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Security: the registry only ever holds a document that passed the
\* built-in rules, the depth guard and every DocumentOnly validator inner to
\* `persisted` (validators outer to it run again on every hit).
RegisteredIsValid ==
    apq => (valid /\ shallow /\ (Pos("V") > Pos("persisted") => vOk))

\* Security: a hash-only request only executes a valid document.
HashOnlyServesValid == last = "data" => (valid /\ vOk /\ shallow)

\* Liveness of registration: once a registration was answered with data, a
\* hash-only request finds the document until it is evicted. Stated as an
\* invariant on the registry (eviction clears `registered`).
RegistrationSticks == registered => apq

\* The server's order: persisted outermost, then the cache, then user hooks.
ServerOrder == order = <<"persisted", "cache", "V">>

ProbeRegistered     == ~apq
ProbeHashOnlyData   == ~(last = "data" /\ apq)
ProbeNotFound       == last # "not_found"
ProbeCacheOuter     == ~(Pos("cache") < Pos("persisted") /\ apq)
ProbeServerOrderHit == ~(ServerOrder /\ apq /\ cached)
=============================================================================
