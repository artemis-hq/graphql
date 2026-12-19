------------------------------- MODULE Pipeline -------------------------------
\* Model of a built server's instrumentation pipeline (src/pipeline.rs) and
\* the route a request takes through it (`Server::execute`,
\* `execution_request`, src/server.rs), composed with the transports'
\* check in front of `execute` (artemis-axum: `handles_persisted_requests`).
\*
\* Build (`ServerBuilder::build`, step 6 and the assembly after it):
\*   - the persisted-operations setters (`persisted_operations` = explicit,
\*     `trusted_operations` = allow-list or permissive,
\*     `automatic_persisted_queries`) are decided by `decide_persisted`
\*     (`DecidePersisted`); a conflict is INVALID_PERSISTED_OPERATIONS;
\*   - the list is assembled outermost first: federated tracing, persisted
\*     operations, the document cache, the caller's instrumentations
\*     (`ListOf`), and described by one `Pipeline` value (`Assemble`).
\*
\* A request then arrives once (per behaviour) through a transport:
\*   - `queryless`: no `query` text (an APQ hash or a `documentId`). A
\*     transport answers it with PERSISTED_QUERY_NOT_SUPPORTED, without
\*     calling the server, unless the server says it handles them.
\*   - `entry`: `execute`, or a stream (`subscribe`, `execute_incremental`).
\*   - `kind`: what the persisted operations decide for it (artemis-core's
\*     `decide_parts`, abstracted): "respond" (an error answer: allow-list
\*     rejection, APQ miss, bad version, ...), "validated" (a validated
\*     manifest, store or APQ hit), "plain" (no persisted extension),
\*     "register" (APQ registration: query + hash, not cached yet), "cold"
\*     (a manifest entry not validated yet, or a custom store's source).
\*     Without persisted operations every request is "plain".
\*
\* Routes (`Pipeline::execute_route`, `RouteOf`):
\*   - "resolve" (`Pipeline::Persisted` and `execute` only): the server asks
\*     the persisted operations first (`__resolve_for_server`), which
\*     answers, executes a validated document with only that document as
\*     instrumentation, executes a plain query with only the document cache,
\*     or falls back to the full route for "register" and "cold". For
\*     "register" it does so before running the decision (it avoids hashing
\*     twice); for every other kind it has run it.
\*   - "full": every instrumentation in the list; the persisted operations'
\*     `on_request_start` runs the decision.
\*
\* Whether a server handles requests without `query` text
\* (`handles_persisted_requests`) is whether some installed instrumentation
\* supplies documents (`Instrumentation::supplies_documents`): the persisted
\* operations when they resolve hashes or ids (`explicitSupplies` is FALSE
\* for a caller's `PersistedOperations::apq_not_supported`, which answers
\* them without supplying one), and a caller's instrumentation that says it
\* does ("supplying"). Federated tracing and the document cache never do.
\* A caller's instrumentation is "observing" (no REQUEST hook),
\* "requestObserving" (a REQUEST hook that supplies nothing, such as
\* artemis-opentelemetry's) or "supplying".
EXTENDS Naturals, FiniteSets

Trusted == {"none", "allowList", "permissive"}
Users == {"none", "observing", "requestObserving", "supplying"}
Kinds == {"respond", "validated", "plain", "register", "cold"}
Steps == {"idle", "transport", "resolving", "full", "answered"}
Outcomes == {"none", "notSupported", "persistedError", "executed", "syntaxError"}
Insts == {"tracing", "persisted", "cache", "user"}
Pipelines == {"bare", "cached", "persisted", "instrumented"}

VARIABLES
    explicit, trusted, apq, tracing, cache, user,   \* the builder's inputs
    explicitSupplies, \* the caller's PersistedOperations resolves hashes or ids
    stage,      \* "configuring", "rejected", "built"
    entry,      \* "execute" or "stream"
    queryless,  \* the request has no `query` text
    kind,       \* the persisted operations' decision for it
    step,       \* where the request is
    visited,    \* the instrumentations whose hooks saw the request
    decisions,  \* times the persisted decision ran (consulting the store)
    registered, \* an APQ registration was admitted
    outcome

vars == <<explicit, trusted, apq, tracing, cache, user, explicitSupplies, stage, entry,
          queryless, kind,
          step, visited, decisions, registered, outcome>>

\* `decide_persisted` (src/pipeline.rs).
DecidePersisted ==
    IF explicit
    THEN IF trusted = "none" /\ ~apq THEN "explicit" ELSE "rejectExplicitCombined"
    ELSE CASE trusted = "allowList" /\ apq -> "rejectAllowListWithApq"
           [] trusted = "permissive" /\ apq -> "trustedAndApq"
           [] trusted /= "none" -> "trusted"
           [] apq -> "apq"
           [] OTHER -> "off"
Rejected == DecidePersisted \in {"rejectExplicitCombined", "rejectAllowListWithApq"}
PersistedOn == DecidePersisted \in {"explicit", "trusted", "apq", "trustedAndApq"}
\* `PersistedHooks::Supplying`: the installed persisted operations resolve
\* hashes or ids. Trusted stores and APQ do; a caller's instance may not.
PersistedSupplies == PersistedOn /\ (DecidePersisted /= "explicit" \/ explicitSupplies)

\* What the builder's documentation promises: the explicit instance is not
\* combined with the other two setters, and an allow-list not with APQ.
Conflict == (explicit /\ (trusted /= "none" \/ apq)) \/ (trusted = "allowList" /\ apq)

\* The list `build` installs.
ListOf ==
    (IF tracing THEN {"tracing"} ELSE {}) \cup (IF PersistedOn THEN {"persisted"} ELSE {})
    \cup (IF cache THEN {"cache"} ELSE {}) \cup (IF user /= "none" THEN {"user"} ELSE {})

\* `assemble` (src/pipeline.rs).
Assemble ==
    IF tracing \/ user /= "none" THEN "instrumented"
    ELSE IF PersistedOn THEN "persisted"
    ELSE IF cache THEN "cached"
    ELSE "bare"

\* `Pipeline::execute_route`.
RouteOf == IF Assemble = "persisted" /\ entry = "execute" THEN "resolve" ELSE "full"

\* The instrumentations with a REQUEST-phase hook.
RequestHooked ==
    (ListOf \cap {"tracing", "persisted"})
    \cup (IF user \in {"requestObserving", "supplying"} THEN {"user"} ELSE {})

\* `Instrumentation::supplies_documents` of each installed instrumentation
\* (FederatedTracingInstrumentation and DocumentCache keep the default,
\* FALSE; pinned by pipeline::tests::build_installs_the_pipeline_it_records).
Supplies(i) == CASE i = "persisted" -> PersistedSupplies
                 [] i = "user" -> user = "supplying"
                 [] OTHER -> FALSE

\* `Server::handles_persisted_requests` (`Pipeline::handles_persisted_requests`).
Handles ==
    CASE Assemble = "persisted" -> PersistedSupplies
      [] Assemble = "instrumented" -> PersistedSupplies \/ user = "supplying"
      [] OTHER -> FALSE

\* `Pipeline::copies_extensions`: the full route copies the extensions for
\* the instrumentations that read them.
CopiesExtensions == Assemble \in {"persisted", "instrumented"}
ReadsExtensions == ListOf \cap {"tracing", "persisted", "user"} /= {}

\* What the full route answers: the reference the fast route must match.
FullOutcome ==
    CASE kind = "respond" -> "persistedError"
      [] queryless /\ ~PersistedSupplies -> "syntaxError"   \* unless a caller's hook resolves it
      [] OTHER -> "executed"

TypeOK ==
    /\ explicit \in BOOLEAN /\ trusted \in Trusted /\ apq \in BOOLEAN
    /\ tracing \in BOOLEAN /\ cache \in BOOLEAN /\ user \in Users
    /\ explicitSupplies \in BOOLEAN
    /\ stage \in {"configuring", "rejected", "built"}
    /\ entry \in {"execute", "stream"} /\ queryless \in BOOLEAN /\ kind \in Kinds
    /\ step \in Steps /\ visited \subseteq Insts /\ decisions \in 0..2
    /\ registered \in BOOLEAN /\ outcome \in Outcomes

Init ==
    /\ explicit \in BOOLEAN /\ trusted \in Trusted /\ apq \in BOOLEAN
    /\ tracing \in BOOLEAN /\ cache \in BOOLEAN /\ user \in Users
    \* Only a caller's instance can supply nothing.
    /\ explicitSupplies \in (IF explicit THEN BOOLEAN ELSE {TRUE})
    /\ stage = "configuring"
    /\ entry = "execute" /\ queryless = FALSE /\ kind = "plain"
    /\ step = "idle" /\ visited = {} /\ decisions = 0 /\ registered = FALSE
    /\ outcome = "none"

Inputs == <<explicit, trusted, apq, tracing, cache, user, explicitSupplies>>

\* `ServerBuilder::build`: step 6, then the assembly.
Build ==
    /\ stage = "configuring"
    /\ stage' = IF Rejected THEN "rejected" ELSE "built"
    /\ UNCHANGED <<Inputs, entry, queryless, kind, step, visited, decisions, registered, outcome>>

\* A request arrives at a transport. Without persisted operations, the
\* decision is "plain" for every request (there is nothing to decide).
\* Persisted operations that supply nothing answer every request that
\* names a hash or id (PERSISTED_QUERY_NOT_SUPPORTED) and pass the rest.
Arrive ==
    /\ stage = "built" /\ step = "idle"
    /\ \E e \in {"execute", "stream"}, q \in BOOLEAN, k \in Kinds :
        /\ PersistedOn \/ k = "plain"
        /\ (PersistedOn /\ ~PersistedSupplies) =>
             (IF q THEN k = "respond" ELSE k \in {"respond", "plain"})
        /\ q => k \in {"respond", "validated", "cold", "plain"}
        /\ ~q => k \in {"respond", "validated", "cold", "plain", "register"}
        /\ entry' = e /\ queryless' = q /\ kind' = k
    /\ step' = "transport"
    /\ UNCHANGED <<Inputs, stage, visited, decisions, registered, outcome>>

\* The transport answers a queryless request itself, or calls the server.
Transport ==
    /\ step = "transport"
    /\ IF queryless /\ ~Handles
       THEN /\ step' = "answered" /\ outcome' = "notSupported"
            /\ UNCHANGED decisions
       ELSE /\ step' = IF RouteOf = "resolve" THEN "resolving" ELSE "full"
            \* `__resolve_for_server` runs the decision, except for an APQ
            \* registration it hands to the full route first.
            /\ decisions' = IF RouteOf = "resolve" /\ kind /= "register"
                            THEN decisions + 1 ELSE decisions
            /\ UNCHANGED outcome
    /\ UNCHANGED <<Inputs, stage, entry, queryless, kind, visited, registered>>

\* `Server::execute`'s match on `ServerPersistedResolution`.
Resolved ==
    /\ step = "resolving"
    /\ CASE kind = "respond" ->
              /\ step' = "answered" /\ outcome' = "persistedError"
              /\ visited' = {"persisted"}
         [] kind = "validated" ->
              /\ step' = "answered" /\ outcome' = "executed"
              /\ visited' = {"persisted"}
         [] kind = "plain" ->   \* only the document cache, when installed
              /\ step' = "answered" /\ outcome' = "executed"
              /\ visited' = {"persisted"} \cup (ListOf \cap {"cache"})
         [] OTHER ->            \* "register", "cold": NeedsFullPipeline
              /\ step' = "full" /\ UNCHANGED <<outcome, visited>>
    /\ UNCHANGED <<Inputs, stage, entry, queryless, kind, decisions, registered>>

\* The full route: every instrumentation in the list.
Full ==
    /\ step = "full"
    /\ step' = "answered"
    /\ visited' = ListOf
    /\ decisions' = IF PersistedOn THEN decisions + 1 ELSE decisions
    /\ registered' = (kind = "register")
    /\ \E o \in IF queryless /\ kind /= "respond" /\ ~PersistedSupplies /\ user = "supplying"
                THEN {"executed", "syntaxError"}   \* a caller's hook may resolve it
                ELSE {FullOutcome} :
         outcome' = o
    /\ UNCHANGED <<Inputs, stage, entry, queryless, kind>>

Terminated ==
    /\ (stage = "rejected" \/ step = "answered")
    /\ UNCHANGED vars

Next == Build \/ Arrive \/ Transport \/ Resolved \/ Full \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Build) /\ WF_vars(Arrive) /\ WF_vars(Transport)
        /\ WF_vars(Resolved) /\ WF_vars(Full)

-----------------------------------------------------------------------------
\* The build rejects exactly the documented conflicts.
RejectsExactlyConflicts == stage /= "configuring" => ((stage = "rejected") <=> Conflict)
\* A built server runs every instrumentation that was asked for, and its
\* flags describe that list.
ServesWhatWasAsked ==
    stage = "built" =>
        /\ ("tracing" \in ListOf) <=> tracing
        /\ ("persisted" \in ListOf) <=> (explicit \/ trusted /= "none" \/ apq)
        /\ ("cache" \in ListOf) <=> cache
        /\ ("user" \in ListOf) <=> (user /= "none")
        /\ (Assemble = "instrumented") <=> (tracing \/ user /= "none")
        /\ CopiesExtensions <=> ReadsExtensions
\* A server says it handles queryless requests exactly when an installed
\* instrumentation may supply a document for one: persisted operations that
\* resolve hashes or ids, or a caller's instrumentation that says it
\* supplies documents. Federated tracing and a hook that only observes
\* (OpenTelemetry's) never do.
HandlesPersistedIsTrue ==
    stage = "built" => (Handles <=> (PersistedSupplies \/ user = "supplying"))
\* The pipeline's answer, which never mentions tracing, is the answer of
\* asking every installed instrumentation, tracing included: PR #60's
\* special case for tracing is not needed.
HandlesIsAnyInstalled == stage = "built" => (Handles <=> \E i \in ListOf : Supplies(i))
\* So a queryless request only fails to parse when a caller's hook chose
\* not to resolve it; otherwise the client is told to send the query.
QuerylessNotMisanswered ==
    (step = "answered" /\ queryless /\ outcome = "syntaxError") => user = "supplying"
\* No route skips the federated tracing or a caller's instrumentation.
NoSkippedInstrumentation ==
    (step = "answered" /\ outcome /= "notSupported") =>
        ListOf \cap {"tracing", "user"} \subseteq visited
\* The resolve route answers as the full route does...
RoutesAgree ==
    (step = "answered" /\ outcome /= "notSupported" /\ ~(queryless /\ user = "supplying"))
        => outcome = FullOutcome
\* ... and an APQ registration is admitted on either.
RegistersOnEitherRoute == (step = "answered" /\ kind = "register") => registered
\* Streams never take the resolve route.
StreamsRunTheFullChain == (step = "answered" /\ entry = "stream" /\ outcome /= "notSupported")
                              => visited = ListOf
\* Every request is answered (or the build was rejected).
RequestsAnswered == <>(stage = "rejected" \/ step = "answered")

\* Reachability probes: each must be reported violated.
ProbeRejectedExplicit == ~(stage = "rejected" /\ explicit)
ProbeRejectedAllowListApq == ~(stage = "rejected" /\ ~explicit /\ trusted = "allowList" /\ apq)
ProbeBare == ~(stage = "built" /\ Assemble = "bare")
ProbeCached == ~(stage = "built" /\ Assemble = "cached")
ProbeInstrumentedPersisted == ~(stage = "built" /\ Assemble = "instrumented" /\ PersistedOn)
ProbeNotSupported == ~(step = "answered" /\ outcome = "notSupported")
ProbeFastValidated == ~(step = "answered" /\ kind = "validated" /\ visited = {"persisted"})
ProbeFastPlainCached == ~(step = "answered" /\ kind = "plain" /\ visited = {"persisted", "cache"})
ProbeFastRespond == ~(step = "answered" /\ kind = "respond" /\ visited = {"persisted"})
ProbeRegisteredFromResolve == ~(registered /\ Assemble = "persisted" /\ entry = "execute")
ProbeStreamOnPersisted == ~(step = "answered" /\ entry = "stream" /\ Assemble = "persisted")
ProbeTracingQueryless == ~(step = "answered" /\ queryless /\ tracing /\ ~PersistedOn)
\* P-3: a caller's observing REQUEST hook is told apart from a supplier.
ProbeObserverQueryless ==
    ~(step = "answered" /\ queryless /\ user = "requestObserving" /\ ~PersistedOn)
ProbeSupplierResolves ==
    ~(step = "answered" /\ queryless /\ user = "supplying" /\ ~PersistedOn /\ outcome = "executed")
ProbeAnsweringPersisted ==
    ~(step = "answered" /\ queryless /\ PersistedOn /\ ~PersistedSupplies)
\* Bug P-2 (artemis-core): a cold manifest entry or a custom store's source
\* on the resolve route runs the persisted decision twice (the store is
\* consulted twice); the full route runs it once.
ProbeDecidedTwice == ~(decisions = 2)
=============================================================================
