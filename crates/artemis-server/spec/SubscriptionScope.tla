--------------------------- MODULE SubscriptionScope ---------------------------
\* Model of the dataloader scopes of `Server::subscribe` (src/server.rs,
\* `EventLoaders` in src/subscription.rs) composed with artemis-core's
\* response stream (crates/artemis-core/spec/SubscriptionStream.tla) and
\* artemis-dataloader's abort-on-last-drop (BatchWaiters.tla).
\*
\* Scopes, as the code builds them:
\*   - per subscription: `execution_request` builds one `RequestScope` (a
\*     registry from `new_loader_registry`) exactly as for
\*     `Server::execute` when the server has loaders, and makes it the
\*     request's `dispatcher`. Without loaders there is no scope (since PR
\*     #57; before, a scope was built for the extensions too). `ext`
\*     models where `Ctx::request_extensions` used to find the extensions
\*     (a scope, or a `RequestExtensions` data entry); since B11 it reads
\*     `ResolveContext::extensions`, the `ExecutionRequest`'s own map that
\*     the subscribe resolver and every event borrow, so
\*     `ExtensionsVisible` holds by construction. The scope serves the
\*     subscribe resolver (driven by the
\*     `DispatchDriver` around an async subscribe resolver) and, through
\*     loaders moved into the source stream, the source (driven by the
\*     response stream's `NextEvent` while it waits for the source).
\*   - per event: when the server has loaders, `Server::subscribe` sets
\*     `ExecutionRequest::event_scope` (`EventLoaders`). Each event's
\*     execution calls it once, inside the execution future, and gets a new
\*     registry: the event's data (the subscription's, with the new
\*     `RequestScope` replacing the subscription's) and dispatcher. It is
\*     dropped with the execution: when the event's response is produced or
\*     the stream is dropped mid-event. Without loaders no registry is
\*     created and the event runs with the subscription's data (there is no
\*     server loader to load from).
\*   - attached to the request (`Request::dispatcher`): one dispatcher for
\*     the subscribe step, the source and every event, whose caches outlive
\*     an event by design. It is not a `RequestScope` and is not modelled
\*     here (CompositeDispatcher.tla models its composition with one); it
\*     only makes `Server::subscribe` pick another `EventLoaders` variant.
\*
\* Since PR #34 the code creates registries lazily and skips the event scope
\* for events artemis-core completes on its compiled plan (no resolver runs);
\* creating them eagerly here over-approximates (see spec/README.md).
\*
\* Registries are numbered in creation order; a cache entry records the
\* registry it lives in and who wrote it ("sub": the subscribe resolver,
\* "src": the source, or the event number). Two
\* subscriptions interleave on one task (as RequestScope.tla's requests do);
\* each runs MaxEvents events, one after another.
EXTENDS Naturals, FiniteSets

CONSTANTS Subs, MaxEvents

MaxRegs == Cardinality(Subs) * (MaxEvents + 1)
Regs == 1..MaxRegs
None == 0

VARIABLES
    hasLoaders,   \* the server registers loader factories
    hasExt,       \* the request carries extensions
    phase,        \* per subscription
    events,       \* events executed so far, per subscription
    subReg,       \* the subscription's registry (None when skipped)
    evReg,        \* the current event's registry (None outside an event or without loaders)
    alive,        \* registries not dropped yet
    nextReg,      \* registry counter
    queued,       \* keys queued: [reg, by]
    inflight,     \* keys in a dispatched wave: [reg, by]
    cache,        \* resolved keys: [reg, by] (a registry's cache goes with it)
    srcWaits,     \* the source awaits a load on the subscription's registry
    srcLoaded,    \* the source made its load for the next event
    evWaits,      \* the event awaits a load on its own data's registry
    hits,         \* an event was served from a cache
    crossHit,     \* ... from an entry another event or the subscription wrote
    ext           \* where `Ctx::request_extensions` finds the extensions, per
                  \* subscription: [sub, ev] of "none", "scope", "light"

vars == <<hasLoaders, hasExt, phase, events, subReg, evReg, alive, nextReg, queued,
          inflight, cache, srcWaits, srcLoaded, evWaits, hits, crossHit, ext>>

Phases == {"subscribing", "streaming", "executing", "done", "dropped"}
\* Event tags (TLC cannot compare strings with numbers).
EvTag(n) == CASE n = 1 -> "e1" [] n = 2 -> "e2" [] OTHER -> "e3"
By == {"sub", "src"} \cup {EvTag(n) : n \in 1..MaxEvents}
Entry == [reg : Regs, by : By]
\* Where the extensions are: nowhere (none sent, or lost), in a
\* `RequestScope`, or in a `RequestExtensions` entry.
ExtAt == {"none", "scope", "light"}

TypeOK ==
    /\ hasLoaders \in BOOLEAN /\ hasExt \in BOOLEAN
    /\ phase \in [Subs -> Phases] /\ events \in [Subs -> 0..MaxEvents]
    /\ subReg \in [Subs -> {None} \cup Regs] /\ evReg \in [Subs -> {None} \cup Regs]
    /\ alive \subseteq Regs /\ nextReg \in 1..(MaxRegs + 1)
    /\ queued \subseteq Entry /\ inflight \subseteq Entry /\ cache \subseteq Entry
    /\ srcWaits \in [Subs -> BOOLEAN] /\ evWaits \in [Subs -> BOOLEAN]
    /\ srcLoaded \in [Subs -> BOOLEAN]
    /\ ext \in [Subs -> [sub : ExtAt, ev : ExtAt]]

Init ==
    /\ hasLoaders \in BOOLEAN /\ hasExt \in BOOLEAN
    /\ phase = [s \in Subs |-> "subscribing"] /\ events = [s \in Subs |-> 0]
    /\ subReg = [s \in Subs |-> None] /\ evReg = [s \in Subs |-> None]
    /\ alive = {} /\ nextReg = 1
    /\ queued = {} /\ inflight = {} /\ cache = {} /\ hits = FALSE /\ crossHit = FALSE
    /\ srcWaits = [s \in Subs |-> FALSE] /\ evWaits = [s \in Subs |-> FALSE]
    /\ srcLoaded = [s \in Subs |-> FALSE]
    /\ ext = [s \in Subs |-> [sub |-> "none", ev |-> "none"]]

\* `Server::subscribe`: the subscription's scope, then the subscribe resolver,
\* whose loads (if any) its DispatchDriver resolves before it returns.
Subscribe(s) ==
    /\ phase[s] = "subscribing"
    /\ ext' = [ext EXCEPT ![s].sub = IF hasLoaders THEN "scope"
                                     ELSE IF hasExt THEN "light" ELSE "none"]
    /\ IF hasLoaders
       THEN /\ subReg' = [subReg EXCEPT ![s] = nextReg]
            /\ alive' = alive \cup {nextReg}
            /\ nextReg' = nextReg + 1
            /\ \E loads \in IF hasLoaders THEN BOOLEAN ELSE {FALSE} :
                 cache' = IF loads THEN cache \cup {[reg |-> nextReg, by |-> "sub"]} ELSE cache
       ELSE UNCHANGED <<subReg, alive, nextReg, cache>>
    /\ phase' = [phase EXCEPT ![s] = "streaming"]
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, events, evReg, queued, inflight, srcWaits, evWaits, hits, crossHit>>

\* The source awaits a load through a loader taken from the subscribe ctx
\* (at most once before each event).
SourceLoad(s) ==
    /\ phase[s] = "streaming" /\ hasLoaders /\ ~srcLoaded[s] /\ events[s] < MaxEvents
    /\ srcLoaded' = [srcLoaded EXCEPT ![s] = TRUE]
    /\ queued' = queued \cup {[reg |-> subReg[s], by |-> "src"]}
    /\ srcWaits' = [srcWaits EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<hasLoaders, hasExt, phase, events, subReg, evReg, alive, nextReg,
                   inflight, cache, evWaits, hits, crossHit, ext>>

\* A wave on registry r (a DispatchDriver: the subscribe step's, the
\* source's `NextEvent`, or the event's), for keys queued on r only.
Wave(s, r) ==
    /\ r /= None /\ r \in alive
    /\ \E e \in queued : e.reg = r
    /\ \/ phase[s] = "executing" /\ r = evReg[s]
       \/ phase[s] = "streaming" /\ r = subReg[s]
    /\ inflight' = inflight \cup {e \in queued : e.reg = r}
    /\ queued' = {e \in queued : e.reg /= r}
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, phase, events, subReg, evReg, alive, nextReg, cache,
                   srcWaits, evWaits, hits, crossHit, ext>>

\* The batch resolves; the waiters are woken.
Resolve(s, r) ==
    /\ \E e \in inflight : e.reg = r
    /\ r \in {subReg[s], evReg[s]} /\ r /= None
    /\ cache' = cache \cup {e \in inflight : e.reg = r}
    /\ inflight' = {e \in inflight : e.reg /= r}
    /\ srcWaits' = IF r = subReg[s] THEN [srcWaits EXCEPT ![s] = FALSE] ELSE srcWaits
    /\ evWaits' = IF r = evReg[s] THEN [evWaits EXCEPT ![s] = FALSE] ELSE evWaits
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, phase, events, subReg, evReg, alive, nextReg,
                   queued, hits, crossHit, ext>>

\* The source yields an event: its execution calls the event scope once.
StartEvent(s) ==
    /\ phase[s] = "streaming" /\ ~srcWaits[s] /\ events[s] < MaxEvents
    /\ srcLoaded' = [srcLoaded EXCEPT ![s] = FALSE]
    /\ events' = [events EXCEPT ![s] = events[s] + 1]
    /\ phase' = [phase EXCEPT ![s] = "executing"]
    /\ IF hasLoaders   \* a registry is created exactly when the server has loaders
       THEN /\ evReg' = [evReg EXCEPT ![s] = nextReg]
            /\ alive' = alive \cup {nextReg}
            /\ nextReg' = nextReg + 1
       ELSE UNCHANGED <<evReg, alive, nextReg>>
    \* `EventLoaders::event_context` copies the subscription scope's
    \* extensions into the event's scope; without loaders the event runs
    \* with (a clone of) the subscription's data.
    /\ ext' = [ext EXCEPT ![s].ev = IF hasLoaders
                                    THEN IF ext[s].sub = "scope" THEN "scope" ELSE "none"
                                    ELSE ext[s].sub]
    /\ UNCHANGED <<hasLoaders, hasExt, subReg, queued, inflight, cache, srcWaits, evWaits, hits, crossHit>>

\* A resolver of the event loads through `Ctx::loader`: the registry in the
\* event's data (the event's own). A cached key is read, not queued.
EventLoad(s) ==
    /\ phase[s] = "executing" /\ hasLoaders /\ ~evWaits[s]
    /\ LET r == evReg[s]
           hit == {e \in cache : e.reg = r}
       IN IF hit /= {}
          THEN /\ hits' = TRUE
               /\ crossHit' = (crossHit \/ \E e \in hit : e.by /= EvTag(events[s]))
               /\ UNCHANGED <<queued, evWaits>>
          ELSE /\ queued' = queued \cup {[reg |-> r, by |-> EvTag(events[s])]}
               /\ evWaits' = [evWaits EXCEPT ![s] = TRUE]
               /\ UNCHANGED <<hits, crossHit>>
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, phase, events, subReg, evReg, alive, nextReg,
                   inflight, cache, srcWaits, ext>>

\* Dropping a registry aborts what is queued or in flight on it.
DropRegs(rs) ==
    /\ alive' = alive \ rs
    /\ queued' = {e \in queued : e.reg \notin rs}
    /\ inflight' = {e \in inflight : e.reg \notin rs}
    /\ cache' = {e \in cache : e.reg \notin rs}

\* The event's response is produced: its execution and scope are dropped.
FinishEvent(s) ==
    /\ phase[s] = "executing" /\ ~evWaits[s]
    /\ phase' = [phase EXCEPT ![s] = IF events[s] = MaxEvents THEN "done" ELSE "streaming"]
    /\ DropRegs(IF evReg[s] = None THEN {} ELSE {evReg[s]})
    /\ evReg' = [evReg EXCEPT ![s] = None]
    /\ ext' = [ext EXCEPT ![s].ev = "none"]
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, events, subReg, nextReg, srcWaits, evWaits, hits, crossHit>>

\* The response stream is dropped in any phase: the source, the in-flight
\* execution and the subscription go, with both scopes.
DropStream(s) ==
    /\ phase[s] \in {"streaming", "executing"}
    /\ phase' = [phase EXCEPT ![s] = "dropped"]
    /\ DropRegs({r \in {subReg[s], evReg[s]} : r /= None})
    /\ evReg' = [evReg EXCEPT ![s] = None]
    /\ srcWaits' = [srcWaits EXCEPT ![s] = FALSE]
    /\ evWaits' = [evWaits EXCEPT ![s] = FALSE]
    /\ ext' = [ext EXCEPT ![s].ev = "none"]
    /\ UNCHANGED <<srcLoaded, hasLoaders, hasExt, events, subReg, nextReg, hits, crossHit>>

\* After the last event the stream ends and is dropped by its consumer.
Finished == \A s \in Subs : phase[s] \in {"done", "dropped"}
Terminated == Finished /\ UNCHANGED vars

Next ==
    \/ \E s \in Subs : Subscribe(s) \/ SourceLoad(s) \/ StartEvent(s) \/ EventLoad(s)
                       \/ FinishEvent(s) \/ DropStream(s)
    \/ \E s \in Subs, r \in Regs : Wave(s, r) \/ Resolve(s, r)
    \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ \A s \in Subs : /\ WF_vars(Subscribe(s)) /\ WF_vars(StartEvent(s))
                           /\ WF_vars(FinishEvent(s))
                           /\ \A r \in Regs : WF_vars(Wave(s, r)) /\ WF_vars(Resolve(s, r))

-----------------------------------------------------------------------------
\* No cache entry is read across events or subscriptions: an event only
\* reads what its own execution loaded.
NoCacheAcrossEvents == ~crossHit
\* Each event gets its own registry: never one another event or the
\* subscription used, never shared between subscriptions.
FreshEventRegistries ==
    \A s, t \in Subs :
        /\ (evReg[s] /= None) => evReg[s] \notin {subReg[t]}
        /\ (s /= t /\ evReg[s] /= None) => evReg[s] /= evReg[t]
\* Nothing is queued or in flight on a dropped registry (abort on drop: no
\* stray batch runs for a dropped event or subscription).
NoWorkOnDroppedRegistries == \A e \in queued \cup inflight : e.reg \in alive
\* A dropped stream holds no registry.
DroppedHoldsNothing ==
    \A s \in Subs : phase[s] = "dropped" => evReg[s] = None /\ subReg[s] \notin alive
\* An event's registry exists only while it executes.
EventRegistryOnlyWhileExecuting == \A s \in Subs : evReg[s] /= None => phase[s] = "executing"
\* Loads made by the source resolve (or the stream is dropped).
SourceLoadsResolve == \A s \in Subs : srcWaits[s] ~> (~srcWaits[s] \/ phase[s] = "dropped")
\* Every subscription finishes its events unless dropped.
SubscriptionsFinish == \A s \in Subs : <>(phase[s] \in {"done", "dropped"})

\* `Ctx::request_extensions` sees the request's extensions in the subscribe
\* resolver and in every event (the per-event scope copies them).
ExtensionsVisible ==
    \A s \in Subs :
        /\ (hasExt /\ phase[s] /= "subscribing") => ext[s].sub /= "none"
        /\ (hasExt /\ phase[s] = "executing") => ext[s].ev /= "none"
\* No registry is created for extensions alone (since PR #57).
NoScopeWithoutLoaders == \A s \in Subs : ~hasLoaders => subReg[s] = None

ProbeCacheHitWithinEvent == ~hits
ProbeSecondEvent == ~(\E s \in Subs : events[s] = 2 /\ phase[s] = "executing" /\ hasLoaders)
ProbeDroppedMidWave == ~(\E s \in Subs : phase[s] = "executing" /\ \E e \in inflight : e.reg = evReg[s])
ProbeSourceLoadResolved == ~(\E e \in cache : e.by = "src")
ProbeFastPath == ~(~hasLoaders /\ ~hasExt /\ \A s \in Subs : phase[s] = "done")
ProbeExtensionsOnly == ~(~hasLoaders /\ hasExt /\ \E s \in Subs : ext[s].ev = "light" /\ events[s] = 2)
ProbeExtensionsInEventScope == ~(hasLoaders /\ hasExt /\ \E s \in Subs : ext[s].ev = "scope" /\ events[s] = 2)
ProbeInterleaved == ~(\A s \in Subs : phase[s] = "executing")
=============================================================================
