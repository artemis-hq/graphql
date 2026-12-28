---------------------------- MODULE RequestScope ----------------------------
\* Model of the explicit RequestScope + thread-local ACTIVE_SCOPE / SPARE_SCOPE
\* + ScopeOwner / ScopeGuard lifecycle state machine in
\* crates/artemis-server/src/scope.rs, src/context.rs, src/server.rs, and
\* src/subscription.rs.
\*
\* Pure decision and transition tables mirroring `src/scope.rs` 1-to-1:
\*   DecideStorage(hasLoaders, preferInData, tlsAlive) -> {"None", "InData", "ThreadLocal"}
\*   TransitionOwner(phase, event)                     -> {"Idle", "Active", "Released", "Invalid"}
\*   DecideRecycle(unique, unused, tlsAlive)           -> {"StoreSpare", "Drop"}
\*   DecideLookup(dataMatch, activeMatch)              -> {"RequestData", "ActiveTls", "Missing"}
\*
\* Environment modeled:
\*   - Two requests (Reqs == {1, 2}) across two servers (Servers == {"S1", "S2"})
\*     sharing two heap RequestScope objects (Scopes == {1, 2}) on one thread
\*     plus a concurrent worker thread that can clone Arc<RequestScope>,
\*     initialize its OnceLock, and drop its clone at any point.
\*   - Request 1 runs Server::execute on S1 (lazy TLS scope, recycled if unused).
\*   - Request 2 runs either:
\*       * Server::execute on S1 or S2 (nested inside R1's poll or sequentially
\*         after R1 finishes, testing SPARE_SCOPE reuse and owner rebinding),
\*       * InData execution (Server::execute_incremental / Server::subscribe /
\*         EventLoaders) on S2 while R1 is polling (RequestData shadows ACTIVE_SCOPE),
\*       * Direct artemis_core::execute(server_b.schema(), ...) on S2 while R1
\*         is polling on S1 (no RequestData scope, no ScopeGuard -> blocked by
\*         ServerId check in DecideLookup).
\*   - TLS teardown (tlsAlive = FALSE) may occur at any point:
\*       * New requests fall back to ScopeStorage::InData (DecideStorage).
\*       * Pre-created TLS futures entering a poll stay Idle (EnterTlsDead).
\*       * Active ScopeGuards dropping during TLS teardown transition to
\*         Released without panicking (LeaveTlsDead).
\*       * Recycling during TLS teardown drops instead of touching SPARE_SCOPE.
\*   - run_scoped structurally drops the execution future (exec.dispatcher)
\*     BEFORE ScopeOwner::finish checks Arc::get_mut uniqueness and unusedness.
\*   - Per-request `Request::loader_registry` fallback (`loader_of` /
\*     `named_loader_of` in `src/context.rs`): only consulted on a miss from
\*     the server's `RequestScope` (unregistered loader or `DecideLookup =
\*     "Missing"`). It reads solely from the current request's `RequestData`
\*     (never `SCOPE_TLS`, never recycled into `SPARE_SCOPE`, and never shared
\*     across servers), and `Request::loader_registry` pairs insertion into
\*     `RequestData` with `LoaderRegistryDispatcher` on `Request::dispatcher`
\*     (composed via `CompositeDispatcher.tla`), so all `RequestScope` safety
\*     invariants below remain unchanged.
EXTENDS Naturals, FiniteSets

Scopes == {1, 2}
OptScopes == {0, 1, 2}
Reqs == {1, 2}
Servers == {"S1", "S2"}
Owners == {"UNBOUND", "S1", "S2"}
InitStates == {"none", "S1", "S2"}
ReqKinds == {"S1", "S2", "InDataS2", "DirectS2"}
ReqPhases == {"idle", "ready", "polling", "fut_dropped", "done"}
OwnerPhases == {"None", "Idle", "Active", "Released"}
WorkerStates == {"unused", "hold1", "hold2", "dropped"}
Marks == {
    "bleed", "poison", "invalid_tx",
    "reused", "reused_cross", "direct_blocked", "worker_blocked",
    "indata_nested", "fallback_indata", "enter_dead", "leave_dead",
    "panic_unwind"
}

-----------------------------------------------------------------------------
\* Pure decision and transition tables (exact match with src/scope.rs):

\* scope::decide_storage (8 rows)
DecideStorage(hasLoaders, preferInData, tlsAlive) ==
    IF ~hasLoaders THEN "None"
    ELSE IF preferInData \/ ~tlsAlive THEN "InData"
    ELSE "ThreadLocal"

\* scope::transition_owner (3 x 5 = 15 pairs; "Invalid" = Rust `None`)
TransitionOwner(p, e) ==
    CASE p = "Idle"     /\ e = "EnterTlsOk"   -> "Active"
      [] p = "Idle"     /\ e = "EnterTlsDead" -> "Idle"
      [] p = "Idle"     /\ e = "Release"      -> "Released"
      [] p = "Active"   /\ e = "LeaveTlsOk"   -> "Idle"
      [] p = "Active"   /\ e = "LeaveTlsDead" -> "Released"
      [] p = "Released" /\ e = "Release"      -> "Released"
      [] OTHER                                -> "Invalid"

\* scope::decide_recycle (8 rows; caller establishes `unique` via Arc::get_mut FIRST)
DecideRecycle(unique, unused, tlsAlive) ==
    IF unique /\ unused /\ tlsAlive THEN "StoreSpare" ELSE "Drop"

\* scope::decide_lookup (3 x 3 = 9 pairs)
DecideLookup(dataMatch, activeMatch) ==
    CASE dataMatch = "Owned" -> "RequestData"
      [] activeMatch = "Owned" -> "ActiveTls"
      [] OTHER -> "Missing"

-----------------------------------------------------------------------------
VARIABLES
    scope,      \* [Scopes -> [init: InitStates, req: {0,1,2}, owner: Owners]]
    nextScope,  \* model-only allocator cursor in {1, 2, 3}
    active,     \* OptScopes (SCOPE_TLS.active)
    spare,      \* OptScopes (SCOPE_TLS.spare)
    tlsAlive,   \* BOOLEAN (environment: FALSE during thread exit)
    req,        \* [Reqs -> [phase, kind, ownerPhase, slot, data, disp, prev]]
    worker,     \* WorkerStates (concurrent Arc<RequestScope> holder)
    marks       \* SUBSET Marks (fault detectors + scenario probes)

vars == <<scope, nextScope, active, spare, tlsAlive, req, worker, marks>>

ServerOf(k) == IF k = "S1" THEN "S1" ELSE "S2"
WorkerScope == CASE worker = "hold1" -> 1 [] worker = "hold2" -> 2 [] OTHER -> 0
CountIn(val, s) == IF val = s THEN 1 ELSE 0
StrongCount(s) ==
    CountIn(active, s)
    + CountIn(spare, s)
    + CountIn(WorkerScope, s)
    + CountIn(req[1].slot, s) + CountIn(req[2].slot, s)
    + CountIn(req[1].data, s) + CountIn(req[2].data, s)
    + CountIn(req[1].disp, s) + CountIn(req[2].disp, s)
    + CountIn(req[1].prev, s) + CountIn(req[2].prev, s)

MatchScope(s, srv) ==
    IF s = 0 THEN "Absent"
    ELSE IF scope[s].owner = srv THEN "Owned"
    ELSE "Foreign"

TypeOK ==
    /\ \A s \in Scopes :
           /\ scope[s].init \in InitStates
           /\ scope[s].req \in {0, 1, 2}
           /\ scope[s].owner \in Owners
    /\ nextScope \in {1, 2, 3}
    /\ active \in OptScopes
    /\ spare \in OptScopes
    /\ tlsAlive \in BOOLEAN
    /\ \A r \in Reqs :
           /\ req[r].phase \in ReqPhases
           /\ req[r].kind \in ReqKinds
           /\ req[r].ownerPhase \in OwnerPhases
           /\ req[r].slot \in OptScopes
           /\ req[r].data \in OptScopes
           /\ req[r].disp \in OptScopes
           /\ req[r].prev \in OptScopes
    /\ worker \in WorkerStates
    /\ marks \subseteq Marks

Init ==
    /\ scope = [s \in Scopes |-> [init |-> "none", req |-> 0, owner |-> "UNBOUND"]]
    /\ nextScope = 1
    /\ active = 0
    /\ spare = 0
    /\ tlsAlive = TRUE
    /\ req = [r \in Reqs |-> [
           phase |-> "idle",
           kind |-> IF r = 1 THEN "S1" ELSE "S2",
           ownerPhase |-> "None",
           slot |-> 0,
           data |-> 0,
           disp |-> 0,
           prev |-> 0
       ]]
    /\ worker = "unused"
    /\ marks = {}

\* Request 1 starts Server::execute on S1 (acquire_scope -> DecideStorage).
StartReq1Fresh(s) ==
    /\ req[1].phase = "idle"
    /\ spare = 0
    /\ nextScope = s
    /\ LET st == DecideStorage(TRUE, FALSE, tlsAlive)
       IN /\ scope' = [scope EXCEPT ![s].owner = "S1"]
          /\ nextScope' = s + 1
          /\ req' = [req EXCEPT ![1] = [
                 phase |-> IF st = "ThreadLocal" THEN "ready" ELSE "polling",
                 kind |-> "S1",
                 ownerPhase |-> IF st = "ThreadLocal" THEN "Idle" ELSE "None",
                 slot |-> IF st = "ThreadLocal" THEN s ELSE 0,
                 data |-> IF st = "InData" THEN s ELSE 0,
                 disp |-> s,
                 prev |-> 0
             ]]
          /\ marks' = IF st = "InData" THEN marks \cup {"fallback_indata"} ELSE marks
    /\ UNCHANGED <<active, spare, tlsAlive, worker>>

\* Request 2 starts Server::execute on S1 or S2 (nested while R1 is polling,
\* or sequentially after R1 finishes).
StartReq2ExecuteFromSpare(srv, s) ==
    /\ req[2].phase = "idle"
    /\ req[1].phase \in {"polling", "done"}
    /\ tlsAlive
    /\ spare = s
    \* acquire_scope verifies Arc::get_mut + is_unused_mut and rebinds owner.
    /\ StrongCount(s) = 1
    /\ scope[s].init = "none"
    /\ spare' = 0
    /\ scope' = [scope EXCEPT ![s].owner = srv]
    /\ req' = [req EXCEPT ![2] = [
           phase |-> "ready",
           kind |-> srv,
           ownerPhase |-> "Idle",
           slot |-> s,
           data |-> 0,
           disp |-> s,
           prev |-> 0
       ]]
    /\ marks' = marks \cup {"reused"} \cup (IF srv = "S2" THEN {"reused_cross"} ELSE {})
    /\ UNCHANGED <<nextScope, active, tlsAlive, worker>>

StartReq2ExecuteFresh(srv, s) ==
    /\ req[2].phase = "idle"
    /\ req[1].phase \in {"polling", "done"}
    /\ (spare = 0 \/ ~tlsAlive)
    /\ nextScope = s
    /\ LET st == DecideStorage(TRUE, FALSE, tlsAlive)
       IN /\ scope' = [scope EXCEPT ![s].owner = srv]
          /\ nextScope' = s + 1
          /\ req' = [req EXCEPT ![2] = [
                 phase |-> IF st = "ThreadLocal" THEN "ready" ELSE "polling",
                 kind |-> srv,
                 ownerPhase |-> IF st = "ThreadLocal" THEN "Idle" ELSE "None",
                 slot |-> IF st = "ThreadLocal" THEN s ELSE 0,
                 data |-> IF st = "InData" THEN s ELSE 0,
                 disp |-> s,
                 prev |-> 0
             ]]
          /\ marks' = IF st = "InData" THEN marks \cup {"fallback_indata"} ELSE marks
    /\ UNCHANGED <<active, spare, tlsAlive, worker>>

\* Request 2 starts via Server::subscribe / execute_incremental on S2 while R1
\* is polling (preferInData = TRUE -> ScopeStorage::InData).
StartReq2InData(s) ==
    /\ req[2].phase = "idle"
    /\ req[1].phase = "polling"
    /\ nextScope = s
    /\ DecideStorage(TRUE, TRUE, tlsAlive) = "InData"
    /\ scope' = [scope EXCEPT ![s].owner = "S2"]
    /\ nextScope' = s + 1
    /\ req' = [req EXCEPT ![2] = [
           phase |-> "polling",
           kind |-> "InDataS2",
           ownerPhase |-> "None",
           slot |-> 0,
           data |-> s,
           disp |-> s,
           prev |-> 0
       ]]
    /\ UNCHANGED <<active, spare, tlsAlive, worker, marks>>

\* Request 2 starts via direct artemis_core::execute(server_b.schema(), ...)
\* on S2 while R1 is polling on S1 (no RequestData scope, no ScopeOwner).
StartReq2Direct ==
    /\ req[2].phase = "idle"
    /\ req[1].phase = "polling"
    /\ req' = [req EXCEPT ![2] = [
           phase |-> "polling",
           kind |-> "DirectS2",
           ownerPhase |-> "None",
           slot |-> 0,
           data |-> 0,
           disp |-> 0,
           prev |-> 0
       ]]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker, marks>>

\* ScopeOwner::enter (src/scope.rs) when TLS is live: Idle --EnterTlsOk--> Active.
EnterPollTlsOk(r) ==
    /\ req[r].phase = "ready"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ tlsAlive
    /\ LET nextP == TransitionOwner(req[r].ownerPhase, "EnterTlsOk")
       IN /\ req' = [req EXCEPT ![r].phase = "polling",
                                ![r].ownerPhase = IF nextP = "Invalid" THEN req[r].ownerPhase ELSE nextP,
                                ![r].prev = active,
                                ![r].slot = 0]
          /\ active' = req[r].slot
          /\ marks' = IF nextP = "Invalid" THEN marks \cup {"invalid_tx"} ELSE marks
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, worker>>

\* ScopeOwner::enter when TLS is already torn down: Idle --EnterTlsDead--> Idle.
\* Guard is NoOp; scope stays in owner's Idle slot; no panic!
EnterPollTlsDead(r) ==
    /\ req[r].phase = "ready"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ ~tlsAlive
    /\ LET nextP == TransitionOwner(req[r].ownerPhase, "EnterTlsDead")
       IN /\ req' = [req EXCEPT ![r].phase = "polling",
                                ![r].ownerPhase = IF nextP = "Invalid" THEN req[r].ownerPhase ELSE nextP]
          /\ marks' = marks \cup {"enter_dead"}
                            \cup (IF nextP = "Invalid" THEN {"invalid_tx"} ELSE {})
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker>>

\* Resolver calls ctx.loader() -> loader_at (src/context.rs) using DecideLookup!
CallLoaderData(r, s) ==
    /\ req[r].phase = "polling"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ req[r].data = s
    /\ LET srv == ServerOf(req[r].kind)
           dm == MatchScope(req[r].data, srv)
           am == IF tlsAlive THEN MatchScope(active, srv) ELSE "Absent"
       IN /\ DecideLookup(dm, am) = "RequestData"
          /\ IF scope[s].init = "none" THEN
                /\ scope' = [scope EXCEPT ![s].init = srv, ![s].req = r]
                /\ marks' = marks
                            \cup (IF scope[s].owner /= srv THEN {"poison"} ELSE {})
                            \cup (IF active /= 0 /\ r = 2 THEN {"indata_nested"} ELSE {})
             ELSE
                /\ UNCHANGED scope
                /\ marks' = marks
                            \cup (IF scope[s].init /= srv \/ scope[s].req /= r THEN {"bleed"} ELSE {})
                            \cup (IF active /= 0 /\ r = 2 THEN {"indata_nested"} ELSE {})
    /\ UNCHANGED <<nextScope, active, spare, tlsAlive, req, worker>>

CallLoaderTls(r, s) ==
    /\ req[r].phase = "polling"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ tlsAlive
    /\ active = s
    /\ LET srv == ServerOf(req[r].kind)
           dm == MatchScope(req[r].data, srv)
           am == MatchScope(active, srv)
       IN /\ DecideLookup(dm, am) = "ActiveTls"
          /\ IF scope[s].init = "none" THEN
                /\ scope' = [scope EXCEPT ![s].init = srv, ![s].req = r]
                /\ marks' = marks \cup (IF scope[s].owner /= srv THEN {"poison"} ELSE {})
             ELSE
                /\ UNCHANGED scope
                /\ marks' = marks \cup (IF scope[s].init /= srv \/ scope[s].req /= r THEN {"bleed"} ELSE {})
    /\ UNCHANGED <<nextScope, active, spare, tlsAlive, req, worker>>

CallLoaderMissing(r) ==
    /\ req[r].phase = "polling"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ LET srv == ServerOf(req[r].kind)
           dm == MatchScope(req[r].data, srv)
           am == IF tlsAlive THEN MatchScope(active, srv) ELSE "Absent"
       IN /\ DecideLookup(dm, am) = "Missing"
          /\ marks' = marks \cup (IF req[r].kind = "DirectS2" /\ active /= 0 THEN {"direct_blocked"} ELSE {})
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, req, worker>>

\* ScopeGuard::drop on Poll::Pending (yield) for a TLS-backed request.
YieldPollTlsOk(r) ==
    /\ req[r].phase = "polling"
    /\ req[r].ownerPhase = "Active"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ tlsAlive
    /\ LET nextP == TransitionOwner("Active", "LeaveTlsOk")
       IN /\ req' = [req EXCEPT ![r].phase = "ready",
                                ![r].ownerPhase = nextP,
                                ![r].slot = active,
                                ![r].prev = 0]
          /\ active' = req[r].prev
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, worker, marks>>

\* ScopeGuard::drop on Poll::Ready or panic unwind, followed structurally by
\* dropping `fut` (exec.dispatcher) inside `run_scoped` BEFORE ScopeOwner::finish.
CompletePollTlsOk(r) ==
    /\ req[r].phase = "polling"
    /\ req[r].ownerPhase = "Active"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ tlsAlive
    /\ LET nextP == TransitionOwner("Active", "LeaveTlsOk")
       IN /\ req' = [req EXCEPT ![r].phase = "fut_dropped",
                                ![r].ownerPhase = nextP,
                                ![r].slot = active,
                                ![r].prev = 0,
                                ![r].disp = 0]
          /\ active' = req[r].prev
          /\ marks' = IF req[r].prev /= 0 THEN marks \cup {"panic_unwind"} ELSE marks
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, worker>>

\* ScopeGuard::drop when TLS died while the request was Active:
\* Active --LeaveTlsDead--> Released (no panic!).
LeavePollTlsDead(r) ==
    /\ req[r].phase = "polling"
    /\ req[r].ownerPhase = "Active"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ ~tlsAlive
    /\ LET nextP == TransitionOwner("Active", "LeaveTlsDead")
       IN /\ req' = [req EXCEPT ![r].phase = "fut_dropped",
                                ![r].ownerPhase = nextP,
                                ![r].slot = 0,
                                ![r].prev = 0,
                                ![r].disp = 0]
          /\ marks' = marks \cup {"leave_dead"}
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker>>

\* Request that entered with NoOp guard (EnterTlsDead) finishes and drops `fut`.
CompleteNoOpPoll(r) ==
    /\ req[r].phase = "polling"
    /\ req[r].ownerPhase = "Idle"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ req' = [req EXCEPT ![r].phase = "fut_dropped", ![r].disp = 0]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker, marks>>

\* Non-TLS request (InData or Direct) finishes and drops its data/dispatcher.
CompleteNonTls(r) ==
    /\ req[r].phase = "polling"
    /\ req[r].ownerPhase = "None"
    /\ (r = 1 => req[2].phase /= "polling")
    /\ req' = [req EXCEPT ![r].phase = "done", ![r].data = 0, ![r].disp = 0]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker, marks>>

\* Cancelled TLS-backed future dropped while yielded ("ready"):
\* run_scoped drops `fut` (disp) FIRST, then ScopeOwner::drop runs FinishOwner.
CancelReady(r) ==
    /\ req[r].phase = "ready"
    /\ req' = [req EXCEPT ![r].phase = "fut_dropped", ![r].disp = 0]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker, marks>>

\* ScopeOwner::finish / Drop (src/scope.rs):
\* 1. TransitionOwner(ownerPhase, "Release") -> "Released"
\* 2. Atomic Arc::get_mut checks uniqueness FIRST, then is_unused_mut under &mut!
\* 3. DecideRecycle(unique, unused, tlsAlive): StoreSpare unbinds owner -> UNBOUND.
FinishOwnerWithScope(r, s) ==
    /\ req[r].phase = "fut_dropped"
    /\ req[r].slot = s
    /\ LET nextP == TransitionOwner(req[r].ownerPhase, "Release")
           unique == StrongCount(s) = 1
           unused == scope[s].init = "none"
           action == DecideRecycle(unique, unused, tlsAlive)
       IN /\ req' = [req EXCEPT ![r].phase = "done",
                                ![r].ownerPhase = IF nextP = "Invalid" THEN req[r].ownerPhase ELSE nextP,
                                ![r].slot = 0]
          /\ spare' = IF action = "StoreSpare" THEN s ELSE spare
          /\ scope' = IF action = "StoreSpare"
                      THEN [scope EXCEPT ![s].owner = "UNBOUND"]
                      ELSE scope
          /\ marks' = marks
                      \cup (IF nextP = "Invalid" THEN {"invalid_tx"} ELSE {})
                      \cup (IF ~unique /\ unused THEN {"worker_blocked"} ELSE {})
    /\ UNCHANGED <<nextScope, active, tlsAlive, worker>>

FinishOwnerEmpty(r) ==
    /\ req[r].phase = "fut_dropped"
    /\ req[r].slot = 0
    /\ LET nextP == TransitionOwner(req[r].ownerPhase, "Release")
       IN /\ req' = [req EXCEPT ![r].phase = "done",
                                ![r].ownerPhase = IF nextP = "Invalid" THEN req[r].ownerPhase ELSE nextP]
          /\ marks' = IF nextP = "Invalid" THEN marks \cup {"invalid_tx"} ELSE marks
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, worker>>

\* Hostile environment: concurrent worker clones Request 1's Arc<RequestScope>,
\* initializes OnceLock, and drops its clone at arbitrary interleavings.
WorkerClone ==
    /\ worker = "unused"
    /\ req[1].disp /= 0
    /\ worker' = IF req[1].disp = 1 THEN "hold1" ELSE "hold2"
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, req, marks>>

WorkerInit(s) ==
    /\ WorkerScope = s
    /\ scope[s].init = "none"
    /\ scope' = [scope EXCEPT ![s].init = "S1", ![s].req = 1]
    /\ UNCHANGED <<nextScope, active, spare, tlsAlive, req, worker, marks>>

WorkerDrop ==
    /\ worker \in {"hold1", "hold2"}
    /\ worker' = "dropped"
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, req, marks>>

\* Hostile environment: thread begins TLS teardown (destroying SCOPE_TLS).
ThreadExitTls ==
    /\ tlsAlive
    /\ tlsAlive' = FALSE
    /\ active' = 0
    /\ spare' = 0
    /\ UNCHANGED <<scope, nextScope, req, worker, marks>>

Terminated ==
    /\ req[1].phase = "done" /\ req[2].phase = "done" /\ worker \notin {"hold1", "hold2"}
    /\ UNCHANGED vars

Next ==
    \/ \E s \in Scopes : StartReq1Fresh(s) \/ StartReq2InData(s) \/ WorkerInit(s)
    \/ \E srv \in Servers, s \in Scopes :
           StartReq2ExecuteFromSpare(srv, s) \/ StartReq2ExecuteFresh(srv, s)
    \/ StartReq2Direct
    \/ \E r \in Reqs, s \in Scopes :
           CallLoaderData(r, s) \/ CallLoaderTls(r, s) \/ FinishOwnerWithScope(r, s)
    \/ \E r \in Reqs :
           EnterPollTlsOk(r) \/ EnterPollTlsDead(r) \/ CallLoaderMissing(r)
           \/ YieldPollTlsOk(r) \/ CompletePollTlsOk(r) \/ LeavePollTlsDead(r)
           \/ CompleteNoOpPoll(r) \/ CompleteNonTls(r)
           \/ CancelReady(r) \/ FinishOwnerEmpty(r)
    \/ WorkerClone \/ WorkerDrop
    \/ ThreadExitTls
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants (ALL must hold in every reachable state):

NoInvalidTransition == "invalid_tx" \notin marks

\* SPARE_SCOPE never holds an initialized or server-bound RequestScope.
SpareScopeAlwaysUnused ==
    \A s \in Scopes : spare = s => (scope[s].init = "none" /\ scope[s].owner = "UNBOUND")

\* SPARE_SCOPE always holds a uniquely owned Arc (no concurrent worker holds it).
SpareScopeUnique ==
    \A s \in Scopes : spare = s => (StrongCount(s) = 1 /\ WorkerScope /= s)

\* No request ever reads loaders initialized by a different server or request.
NoCrossServerOrRequestBleed == "bleed" \notin marks

\* No server ever initializes a scope owned by a different server.
NoScopePoisoning == "poison" \notin marks

\* ACTIVE_SCOPE is empty once all requests finish while TLS is live.
ActiveEmptyWhenAllDone ==
    (req[1].phase = "done" /\ req[2].phase = "done" /\ tlsAlive) => active = 0

\* Every finished request holds no scope slot, RequestData scope, or dispatcher,
\* and any TLS-backed request's ScopeOwner reached terminal Released.
CleanReleaseAtDone ==
    \A r \in Reqs :
        req[r].phase = "done" =>
            /\ req[r].slot = 0
            /\ req[r].data = 0
            /\ req[r].disp = 0
            /\ req[r].prev = 0
            /\ req[r].ownerPhase \in {"None", "Released"}

-----------------------------------------------------------------------------
\* Reachability probes (most specific first; ALL must be REACHABLE):
ProbeRecycledCrossServer == "reused_cross" \notin marks
ProbeRecycledSameServer == "reused" \notin marks
ProbeDirectCrossServerBlocked == "direct_blocked" \notin marks
ProbeInDataNestedInsideActive == "indata_nested" \notin marks
ProbeWorkerBlockedRecycle == "worker_blocked" \notin marks
ProbeTlsFallbackToInData == "fallback_indata" \notin marks
ProbeEnterWhileTlsDead == "enter_dead" \notin marks
ProbeLeaveWhileTlsDead == "leave_dead" \notin marks
ProbeNestedExecuteUnwind == "panic_unwind" \notin marks
ProbeOwnerActive == \A r \in Reqs : req[r].ownerPhase /= "Active"
ProbeOwnerIdle == \A r \in Reqs : req[r].ownerPhase /= "Idle"
ProbeOwnerReleased == \A r \in Reqs : req[r].ownerPhase /= "Released"
=============================================================================
