-------------------------- MODULE RequestScopeAsIs --------------------------
\* As-is model of RequestScope + thread-local ACTIVE_SCOPE / SPARE_SCOPE +
\* ScopeGuard + RecycleScope in crates/artemis-server/src/context.rs and
\* crates/artemis-server/src/server.rs before the state machine refactor.
\*
\* State variables copied from production code:
\*   scope[s].init   context.rs:275   RequestScope.loaders: OnceLock<ScopedLoaders>
\*                                    ("none" = empty, "S1"/"S2" = server whose
\*                                    Shared initialized it)
\*   scope[s].req    context.rs:298   which request's RequestData initialized s
\*                                    (0 = none, 1 or 2 = request id)
\*   scope[s].owner  ground truth     server that created/took scope s
\*   spare           context.rs:310   SPARE_SCOPE: Cell<Option<Arc<RequestScope>>>
\*   active          context.rs:309   ACTIVE_SCOPE: RefCell<Option<Arc<RequestScope>>>
\*   reqSlot[r]      context.rs:339   RecycleScope(Option<Arc<RequestScope>>)
\*   execDisp[r]     server.rs:633    exec.dispatcher: Option<Arc<dyn BatchDispatcher>>
\*   guardPrev[r]    context.rs:354   ScopeGuard.prev: Option<Arc<RequestScope>>
\*                                    (guardActive is TRUE iff phase[r] = "polling"
\*                                    /\ reqKind[r] /= "DirectS2")
\*   phase[r]        context.rs:330   includes "recycle_unused" / "recycle_used"
\*                                    for the local `scope.is_unused()` read
\*                                    before `Arc::strong_count(&scope) == 1`
\*   worker          environment      concurrent thread holding an Arc<RequestScope>
\*                                    clone ("unused", "hold1", "hold2", "dropped")
\*   tlsAlive        environment      whether thread-local storage is still live
\*                                    (FALSE during thread-local destruction)
\*
\* Confirmed bugs surfaced by this as-is model:
\*   1. TOCTOU / Relaxed ordering in recycle_scope (context.rs:329-335):
\*      `scope.is_unused() && Arc::strong_count(&scope) == 1` has a gap where
\*      a concurrent Arc holder initializes OnceLock and drops its Arc, putting
\*      an initialized RequestScope into SPARE_SCOPE for the next request.
\*   2. Cross-server TLS bleed & poisoning (context.rs:598-629):
\*      RequestScope has no owning server identity. Direct artemis_core::execute
\*      on Server 2 while Server 1's ScopeGuard is active reads Server 1's
\*      ACTIVE_SCOPE with Server 2's loader index (bleeding S1's loaders or
\*      poisoning S1's uninitialized OnceLock with S2's Shared/RequestData).
\*   3. TLS teardown panics (context.rs:323, 368, 610):
\*      take_spare_scope, ScopeGuard::enter, and loader_at call `.with(...)`
\*      instead of `.try_with(...)`, panicking with AccessError if called during
\*      thread-local destruction (unlike ScopeGuard::drop and recycle_scope).
EXTENDS Naturals, FiniteSets

Scopes == {1, 2}
OptScopes == {0, 1, 2}
Reqs == {1, 2}
Servers == {"S1", "S2"}
ReqKinds == {"S1", "S2", "DirectS2"}
Phases == {"idle", "ready", "polling", "fut_dropped", "recycle_unused", "recycle_used", "done"}
WorkerStates == {"unused", "hold1", "hold2", "dropped"}
Faults == {"bleed", "poison", "tls_panic"}

VARIABLES
    scope,          \* [Scopes -> [init: {"none","S1","S2"}, req: {0,1,2}, owner: {"none","S1","S2"}]]
    nextScope,      \* model-only allocator cursor in {1, 2, 3}
    active,         \* OptScopes (ACTIVE_SCOPE)
    spare,          \* OptScopes (SPARE_SCOPE)
    tlsAlive,       \* BOOLEAN (environment: FALSE during thread exit)
    phase,          \* [Reqs -> Phases]
    reqKind,        \* [Reqs -> ReqKinds] ("DirectS2" = direct artemis_core::execute on S2)
    reqSlot,        \* [Reqs -> OptScopes] (RecycleScope.0)
    execDisp,       \* [Reqs -> OptScopes] (exec.dispatcher)
    guardPrev,      \* [Reqs -> OptScopes] (ScopeGuard.prev)
    worker,         \* WorkerStates (concurrent Arc<RequestScope> holder)
    faults          \* SUBSET Faults (observed violations)

vars == <<scope, nextScope, active, spare, tlsAlive, phase, reqKind,
          reqSlot, execDisp, guardPrev, worker, faults>>

ServerOf(k) == IF k = "S1" THEN "S1" ELSE "S2"
WorkerScope == CASE worker = "hold1" -> 1 [] worker = "hold2" -> 2 [] OTHER -> 0
CountIn(val, s) == IF val = s THEN 1 ELSE 0
StrongCount(s) ==
    CountIn(active, s)
    + CountIn(spare, s)
    + CountIn(WorkerScope, s)
    + CountIn(reqSlot[1], s) + CountIn(reqSlot[2], s)
    + CountIn(execDisp[1], s) + CountIn(execDisp[2], s)
    + CountIn(guardPrev[1], s) + CountIn(guardPrev[2], s)

TypeOK ==
    /\ \A s \in Scopes :
           /\ scope[s].init \in {"none", "S1", "S2"}
           /\ scope[s].req \in {0, 1, 2}
           /\ scope[s].owner \in {"none", "S1", "S2"}
    /\ nextScope \in {1, 2, 3}
    /\ active \in OptScopes
    /\ spare \in OptScopes
    /\ tlsAlive \in BOOLEAN
    /\ phase \in [Reqs -> Phases]
    /\ reqKind \in [Reqs -> ReqKinds]
    /\ reqSlot \in [Reqs -> OptScopes]
    /\ execDisp \in [Reqs -> OptScopes]
    /\ guardPrev \in [Reqs -> OptScopes]
    /\ worker \in WorkerStates
    /\ faults \subseteq Faults

Init ==
    /\ scope = [s \in Scopes |-> [init |-> "none", req |-> 0, owner |-> "none"]]
    /\ nextScope = 1
    /\ active = 0
    /\ spare = 0
    /\ tlsAlive = TRUE
    /\ phase = [r \in Reqs |-> "idle"]
    /\ reqKind = [r \in Reqs |-> IF r = 1 THEN "S1" ELSE "S2"]
    /\ reqSlot = [r \in Reqs |-> 0]
    /\ execDisp = [r \in Reqs |-> 0]
    /\ guardPrev = [r \in Reqs |-> 0]
    /\ worker = "unused"
    /\ faults = {}

\* Request 1 starts Server::execute on S1 (server.rs:631-634, context.rs:322-324).
StartReq1FromSpare(s) ==
    /\ phase[1] = "idle"
    /\ tlsAlive
    /\ spare = s
    /\ reqSlot' = [reqSlot EXCEPT ![1] = s]
    /\ execDisp' = [execDisp EXCEPT ![1] = s]
    /\ scope' = [scope EXCEPT ![s].owner = "S1"]
    /\ spare' = 0
    /\ phase' = [phase EXCEPT ![1] = "ready"]
    /\ UNCHANGED <<nextScope, active, tlsAlive, reqKind, guardPrev, worker, faults>>

StartReq1Fresh(s) ==
    /\ phase[1] = "idle"
    /\ tlsAlive
    /\ spare = 0
    /\ nextScope = s
    /\ reqSlot' = [reqSlot EXCEPT ![1] = s]
    /\ execDisp' = [execDisp EXCEPT ![1] = s]
    /\ scope' = [scope EXCEPT ![s].owner = "S1"]
    /\ nextScope' = s + 1
    /\ phase' = [phase EXCEPT ![1] = "ready"]
    /\ UNCHANGED <<active, spare, tlsAlive, reqKind, guardPrev, worker, faults>>

\* take_spare_scope calls SPARE_SCOPE.with(...) — panics if ~tlsAlive (context.rs:323).
StartReq1TlsPanic ==
    /\ phase[1] = "idle"
    /\ ~tlsAlive
    /\ faults' = faults \cup {"tls_panic"}
    /\ phase' = [phase EXCEPT ![1] = "done"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, execDisp, guardPrev, worker>>

\* Request 2 starts via Server::execute on S1 or S2 (nested while R1 is polling,
\* or sequentially after R1 finished) (server.rs:631-634, context.rs:322-324).
StartReq2ExecuteFromSpare(srv, s) ==
    /\ phase[2] = "idle"
    /\ phase[1] \in {"polling", "done"}
    /\ tlsAlive
    /\ spare = s
    /\ reqKind' = [reqKind EXCEPT ![2] = srv]
    /\ reqSlot' = [reqSlot EXCEPT ![2] = s]
    /\ execDisp' = [execDisp EXCEPT ![2] = s]
    /\ scope' = [scope EXCEPT ![s].owner = srv]
    /\ spare' = 0
    /\ phase' = [phase EXCEPT ![2] = "ready"]
    /\ UNCHANGED <<nextScope, active, tlsAlive, guardPrev, worker, faults>>

StartReq2ExecuteFresh(srv, s) ==
    /\ phase[2] = "idle"
    /\ phase[1] \in {"polling", "done"}
    /\ tlsAlive
    /\ spare = 0
    /\ nextScope = s
    /\ reqKind' = [reqKind EXCEPT ![2] = srv]
    /\ reqSlot' = [reqSlot EXCEPT ![2] = s]
    /\ execDisp' = [execDisp EXCEPT ![2] = s]
    /\ scope' = [scope EXCEPT ![s].owner = srv]
    /\ nextScope' = s + 1
    /\ phase' = [phase EXCEPT ![2] = "ready"]
    /\ UNCHANGED <<active, spare, tlsAlive, guardPrev, worker, faults>>

StartReq2TlsPanic ==
    /\ phase[2] = "idle"
    /\ phase[1] \in {"polling", "done"}
    /\ ~tlsAlive
    /\ faults' = faults \cup {"tls_panic"}
    /\ phase' = [phase EXCEPT ![2] = "done"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, execDisp, guardPrev, worker>>

\* Request 2 starts via direct artemis_core::execute(server_b.schema(), ...)
\* while Request 1 is polling on S1 (bypasses Server::execute, no ScopeGuard).
StartReq2Direct ==
    /\ phase[2] = "idle"
    /\ phase[1] = "polling"
    /\ reqKind' = [reqKind EXCEPT ![2] = "DirectS2"]
    /\ phase' = [phase EXCEPT ![2] = "polling"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqSlot,
                   execDisp, guardPrev, worker, faults>>

\* ScopeGuard::enter (context.rs:360-374): moves scope from RecycleScope.0 into
\* ACTIVE_SCOPE via `.with(...)`, saving prev in guardPrev.
EnterPoll(r) ==
    /\ phase[r] = "ready"
    /\ (r = 1 => phase[2] /= "polling")
    /\ tlsAlive
    /\ reqSlot[r] /= 0
    /\ guardPrev' = [guardPrev EXCEPT ![r] = active]
    /\ active' = reqSlot[r]
    /\ reqSlot' = [reqSlot EXCEPT ![r] = 0]
    /\ phase' = [phase EXCEPT ![r] = "polling"]
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, reqKind, execDisp, worker, faults>>

\* ScopeGuard::enter calls ACTIVE_SCOPE.with(...) — panics if ~tlsAlive (context.rs:368).
EnterPollTlsPanic(r) ==
    /\ phase[r] = "ready"
    /\ (r = 1 => phase[2] /= "polling")
    /\ ~tlsAlive
    /\ faults' = faults \cup {"tls_panic"}
    /\ phase' = [phase EXCEPT ![r] = "fut_dropped"]
    /\ execDisp' = [execDisp EXCEPT ![r] = 0]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, guardPrev, worker>>

\* Resolver calls ctx.loader() -> loader_at (context.rs:598-629).
\* Hot path (context.rs:615-619): ActiveLookup::Ready (loaders already init).
\* As-is code does NOT check server identity on the active scope!
CallLoaderHit(r, s) ==
    /\ phase[r] = "polling"
    /\ (r = 1 => phase[2] /= "polling")
    /\ tlsAlive
    /\ active = s
    /\ scope[s].init /= "none"
    /\ faults' = IF scope[s].init /= ServerOf(reqKind[r]) \/ scope[s].req /= r
                 THEN faults \cup {"bleed"} ELSE faults
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, worker>>

\* Cold path (context.rs:620-628): ActiveLookup::NeedsInit (OnceLock empty).
\* Initializes active scope with caller's Shared & RequestData without checking owner!
CallLoaderInit(r, s) ==
    /\ phase[r] = "polling"
    /\ (r = 1 => phase[2] /= "polling")
    /\ tlsAlive
    /\ active = s
    /\ scope[s].init = "none"
    /\ scope' = [scope EXCEPT ![s].init = ServerOf(reqKind[r]), ![s].req = r]
    /\ faults' = IF scope[s].owner /= ServerOf(reqKind[r])
                 THEN faults \cup {"poison"} ELSE faults
    /\ UNCHANGED <<nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, worker>>

\* loader_at calls ACTIVE_SCOPE.with(...) — panics if ~tlsAlive (context.rs:610).
CallLoaderTlsPanic(r) ==
    /\ phase[r] = "polling"
    /\ (r = 1 => phase[2] /= "polling")
    /\ ~tlsAlive
    /\ faults' = faults \cup {"tls_panic"}
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, worker>>

\* Direct artemis_core::execute finishes (no ScopeGuard, no RecycleScope).
FinishDirect ==
    /\ phase[2] = "polling"
    /\ reqKind[2] = "DirectS2"
    /\ phase' = [phase EXCEPT ![2] = "done"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, execDisp, guardPrev, worker, faults>>

\* ScopeGuard::drop on Poll::Pending (yield) (context.rs:377-389):
\* Uses ACTIVE_SCOPE.try_with(...) — never panics, restores prev into active.
YieldPoll(r) ==
    /\ phase[r] = "polling"
    /\ reqKind[r] /= "DirectS2"
    /\ (r = 1 => phase[2] /= "polling")
    /\ reqSlot' = [reqSlot EXCEPT ![r] = IF tlsAlive THEN active ELSE 0]
    /\ active' = IF tlsAlive THEN guardPrev[r] ELSE active
    /\ guardPrev' = [guardPrev EXCEPT ![r] = 0]
    /\ phase' = [phase EXCEPT ![r] = "ready"]
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, reqKind, execDisp, worker, faults>>

\* ScopeGuard::drop on Poll::Ready or panic unwind, followed by `fut` drop
\* (server.rs:399-407: LIFO drops `fut` / `exec.dispatcher` before RecycleScope).
CompleteOrPanicPoll(r) ==
    /\ phase[r] = "polling"
    /\ reqKind[r] /= "DirectS2"
    /\ (r = 1 => phase[2] /= "polling")
    /\ reqSlot' = [reqSlot EXCEPT ![r] = IF tlsAlive THEN active ELSE 0]
    /\ active' = IF tlsAlive THEN guardPrev[r] ELSE active
    /\ guardPrev' = [guardPrev EXCEPT ![r] = 0]
    /\ execDisp' = [execDisp EXCEPT ![r] = 0]
    /\ phase' = [phase EXCEPT ![r] = "fut_dropped"]
    /\ UNCHANGED <<scope, nextScope, spare, tlsAlive, reqKind, worker, faults>>

\* Cancelled future dropped while yielded ("ready"): drops `fut` (execDisp) first.
CancelReady(r) ==
    /\ phase[r] = "ready"
    /\ execDisp' = [execDisp EXCEPT ![r] = 0]
    /\ phase' = [phase EXCEPT ![r] = "fut_dropped"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, guardPrev, worker, faults>>

\* Concurrent worker thread clones Request 1's Arc<RequestScope> while R1 is alive.
WorkerClone ==
    /\ worker = "unused"
    /\ execDisp[1] /= 0
    /\ worker' = IF execDisp[1] = 1 THEN "hold1" ELSE "hold2"
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, faults>>

\* Concurrent worker initializes OnceLock on its Arc<RequestScope> clone (context.rs:297-299).
WorkerInit(s) ==
    /\ WorkerScope = s
    /\ scope[s].init = "none"
    /\ scope' = [scope EXCEPT ![s].init = "S1", ![s].req = 1]
    /\ UNCHANGED <<nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, worker, faults>>

\* Concurrent worker drops its Arc<RequestScope> clone.
WorkerDrop ==
    /\ worker \in {"hold1", "hold2"}
    /\ worker' = "dropped"
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, phase, reqKind,
                   reqSlot, execDisp, guardPrev, faults>>

\* RecycleScope::drop step 1 (context.rs:330, left of &&):
\* Evaluates `scope.is_unused()` BEFORE checking `Arc::strong_count(&scope) == 1`.
RecycleCheckUnused(r, s) ==
    /\ phase[r] = "fut_dropped"
    /\ reqSlot[r] = s
    /\ phase' = [phase EXCEPT ![r] = IF scope[s].init = "none" THEN "recycle_unused" ELSE "recycle_used"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, execDisp, guardPrev, worker, faults>>

RecycleDropEmpty(r) ==
    /\ phase[r] = "fut_dropped"
    /\ reqSlot[r] = 0
    /\ phase' = [phase EXCEPT ![r] = "done"]
    /\ UNCHANGED <<scope, nextScope, active, spare, tlsAlive, reqKind,
                   reqSlot, execDisp, guardPrev, worker, faults>>

\* RecycleScope::drop step 2 (context.rs:330-334, right of &&):
\* Checks `sawUnused && Arc::strong_count(&scope) == 1` (Relaxed!) and puts
\* into SPARE_SCOPE via `try_with` if both hold; otherwise drops `scope`.
RecycleCommit(r, s) ==
    /\ phase[r] \in {"recycle_unused", "recycle_used"}
    /\ reqSlot[r] = s
    /\ spare' = IF phase[r] = "recycle_unused" /\ StrongCount(s) = 1 /\ tlsAlive THEN s ELSE spare
    /\ reqSlot' = [reqSlot EXCEPT ![r] = 0]
    /\ phase' = [phase EXCEPT ![r] = "done"]
    /\ UNCHANGED <<scope, nextScope, active, tlsAlive, reqKind, execDisp,
                   guardPrev, worker, faults>>

\* Environment: thread begins TLS teardown (e.g. thread exit running TLS Drop).
ThreadExitTls ==
    /\ tlsAlive
    /\ tlsAlive' = FALSE
    /\ active' = 0
    /\ spare' = 0
    /\ UNCHANGED <<scope, nextScope, phase, reqKind, reqSlot, execDisp,
                   guardPrev, worker, faults>>

Terminated ==
    /\ phase[1] = "done" /\ phase[2] = "done" /\ worker \notin {"hold1", "hold2"}
    /\ UNCHANGED vars

Next ==
    \/ \E s \in Scopes : StartReq1FromSpare(s) \/ StartReq1Fresh(s) \/ WorkerInit(s)
    \/ StartReq1TlsPanic
    \/ \E srv \in Servers, s \in Scopes :
           StartReq2ExecuteFromSpare(srv, s) \/ StartReq2ExecuteFresh(srv, s)
    \/ StartReq2TlsPanic
    \/ StartReq2Direct
    \/ \E r \in Reqs, s \in Scopes :
           CallLoaderHit(r, s) \/ CallLoaderInit(r, s)
           \/ RecycleCheckUnused(r, s) \/ RecycleCommit(r, s)
    \/ \E r \in Reqs : EnterPoll(r) \/ EnterPollTlsPanic(r)
                       \/ CallLoaderTlsPanic(r)
                       \/ YieldPoll(r) \/ CompleteOrPanicPoll(r) \/ CancelReady(r)
                       \/ RecycleDropEmpty(r)
    \/ FinishDirect
    \/ WorkerClone \/ WorkerDrop
    \/ ThreadExitTls
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Intended safety properties:

\* 1. SPARE_SCOPE must NEVER hold an initialized RequestScope (Bug 1: TOCTOU).
SpareScopeAlwaysUnused ==
    \A s \in Scopes : spare = s => scope[s].init = "none"

\* 2. No request ever observes loaders initialized by another server or request
\*    (Bug 1 recycle bleed + Bug 2 cross-server TLS bleed).
NoCrossServerOrRequestBleed == "bleed" \notin faults

\* 3. No server ever initializes another server's uninitialized RequestScope
\*    (Bug 2 scope poisoning).
NoScopePoisoning == "poison" \notin faults

\* 4. No `.with(...)` panic during TLS teardown (Bug 4).
NoTlsTeardownPanic == "tls_panic" \notin faults

\* 5. Once all requests finish while TLS is live, ACTIVE_SCOPE is empty.
ActiveEmptyWhenAllDone ==
    (phase[1] = "done" /\ phase[2] = "done" /\ tlsAlive) => active = 0

\* Probes (proving the model reaches the scenarios we care about):
ProbeRecycledAndReused == ~(phase[1] = "done" /\ phase[2] = "polling" /\ reqSlot[2] = 0 /\ active = 1)
ProbeNestedExecute == ~(phase[1] = "polling" /\ phase[2] = "polling" /\ reqKind[2] /= "DirectS2")
ProbeDirectCrossServer == ~(phase[1] = "polling" /\ phase[2] = "polling" /\ reqKind[2] = "DirectS2")
ProbeWorkerConcurrent == ~(worker \in {"hold1", "hold2"} /\ phase[1] \in {"recycle_unused", "recycle_used"})
ProbeTlsTeardown == ~(~tlsAlive /\ (phase[1] /= "done" \/ phase[2] /= "done"))
=============================================================================
