-------------------------- MODULE RequestTimeout -----------------------------
\* Model of HTTP request timeout budgets, sync/async context hook Request
\* replacement, SSE vs Multipart vs Single timeout semantics, and `on_response`
\* invocation in `crates/artemis-axum/src/service.rs` and `src/lifecycle.rs`.
\*
\* Complements `HttpRequest.tla` (which models the full negotiation, decode,
\* persisted-operation, and operation-guard lifecycle) by zooming into timeout
\* budget propagation and context-hook/execution timeout transitions:
\*
\* As-is (`Fixed = FALSE`, `asis/RequestTimeoutAsIs.cfg`):
\* 1. `apply_context_start` (`service.rs:805-810`) sets `request.deadline` and
\*    `request.timeout` BEFORE calling the context hook, but `finish_context`
\*    (`service.rs:925-935`) only re-applies `method.restrict(&mut request)` —
\*    NOT `budget.deadline` / `config.timeout`. Returning `Ok(Request::new(...))`
\*    (or loosening timeout/deadline) from a sync or async context hook:
\*    - silently drops `GraphQL::timeout` completely when `Server::timeout` is
\*      `None` (`EndpointTimeoutNeverDropped`), or
\*    - resets `Server::timeout` from scratch instead of sharing the request
\*      deadline across body read + context hook + execution
\*      (`SharedDeadlineNeverReset`), or
\*    - loosens the endpoint/server timeout cap (`HookCannotLoosenBudget`).
\* 2. An async context hook timeout (`service.rs:824-828, 906, 914-922`)
\*    fabricates `Err(timeout_http_response())` and feeds it to
\*    `finish_context`, which drives `stage.on(Event::Context(false))` ->
\*    `Stage::Done(Reply::Hook)` (claiming the user's hook returned its own
\*    response) while emitting a transport `504 application/graphql-response+json`
\*    bypassing `lifecycle::transition` (`LifecycleReplyMatchesHttp`).
\*
\* Fixed (`Fixed = TRUE`, `RequestTimeout.cfg`):
\* 1. `lifecycle::clamp_request_budget` (`src/lifecycle.rs`, called by
\*    `apply_request_budget` in `apply_context_start` and `finish_context`)
\*    narrows `request.deadline` against `budget.deadline` AND narrows
\*    `request.timeout` against `TimeoutPolicy::effective_timeout()`
\*    (`config.timeout.or(server.timeout())`, never dropping or loosening the
\*    active endpoint or server timeout — including per-event timeouts for
\*    live SSE subscriptions after `artemis-core` strips setup `deadline` in
\*    `subscription.rs:1597, 1925` — while still allowing a hook to tighten).
\* 2. `lifecycle.rs` adds explicit `Event::ContextTimedOut` and
\*    `Reply::ContextTimeout` (`504`, `application/graphql-response+json`,
\*    no `Allow`, no `Cache-Control`). `service.rs` passes an explicit
\*    `ContextResult::{Ok, Rejected, TimedOut}` into `finish_context`, which
\*    drives `Stage::Decoded(_) --ContextTimedOut--> Stage::Done(Reply::ContextTimeout)`.
\* 3. Explicit protocol rule across deliveries:
\*    - Pre-execution timeouts (`ReadingBody` -> `408 gql`, `Decoded` async hook
\*      -> `504 gql`) are never streamed (`~executed`, no `on_response`).
\*    - Execution timeouts (`Executing`):
\*      * `single`: `504 gql`, `on_response` runs.
\*      * `multipart`: pre-stream -> `504 gql` + `on_response`; mid-stream ->
\*        `200 multipart/mixed` with terminal `hasNext: false` timeout payload,
\*        no `on_response`.
\*      * `sse`: `200 text/event-stream` with one `next` carrying
\*        `REQUEST_TIMEOUT` + `complete`, no `on_response` (`graphql-sse`
\*        delivers all execution errors over the accepted stream); live SSE
\*        subscription events run with `sseEventCap = exec.timeout`, bounded
\*        by `EffectiveConfigured`.
EXTENDS Naturals

CONSTANTS Fixed

Timeouts == {"none", "short", "long"}
HookKinds == {"none", "sync", "async"}
Deliveries == {"single", "sse", "multipart"}
Methods == {"get", "post"}

VARIABLES
    serverTimeout,    \* Server::timeout()
    endpointTimeout,  \* GraphQL::timeout
    hookKind,         \* GraphQL::context: none | sync | async
    delivery,         \* negotiated Delivery: single | sse | multipart
    method,           \* GET/HEAD vs POST
    stage,            \* readingBody | decoded | awaitingHook | executing | done
    budget,           \* none | fresh | partial | expired
    reqDeadline,      \* request.deadline: none | budget | stricter
    reqTimeout,       \* request.timeout: none | short | long | stricter
    hookAction,       \* unset | none | kept | replaced | tightened | loosened | rejected | timedOut
    effectiveCap,     \* none | budget | freshServer | stricter | loosened
    sseEventCap,      \* none | short | long | stricter (live SSE subscription event_timeout)
    lifecycleReply,   \* none | rejected408 | hook | contextTimeout | executedData | executedTimeout | eventStream | multipart
    httpStatus,       \* 0 | 200 | 401 | 408 | 504
    httpCtype,        \* none | gql | sse | multipart | custom
    executed,         \* whether server.execute / subscribe / execute_incremental ran
    execTimedOut,     \* whether execution timed out (pre-stream or mid-stream)
    onResponseRan     \* whether GraphQL::on_response ran

vars == <<serverTimeout, endpointTimeout, hookKind, delivery, method, stage,
          budget, reqDeadline, reqTimeout, hookAction, effectiveCap,
          sseEventCap, lifecycleReply, httpStatus, httpCtype, executed,
          execTimedOut, onResponseRan>>

EffectiveConfigured ==
    IF endpointTimeout /= "none" THEN endpointTimeout ELSE serverTimeout

HasBudget == EffectiveConfigured /= "none"

TypeOK ==
    /\ serverTimeout \in Timeouts
    /\ endpointTimeout \in Timeouts
    /\ hookKind \in HookKinds
    /\ delivery \in Deliveries
    /\ method \in Methods
    /\ stage \in {"readingBody", "decoded", "awaitingHook", "executing", "done"}
    /\ budget \in {"none", "fresh", "partial", "expired"}
    /\ reqDeadline \in {"none", "budget", "stricter"}
    /\ reqTimeout \in {"none", "short", "long", "stricter"}
    /\ hookAction \in {"unset", "none", "kept", "replaced", "tightened", "loosened", "rejected", "timedOut"}
    /\ effectiveCap \in {"none", "budget", "freshServer", "stricter", "loosened"}
    /\ sseEventCap \in {"none", "short", "long", "stricter"}
    /\ lifecycleReply \in {"none", "rejected408", "hook", "contextTimeout",
                           "executedData", "executedTimeout", "eventStream", "multipart"}
    /\ httpStatus \in {0, 200, 401, 408, 504}
    /\ httpCtype \in {"none", "gql", "sse", "multipart", "custom"}
    /\ executed \in BOOLEAN
    /\ execTimedOut \in BOOLEAN
    /\ onResponseRan \in BOOLEAN

\* Initial state after `prepare_request` (`service.rs:479-541`).
Init ==
    /\ serverTimeout \in Timeouts
    /\ endpointTimeout \in Timeouts
    /\ hookKind \in HookKinds
    /\ delivery \in Deliveries
    /\ method \in Methods
    /\ stage = IF method = "post" THEN "readingBody" ELSE "decoded"
    /\ budget = IF (endpointTimeout /= "none" \/ serverTimeout /= "none")
                THEN "fresh" ELSE "none"
    /\ reqDeadline = "none"
    /\ reqTimeout = "none"
    /\ hookAction = "unset"
    /\ effectiveCap = "none"
    /\ sseEventCap = "none"
    /\ lifecycleReply = "none"
    /\ httpStatus = 0
    /\ httpCtype = "none"
    /\ executed = FALSE
    /\ execTimedOut = FALSE
    /\ onResponseRan = FALSE

\* POST body read (`service.rs:602-617`, `874-895`).
\* With a budget, reading the body may succeed immediately (budget stays fresh),
\* take part of the budget (partial), or expire it (408 Request Timeout).
\* Note: even if the last chunk arrives right as the deadline expires, budget
\* can be "expired" on entry to `apply_context_start`.
ReadBody ==
    /\ stage = "readingBody"
    /\ \E nextBudget \in (IF budget = "none" THEN {"none"} ELSE {"fresh", "partial", "expired"}),
          timedOut \in BOOLEAN :
         /\ (budget = "none" => ~timedOut)
         /\ (timedOut => nextBudget = "expired")
         /\ budget' = nextBudget
         /\ IF timedOut THEN
                /\ stage' = "done"
                /\ lifecycleReply' = "rejected408"
                /\ httpStatus' = 408
                /\ httpCtype' = "gql"
            ELSE
                /\ stage' = "decoded"
                /\ UNCHANGED <<lifecycleReply, httpStatus, httpCtype>>
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   reqDeadline, reqTimeout, hookAction, effectiveCap, sseEventCap,
                   executed, execTimedOut, onResponseRan>>

\* Helpers mirroring `lifecycle::clamp_request_budget` (`src/lifecycle.rs`):
\* - As-is (`Fixed = FALSE`): `finish_context` does NOT re-apply budget.deadline
\*   or `EffectiveConfigured`.
\* - Fixed (`Fixed = TRUE`): narrows `reqDeadline` against `budget` and
\*   `reqTimeout` against `EffectiveConfigured` (both `GraphQL::timeout` and
\*   inherited `Server::timeout()`).
NarrowDeadline(d) ==
    IF ~HasBudget THEN d
    ELSE IF d = "stricter" THEN "stricter"
    ELSE "budget"

NarrowTimeout(t) ==
    IF EffectiveConfigured = "none" THEN t
    ELSE IF t = "stricter" THEN "stricter"
    ELSE IF t = "short" /\ EffectiveConfigured = "long" THEN "short"
    ELSE EffectiveConfigured

\* What `apply_context_start` (`service.rs:888`) sets before calling the hook.
PreHookDeadline == IF HasBudget THEN "budget" ELSE "none"
PreHookTimeout  ==
    IF Fixed THEN NarrowTimeout("none")
    ELSE IF endpointTimeout /= "none" THEN endpointTimeout ELSE "none"

\* No context hook (`service.rs:890-900`).
ContextNone ==
    /\ stage = "decoded"
    /\ hookKind = "none"
    /\ reqDeadline' = PreHookDeadline
    /\ reqTimeout' = PreHookTimeout
    /\ hookAction' = "none"
    /\ stage' = "executing"
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   budget, effectiveCap, sseEventCap, lifecycleReply, httpStatus,
                   httpCtype, executed, execTimedOut, onResponseRan>>

\* Synchronous context hook (`service.rs:816-819`).
\* Hook receives `(parts, request)` with PreHookDeadline / PreHookTimeout and
\* may keep it, replace it with `Request::new(...)` (clearing deadline/timeout),
\* tighten its timeout, loosen its timeout/deadline, or reject with Err(resp).
ContextSync ==
    /\ stage = "decoded"
    /\ hookKind = "sync"
    /\ \E act \in {"kept", "replaced", "tightened", "loosened", "rejected"} :
         /\ (act = "loosened" => HasBudget)
         /\ hookAction' = act
         /\ IF act = "rejected" THEN
                /\ stage' = "done"
                /\ lifecycleReply' = "hook"
                /\ httpStatus' = 401
                /\ httpCtype' = "custom"
                /\ UNCHANGED <<reqDeadline, reqTimeout>>
            ELSE
                LET rawD == CASE act = "kept"      -> PreHookDeadline
                              [] act = "replaced"  -> "none"
                              [] act = "tightened" -> "stricter"
                              [] act = "loosened"  -> "none"
                    rawT == CASE act = "kept"      -> PreHookTimeout
                              [] act = "replaced"  -> "none"
                              [] act = "tightened" -> "stricter"
                              [] act = "loosened"  -> "long"
                IN
                /\ reqDeadline' = IF Fixed THEN NarrowDeadline(rawD) ELSE rawD
                /\ reqTimeout'  = IF Fixed THEN NarrowTimeout(rawT)  ELSE rawT
                /\ stage' = "executing"
                /\ UNCHANGED <<lifecycleReply, httpStatus, httpCtype>>
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   budget, effectiveCap, sseEventCap, executed, execTimedOut,
                   onResponseRan>>

\* Start of async context hook (`service.rs:915-948`).
\* If `budget` is already `"expired"`, returns timeout immediately before
\* invoking the hook (`service.rs:919-931`).
ContextAsyncStart ==
    /\ stage = "decoded"
    /\ hookKind = "async"
    /\ IF budget = "expired" THEN
           /\ hookAction' = "timedOut"
           /\ stage' = "done"
           /\ lifecycleReply' = IF Fixed THEN "contextTimeout" ELSE "hook"
           /\ httpStatus' = 504
           /\ httpCtype' = "gql"
           /\ UNCHANGED <<reqDeadline, reqTimeout>>
       ELSE
           /\ reqDeadline' = PreHookDeadline
           /\ reqTimeout' = PreHookTimeout
           /\ stage' = "awaitingHook"
           /\ UNCHANGED <<hookAction, lifecycleReply, httpStatus, httpCtype>>
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   budget, effectiveCap, sseEventCap, executed, execTimedOut,
                   onResponseRan>>

\* Completion or timeout of async context hook (`service.rs:632-638`, `898-909`).
ContextAsyncFinish ==
    /\ stage = "awaitingHook"
    /\ \E act \in (IF HasBudget
                   THEN {"kept", "replaced", "tightened", "loosened", "rejected", "timedOut"}
                   ELSE {"kept", "replaced", "tightened", "rejected"}),
          nextBudget \in (IF budget = "none" THEN {"none"}
                          ELSE IF budget = "fresh" THEN {"fresh", "partial", "expired"}
                          ELSE {"partial", "expired"}) :
         /\ (act = "timedOut" => nextBudget = "expired")
         /\ (nextBudget = "expired" /\ act /= "timedOut" => FALSE)
         /\ budget' = nextBudget
         /\ hookAction' = act
         /\ IF act = "timedOut" THEN
                /\ stage' = "done"
                /\ lifecycleReply' = IF Fixed THEN "contextTimeout" ELSE "hook"
                /\ httpStatus' = 504
                /\ httpCtype' = "gql"
                /\ UNCHANGED <<reqDeadline, reqTimeout>>
            ELSE IF act = "rejected" THEN
                /\ stage' = "done"
                /\ lifecycleReply' = "hook"
                /\ httpStatus' = 401
                /\ httpCtype' = "custom"
                /\ UNCHANGED <<reqDeadline, reqTimeout>>
            ELSE
                LET rawD == CASE act = "kept"      -> reqDeadline
                              [] act = "replaced"  -> "none"
                              [] act = "tightened" -> "stricter"
                              [] act = "loosened"  -> "none"
                    rawT == CASE act = "kept"      -> reqTimeout
                              [] act = "replaced"  -> "none"
                              [] act = "tightened" -> "stricter"
                              [] act = "loosened"  -> "long"
                IN
                /\ reqDeadline' = IF Fixed THEN NarrowDeadline(rawD) ELSE rawD
                /\ reqTimeout'  = IF Fixed THEN NarrowTimeout(rawT)  ELSE rawT
                /\ stage' = "executing"
                /\ UNCHANGED <<lifecycleReply, httpStatus, httpCtype>>
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   effectiveCap, sseEventCap, executed, execTimedOut, onResponseRan>>

\* Effective cap seen by `Server::execute` / `subscribe` / `execute_incremental`
\* (`artemis-server/src/server.rs:630-631` + `resolve_timeout`):
\*   exec.deadline = request.deadline
\*   exec.timeout  = request.timeout.or(server.timeout())
ExecTimeout ==
    IF reqTimeout /= "none" THEN reqTimeout ELSE serverTimeout

ComputeEffectiveCap ==
    IF reqDeadline = "stricter" \/ reqTimeout = "stricter" THEN "stricter"
    ELSE IF reqDeadline = "budget" THEN
        \* Even if reqTimeout was loosened, deadline = budget caps setup/single execution.
        IF reqTimeout = "short" /\ EffectiveConfigured = "long" THEN "stricter"
        ELSE "budget"
    ELSE \* reqDeadline = "none"!
        IF reqTimeout /= "none" THEN
            IF HasBudget /\ reqTimeout = "long" /\ EffectiveConfigured = "short" THEN "loosened"
            ELSE IF HasBudget THEN "freshServer"
            ELSE "stricter"
        ELSE IF serverTimeout /= "none" THEN "freshServer"
        ELSE "none"

\* Execution (`service.rs:660-688`, `1081-1156`).
Execute ==
    /\ stage = "executing"
    /\ LET cap == ComputeEffectiveCap
           canTimeout == cap /= "none"
           mustTimeout == (budget = "expired" /\ cap \in {"budget", "stricter"})
       IN
       /\ effectiveCap' = cap
       /\ executed' = TRUE
       /\ IF delivery = "single" THEN
              \E to \in BOOLEAN :
                /\ (~canTimeout => ~to)
                /\ (mustTimeout => to)
                /\ execTimedOut' = to
                /\ sseEventCap' = "none"
                /\ stage' = "done"
                /\ lifecycleReply' = IF to THEN "executedTimeout" ELSE "executedData"
                /\ httpStatus' = IF to THEN 504 ELSE 200
                /\ httpCtype' = "gql"
                /\ onResponseRan' = TRUE
          ELSE IF delivery = "sse" THEN
              \* `execute_sse_boxed`: `subscribe` timeout returns `Err(request_timeout_response())`,
              \* wrapped in `ResponseStream::once(response)` -> `200 text/event-stream` (`Event::Streamed`),
              \* `on_response` does not run. On live subscription setup success (`~to`),
              \* `artemis-core` strips setup `deadline` (`subscription.rs:1597, 1925`) and
              \* bounds each live event with `event_timeout = ExecTimeout` (`subscription.rs:1440`).
              \E to \in BOOLEAN :
                /\ (~canTimeout => ~to)
                /\ (mustTimeout => to)
                /\ execTimedOut' = to
                /\ sseEventCap' = IF to THEN "none" ELSE ExecTimeout
                /\ stage' = "done"
                /\ lifecycleReply' = "eventStream"
                /\ httpStatus' = 200
                /\ httpCtype' = "sse"
                /\ onResponseRan' = FALSE
          ELSE \* delivery = "multipart"
              \* Pre-initial-payload timeout -> `504 gql` (`on_response` runs);
              \* Mid-stream timeout or normal completion -> `200 multipart/mixed` (no `on_response`).
              \E mode \in {"ok", "preStreamTimeout", "midStreamTimeout"} :
                /\ (~canTimeout => mode = "ok")
                /\ (mustTimeout => mode = "preStreamTimeout")
                /\ execTimedOut' = (mode /= "ok")
                /\ sseEventCap' = "none"
                /\ stage' = "done"
                /\ IF mode = "preStreamTimeout" THEN
                       /\ lifecycleReply' = "executedTimeout"
                       /\ httpStatus' = 504
                       /\ httpCtype' = "gql"
                       /\ onResponseRan' = TRUE
                   ELSE
                       /\ lifecycleReply' = "multipart"
                       /\ httpStatus' = 200
                       /\ httpCtype' = "multipart"
                       /\ onResponseRan' = FALSE
    /\ UNCHANGED <<serverTimeout, endpointTimeout, hookKind, delivery, method,
                   budget, reqDeadline, reqTimeout, hookAction>>

Steps == ReadBody \/ ContextNone \/ ContextSync \/ ContextAsyncStart \/ ContextAsyncFinish \/ Execute
Terminated == stage = "done" /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars /\ WF_vars(Steps)

-----------------------------------------------------------------------------
\* Safety invariants

Done == stage = "done"

\* T-1: When `GraphQL::timeout` is configured, a context hook replacing `Request`
\* must never drop the timeout to "none".
EndpointTimeoutNeverDropped ==
    (Done /\ executed /\ endpointTimeout /= "none")
        => effectiveCap \in {"budget", "stricter"}

\* T-2: When a timeout budget is active (from endpoint or server) and body read
\* or async context hook consumed part of it, replacing `Request` must not reset
\* the deadline to a fresh full server timeout.
SharedDeadlineNeverReset ==
    (Done /\ executed /\ HasBudget)
        => effectiveCap \in {"budget", "stricter"}

\* T-3: A context hook timeout must transition through `Reply::ContextTimeout`,
\* never masquerading as `Reply::Hook`.
LifecycleReplyMatchesHttp ==
    Done =>
      /\ (lifecycleReply = "rejected408"    <=> (httpStatus = 408 /\ httpCtype = "gql"))
      /\ (lifecycleReply = "hook"           <=> (httpStatus = 401 /\ httpCtype = "custom"))
      /\ (lifecycleReply = "contextTimeout" <=> (httpStatus = 504 /\ httpCtype = "gql" /\ ~executed))
      /\ (lifecycleReply = "executedTimeout"<=> (httpStatus = 504 /\ httpCtype = "gql" /\ executed))
      /\ (lifecycleReply = "executedData"   <=> (httpStatus = 200 /\ httpCtype = "gql"))
      /\ (lifecycleReply = "eventStream"    <=> (httpStatus = 200 /\ httpCtype = "sse"))
      /\ (lifecycleReply = "multipart"      <=> (httpStatus = 200 /\ httpCtype = "multipart"))

\* Pre-execution timeouts (408 body read, 504 context hook) never open a stream.
PreExecutionTimeoutNeverStreamed ==
    (Done /\ ~executed) => httpCtype \notin {"sse", "multipart"}

\* Context hook timeout always produces 504 gql without running execution or on_response.
ContextTimeoutIs504Gql ==
    (Done /\ hookAction = "timedOut")
        => (lifecycleReply = "contextTimeout" /\ httpStatus = 504 /\ httpCtype = "gql"
            /\ ~executed /\ ~onResponseRan)

\* Execution timeout over SSE is delivered as a 200 text/event-stream (next + complete),
\* never running on_response.
SseExecutionTimeoutStreams ==
    (Done /\ executed /\ delivery = "sse" /\ execTimedOut)
        => (lifecycleReply = "eventStream" /\ httpStatus = 200 /\ httpCtype = "sse" /\ ~onResponseRan)

\* `on_response` runs iff GraphQL execution produced a single HTTP GraphQL response.
OnResponseOnlyOnSingleExecutedHttp ==
    Done => (onResponseRan <=> (executed /\ httpCtype = "gql"))

\* Hook can still tighten a timeout (or add one when none was configured).
HookTightenHonored ==
    (Done /\ executed /\ hookAction = "tightened") => effectiveCap = "stricter"

\* T-4: A context hook must never drop or loosen the effective endpoint or
\* server timeout for live SSE subscription events (where `artemis-core`
\* strips setup `deadline` and bounds each event with `exec.timeout`).
HookNeverLoosensServerTimeoutForSseEvents ==
    (Done /\ executed /\ delivery = "sse" /\ ~execTimedOut /\ HasBudget) =>
        /\ (EffectiveConfigured = "short" => sseEventCap \in {"short", "stricter"})
        /\ (EffectiveConfigured = "long"  => sseEventCap \in {"short", "long", "stricter"})

\* Tightening in a context hook still propagates to live SSE subscription events.
HookTightenHonoredForSseEvents ==
    (Done /\ executed /\ delivery = "sse" /\ ~execTimedOut /\ hookAction = "tightened")
        => sseEventCap = "stricter"

Finishes == <>Done

-----------------------------------------------------------------------------
\* Probes (each must be REACHABLE)

ProbeBodyTimeout408 == ~(Done /\ lifecycleReply = "rejected408" /\ delivery = "sse")
ProbeAsyncHookTimeoutSingle == ~(Done /\ lifecycleReply = "contextTimeout" /\ delivery = "single")
ProbeAsyncHookTimeoutSse == ~(Done /\ lifecycleReply = "contextTimeout" /\ delivery = "sse")
ProbeAsyncHookExpiredBeforeStart == ~(Done /\ lifecycleReply = "contextTimeout" /\ method = "post" /\ budget = "expired")
ProbeHookRejected == ~(Done /\ lifecycleReply = "hook")
ProbeSyncHookReplacedKeepsEndpointTimeout ==
    ~(Done /\ executed /\ hookKind = "sync" /\ hookAction = "replaced"
      /\ serverTimeout = "none" /\ endpointTimeout = "short" /\ execTimedOut)
ProbeAsyncHookReplacedKeepsSharedDeadline ==
    ~(Done /\ executed /\ hookKind = "async" /\ hookAction = "replaced"
      /\ serverTimeout = "short" /\ endpointTimeout = "none" /\ budget = "partial" /\ execTimedOut)
ProbeHookTightenedNoServerTimeout ==
    ~(Done /\ executed /\ ~HasBudget /\ hookAction = "tightened" /\ execTimedOut)
ProbeHookLoosenedStillCapped ==
    ~(Done /\ executed /\ HasBudget /\ hookAction = "loosened" /\ effectiveCap = "budget")
ProbeSingleExecTimeout == ~(Done /\ delivery = "single" /\ lifecycleReply = "executedTimeout" /\ onResponseRan)
ProbeMultipartPreStreamTimeout == ~(Done /\ delivery = "multipart" /\ lifecycleReply = "executedTimeout" /\ onResponseRan)
ProbeMultipartMidStreamTimeout == ~(Done /\ delivery = "multipart" /\ lifecycleReply = "multipart" /\ execTimedOut /\ ~onResponseRan)
ProbeSseExecTimeout == ~(Done /\ delivery = "sse" /\ lifecycleReply = "eventStream" /\ execTimedOut /\ ~onResponseRan)
ProbeSseEventHookLoosenedClampedToServer ==
    ~(Done /\ executed /\ delivery = "sse" /\ ~execTimedOut
      /\ serverTimeout = "short" /\ endpointTimeout = "none"
      /\ hookAction = "loosened" /\ sseEventCap = "short")
ProbeSseEventHookTightened ==
    ~(Done /\ executed /\ delivery = "sse" /\ ~execTimedOut
      /\ serverTimeout = "long" /\ endpointTimeout = "none"
      /\ hookAction = "tightened" /\ sseEventCap = "stricter")
ProbeSseEventEndpointOverridesServer ==
    ~(Done /\ executed /\ delivery = "sse" /\ ~execTimedOut
      /\ serverTimeout = "short" /\ endpointTimeout = "long"
      /\ hookAction = "loosened" /\ sseEventCap = "long")
=============================================================================
