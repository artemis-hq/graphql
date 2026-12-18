----------------------- MODULE SseTimeoutBudgetAsIs --------------------------
\* As-is model of HTTP-to-SSE subscription timeout budget propagation in
\* `crates/artemis-axum/src/service.rs`, `crates/artemis-server/src/server.rs`,
\* and `crates/artemis-core/src/subscription.rs` BEFORE fixing implicit state
\* machine #11.
\*
\* Ground rule: models the code as written today, copying every guard and
\* missing clamp verbatim with `file:line` citations:
\*
\* 1. `GraphQL::prepare_request` (`service.rs:484-488`):
\*    Computes `budget` from `config.timeout.or_else(|| config.server.timeout())`.
\* 2. `apply_request_budget` (`service.rs:856-867`):
\*    Clamps `request.deadline` against `budget.deadline`, AND clamps
\*    `request.timeout` ONLY when `config_timeout` (`GraphQLConfig::timeout`)
\*    is `Some` — NOT when `config_timeout` is `None` and the budget came from
\*    `Server::timeout()`.
\* 3. `apply_context_start` (`service.rs:888`) and `finish_context`
\*    (`service.rs:1029`):
\*    Both pass `config.timeout` (not `effective_timeout`) to
\*    `apply_request_budget`.
\* 4. `Server::execution_request_with` (`artemis-server/src/server.rs:630-631`):
\*    `exec.timeout = request.timeout.or(self.inner.timeout)`
\*    `exec.deadline = request.deadline`
\* 5. `subscribe_timed` / `subscribe_inner` / `subscribe_instrumented`
\*    (`artemis-core/src/subscription.rs:1440, 1595-1597, 1629, 1925, 1989`):
\*    Uses `resolve_timeout(exec.deadline, exec.timeout)` for subscription
\*    setup, captures `event_timeout = exec.timeout`, then strips setup
\*    `Cancellation` / `deadline` so live subscription events run with
\*    `resolve_timeout(None, event_timeout)` (`subscription.rs:1106`).
\*
\* Expected violation on as-is code:
\* - `HookNeverLoosensServerTimeoutForSseEvents`:
\*   When `serverTimeout = "short"`, `configTimeout = "none"`, and a sync or
\*   async context hook calls `req.timeout(long)`, single queries and SSE
\*   subscription setup stay bounded by `reqDeadline = "budget"`, BUT live SSE
\*   subscription events strip `deadline` and run with
\*   `event_timeout = exec.timeout = "long"` — silently loosening
\*   `Server::timeout` from `"short"` to `"long"`.
EXTENDS Naturals

Timeouts == {"none", "short", "long"}
HookKinds == {"none", "sync", "async"}
Deliveries == {"single", "multipart", "sseQuery", "sseSubscription"}

VARIABLES
    serverTimeout,    \* Server::timeout(): none | short | long
    configTimeout,    \* GraphQLConfig::timeout (service.rs:61): none | short | long
    hookKind,         \* GraphQLConfig::context (service.rs:62): none | sync | async
    delivery,         \* negotiated Delivery x op kind
    stage,            \* prepared | awaitingHook | executing | streamingEvents | done
    budget,           \* none | fresh | partial | expired
    reqDeadline,      \* request.deadline: none | budget | stricter
    reqTimeout,       \* request.timeout: none | short | long | stricter
    hookAction,       \* unset | none | kept | replaced | tightened | loosened | rejected | timedOut
    setupCap,         \* none | budget | stricter
    eventCap,         \* none | short | long | stricter (live SSE subscription event_timeout)
    executed,         \* whether server.execute / execute_incremental / subscribe ran
    setupTimedOut,    \* whether execution / subscription setup timed out
    eventTimedOut     \* whether a live SSE subscription event timed out

vars == <<serverTimeout, configTimeout, hookKind, delivery, stage, budget,
          reqDeadline, reqTimeout, hookAction, setupCap, eventCap, executed,
          setupTimedOut, eventTimedOut>>

\* Effective configured timeout (`service.rs:484-487`, `service.rs:917`).
EffectiveConfigured ==
    IF configTimeout /= "none" THEN configTimeout ELSE serverTimeout

HasBudget == EffectiveConfigured /= "none"

TypeOK ==
    /\ serverTimeout \in Timeouts
    /\ configTimeout \in Timeouts
    /\ hookKind \in HookKinds
    /\ delivery \in Deliveries
    /\ stage \in {"prepared", "awaitingHook", "executing", "streamingEvents", "done"}
    /\ budget \in {"none", "fresh", "partial", "expired"}
    /\ reqDeadline \in {"none", "budget", "stricter"}
    /\ reqTimeout \in {"none", "short", "long", "stricter"}
    /\ hookAction \in {"unset", "none", "kept", "replaced", "tightened", "loosened", "rejected", "timedOut"}
    /\ setupCap \in {"none", "budget", "stricter"}
    /\ eventCap \in {"none", "short", "long", "stricter"}
    /\ executed \in BOOLEAN
    /\ setupTimedOut \in BOOLEAN
    /\ eventTimedOut \in BOOLEAN

\* `GraphQL::prepare_request` (`service.rs:484-488`) + decoded request ready
\* for `apply_context_start` (`service.rs:870`).
Init ==
    /\ serverTimeout \in Timeouts
    /\ configTimeout \in Timeouts
    /\ hookKind \in HookKinds
    /\ delivery \in Deliveries
    /\ stage = "prepared"
    /\ budget \in (IF HasBudget THEN {"fresh", "partial", "expired"} ELSE {"none"})
    /\ reqDeadline = "none"
    /\ reqTimeout = "none"
    /\ hookAction = "unset"
    /\ setupCap = "none"
    /\ eventCap = "none"
    /\ executed = FALSE
    /\ setupTimedOut = FALSE
    /\ eventTimedOut = FALSE

\* `apply_request_budget` AS-IS (`service.rs:856-867`):
\* Clamps `request.deadline` when `budget` is `Some`,
\* clamps `request.timeout` ONLY when `config_timeout` is `Some`!
NarrowDeadlineAsIs(d) ==
    IF ~HasBudget THEN d
    ELSE IF d = "stricter" THEN "stricter"
    ELSE "budget"

NarrowTimeoutAsIs(t) ==
    IF ~HasBudget THEN t
    ELSE IF configTimeout = "none" THEN t  \* BUG (`service.rs:863`): skips clamp when config_timeout is None!
    ELSE IF t = "stricter" THEN "stricter"
    ELSE IF t = "short" /\ configTimeout = "long" THEN "short"
    ELSE configTimeout

\* `apply_context_start` (`service.rs:888`) calls `apply_request_budget(..., config.timeout)`.
PreHookDeadline == NarrowDeadlineAsIs("none")
PreHookTimeout  == NarrowTimeoutAsIs("none")

\* No context hook (`service.rs:890-900`).
ContextNone ==
    /\ stage = "prepared"
    /\ hookKind = "none"
    /\ reqDeadline' = PreHookDeadline
    /\ reqTimeout' = PreHookTimeout
    /\ hookAction' = "none"
    /\ stage' = "executing"
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery, budget,
                   setupCap, eventCap, executed, setupTimedOut, eventTimedOut>>

\* Synchronous context hook (`service.rs:901-914` -> `finish_context` `service.rs:1029`).
ContextSync ==
    /\ stage = "prepared"
    /\ hookKind = "sync"
    /\ \E act \in {"kept", "replaced", "tightened", "loosened", "rejected"} :
         /\ (act = "loosened" => HasBudget)
         /\ hookAction' = act
         /\ IF act = "rejected" THEN
                /\ stage' = "done"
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
                /\ reqDeadline' = NarrowDeadlineAsIs(rawD)
                /\ reqTimeout'  = NarrowTimeoutAsIs(rawT)
                /\ stage' = "executing"
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery, budget,
                   setupCap, eventCap, executed, setupTimedOut, eventTimedOut>>

\* Async context hook start (`service.rs:915-948`).
ContextAsyncStart ==
    /\ stage = "prepared"
    /\ hookKind = "async"
    /\ IF budget = "expired" THEN
           /\ hookAction' = "timedOut"
           /\ stage' = "done"
           /\ UNCHANGED <<reqDeadline, reqTimeout>>
       ELSE
           /\ reqDeadline' = PreHookDeadline
           /\ reqTimeout'  = PreHookTimeout
           /\ stage' = "awaitingHook"
           /\ UNCHANGED <<hookAction>>
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery, budget,
                   setupCap, eventCap, executed, setupTimedOut, eventTimedOut>>

\* Async context hook finish (`service.rs:643-654`, `1016-1048`).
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
         /\ IF act \in {"timedOut", "rejected"} THEN
                /\ stage' = "done"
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
                /\ reqDeadline' = NarrowDeadlineAsIs(rawD)
                /\ reqTimeout'  = NarrowTimeoutAsIs(rawT)
                /\ stage' = "executing"
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery,
                   setupCap, eventCap, executed, setupTimedOut, eventTimedOut>>

\* `Server::execution_request_with` (`artemis-server/src/server.rs:630-631`):
\*   `exec.timeout = request.timeout.or(self.inner.timeout)`
\*   `exec.deadline = request.deadline`
ExecTimeout ==
    IF reqTimeout /= "none" THEN reqTimeout ELSE serverTimeout

\* Setup cap from `resolve_timeout(exec.deadline, exec.timeout)`:
\* Whenever `reqDeadline = "budget"`, `min(budget.deadline, now + execTimeout)`
\* stays bounded by `"budget"` (or `"stricter"` if `reqTimeout` is stricter).
ComputeSetupCap ==
    IF reqDeadline = "stricter" \/ reqTimeout = "stricter" THEN "stricter"
    ELSE IF reqDeadline = "budget" THEN
        IF ExecTimeout = "short" /\ EffectiveConfigured = "long" THEN "stricter"
        ELSE "budget"
    ELSE IF ExecTimeout /= "none" THEN "stricter"
    ELSE "none"

\* Execution (`service.rs:660-688`, `subscription.rs:1419-1457, 1594-1597, 1629`).
Execute ==
    /\ stage = "executing"
    /\ LET sCap == ComputeSetupCap
           canTimeout == sCap /= "none"
           mustTimeout == (budget = "expired" /\ sCap \in {"budget", "stricter"})
       IN
       /\ setupCap' = sCap
       /\ executed' = TRUE
       /\ \E to \in BOOLEAN :
            /\ (~canTimeout => ~to)
            /\ (mustTimeout => to)
            /\ setupTimedOut' = to
            /\ IF delivery = "sseSubscription" /\ ~to THEN
                   \* Subscription setup succeeded: `artemis-core` strips setup
                   \* `Cancellation`/`deadline` (`subscription.rs:1597, 1925`)
                   \* and retains `event_timeout = exec.timeout` (`subscription.rs:1440`).
                   /\ eventCap' = ExecTimeout
                   /\ stage' = "streamingEvents"
               ELSE
                   /\ eventCap' = "none"
                   /\ stage' = "done"
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery, budget,
                   reqDeadline, reqTimeout, hookAction, eventTimedOut>>

\* Live SSE subscription event execution (`subscription.rs:1101-1135`):
\* Each event gets a fresh `resolve_timeout(None, event_timeout)` budget.
RunSubscriptionEvent ==
    /\ stage = "streamingEvents"
    /\ \E evTo \in (IF eventCap = "none" THEN {FALSE} ELSE {FALSE, TRUE}) :
         /\ eventTimedOut' = evTo
         /\ stage' = "done"
    /\ UNCHANGED <<serverTimeout, configTimeout, hookKind, delivery, budget,
                   reqDeadline, reqTimeout, hookAction, setupCap, eventCap,
                   executed, setupTimedOut>>

Steps ==
    ContextNone \/ ContextSync \/ ContextAsyncStart \/ ContextAsyncFinish
    \/ Execute \/ RunSubscriptionEvent

Terminated == stage = "done" /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars /\ WF_vars(Steps)

-----------------------------------------------------------------------------
\* Invariants

Done == stage = "done"

\* Setup / single-request cap is bounded by configured budget even as-is
\* because `reqDeadline` was clamped.
SetupBoundedByConfiguredBudget ==
    (executed /\ HasBudget) => setupCap \in {"budget", "stricter"}

\* Core intended rule (`service.rs:277-279`):
\* A context hook may tighten the timeout, never drop or loosen the active
\* endpoint or server timeout — including for live SSE subscription events
\* after setup `deadline` is stripped!
HookNeverLoosensServerTimeoutForSseEvents ==
    (executed /\ delivery = "sseSubscription" /\ ~setupTimedOut /\ HasBudget) =>
        /\ (EffectiveConfigured = "short" => eventCap \in {"short", "stricter"})
        /\ (EffectiveConfigured = "long"  => eventCap \in {"short", "long", "stricter"})

\* Hook tightening must still propagate to live SSE subscription events.
HookTightenHonoredForSseEvents ==
    (executed /\ delivery = "sseSubscription" /\ ~setupTimedOut /\ hookAction = "tightened")
        => eventCap = "stricter"

Finishes == <>Done

-----------------------------------------------------------------------------
\* Probes (must all be REACHABLE)

ProbeSseSubEventServerTimeout ==
    ~(Done /\ delivery = "sseSubscription" /\ ~setupTimedOut
      /\ serverTimeout = "short" /\ configTimeout = "none" /\ eventCap = "short" /\ eventTimedOut)

ProbeSseSubEventEndpointTimeout ==
    ~(Done /\ delivery = "sseSubscription" /\ ~setupTimedOut
      /\ serverTimeout = "none" /\ configTimeout = "short" /\ eventCap = "short" /\ eventTimedOut)

ProbeSseSubEventHookTightened ==
    ~(Done /\ delivery = "sseSubscription" /\ ~setupTimedOut
      /\ serverTimeout = "long" /\ configTimeout = "none" /\ hookAction = "tightened"
      /\ eventCap = "stricter" /\ eventTimedOut)

ProbeSseSubEventHookReplacedKeepsServerTimeout ==
    ~(Done /\ delivery = "sseSubscription" /\ ~setupTimedOut
      /\ serverTimeout = "short" /\ configTimeout = "none" /\ hookAction = "replaced"
      /\ eventCap = "short")

ProbeSseQuerySetupTimedOut ==
    ~(Done /\ delivery = "sseQuery" /\ setupTimedOut)

ProbeSingleHookLoosenedCappedByDeadline ==
    ~(Done /\ delivery = "single" /\ serverTimeout = "short" /\ configTimeout = "none"
      /\ hookAction = "loosened" /\ setupCap = "budget")
=============================================================================
