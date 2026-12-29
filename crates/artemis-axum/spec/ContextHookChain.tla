--------------------------- MODULE ContextHookChain ---------------------------
\* Model of Composable GraphQL Context & Response Hook Chains in
\* `crates/artemis-axum/src/service.rs`:
\*   - `ContextHooks::{None, Owned, Borrowed, BorrowedThenOwned}` + `register`
\*   - `ResponseHooks::{None, One, Many}` + `register` + `run`
\*   - `ContextAsyncFuture::{Untimed, Timed, Done}` (moves to `Done` before
\*     polling via `std::mem::replace`, dropping completed/unwound inner futures
\*     immediately so they can never be re-polled)
\*   - `ContextChainFuture` / `ChainState::{PollingBorrowed, PollingLast, Done}`
\*     and `ChainTimer::{None, Unarmed, Armed}` (`narrow`, `poll_before_inner`,
\*     `arm_on_pending`)
\*   - `advance_sync_borrowed`, `normalize_mid_chain_request`,
\*     `resolve_step_budget`, `finish_async_context_step`,
\*     `finish_async_chain_step`, `finish_enforced_hook`, `run_borrowed_start`,
\*     `apply_context_hooks_start`, `finish_context`, and `finish_executed`.
\*
\* Complements `HttpRequest.tla` and `RequestTimeout.tla` by zooming into:
\*   1. Registration state machines for `ContextHooks` and `ResponseHooks`
\*      (replace vs append, borrowed-before-owned execution order).
\*   2. Sync-to-async handoff and multi-hook async chain polling with mid-chain
\*      clamping of `MethodKind::Safe` and endpoint `TimeoutBudget` so a hook
\*      replacing `Request` never exposes loosened restrictions to later hooks.
\*   3. Mid-chain tightened or already-expired `request.deadline`/`request.timeout`
\*      propagation into subsequent async hooks (`resolve_step_budget` +
\*      `ChainTimer`), short-circuiting before invoking an async hook when
\*      already expired, and never resetting an active outer endpoint timer.
\*      A deadline once enforced on an async hook bounds the rest of the chain
\*      and the execution, even if a later hook replaces the `Request`
\*      (`finish_enforced_hook`).
\*   4. `ContextAsyncFuture` terminal `Done` state across completion, timeout,
\*      drop, and inner-future panic/unwind, plus hostile re-poll rejection.
\*   5. `ResponseHooks::run` running in registration order iff execution
\*      produced a single HTTP response (never on hook reject, context timeout,
\*      drop/cancel, panic, or streaming response).
EXTENDS Naturals, Sequences

CONSTANTS MaxBorrowed, MaxResp, MaxRegSteps

HookKinds == {"sync", "async"}
CtxShapes == {"None", "Owned", "Borrowed", "BorrowedThenOwned"}
RespShapes == {"None", "One", "Many"}
Methods == {"safe", "post"}
Budgets == {"none", "long", "expired"}
Deliveries == {"single", "stream"}
Deadlines == {"none", "endpoint", "tighter", "expired"}
AllowedOps == {"all", "safeOnly"}

VARIABLES
    \* Registration state (`ContextHooks`, `ResponseHooks`)
    ctxShape,               \* None | Owned | Borrowed | BorrowedThenOwned
    borrowedKinds,          \* Seq(HookKinds), len <= MaxBorrowed
    ownedKind,              \* "none" | "sync" | "async"
    respShape,              \* None | One | Many
    respCount,              \* 0..MaxResp
    regSteps,               \* model-only bound on registration actions
    \* Per-request environment (chosen at StartRequest)
    method,                 \* "unset" | "safe" | "post"
    endpointBudget,         \* "unset" | "none" | "long" | "expired"
    delivery,               \* "unset" | "single" | "stream"
    \* Runtime execution state
    phase,                  \* "configuring" | "syncStep" | "asyncRunning" | "executing" | "done"
    asyncFutState,          \* "none" | "untimed" | "timed" | "done"
    chainState,             \* "none" | "pollingBorrowed" | "pollingLast" | "done"
    outerTimer,             \* "none" | "endpoint" | "tighter"
    chainTimer,             \* "none" | "unarmed" | "armed"  (ChainTimer for mid-chain tightening)
    nextIdx,                \* 0..(MaxBorrowed + 1): index into [borrowed..., owned?]
    reqDeadline,            \* Deadlines: current request's clamped deadline/timeout state
    reqAllowed,             \* AllowedOps: current request's clamped allowed_operations
    shortCircuited,         \* TRUE once rejected, timedOut, dropped, or panicked
    postShortRun,           \* TRUE if any hook started after shortCircuited
    innerConsumed,          \* TRUE once ContextAsyncFuture's inner future resolved/timedOut/dropped/unwound
    repollHandledCleanly,   \* TRUE once a hostile re-poll hit ContextAsyncFuture::Done cleanly
    repollViolation,        \* TRUE if a hostile re-poll touched a consumed inner future
    midChainLoosened,       \* TRUE if Hook 2+ observed loosened endpoint budget or safe-method ops
    hookRanCount,           \* number of hooks actually invoked
    ownedRanBeforeBorrowed, \* TRUE if owned hook ran before all borrowed hooks finished
    execAllowed,            \* "unset" | AllowedOps
    execCap,                \* "unset" | Deadlines
    onResponseRan,          \* 0..MaxResp
    httpOutcome             \* "none" | "executedSingle" | "executedStream" | "hookRejected"
                            \* | "contextTimeout" | "cancelled" | "panicked"

vars == <<ctxShape, borrowedKinds, ownedKind, respShape, respCount, regSteps,
          method, endpointBudget, delivery, phase, asyncFutState, chainState,
          outerTimer, chainTimer, nextIdx, reqDeadline, reqAllowed,
          shortCircuited, postShortRun, innerConsumed, repollHandledCleanly,
          repollViolation, midChainLoosened, hookRanCount,
          ownedRanBeforeBorrowed, execAllowed, execCap, onResponseRan,
          httpOutcome>>

TotalHooks == Len(borrowedKinds) + IF ownedKind = "none" THEN 0 ELSE 1

HookKindAt(idx) ==
    IF idx < Len(borrowedKinds) THEN borrowedKinds[idx + 1]
    ELSE ownedKind

IsOwnedIdx(idx) == idx = Len(borrowedKinds) /\ ownedKind /= "none"

\* Effective timer guarding the currently polling async hook.
EnforcedTimer ==
    IF outerTimer = "tighter" \/ chainTimer \in {"unarmed", "armed"} THEN "tighter"
    ELSE outerTimer

TypeOK ==
    /\ ctxShape \in CtxShapes
    /\ Len(borrowedKinds) <= MaxBorrowed
    /\ \A i \in 1..Len(borrowedKinds) : borrowedKinds[i] \in HookKinds
    /\ ownedKind \in {"none"} \cup HookKinds
    /\ respShape \in RespShapes
    /\ respCount \in 0..MaxResp
    /\ regSteps \in 0..MaxRegSteps
    /\ method \in {"unset"} \cup Methods
    /\ endpointBudget \in {"unset"} \cup Budgets
    /\ delivery \in {"unset"} \cup Deliveries
    /\ phase \in {"configuring", "syncStep", "asyncRunning", "executing", "done"}
    /\ asyncFutState \in {"none", "untimed", "timed", "done"}
    /\ chainState \in {"none", "pollingBorrowed", "pollingLast", "done"}
    /\ outerTimer \in {"none", "endpoint", "tighter"}
    /\ chainTimer \in {"none", "unarmed", "armed"}
    /\ nextIdx \in 0..(MaxBorrowed + 1)
    /\ reqDeadline \in Deadlines
    /\ reqAllowed \in AllowedOps
    /\ shortCircuited \in BOOLEAN
    /\ postShortRun \in BOOLEAN
    /\ innerConsumed \in BOOLEAN
    /\ repollHandledCleanly \in BOOLEAN
    /\ repollViolation \in BOOLEAN
    /\ midChainLoosened \in BOOLEAN
    /\ hookRanCount \in 0..(MaxBorrowed + 1)
    /\ ownedRanBeforeBorrowed \in BOOLEAN
    /\ execAllowed \in {"unset"} \cup AllowedOps
    /\ execCap \in {"unset"} \cup Deadlines
    /\ onResponseRan \in 0..MaxResp
    /\ httpOutcome \in {"none", "executedSingle", "executedStream", "hookRejected",
                        "contextTimeout", "cancelled", "panicked"}

Init ==
    /\ ctxShape = "None"
    /\ borrowedKinds = <<>>
    /\ ownedKind = "none"
    /\ respShape = "None"
    /\ respCount = 0
    /\ regSteps = 0
    /\ method = "unset"
    /\ endpointBudget = "unset"
    /\ delivery = "unset"
    /\ phase = "configuring"
    /\ asyncFutState = "none"
    /\ chainState = "none"
    /\ outerTimer = "none"
    /\ chainTimer = "none"
    /\ nextIdx = 0
    /\ reqDeadline = "none"
    /\ reqAllowed = "all"
    /\ shortCircuited = FALSE
    /\ postShortRun = FALSE
    /\ innerConsumed = FALSE
    /\ repollHandledCleanly = FALSE
    /\ repollViolation = FALSE
    /\ midChainLoosened = FALSE
    /\ hookRanCount = 0
    /\ ownedRanBeforeBorrowed = FALSE
    /\ execAllowed = "unset"
    /\ execCap = "unset"
    /\ onResponseRan = 0
    /\ httpOutcome = "none"

-----------------------------------------------------------------------------
\* Phase 1: Registration (`ContextHooks::register` & `ResponseHooks::register`)

RegisterReplaceOwned ==
    /\ phase = "configuring"
    /\ regSteps < MaxRegSteps
    /\ \E k \in HookKinds :
         /\ ctxShape' = "Owned"
         /\ borrowedKinds' = <<>>
         /\ ownedKind' = k
         /\ regSteps' = regSteps + 1
    /\ UNCHANGED <<respShape, respCount, method, endpointBudget, delivery,
                   phase, asyncFutState, chainState, outerTimer, chainTimer,
                   nextIdx, reqDeadline, reqAllowed, shortCircuited,
                   postShortRun, innerConsumed, repollHandledCleanly,
                   repollViolation, midChainLoosened, hookRanCount,
                   ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

RegisterAppendBorrowed ==
    /\ phase = "configuring"
    /\ regSteps < MaxRegSteps
    /\ Len(borrowedKinds) < MaxBorrowed
    /\ \E k \in HookKinds :
         /\ ctxShape' = IF ownedKind = "none" THEN "Borrowed" ELSE "BorrowedThenOwned"
         /\ borrowedKinds' = Append(borrowedKinds, k)
         /\ regSteps' = regSteps + 1
    /\ UNCHANGED <<ownedKind, respShape, respCount, method, endpointBudget,
                   delivery, phase, asyncFutState, chainState, outerTimer,
                   chainTimer, nextIdx, reqDeadline, reqAllowed,
                   shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

RegisterReplaceResp ==
    /\ phase = "configuring"
    /\ regSteps < MaxRegSteps
    /\ respShape' = "One"
    /\ respCount' = 1
    /\ regSteps' = regSteps + 1
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, method, endpointBudget,
                   delivery, phase, asyncFutState, chainState, outerTimer,
                   chainTimer, nextIdx, reqDeadline, reqAllowed,
                   shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

RegisterAppendResp ==
    /\ phase = "configuring"
    /\ regSteps < MaxRegSteps
    /\ respCount < MaxResp
    /\ respShape' = IF respCount = 0 THEN "One" ELSE "Many"
    /\ respCount' = respCount + 1
    /\ regSteps' = regSteps + 1
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, method, endpointBudget,
                   delivery, phase, asyncFutState, chainState, outerTimer,
                   chainTimer, nextIdx, reqDeadline, reqAllowed,
                   shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

-----------------------------------------------------------------------------
\* Helpers matching `normalize_mid_chain_request`, `resolve_step_budget`,
\* and `ChainTimer::narrow` (`src/service.rs`).

ClampDeadline(epBudget, d) ==
    IF epBudget = "none" THEN d
    ELSE IF epBudget = "expired" THEN "expired"
    ELSE IF d \in {"tighter", "expired"} THEN d
    ELSE "endpoint"

ClampAllowed(m, a) ==
    IF m = "safe" THEN "safeOnly" ELSE a

\* Possible results of `ChainTimer::narrow(current, outerTimer, stepDeadline)`.
\* "tighter" abstracts every deadline stricter than the endpoint's, so against
\* an already tighter outer or chain timer both outcomes are possible: keep the
\* current timer (not stricter), or restart it unarmed (stricter still).
NarrowChainTimer(cur, outer, stepD) ==
    IF stepD /= "tighter" THEN {cur}
    ELSE IF outer /= "tighter" /\ cur = "none" THEN {"unarmed"}
    ELSE {cur, "unarmed"}

\* Clamp to the deadline enforced on the async hook(s) run so far
\* (`enforced` in `advance_after_borrowed_ok`, `finish_enforced_hook`).
ClampEnforced(d) ==
    IF EnforcedTimer = "tighter" /\ d \notin {"tighter", "expired"} THEN "tighter"
    ELSE d

\* Whether the enforced deadline (if any) may pass during a poll of the chain.
MayExpire == IF EnforcedTimer = "none" THEN {FALSE} ELSE BOOLEAN

HookEffects == {"keep", "tighten", "expire", "replace", "reject"}

ApplyRawDeadline(cur, eff) ==
    CASE eff = "keep"    -> cur
      [] eff = "tighten" -> IF cur = "expired" THEN "expired" ELSE "tighter"
      [] eff = "expire"  -> "expired"
      [] eff = "replace" -> "none"
      [] OTHER           -> cur

ApplyRawAllowed(cur, eff) ==
    IF eff = "replace" THEN "all" ELSE cur

\* Start handling a decoded request (`apply_context_start` / `apply_context_hooks_start`).
StartRequest ==
    /\ phase = "configuring"
    /\ \E m \in Methods, b \in Budgets, del \in Deliveries :
         /\ method' = m
         /\ endpointBudget' = b
         /\ delivery' = del
         /\ reqAllowed' = ClampAllowed(m, "all")
         /\ reqDeadline' = ClampDeadline(b, "none")
         /\ nextIdx' = 0
         /\ IF ctxShape = "None" THEN
                /\ phase' = "executing"
                /\ execAllowed' = ClampAllowed(m, "all")
                /\ execCap' = ClampDeadline(b, "none")
            ELSE
                /\ phase' = "syncStep"
                /\ UNCHANGED <<execAllowed, execCap>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, asyncFutState, chainState, outerTimer, chainTimer,
                   shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, onResponseRan,
                   httpOutcome>>

-----------------------------------------------------------------------------
\* Phase 2: Synchronous prefix (`advance_sync_borrowed`, `normalize_mid_chain_request`)

RunSyncHookPreChain ==
    /\ phase = "syncStep"
    /\ asyncFutState = "none"
    /\ nextIdx < TotalHooks
    /\ HookKindAt(nextIdx) = "sync"
    /\ \E eff \in HookEffects :
         /\ hookRanCount' = hookRanCount + 1
         /\ postShortRun' = (postShortRun \/ shortCircuited)
         /\ ownedRanBeforeBorrowed' =
                (ownedRanBeforeBorrowed \/ (IsOwnedIdx(nextIdx) /\ hookRanCount < Len(borrowedKinds)))
         /\ midChainLoosened' =
                (midChainLoosened
                 \/ (method = "safe" /\ reqAllowed /= "safeOnly")
                 \/ (endpointBudget /= "none" /\ reqDeadline = "none"))
         /\ IF eff = "reject" THEN
                /\ shortCircuited' = TRUE
                /\ phase' = "done"
                /\ httpOutcome' = "hookRejected"
                /\ UNCHANGED <<nextIdx, reqDeadline, reqAllowed, execAllowed, execCap>>
            ELSE
                \* `normalize_mid_chain_request` re-clamps immediately after every sync hook.
                LET clampedD == ClampDeadline(endpointBudget, ApplyRawDeadline(reqDeadline, eff))
                    clampedA == ClampAllowed(method, ApplyRawAllowed(reqAllowed, eff))
                    idx2     == nextIdx + 1
                IN
                /\ reqDeadline' = clampedD
                /\ reqAllowed' = clampedA
                /\ nextIdx' = idx2
                /\ IF idx2 = TotalHooks THEN
                       /\ phase' = "executing"
                       /\ execAllowed' = clampedA
                       /\ execCap' = clampedD
                       /\ UNCHANGED <<shortCircuited, httpOutcome>>
                   ELSE
                       /\ UNCHANGED <<phase, execAllowed, execCap, shortCircuited, httpOutcome>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, asyncFutState,
                   chainState, outerTimer, chainTimer, innerConsumed,
                   repollHandledCleanly, repollViolation, onResponseRan>>

\* Reach first async hook from `syncStep`:
\* `finish_async_context_step` / `finish_async_chain_step` using `resolve_step_budget`.
StartFirstAsyncHookPreChain ==
    /\ phase = "syncStep"
    /\ asyncFutState = "none"
    /\ nextIdx < TotalHooks
    /\ HookKindAt(nextIdx) = "async"
    /\ LET stepD   == ClampDeadline(endpointBudget, reqDeadline)
           hasMore == (nextIdx + 1) < TotalHooks
       IN
       IF stepD = "expired" THEN
           \* `rem.is_expired()` from endpoint OR tightened sync hook:
           \* short-circuits BEFORE invoking the async hook!
           /\ shortCircuited' = TRUE
           /\ phase' = "done"
           /\ httpOutcome' = "contextTimeout"
           /\ UNCHANGED <<asyncFutState, chainState, outerTimer, chainTimer,
                          hookRanCount, postShortRun, midChainLoosened,
                          ownedRanBeforeBorrowed>>
       ELSE
           /\ hookRanCount' = hookRanCount + 1
           /\ postShortRun' = (postShortRun \/ shortCircuited)
           /\ ownedRanBeforeBorrowed' =
                  (ownedRanBeforeBorrowed \/ (IsOwnedIdx(nextIdx) /\ hookRanCount < Len(borrowedKinds)))
           /\ midChainLoosened' =
                  (midChainLoosened
                   \/ (method = "safe" /\ reqAllowed /= "safeOnly")
                   \/ (endpointBudget /= "none" /\ reqDeadline = "none"))
           /\ outerTimer' = stepD
           /\ chainTimer' = "none"
           /\ asyncFutState' = IF stepD /= "none" \/ hasMore THEN "timed" ELSE "untimed"
           /\ chainState' = IF hasMore THEN "pollingBorrowed" ELSE "none"
           /\ phase' = "asyncRunning"
           /\ UNCHANGED <<shortCircuited, httpOutcome>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, nextIdx,
                   reqDeadline, reqAllowed, innerConsumed,
                   repollHandledCleanly, repollViolation, execAllowed,
                   execCap, onResponseRan>>

-----------------------------------------------------------------------------
\* Phase 3: Polling `ContextAsyncFuture` / `ContextChainFuture`

\* Inner hook returns `Poll::Pending` and `ChainTimer::arm_on_pending` arms
\* a lazy sleep for a mid-chain tightened deadline.
ArmChainTimerOnPending ==
    /\ phase = "asyncRunning"
    /\ ~innerConsumed
    /\ chainTimer = "unarmed"
    /\ chainTimer' = "armed"
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, phase,
                   asyncFutState, chainState, outerTimer, nextIdx, reqDeadline,
                   reqAllowed, shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

\* Current in-flight async hook resolves `Poll::Ready(Ok | Err)`. `late`: the
\* enforced deadline passed during that poll (the hook did not yield).
AsyncHookResolve ==
    /\ phase = "asyncRunning"
    /\ ~innerConsumed
    /\ \E eff \in HookEffects, late \in MayExpire :
         IF eff = "reject" THEN
             \* `ContextAsyncFuture` moves to `Done`, dropping inner future immediately.
             /\ innerConsumed' = TRUE
             /\ asyncFutState' = "done"
             /\ chainState' = IF chainState /= "none" THEN "done" ELSE "none"
             /\ chainTimer' = "none"
             /\ shortCircuited' = TRUE
             /\ phase' = "done"
             /\ httpOutcome' = "hookRejected"
             /\ UNCHANGED <<nextIdx, reqDeadline, reqAllowed, hookRanCount,
                            postShortRun, midChainLoosened,
                            ownedRanBeforeBorrowed, execAllowed, execCap>>
         ELSE
             LET clampedD == ClampEnforced(ClampDeadline(endpointBudget, ApplyRawDeadline(reqDeadline, eff)))
                 clampedA == ClampAllowed(method, ApplyRawAllowed(reqAllowed, eff))
                 idx2     == nextIdx + 1
             IN
             /\ reqDeadline' = clampedD
             /\ reqAllowed' = clampedA
             /\ nextIdx' = idx2
             /\ IF idx2 = TotalHooks THEN
                    \* Chain finished: `ContextAsyncFuture` enters `Done`, `finish_context` runs.
                    /\ innerConsumed' = TRUE
                    /\ asyncFutState' = "done"
                    /\ chainState' = IF chainState /= "none" THEN "done" ELSE "none"
                    /\ chainTimer' = "none"
                    /\ phase' = "executing"
                    /\ execAllowed' = clampedA
                    /\ execCap' = clampedD
                    /\ UNCHANGED <<shortCircuited, hookRanCount, postShortRun,
                                   midChainLoosened, ownedRanBeforeBorrowed,
                                   httpOutcome>>
                ELSE IF HookKindAt(idx2) = "sync" THEN
                    /\ phase' = "syncStep"
                    /\ UNCHANGED <<innerConsumed, asyncFutState, chainState,
                                   chainTimer, shortCircuited, hookRanCount,
                                   postShortRun, midChainLoosened,
                                   ownedRanBeforeBorrowed, execAllowed,
                                   execCap, httpOutcome>>
                ELSE
                    \* Next hook is async inside `ContextChainFuture::poll`:
                    \* checks `step_budget.is_expired()` BEFORE invoking hook,
                    \* and narrows `chainTimer` for tightened deadlines!
                    IF clampedD = "expired" \/ late THEN
                        /\ innerConsumed' = TRUE
                        /\ asyncFutState' = "done"
                        /\ chainState' = "done"
                        /\ chainTimer' = "none"
                        /\ shortCircuited' = TRUE
                        /\ phase' = "done"
                        /\ httpOutcome' = "contextTimeout"
                        /\ UNCHANGED <<hookRanCount, postShortRun,
                                       midChainLoosened, ownedRanBeforeBorrowed,
                                       execAllowed, execCap>>
                    ELSE
                        LET hasMore == (idx2 + 1) < TotalHooks IN
                        /\ hookRanCount' = hookRanCount + 1
                        /\ postShortRun' = (postShortRun \/ shortCircuited)
                        /\ ownedRanBeforeBorrowed' =
                               (ownedRanBeforeBorrowed \/ (IsOwnedIdx(idx2) /\ hookRanCount < Len(borrowedKinds)))
                        /\ midChainLoosened' =
                               (midChainLoosened
                                \/ (method = "safe" /\ clampedA /= "safeOnly")
                                \/ (endpointBudget /= "none" /\ clampedD = "none"))
                        /\ chainTimer' \in NarrowChainTimer(chainTimer, outerTimer, clampedD)
                        /\ chainState' = IF hasMore THEN "pollingBorrowed" ELSE "pollingLast"
                        /\ UNCHANGED <<phase, innerConsumed, asyncFutState,
                                       shortCircuited, execAllowed, execCap,
                                       httpOutcome>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   repollHandledCleanly, repollViolation, onResponseRan>>

\* Sync hook running AFTER an async hook (inside `ContextChainFuture::poll` -> `advance_sync_borrowed`).
RunSyncHookInChain ==
    /\ phase = "syncStep"
    /\ asyncFutState \in {"untimed", "timed"}
    /\ nextIdx < TotalHooks
    /\ HookKindAt(nextIdx) = "sync"
    /\ \E eff \in HookEffects :
         /\ hookRanCount' = hookRanCount + 1
         /\ postShortRun' = (postShortRun \/ shortCircuited)
         /\ ownedRanBeforeBorrowed' =
                (ownedRanBeforeBorrowed \/ (IsOwnedIdx(nextIdx) /\ hookRanCount < Len(borrowedKinds)))
         /\ midChainLoosened' =
                (midChainLoosened
                 \/ (method = "safe" /\ reqAllowed /= "safeOnly")
                 \/ (endpointBudget /= "none" /\ reqDeadline = "none"))
         /\ IF eff = "reject" THEN
                /\ shortCircuited' = TRUE
                /\ innerConsumed' = TRUE
                /\ asyncFutState' = "done"
                /\ chainState' = "done"
                /\ chainTimer' = "none"
                /\ phase' = "done"
                /\ httpOutcome' = "hookRejected"
                /\ UNCHANGED <<nextIdx, reqDeadline, reqAllowed, execAllowed, execCap>>
            ELSE
                LET clampedD == ClampEnforced(ClampDeadline(endpointBudget, ApplyRawDeadline(reqDeadline, eff)))
                    clampedA == ClampAllowed(method, ApplyRawAllowed(reqAllowed, eff))
                    idx2     == nextIdx + 1
                IN
                /\ reqDeadline' = clampedD
                /\ reqAllowed' = clampedA
                /\ nextIdx' = idx2
                /\ IF idx2 = TotalHooks THEN
                       /\ innerConsumed' = TRUE
                       /\ asyncFutState' = "done"
                       /\ chainState' = "done"
                       /\ chainTimer' = "none"
                       /\ phase' = "executing"
                       /\ execAllowed' = clampedA
                       /\ execCap' = clampedD
                       /\ UNCHANGED <<shortCircuited, httpOutcome>>
                   ELSE
                       /\ UNCHANGED <<innerConsumed, asyncFutState, chainState,
                                      chainTimer, phase, execAllowed, execCap,
                                      shortCircuited, httpOutcome>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   repollHandledCleanly, repollViolation, onResponseRan>>

\* Resume async hook after a mid-chain sync hook inside `ContextChainFuture::poll`.
\* `late`: the enforced deadline passed while the sync hook(s) ran.
ResumeChainAsyncAfterSync ==
    /\ phase = "syncStep"
    /\ asyncFutState \in {"untimed", "timed"}
    /\ nextIdx < TotalHooks
    /\ HookKindAt(nextIdx) = "async"
    /\ \E late \in MayExpire :
       LET stepD   == ClampDeadline(endpointBudget, reqDeadline)
           hasMore == (nextIdx + 1) < TotalHooks
       IN
       IF stepD = "expired" \/ late THEN
           /\ innerConsumed' = TRUE
           /\ asyncFutState' = "done"
           /\ chainState' = "done"
           /\ chainTimer' = "none"
           /\ shortCircuited' = TRUE
           /\ phase' = "done"
           /\ httpOutcome' = "contextTimeout"
           /\ UNCHANGED <<hookRanCount, postShortRun, midChainLoosened,
                          ownedRanBeforeBorrowed>>
       ELSE
           /\ hookRanCount' = hookRanCount + 1
           /\ postShortRun' = (postShortRun \/ shortCircuited)
           /\ ownedRanBeforeBorrowed' =
                  (ownedRanBeforeBorrowed \/ (IsOwnedIdx(nextIdx) /\ hookRanCount < Len(borrowedKinds)))
           /\ midChainLoosened' =
                  (midChainLoosened
                   \/ (method = "safe" /\ reqAllowed /= "safeOnly")
                   \/ (endpointBudget /= "none" /\ reqDeadline = "none"))
           /\ chainTimer' \in NarrowChainTimer(chainTimer, outerTimer, stepD)
           /\ chainState' = IF hasMore THEN "pollingBorrowed" ELSE "pollingLast"
           /\ phase' = "asyncRunning"
           /\ UNCHANGED <<innerConsumed, asyncFutState, shortCircuited, httpOutcome>>
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   nextIdx, reqDeadline, reqAllowed, repollHandledCleanly,
                   repollViolation, execAllowed, execCap, onResponseRan>>

\* Active outer or inner timer fires while polling an async hook.
AsyncHookTimeout ==
    /\ phase = "asyncRunning"
    /\ ~innerConsumed
    /\ EnforcedTimer /= "none"
    /\ innerConsumed' = TRUE
    /\ asyncFutState' = "done"
    /\ chainState' = IF chainState /= "none" THEN "done" ELSE "none"
    /\ chainTimer' = "none"
    /\ shortCircuited' = TRUE
    /\ phase' = "done"
    /\ httpOutcome' = "contextTimeout"
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   nextIdx, reqDeadline, reqAllowed, postShortRun,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan>>

\* Hostile client disconnect / request future dropped mid-async chain.
AsyncHookDrop ==
    /\ phase = "asyncRunning"
    /\ ~innerConsumed
    /\ innerConsumed' = TRUE
    /\ asyncFutState' = "done"
    /\ chainState' = IF chainState /= "none" THEN "done" ELSE "none"
    /\ chainTimer' = "none"
    /\ shortCircuited' = TRUE
    /\ phase' = "done"
    /\ httpOutcome' = "cancelled"
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   nextIdx, reqDeadline, reqAllowed, postShortRun,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan>>

\* Hostile inner future panics/unwinds during `ContextAsyncFuture::poll`.
\* `std::mem::replace(this, Self::Done)` ran BEFORE polling, so `asyncFutState`
\* is already `"done"` and inner future + timer drop during unwind! The same
\* holds for a sync hook panicking mid-chain (`syncStep` inside the same poll).
AsyncHookPanic ==
    /\ phase \in {"asyncRunning", "syncStep"}
    /\ asyncFutState \in {"untimed", "timed"}
    /\ ~innerConsumed
    /\ innerConsumed' = TRUE
    /\ asyncFutState' = "done"
    /\ chainState' = IF chainState /= "none" THEN "done" ELSE "none"
    /\ chainTimer' = "none"
    /\ shortCircuited' = TRUE
    /\ phase' = "done"
    /\ httpOutcome' = "panicked"
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, outerTimer,
                   nextIdx, reqDeadline, reqAllowed, postShortRun,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan>>

\* Hostile caller re-polls `ContextAsyncFuture` after completion/timeout/drop/unwind.
\* In `Done`, `ContextAsyncFuture::poll` hits `Self::Done => unreachable!(...)`
\* without ever touching the consumed inner future.
HostileRepollAsyncFuture ==
    /\ innerConsumed
    /\ ~repollHandledCleanly
    /\ ~repollViolation
    /\ IF asyncFutState = "done" THEN
           /\ repollHandledCleanly' = TRUE
           /\ UNCHANGED repollViolation
       ELSE
           /\ repollViolation' = TRUE
           /\ UNCHANGED repollHandledCleanly
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, phase,
                   asyncFutState, chainState, outerTimer, chainTimer, nextIdx,
                   reqDeadline, reqAllowed, shortCircuited, postShortRun,
                   innerConsumed, midChainLoosened, hookRanCount,
                   ownedRanBeforeBorrowed, execAllowed, execCap,
                   onResponseRan, httpOutcome>>

-----------------------------------------------------------------------------
\* Phase 4: Execution & `ResponseHooks::run` (`finish_executed`)

Execute ==
    /\ phase = "executing"
    /\ phase' = "done"
    /\ IF delivery = "single" THEN
           /\ httpOutcome' = "executedSingle"
           /\ onResponseRan' = respCount
       ELSE
           /\ httpOutcome' = "executedStream"
           /\ onResponseRan' = 0
    /\ UNCHANGED <<ctxShape, borrowedKinds, ownedKind, respShape, respCount,
                   regSteps, method, endpointBudget, delivery, asyncFutState,
                   chainState, outerTimer, chainTimer, nextIdx, reqDeadline,
                   reqAllowed, shortCircuited, postShortRun, innerConsumed,
                   repollHandledCleanly, repollViolation, midChainLoosened,
                   hookRanCount, ownedRanBeforeBorrowed, execAllowed, execCap>>

Steps ==
    \/ RegisterReplaceOwned
    \/ RegisterAppendBorrowed
    \/ RegisterReplaceResp
    \/ RegisterAppendResp
    \/ StartRequest
    \/ RunSyncHookPreChain
    \/ RunSyncHookInChain
    \/ StartFirstAsyncHookPreChain
    \/ ResumeChainAsyncAfterSync
    \/ ArmChainTimerOnPending
    \/ AsyncHookResolve
    \/ AsyncHookTimeout
    \/ AsyncHookDrop
    \/ AsyncHookPanic
    \/ HostileRepollAsyncFuture
    \/ Execute

Terminated == phase = "done" /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars /\ WF_vars(Steps)

-----------------------------------------------------------------------------
\* Safety invariants

RegistrationShapeValid ==
    /\ (ctxShape = "None")              <=> (Len(borrowedKinds) = 0 /\ ownedKind = "none")
    /\ (ctxShape = "Owned")             <=> (Len(borrowedKinds) = 0 /\ ownedKind /= "none")
    /\ (ctxShape = "Borrowed")          <=> (Len(borrowedKinds) >= 1 /\ ownedKind = "none")
    /\ (ctxShape = "BorrowedThenOwned") <=> (Len(borrowedKinds) >= 1 /\ ownedKind /= "none")
    /\ (respShape = "None")             <=> (respCount = 0)
    /\ (respShape = "One")              <=> (respCount = 1)
    /\ (respShape = "Many")             <=> (respCount >= 2)

\* Every running async hook obeys any tightened per-request deadline (clamped
\* against endpoint budget) and is NEVER started when already expired.
AsyncHookRespectsTightenedDeadline ==
    (phase = "asyncRunning" /\ ~innerConsumed) =>
        /\ reqDeadline /= "expired"
        /\ (reqDeadline = "tighter" => EnforcedTimer = "tighter")
        /\ (reqDeadline = "endpoint" => EnforcedTimer \in {"endpoint", "tighter"})

\* Once a tightened deadline is enforced on an async hook, no later hook can
\* loosen or drop it (`enforced` in `advance_after_borrowed_ok`) ...
EnforcedDeadlineNeverLoosened ==
    EnforcedTimer = "tighter" => reqDeadline \in {"tighter", "expired"}

\* ... and it also bounds the execution (`finish_enforced_hook`).
EnforcedDeadlineReachesExecution ==
    [][(EnforcedTimer = "tighter" /\ phase' = "executing") => execCap' \in {"tighter", "expired"}]_vars

\* `ContextAsyncFuture` enters terminal `Done` immediately on completion,
\* timeout, drop, or panic/unwind; `ChainTimer` is also cleared on exit.
ContextAsyncFutureEntersDone ==
    innerConsumed => (asyncFutState = "done" /\ chainTimer = "none")

NoRepollOfConsumedInnerFuture ==
    ~repollViolation

\* Mid-chain `Request` replacement never exposes loosened safe-method
\* restrictions or dropped endpoint timeout budgets to subsequent hooks.
MidChainClampsEndpointInvariants ==
    ~midChainLoosened

NoHookAfterShortCircuit ==
    ~postShortRun

OwnedRunsLast ==
    ~ownedRanBeforeBorrowed

EndpointInvariantsAtExecution ==
    (execCap /= "unset") =>
        /\ (method = "safe" => execAllowed = "safeOnly")
        /\ (endpointBudget /= "none" => execCap /= "none")

\* `ResponseHooks::run` executes all registered response hooks iff execution
\* produced a single HTTP response; never on hook reject, context timeout,
\* client drop, panic, or streaming delivery.
OnResponseSemantics ==
    (phase = "done") =>
        /\ (httpOutcome = "executedSingle" => onResponseRan = respCount)
        /\ (httpOutcome /= "executedSingle" => onResponseRan = 0)

DoneIsFinal == [][phase = "done" => phase' = "done" /\ httpOutcome' = httpOutcome /\ onResponseRan' = onResponseRan]_vars
Finishes == <>(phase = "done")

-----------------------------------------------------------------------------
\* Reachability probes (every probe must be REACHABLE)

ProbeBorrowedThenOwnedExecuted ==
    ~(ctxShape = "BorrowedThenOwned" /\ phase = "done" /\ httpOutcome = "executedSingle")
ProbeResponseManyRan ==
    ~(respShape = "Many" /\ phase = "done" /\ onResponseRan = 2)
ProbeSyncTightenBoundsAsync ==
    ~(phase = "asyncRunning" /\ outerTimer = "tighter" /\ endpointBudget = "none")
ProbeSyncExpiredSkipsAsync ==
    ~(phase = "done" /\ httpOutcome = "contextTimeout" /\ endpointBudget = "none" /\ chainState = "none" /\ hookRanCount = 1 /\ TotalHooks = 2)
ProbeAsyncTightenArmsChainTimer ==
    ~(phase = "asyncRunning" /\ chainTimer = "armed" /\ endpointBudget = "long")
ProbeAsyncTightenTimeout ==
    ~(phase = "done" /\ httpOutcome = "contextTimeout" /\ endpointBudget = "none" /\ hookRanCount = 2)
ProbeAsyncExpiredSkipsNextAsync ==
    ~(phase = "done" /\ httpOutcome = "contextTimeout" /\ endpointBudget = "none" /\ chainState = "done" /\ hookRanCount = 1 /\ TotalHooks = 2)
ProbeSyncAfterAsyncMidChain ==
    ~(phase = "done" /\ httpOutcome = "executedSingle" /\ Len(borrowedKinds) = 2 /\ borrowedKinds[1] = "async" /\ borrowedKinds[2] = "sync")
ProbeHookRejectedSkipsOnResponse ==
    ~(phase = "done" /\ httpOutcome = "hookRejected" /\ respCount >= 1 /\ onResponseRan = 0)
ProbeDroppedMidChain ==
    ~(phase = "done" /\ httpOutcome = "cancelled" /\ asyncFutState = "done")
ProbePanicMidChainCleanRepoll ==
    ~(phase = "done" /\ httpOutcome = "panicked" /\ asyncFutState = "done" /\ repollHandledCleanly)
\* The enforced deadline passed without the hook yielding: the next async hook
\* is skipped although it is the clock, not the request, that expired.
ProbeLateExpirySkipsNextAsync ==
    ~(phase = "done" /\ httpOutcome = "contextTimeout" /\ hookRanCount >= 1 /\ hookRanCount = nextIdx /\ reqDeadline /= "expired")
ProbeSyncPanicMidChain ==
    ~(phase = "done" /\ httpOutcome = "panicked" /\ hookRanCount >= 1 /\ hookRanCount = nextIdx)
ProbeStreamSkipsOnResponse ==
    ~(phase = "done" /\ httpOutcome = "executedStream" /\ respCount >= 1 /\ onResponseRan = 0)
=============================================================================
