-------------------------- MODULE LoadManyFuture ---------------------------
\* Explicit single-enum model of `LoadFuture` (`LoadFutureInner`),
\* `LoadManyFuture` (`LoadManyState`), and `LoadManyOrderedFuture`
\* (`LoadManyOrderedState`) in `src/slot.rs`.
\*
\* Replaces separate lifecycle flags/fields with one enum:
\*   ReadyOk | ReadyErr | Pending | Completed
\*
\* Key invariants modeled:
\* 1. During construction (`load_many_cached_warm` / `load_many_ordered_cached_warm`),
\*    hitting a cached error immediately drops the builder's `results` and
\*    `pending` and returns `ReadyErr`.
\* 2. During `poll`, single-batch readiness scanning (`scan_chunked_slots` /
\*    `poll_single_batch_slow` / `Batch::is_published`) runs zero user code
\*    (`V::clone`, `E::clone`, `K::hash`, `K::eq`) and drops `Batch::state`
\*    before settlement. If not ready yet, the future parks its waiter and stays
\*    `Pending` without draining `keys`/`entries`.
\* 3. Before any settlement drain, `V::clone`, `E::clone`, `K::hash`, `K::eq`,
\*    or `aborted()`, the future moves its state out via
\*    `std::mem::replace(&mut this.state, Completed)` and settles any registered
\*    waiter (`WaiterEvent::Finish`). Thus an `aborted()` panic or a caught user
\*    panic during settlement leaves the future `Completed` with all waiters,
\*    cached results, and pending entries released, so any subsequent re-poll
\*    traps with "polled after completion" instead of returning a silent empty
\*    `Ok` or retrying settlement.
\*
\* Rerun:
\*   npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/LoadManyFuture.tla
EXTENDS Naturals

VARIABLES
    \* Builder locals during `load_many_cached_warm` (only meaningful while building)
    buildStep,
    builderResults,
    builderPending,
    \* Single-enum state of the future once constructed
    state,          \* "Building" | "ReadyOk" | "ReadyErr" | "Pending" | "Completed"
    \* Number of un-settled pending slots/entries owned by the future
    pendingLen,     \* 0..2
    \* Observable resources held by the live future
    holdsResults,
    holdsPending,
    hasWaiter,      \* TRUE while a SlotWaiter or sibling LoadFuture waiter is registered
    \* Model-only ghost flags for probe reachability
    sawPark,
    sawUserPanic,
    \* Model-only ghost state for observable lifecycle outcome
    outcome         \* "building" | "live" | "ready_ok" | "ready_err"
                    \* | "aborted_unwound" | "user_panic_unwound"
                    \* | "polled_after_completion" | "dropped"

vars == <<buildStep, builderResults, builderPending, state, pendingLen,
          holdsResults, holdsPending, hasWaiter, sawPark, sawUserPanic, outcome>>

Init ==
    /\ buildStep = 0
    /\ builderResults = FALSE
    /\ builderPending = FALSE
    /\ state = "Building"
    /\ pendingLen = 0
    /\ holdsResults = FALSE
    /\ holdsPending = FALSE
    /\ hasWaiter = FALSE
    /\ sawPark = FALSE
    /\ sawUserPanic = FALSE
    /\ outcome = "building"

\* ---- Construction: load_many_cached_warm / load_many_ordered_cached_warm ----

BuildCachedHit ==
    /\ state = "Building" /\ buildStep < 2
    /\ builderResults' = TRUE
    /\ buildStep' = buildStep + 1
    /\ IF buildStep + 1 = 2
       THEN /\ state' = IF builderPending THEN "Pending" ELSE "ReadyOk"
            /\ pendingLen' = IF builderPending THEN 1 ELSE 0
            /\ holdsResults' = TRUE
            /\ holdsPending' = builderPending
            /\ outcome' = "live"
       ELSE /\ UNCHANGED <<state, pendingLen, holdsResults, holdsPending, outcome>>
    /\ UNCHANGED <<builderPending, hasWaiter, sawPark, sawUserPanic>>

BuildMiss ==
    /\ state = "Building" /\ buildStep < 2
    /\ builderPending' = TRUE
    /\ buildStep' = buildStep + 1
    /\ IF buildStep + 1 = 2
       THEN /\ state' = "Pending"
            /\ pendingLen' = IF builderResults THEN 1 ELSE 2
            /\ holdsResults' = builderResults
            /\ holdsPending' = TRUE
            /\ outcome' = "live"
       ELSE /\ UNCHANGED <<state, pendingLen, holdsResults, holdsPending, outcome>>
    /\ UNCHANGED <<builderResults, hasWaiter, sawPark, sawUserPanic>>

\* Cached error immediately collapses to ReadyErr, dropping builder results & pending.
BuildCachedError ==
    /\ state = "Building" /\ buildStep < 2
    /\ buildStep' = 2
    /\ builderResults' = FALSE
    /\ builderPending' = FALSE
    /\ state' = "ReadyErr"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "live"
    /\ UNCHANGED <<sawPark, sawUserPanic>>

\* ---- Poll: LoadFuture::poll / LoadManyFuture::poll / LoadManyOrderedFuture::poll ----

PollReadyOk ==
    /\ state = "ReadyOk"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "ready_ok"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

PollReadyErr ==
    /\ state = "ReadyErr"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "ready_err"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

\* Batch not yet ready: parks waiter without draining or mutating `pendingLen`.
PollPendingPark ==
    /\ state = "Pending"
    /\ ~hasWaiter
    /\ hasWaiter' = TRUE
    /\ sawPark' = TRUE
    /\ UNCHANGED <<buildStep, builderResults, builderPending, state, pendingLen,
                   holdsResults, holdsPending, sawUserPanic, outcome>>

PollPendingOk ==
    /\ state = "Pending"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "ready_ok"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

PollPendingErr ==
    /\ state = "Pending"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "ready_err"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

\* Reading Outcome::Aborted moves state -> Completed and settles waiters
\* (dropping results and sibling pending LoadFutures) BEFORE calling aborted().
PollPendingAbortedUnwind ==
    /\ state = "Pending"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "aborted_unwound"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

\* User `V::clone`, `E::clone`, `K::hash`, or `K::eq` panics during settlement.
\* Because `std::mem::replace(&mut this.state, Completed)` and `waiter.settle`
\* run BEFORE user code (and moved-out locals drop during unwind), the future
\* is already `Completed` with zero retained results, entries, or waiters.
PollPendingUserPanicUnwind ==
    /\ state = "Pending"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ sawUserPanic' = TRUE
    /\ outcome' = "user_panic_unwound"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark>>

\* Re-polling any `Completed` future (including after a caught abort or user
\* panic) traps with "polled after completion" without producing a value.
PollCompleted ==
    /\ state = "Completed"
    /\ outcome \in {"ready_ok", "ready_err", "aborted_unwound", "user_panic_unwound"}
    /\ outcome' = "polled_after_completion"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, state, pendingLen,
                   holdsResults, holdsPending, hasWaiter, sawPark, sawUserPanic>>

DropFuture ==
    /\ state # "Building" /\ outcome # "dropped"
    /\ state' = "Completed"
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE
    /\ outcome' = "dropped"
    /\ UNCHANGED <<buildStep, builderResults, builderPending, sawPark, sawUserPanic>>

Terminated ==
    /\ outcome = "dropped"
    /\ UNCHANGED vars

Next ==
    \/ BuildCachedHit
    \/ BuildMiss
    \/ BuildCachedError
    \/ PollReadyOk
    \/ PollReadyErr
    \/ PollPendingPark
    \/ PollPendingOk
    \/ PollPendingErr
    \/ PollPendingAbortedUnwind
    \/ PollPendingUserPanicUnwind
    \/ PollCompleted
    \/ DropFuture
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---- Invariants ----

TypeOK ==
    /\ buildStep \in 0..2
    /\ builderResults \in BOOLEAN
    /\ builderPending \in BOOLEAN
    /\ state \in {"Building", "ReadyOk", "ReadyErr", "Pending", "Completed"}
    /\ pendingLen \in 0..2
    /\ holdsResults \in BOOLEAN
    /\ holdsPending \in BOOLEAN
    /\ hasWaiter \in BOOLEAN
    /\ sawPark \in BOOLEAN
    /\ sawUserPanic \in BOOLEAN
    /\ outcome \in {"building", "live", "ready_ok", "ready_err",
                    "aborted_unwound", "user_panic_unwound",
                    "polled_after_completion", "dropped"}

\* Rule 1: A ReadyErr future holds neither pending batches, waiters, nor cached results.
ImmediateErrorExclusive ==
    state = "ReadyErr" =>
        (~holdsPending /\ ~holdsResults /\ ~hasWaiter /\ pendingLen = 0)

\* Rule 2: After an aborted() poll unwinds, the future is already Completed
\* and has released all pending batches/wakers and cached results.
AbortedUnwindMarksCompleted ==
    outcome = "aborted_unwound" =>
        (state = "Completed" /\ ~holdsPending /\ ~holdsResults /\ ~hasWaiter /\ pendingLen = 0)

\* Rule 3: After a caught user panic during settlement (`V::clone`, `E::clone`,
\* `K::hash`, `K::eq`), the future is already Completed and has released all
\* pending entries, waiters, and cached results.
UserPanicMarksCompleted ==
    outcome = "user_panic_unwound" =>
        (state = "Completed" /\ ~holdsPending /\ ~holdsResults /\ ~hasWaiter /\ pendingLen = 0)

\* Rule 4: A live Pending future always has at least one un-drained pending slot
\* (no drained-empty Pending zombie state that could return Ok(empty) on re-poll).
PendingHasEntries ==
    state = "Pending" => (holdsPending /\ pendingLen > 0)

\* Rule 5: Completed holds no pending batches, entries, waiters, or cached results.
CompletedIsClean ==
    state = "Completed" =>
        (~holdsPending /\ ~holdsResults /\ ~hasWaiter /\ pendingLen = 0)

\* ---- Probes ----
ProbeReadyErrLive == ~(state = "ReadyErr" /\ outcome = "live")
ProbeReadyOk == ~(outcome = "ready_ok")
ProbeReadyErr == ~(outcome = "ready_err")
ProbeAborted == ~(outcome = "aborted_unwound")
ProbeParked == ~(state = "Pending" /\ hasWaiter)
ProbeUserPanicAfterPark == ~(sawPark /\ outcome = "user_panic_unwound")
ProbePolledAfterUserPanic == ~(sawUserPanic /\ outcome = "polled_after_completion")
=============================================================================
