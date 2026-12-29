-------------------------- MODULE LoadManyFuture ---------------------------
\* Explicit single-enum model of `LoadFuture` (`LoadFutureInner`),
\* `LoadManyFuture` (`LoadManyState`), and `LoadManyOrderedFuture`
\* (`LoadManyOrderedState`) in `src/slot.rs`.
\*
\* Replaces separate lifecycle flags/fields with one enum:
\*   ReadyOk | ReadyErr | Pending | Completed
\*
\* `poll` is split into the steps between which user code can unwind, so the
\* order of move-out, waiter settlement, and user code is what gets checked:
\*
\* 1. During construction (`load_many_cached_warm` / `load_many_ordered_cached_warm`),
\*    hitting a cached error immediately drops the builder's `results` and
\*    `pending` and returns `ReadyErr`.
\* 2. Single-batch readiness scanning (`scan_chunked_slots` /
\*    `poll_single_batch_slow` / `Batch::is_published`) runs no user
\*    `Clone`/`Hash`/`Eq` code. If not ready, the future parks in place and
\*    stays `Pending` without draining `keys`/`entries`. A `Waker::clone` panic
\*    there changes nothing (a stutter step here; see `BatchWaiters.tla`).
\* 3. Once ready, the future moves its state out via
\*    `std::mem::replace(&mut this.state, Completed)`, then settles its waiter
\*    (`WaiterEvent::Finish`, which may run a panicking `Waker::drop`), then
\*    runs `V::clone`, `E::clone`, `K::hash`, `K::eq`, or `aborted()`. Any
\*    unwind drops the moved-out locals and leaves the future `Completed`.
\* 4. `Multi` moves out first, then polls each `LoadFuture`: resolved ones are
\*    drained into `results` (user code), the rest park. If any are left it puts
\*    `Multi` back; an unwind drops the remaining siblings and their waiters.
\*
\* `Plant = "drainInPlace"` re-introduces the fixed bug: user code drains
\* `keys`/`entries`/`pending` while the state is still `Pending`
\* (`LoadManyFuturePlantDrainInPlace.cfg`).
\*
\* Rerun:
\*   npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/LoadManyFuture.tla
EXTENDS Naturals

CONSTANT Plant  \* "none" | "drainInPlace"

VARIABLES
    \* Builder locals during `load_many_cached_warm` (only meaningful while building)
    buildStep,
    builderResults,
    builderPending,
    \* Single-enum state of the future once constructed
    state,          \* "Building" | "ReadyOk" | "ReadyErr" | "Pending" | "Completed"
    storage,        \* Pending variant: "none" | "single" | "multi"
    \* Where the current `poll` call is
    step,           \* "idle" (no poll running) | "settle" | "read" | "multi"
    \* Resources owned by the future, or by the running `poll`'s moved-out locals
    pendingLen,     \* un-drained pending slots/entries, 0..2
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

builder == <<buildStep, builderResults, builderPending>>
resources == <<pendingLen, holdsResults, holdsPending, hasWaiter>>
ghosts == <<sawPark, sawUserPanic>>
vars == <<builder, state, storage, step, resources, ghosts, outcome>>

Init ==
    /\ buildStep = 0
    /\ builderResults = FALSE
    /\ builderPending = FALSE
    /\ state = "Building"
    /\ storage = "none"
    /\ step = "idle"
    /\ pendingLen = 0
    /\ holdsResults = FALSE
    /\ holdsPending = FALSE
    /\ hasWaiter = FALSE
    /\ sawPark = FALSE
    /\ sawUserPanic = FALSE
    /\ outcome = "building"

Release ==
    /\ pendingLen' = 0
    /\ holdsResults' = FALSE
    /\ holdsPending' = FALSE
    /\ hasWaiter' = FALSE

\* ---- Construction: load_many_cached_warm / load_many_ordered_cached_warm ----

BuildCachedHit ==
    /\ state = "Building" /\ buildStep < 2
    /\ builderResults' = TRUE
    /\ buildStep' = buildStep + 1
    /\ IF buildStep + 1 = 2
       THEN /\ state' = IF builderPending THEN "Pending" ELSE "ReadyOk"
            /\ storage' = IF builderPending THEN "single" ELSE "none"
            /\ pendingLen' = IF builderPending THEN 1 ELSE 0
            /\ holdsResults' = TRUE
            /\ holdsPending' = builderPending
            /\ outcome' = "live"
       ELSE UNCHANGED <<state, storage, pendingLen, holdsResults, holdsPending, outcome>>
    /\ UNCHANGED <<builderPending, step, hasWaiter, ghosts>>

\* Two misses may land in one batch or in two (`Multi`).
BuildMiss ==
    /\ state = "Building" /\ buildStep < 2
    /\ builderPending' = TRUE
    /\ buildStep' = buildStep + 1
    /\ IF buildStep + 1 = 2
       THEN /\ state' = "Pending"
            /\ storage' \in IF builderResults THEN {"single"} ELSE {"single", "multi"}
            /\ pendingLen' = IF builderResults THEN 1 ELSE 2
            /\ holdsResults' = builderResults
            /\ holdsPending' = TRUE
            /\ outcome' = "live"
       ELSE UNCHANGED <<state, storage, pendingLen, holdsResults, holdsPending, outcome>>
    /\ UNCHANGED <<builderResults, step, hasWaiter, ghosts>>

\* Cached error immediately collapses to ReadyErr, dropping builder results & pending.
BuildCachedError ==
    /\ state = "Building" /\ buildStep < 2
    /\ buildStep' = 2
    /\ builderResults' = FALSE
    /\ builderPending' = FALSE
    /\ state' = "ReadyErr"
    /\ Release
    /\ outcome' = "live"
    /\ UNCHANGED <<storage, step, ghosts>>

\* ---- Poll: LoadFuture::poll / LoadManyFuture::poll / LoadManyOrderedFuture::poll ----

\* `poll` returns or unwinds: moved-out locals are gone.
Finish(result) ==
    /\ state' = "Completed"
    /\ step' = "idle"
    /\ Release
    /\ outcome' = result

\* User code unwinds. With the planted bug the entries were drained out of a
\* state that is still `Pending`, and its waiter was never settled.
UserPanic ==
    /\ sawUserPanic' = TRUE
    /\ IF Plant = "drainInPlace"
       THEN /\ step' = "idle"
            /\ pendingLen' = 0
            /\ outcome' = "user_panic_unwound"
            /\ UNCHANGED <<state, holdsResults, holdsPending, hasWaiter>>
       ELSE Finish("user_panic_unwound")
    /\ UNCHANGED <<builder, storage, sawPark>>

MoveOut == state' = IF Plant = "drainInPlace" THEN state ELSE "Completed"

PollReady ==
    /\ step = "idle" /\ state \in {"ReadyOk", "ReadyErr"}
    /\ Finish(IF state = "ReadyOk" THEN "ready_ok" ELSE "ready_err")
    /\ UNCHANGED <<builder, storage, ghosts>>

\* Single batch not ready yet: parks in place without draining `pendingLen`.
PollSinglePark ==
    /\ step = "idle" /\ state = "Pending" /\ storage = "single"
    /\ outcome = "live"
    /\ ~hasWaiter
    /\ hasWaiter' = TRUE
    /\ sawPark' = TRUE
    /\ UNCHANGED <<builder, state, storage, step, pendingLen, holdsResults,
                   holdsPending, sawUserPanic, outcome>>

\* Single batch ready: move out, before anything that can unwind.
PollSingleReady ==
    /\ step = "idle" /\ state = "Pending" /\ storage = "single"
    /\ outcome = "live"
    /\ MoveOut
    /\ step' = IF Plant = "drainInPlace" THEN "read" ELSE "settle"
    /\ UNCHANGED <<builder, storage, resources, ghosts, outcome>>

\* `waiter.settle(Finish)`: the entry leaves the batch first, so a displaced
\* `Waker::drop` that panics finds nothing left to release.
SettleWaiter ==
    /\ step = "settle"
    /\ hasWaiter' = FALSE
    /\ step' = "read"
    /\ UNCHANGED <<builder, state, storage, pendingLen, holdsResults,
                   holdsPending, ghosts, outcome>>

SettleWakerDropPanic ==
    /\ step = "settle" /\ hasWaiter
    /\ UserPanic

\* `settle_many_*` / `settle_ordered_*` / `LoadFuture::poll_outcome` read.
ReadOutcome ==
    /\ step = "read"
    /\ \E result \in {"ready_ok", "ready_err", "aborted_unwound"} : Finish(result)
    /\ UNCHANGED <<builder, storage, ghosts>>

ReadUserPanic ==
    /\ step = "read"
    /\ UserPanic

\* `Multi`: move out, then poll every sibling `LoadFuture`.
PollMulti ==
    /\ step = "idle" /\ state = "Pending" /\ storage = "multi"
    /\ outcome = "live"
    /\ MoveOut
    /\ step' = "multi"
    /\ UNCHANGED <<builder, storage, resources, ghosts, outcome>>

\* One sibling resolved: its entry is removed and its value inserted.
MultiDrainOne ==
    /\ step = "multi" /\ pendingLen > 0
    /\ pendingLen' = pendingLen - 1
    /\ holdsResults' = TRUE
    /\ holdsPending' = (pendingLen > 1)
    /\ hasWaiter' = (hasWaiter /\ pendingLen > 1)
    /\ UNCHANGED <<builder, state, storage, step, ghosts, outcome>>

MultiParkOne ==
    /\ step = "multi" /\ pendingLen > 0 /\ ~hasWaiter
    /\ hasWaiter' = TRUE
    /\ sawPark' = TRUE
    /\ UNCHANGED <<builder, state, storage, step, pendingLen, holdsResults,
                   holdsPending, sawUserPanic, outcome>>

\* Some siblings are still pending, all of them parked: put `Multi` back.
MultiPutBack ==
    /\ step = "multi" /\ pendingLen > 0 /\ hasWaiter
    /\ state' = "Pending"
    /\ step' = "idle"
    /\ UNCHANGED <<builder, storage, resources, ghosts, outcome>>

MultiFinish ==
    /\ step = "multi"
    /\ \/ pendingLen = 0 /\ Finish("ready_ok")
       \/ pendingLen > 0 /\ \E result \in {"ready_err", "aborted_unwound"} : Finish(result)
    /\ UNCHANGED <<builder, storage, ghosts>>

\* `V::clone` / `E::clone` / `K::hash` / `K::eq` while draining a sibling, or
\* `Waker::clone` / `Waker::drop` while parking one.
MultiUserPanic ==
    /\ step = "multi" /\ pendingLen > 0
    /\ UserPanic

\* Re-polling any `Completed` future (including after a caught abort or user
\* panic) traps with "polled after completion" without producing a value.
PollCompleted ==
    /\ step = "idle" /\ state = "Completed"
    /\ outcome \in {"ready_ok", "ready_err", "aborted_unwound", "user_panic_unwound"}
    /\ outcome' = "polled_after_completion"
    /\ UNCHANGED <<builder, state, storage, step, resources, ghosts>>

DropFuture ==
    /\ step = "idle" /\ state # "Building" /\ outcome # "dropped"
    /\ Finish("dropped")
    /\ UNCHANGED <<builder, storage, ghosts>>

Terminated ==
    /\ outcome = "dropped"
    /\ UNCHANGED vars

Next ==
    \/ BuildCachedHit
    \/ BuildMiss
    \/ BuildCachedError
    \/ PollReady
    \/ PollSinglePark
    \/ PollSingleReady
    \/ SettleWaiter
    \/ SettleWakerDropPanic
    \/ ReadOutcome
    \/ ReadUserPanic
    \/ PollMulti
    \/ MultiDrainOne
    \/ MultiParkOne
    \/ MultiPutBack
    \/ MultiFinish
    \/ MultiUserPanic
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
    /\ storage \in {"none", "single", "multi"}
    /\ step \in {"idle", "settle", "read", "multi"}
    /\ pendingLen \in 0..2
    /\ holdsResults \in BOOLEAN
    /\ holdsPending \in BOOLEAN
    /\ hasWaiter \in BOOLEAN
    /\ sawPark \in BOOLEAN
    /\ sawUserPanic \in BOOLEAN
    /\ outcome \in {"building", "live", "ready_ok", "ready_err",
                    "aborted_unwound", "user_panic_unwound",
                    "polled_after_completion", "dropped"}

HoldsNothing == ~holdsPending /\ ~holdsResults /\ ~hasWaiter /\ pendingLen = 0

\* Rule 1: A ReadyErr future holds neither pending batches, waiters, nor cached results.
ImmediateErrorExclusive ==
    state = "ReadyErr" => HoldsNothing

\* Rule 2: After an aborted() poll unwinds, the future is already Completed
\* and has released all pending batches/wakers and cached results.
AbortedUnwindMarksCompleted ==
    outcome = "aborted_unwound" => (state = "Completed" /\ HoldsNothing)

\* Rule 3: After a caught user panic during settlement (`V::clone`, `E::clone`,
\* `K::hash`, `K::eq`, `Waker::drop`), the future is already Completed and has
\* released all pending entries, waiters, and cached results.
UserPanicMarksCompleted ==
    outcome = "user_panic_unwound" => (state = "Completed" /\ HoldsNothing)

\* Rule 4: A live Pending future always has at least one un-drained pending slot
\* (no drained-empty Pending zombie state that could return Ok(empty) on re-poll).
PendingHasEntries ==
    state = "Pending" => (holdsPending /\ pendingLen > 0)

\* Rule 5: Between polls, Completed holds no pending batches, entries, waiters,
\* or cached results.
CompletedIsClean ==
    (state = "Completed" /\ step = "idle") => HoldsNothing

\* Rule 6: Code that can unwind only runs once the state is moved out, and a
\* single-batch future's own waiter is settled before its values are read.
UserCodeRunsAfterMoveOut ==
    /\ step # "idle" => state = "Completed"
    /\ step = "read" => ~hasWaiter

\* ---- Probes ----
\* The checker reports only the first invariant a state violates, so the cfg
\* lists the narrower `ProbeMulti*` probes before the ones they imply.
ProbeReadyErrLive == ~(state = "ReadyErr" /\ outcome = "live")
ProbeReadyOk == ~(outcome = "ready_ok")
ProbeReadyErr == ~(outcome = "ready_err")
ProbeAborted == ~(outcome = "aborted_unwound")
ProbeParked == ~(state = "Pending" /\ hasWaiter)
ProbeUserPanicAfterPark == ~(sawPark /\ outcome = "user_panic_unwound")
ProbePolledAfterUserPanic == ~(sawUserPanic /\ outcome = "polled_after_completion")
ProbeMultiPartialDrain ==
    ~(state = "Pending" /\ storage = "multi" /\ pendingLen = 1 /\ holdsResults)
ProbeMultiPanicReleasesSibling ==
    ~(storage = "multi" /\ sawPark /\ outcome = "user_panic_unwound")
=============================================================================
