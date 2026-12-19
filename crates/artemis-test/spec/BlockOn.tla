------------------------------ MODULE BlockOn ------------------------------
\* Model of `block_on` (src/runtime.rs): one thread runs an outer future F
\* to completion, parking while it is pending. F may itself call
\* `block_on` on an inner future G while it is polled (nested block_on on
\* the same thread). Each future registers its waker with the environment
\* (another thread, a channel, a timer) when it is pending; the
\* environment later fires it (wakes and drops it) or drops it without
\* waking (a future that can never complete: the stalled case). Anything
\* may also unpark the thread spuriously.
\*
\* The thread has one unpark token (`std::thread::park` / `unpark`): an
\* unpark while the thread is not parked makes the next `park` return at
\* once; several unparks before a park leave one token.
\*
\* Explicit machine (`runtime::BlockState` / `runtime::transition`):
\*   - every `block_on` frame has its own `woken` flag, cleared before each
\*     poll and set by its waker before it unparks the thread; a pending
\*     poll is repolled at once when the flag is set, and a return from
\*     `park` repolls only when it is set (else checks again);
\*   - a pending future whose waker nobody else holds (the waker's
\*     reference count is down to `block_on`'s own two) and that was not
\*     woken can never complete: `block_on` panics ("stalled") instead of
\*     parking for ever. The count is read before the flag, with an
\*     acquire fence between them, so a waker that fired and was dropped
\*     is seen as woken (in the model a firing is one step).
\*
\* Checked:
\*   WakeNotLost        a parked frame whose waker fired has a token to wake
\*                      it (B-1: the inner frame consumed the outer
\*                      frame's token, the outer frame parked for ever).
\*   NoParkWithoutWaker (action) a frame decides to park only while
\*                      someone holds its waker (B-2: a future that can
\*                      never be woken hung the test instead of failing it).
\*   StallNoticed       (temporal) a waker dropped while its frame is
\*                      parked is noticed: the frame reports the stall.
\*   StallSound         `block_on` reports a stall only for a future whose
\*                      waker was dropped without firing.
\*   DoneMeansFired     F completed only after its event.
\*   Terminates         (temporal) with events firing or being dropped,
\*                      the thread always returns or reports the stall.
\*
\* The Signal/Waker pool (PR #47): every frame takes its `(Arc<Signal>,
\* Waker)` from a per-thread pool (`SIGNAL_POOL`, at most `MaxPool`
\* pairs; a fresh pair when it is empty) and gives it back when it ends,
\* by returning or by unwinding from the stall panic, after which the
\* test may catch the panic and call `block_on` again (`MaxRounds`
\* top-level calls in sequence). A future may keep a clone of its waker
\* after it completed (`leaked`; also the outer frame's registration
\* when the inner frame's panic unwinds through it), and whoever holds
\* such a clone may wake it or drop it at any time. `block_on` sees
\* clones only through the reference count, so `held` as the code sees
\* it (`CodeHeld`) is the future's own registration or any clone of the
\* frame's signal. `PooledSignal`'s drop recycles a pair only when no clone is
\* left (`strong_count == 2`). The pool is per thread and the model has one
\* thread: a pair is never woken for another thread (`Signal.thread`).
\*   PoolClean          a pair in the pool has no clone and is not in use,
\*                      so a later frame never gets a waker someone else
\*                      still holds (its `woken` flag may be stale: it is
\*                      cleared before every poll; ProbeStaleFlag).
\*   Exclusive          the outer and the inner frame never share a pair.
EXTENDS Naturals, Sequences

CONSTANTS MaxSpurious, MaxRounds, MaxPool, MaxSignals

\* Pair identities: a dropped pair's id is reused for a new one.
Signals == 1..MaxSignals
NoSignal == 0

VARIABLES
    pc,        \* the thread
    token,     \* the thread's unpark token
    woken,     \* [Signals -> the pair's woken flag]
    ev,        \* [F, G] -> "none", "fired", "dropped"
    held,      \* [F, G] -> the environment holds the future's waker
    ready,     \* [F, G] -> the future saw its event on its last poll
    nested,    \* F calls block_on(G) inside its poll
    spurious,  \* spurious unparks so far
    sig,       \* [F, G] -> the frame's pair (NoSignal: no frame)
    pool,      \* the thread's pool (a stack of pairs)
    leaked,    \* [Signals -> a clone of the pair is held by someone]
    round,     \* top-level block_on calls so far
    lastRelease, \* what the last frame's exit did with its pair
    acq        \* where the last pair taken came from: "fresh", "pooled",
               \* "stale" (pooled, with its flag set)

vars == <<pc, token, woken, ev, held, ready, nested, spurious,
          sig, pool, leaked, round, lastRelease, acq>>

Frames == {"F", "G"}
PCs == {"pollF", "pollG", "afterG", "parkG", "afterF", "parkF",
        "done", "stalledF", "stalledG"}
Final == {"done", "stalledF", "stalledG"}

TypeOK ==
    /\ pc \in PCs
    /\ token \in BOOLEAN
    /\ woken \in [Signals -> BOOLEAN]
    /\ ev \in [Frames -> {"none", "fired", "dropped"}]
    /\ held \in [Frames -> BOOLEAN]
    /\ ready \in [Frames -> BOOLEAN]
    /\ nested \in BOOLEAN
    /\ spurious \in 0..MaxSpurious
    /\ sig \in [Frames -> Signals \cup {NoSignal}]
    /\ pool \in Seq(Signals) /\ Len(pool) <= MaxPool
    /\ leaked \in [Signals -> BOOLEAN]
    /\ round \in 1..MaxRounds
    /\ lastRelease \in {"none", "pooled", "held", "full"}
    /\ acq \in {"fresh", "pooled", "stale"}

Init ==
    /\ pc = "pollF" /\ token = FALSE
    /\ woken = [s \in Signals |-> FALSE]
    /\ ev = [x \in Frames |-> "none"]
    /\ held = [x \in Frames |-> FALSE]
    /\ ready = [x \in Frames |-> FALSE]
    /\ nested \in BOOLEAN
    /\ spurious = 0
    /\ sig = [x \in Frames |-> IF x = "F" THEN 1 ELSE NoSignal]
    /\ pool = <<>>
    /\ leaked = [s \in Signals |-> FALSE]
    /\ round = 1 /\ lastRelease = "none" /\ acq = "fresh"

\* `PooledSignal::acquire`: the top of the pool, or a fresh pair.
InPool(s) == \E i \in 1..Len(pool) : pool[i] = s
Unused == {s \in Signals : /\ \A x \in Frames : sig[x] /= s
                          /\ ~InPool(s) /\ ~leaked[s]}
\* (TLC stops with an error if no id is free: MaxSignals too small.)
Acquired == IF pool /= <<>> THEN pool[Len(pool)] ELSE CHOOSE s \in Unused : TRUE
PoolAfterAcquire == IF pool /= <<>> THEN SubSeq(pool, 1, Len(pool) - 1) ELSE pool
AcqAfterAcquire == IF pool = <<>> THEN "fresh"
                   ELSE IF woken[Acquired] THEN "stale" ELSE "pooled"
\* A fresh pair's flag is clear (`AtomicBool::new(false)`).
WokenAfterAcquire == IF pool = <<>> THEN [woken EXCEPT ![Acquired] = FALSE] ELSE woken

\* What `Arc::strong_count(signal) > 2` says: the future's registration or
\* any other clone of the frame's pair.
CodeHeld(x) == held[x] \/ leaked[sig[x]]

\* `PooledSignal`'s drop for frame x, applied to the record r of the
\* variables it changes: the pair goes back to the pool unless a clone is
\* left or the pool is full. A registration the environment still holds
\* (the outer future, unwinding) becomes a stray clone.
Release(x, r) ==
    LET s == r.sig[x]
        clones == r.held[x] \/ r.leaked[s]
        keep == ~clones /\ Len(r.pool) < MaxPool
    IN [sig |-> [r.sig EXCEPT ![x] = NoSignal],
        pool |-> IF keep THEN Append(r.pool, s) ELSE r.pool,
        leaked |-> [r.leaked EXCEPT ![s] = r.leaked[s] \/ r.held[x]],
        held |-> [r.held EXCEPT ![x] = FALSE],
        last |-> IF keep THEN "pooled" ELSE IF clones THEN "held" ELSE "full"]

Now == [sig |-> sig, pool |-> pool, leaked |-> leaked, held |-> held,
        last |-> lastRelease]

Apply(r) ==
    /\ sig' = r.sig /\ pool' = r.pool /\ leaked' = r.leaked /\ held' = r.held
    /\ lastRelease' = r.last

\* Poll frame x's future: it is ready if its event fired (and may keep a
\* clone of its waker: `leaked`); otherwise it registers its waker (clones
\* it into the environment). Fixes: the pair's flag is cleared before the
\* poll. Polling F with `nested` runs block_on(G), which takes a pair.
PollStep(x, next) ==
    /\ ready' = [ready EXCEPT ![x] = (ev[x] = "fired")]
    /\ held' = [held EXCEPT ![x] = (ev[x] = "none")]
    /\ \E keepClone \in BOOLEAN :
          leaked' = [leaked EXCEPT ![sig[x]] =
                        @ \/ (keepClone /\ ev[x] = "fired")]
    /\ IF x = "F" /\ nested
       THEN /\ sig' = [sig EXCEPT !["G"] = Acquired]
            /\ pool' = PoolAfterAcquire
            /\ acq' = AcqAfterAcquire
            /\ LET w == WokenAfterAcquire
               IN woken' = [w EXCEPT ![sig[x]] = FALSE]
       ELSE /\ UNCHANGED <<sig, pool, acq>>
            /\ woken' = [woken EXCEPT ![sig[x]] = FALSE]
    /\ pc' = next
    /\ UNCHANGED <<token, ev, nested, spurious, round, lastRelease>>

PollF == pc = "pollF" /\ PollStep("F", IF nested THEN "pollG" ELSE "afterF")
PollG == pc = "pollG" /\ PollStep("G", "afterG")

\* After a pending poll (or a return from park): repoll, park or stall.
\* woken -> repoll; nobody holds the waker -> stalled; else park.
\* A frame that returns gives its pair back; the stall panic unwinds the
\* frame (and, for G, the outer frame: G's pair first).
After(x, done, poll, park, stalled) ==
    /\ IF ready[x] THEN /\ pc' = done /\ Apply(Release(x, Now))
       ELSE IF woken[sig[x]] THEN pc' = poll /\ UNCHANGED <<sig, pool, leaked, held, lastRelease>>
       ELSE IF ~CodeHeld(x)
            THEN /\ pc' = stalled
                 /\ Apply(IF x = "G" THEN Release("F", Release("G", Now))
                          ELSE Release("F", Now))
       ELSE pc' = park /\ UNCHANGED <<sig, pool, leaked, held, lastRelease>>
    /\ UNCHANGED <<token, woken, ev, ready, nested, spurious, round, acq>>

AfterG == pc = "afterG" /\ After("G", "afterF", "pollG", "parkG", "stalledG")
AfterF == pc = "afterF" /\ After("F", "done", "pollF", "parkF", "stalledF")

\* `park()` returns once a token is there (consuming it): check again
\* (repoll only if this frame was woken).
Park(x, after) ==
    /\ token
    /\ token' = FALSE
    /\ pc' = after
    /\ UNCHANGED <<woken, ev, held, ready, nested, spurious,
                   sig, pool, leaked, round, lastRelease, acq>>

ParkG == pc = "parkG" /\ Park("G", "afterG")
ParkF == pc = "parkF" /\ Park("F", "afterF")

\* The thread parks with a timeout (`park_timeout`) and checks again when it
\* returns without a token, so a waker dropped while it was parked (which
\* does not unpark it) is noticed. The timeout never repolls and never ends
\* the wait for a future that is still held: it is not a timer on the future.
Recheck ==
    /\ pc \in {"parkF", "parkG"} /\ ~token
    /\ pc' = IF pc = "parkF" THEN "afterF" ELSE "afterG"
    /\ UNCHANGED <<token, woken, ev, held, ready, nested, spurious,
                   sig, pool, leaked, round, lastRelease, acq>>

\* The test caught the panic, or the call returned: another top-level
\* `block_on` on the same thread, with a new future F (and maybe G). The
\* thread's token and the pairs' flags carry over.
Restart ==
    /\ pc \in Final /\ round < MaxRounds
    /\ round' = round + 1 /\ pc' = "pollF"
    /\ ev' = [x \in Frames |-> "none"]
    /\ ready' = [x \in Frames |-> FALSE]
    /\ nested' \in BOOLEAN
    /\ sig' = [x \in Frames |-> IF x = "F" THEN Acquired ELSE NoSignal]
    /\ pool' = PoolAfterAcquire /\ acq' = AcqAfterAcquire
    /\ woken' = WokenAfterAcquire
    /\ UNCHANGED <<token, held, spurious, leaked, lastRelease>>

\* The environment fires a registered waker: sets the pair's flag
\* (fixed), unparks the thread and drops the waker.
Fire(x) ==
    /\ held[x] /\ ev[x] = "none"
    /\ ev' = [ev EXCEPT ![x] = "fired"]
    /\ held' = [held EXCEPT ![x] = FALSE]
    /\ woken' = [woken EXCEPT ![sig[x]] = TRUE]
    /\ token' = TRUE
    /\ UNCHANGED <<pc, ready, nested, spurious,
                   sig, pool, leaked, round, lastRelease, acq>>

\* The environment drops the waker without waking it: the future can
\* never complete.
Drop(x) ==
    /\ held[x] /\ ev[x] = "none"
    /\ ev' = [ev EXCEPT ![x] = "dropped"]
    /\ held' = [held EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<pc, token, woken, ready, nested, spurious,
                   sig, pool, leaked, round, lastRelease, acq>>

\* Whoever kept a clone of pair s wakes it (on any thread) or drops it.
StrayWake(s) ==
    /\ leaked[s]
    /\ leaked' = [leaked EXCEPT ![s] = FALSE]
    /\ woken' = [woken EXCEPT ![s] = TRUE]
    /\ token' = TRUE
    /\ UNCHANGED <<pc, ev, held, ready, nested, spurious,
                   sig, pool, round, lastRelease, acq>>
StrayDrop(s) ==
    /\ leaked[s]
    /\ leaked' = [leaked EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<pc, token, woken, ev, held, ready, nested, spurious,
                   sig, pool, round, lastRelease, acq>>

Spurious ==
    /\ spurious < MaxSpurious
    /\ spurious' = spurious + 1 /\ token' = TRUE
    /\ UNCHANGED <<pc, woken, ev, held, ready, nested,
                   sig, pool, leaked, round, lastRelease, acq>>

Thread == PollF \/ PollG \/ AfterG \/ AfterF \/ ParkG \/ ParkF \/ Recheck \/ Restart

Next ==
    \/ Thread
    \/ \E x \in Frames : Fire(x) \/ Drop(x)
    \/ \E s \in Signals : StrayWake(s) \/ StrayDrop(s)
    \/ Spurious
    \/ (pc \in Final /\ UNCHANGED vars)

\* The thread runs; every registered waker and every stray clone is
\* eventually fired or dropped.
Spec == Init /\ [][Next]_vars /\ WF_vars(Thread)
        /\ \A x \in Frames : WF_vars(Fire(x) \/ Drop(x))
        /\ \A s \in Signals : WF_vars(StrayWake(s) \/ StrayDrop(s))

-----------------------------------------------------------------------------
WakeNotLost ==
    /\ (pc = "parkF" /\ ev["F"] = "fired") => token
    /\ (pc = "parkG" /\ ev["G"] = "fired") => token
\* Checked when the frame decides to park (a waker may be dropped later,
\* while it is parked: StallNoticed).
ParkDecision ==
    /\ (pc = "afterF" /\ ~ready["F"] /\ ~woken[sig["F"]] /\ ~held["F"]) => pc' /= "parkF"
    /\ (pc = "afterG" /\ ~ready["G"] /\ ~woken[sig["G"]] /\ ~held["G"]) => pc' /= "parkG"
NoParkWithoutWaker == [][ParkDecision]_vars
StallSound ==
    /\ pc = "stalledF" => ev["F"] = "dropped"
    /\ pc = "stalledG" => ev["G"] = "dropped"
DoneMeansFired == pc = "done" => ev["F"] = "fired"

Terminates == <>(pc \in Final /\ round = MaxRounds)
StallNoticed ==
    /\ (pc = "parkF" /\ ev["F"] = "dropped") ~> pc = "stalledF"
    /\ (pc = "parkG" /\ ev["G"] = "dropped") ~> pc \in {"stalledG", "stalledF"}

PoolClean ==
    \A i \in 1..Len(pool) :
        /\ ~leaked[pool[i]]
        /\ \A x \in Frames : sig[x] /= pool[i]
        /\ \A j \in 1..Len(pool) : i /= j => pool[i] /= pool[j]
Exclusive == sig["F"] = NoSignal \/ sig["F"] /= sig["G"]
\* A parked frame's pair has no clone but the future's own registration
\* (else a clone kept by an earlier future would count as "held").
NoStrayClone ==
    /\ pc = "parkF" => ~leaked[sig["F"]]
    /\ pc = "parkG" => ~leaked[sig["G"]]

ProbeNestedDone == ~(pc = "done" /\ nested)
ProbeParkedThenDone == ~(pc = "done" /\ spurious = 0 /\ ev["F"] = "fired" /\ ~nested)
ProbeStalledF == pc /= "stalledF"
ProbeStalledG == pc /= "stalledG"
ProbeSpuriousPark == ~(pc = "parkF" /\ spurious > 0 /\ ~token)
ProbeReusedDone == ~(pc = "done" /\ round = MaxRounds /\ acq /= "fresh")
ProbeStaleFlag == acq /= "stale"
ProbeCloneNotPooled == lastRelease /= "held"
ProbePoolFull == lastRelease /= "full"
ProbeStrayCloneLater == ~(round = MaxRounds /\ pc \notin Final /\ \E s \in Signals : leaked[s])
=============================================================================
