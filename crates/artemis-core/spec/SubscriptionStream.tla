-------------------------- MODULE SubscriptionStream --------------------------
\* Model of a subscription's response stream: `SourceEventMapper` (its
\* lifecycle `SubscriptionPhase`, moved only through
\* `subscription_transition`) wrapped in `ResponseStream`
\* (src/subscription.rs), driven by an async runtime and a hostile
\* environment.
\*
\* `Transition(p, e)` below is `subscription_transition`, all 6 x 6
\* (SubscriptionPhase, SubscriptionEvent) pairs. Every
\* phase change of the model goes through it.
\*
\* What one `poll_next` does (one atomic step: it runs synchronously on the
\* consumer's task with `&mut self`):
\*   ResponseStream moves the mapper out for the poll and puts it back
\*   unless it returned None: a poll that unwinds drops it (mapper Drop:
\*   Cancel), so the stream is finished and owns nothing.
\*   Created   --Polled--> Streaming, then as Streaming
\*   Streaming  pulls from the source (`NextEvent`): directly, or, when the
\*     request has a batch dispatcher, through a `DispatchDriver` that
\*     dispatches a wave whenever the source is pending with keys queued
\*     on the subscription's loaders (DispatchDriver.tla checks the driver):
\*     Pending        -> Pending (source, load or wave keeps the waker)
\*     Some(Ok(ev))   --EventReceived--> Executing, then as Executing
\*     Some(Err(e))   --SourceFailed--> Errored, yields the error response
\*     None           --SourceCompleted--> Completed, yields None
\*   Executing  polls the execution:
\*     Pending        -> Pending (its leaves keep the waker)
\*     Ready(resp)    --ResponseReady--> Streaming, yields resp
\*   With a compiled plan (`SubscriptionRunner::Compiled`, `Inline` below,
\*   chosen once at subscribe time) the event is completed synchronously
\*   inside the same poll: EventReceived and ResponseReady happen in one
\*   step, the execution is never pending, and `executing` is never
\*   observable between polls (`InlineNeverExecuting`). It can still panic
\*   (a custom scalar's `serialize`, an `EventScope`), unwinding like an
\*   executor event. It runs no instrumentation (a request with one is never
\*   compiled), so its hooks are the model's bookkeeping only.
\*   Completed / Errored / Cancelled -> None.
\* The source is not polled while an event executes (backpressure: the
\* source buffers, the stream holds at most one event).
\*
\* Environment: the runtime and source above, plus `HasDispatcher` (the request
\* has a batch dispatcher; a source that loads through the subscription's
\* loaders implies one: `Server::subscribe` sets it whenever the server has
\* loaders, and a loader outside any dispatcher is RequestScope.tla's
\* accepted `ProbeForeignLoaderStuck`). `subscribe` keeps the dispatcher
\* only if `BatchDispatcher::is_active()` after the subscribe step; the
\* server's lazy `RequestScope` is active once a loader was taken from it,
\* and a source can only hold a subscription loader taken from the
\* subscribe `Ctx` during that step, so `srcLoads => hasDispatcher` still
\* holds (pinned by artemis-server's
\* `tests/streaming_and_lifecycle/subscription_plan_equivalence.rs::source_loads_are_dispatched_on_both_paths`).
EXTENDS Naturals, Sequences

CONSTANT N

Terminal == {"completed", "errored", "cancelled"}
Phases == {"created", "streaming", "executing"} \cup Terminal

VARIABLE s
vars == <<s>>

TypeOK ==
    /\ s.phase \in Phases /\ s.hasDispatcher \in BOOLEAN /\ s.inline \in BOOLEAN
    /\ s.srcAlive \in BOOLEAN /\ s.srcWaker \in BOOLEAN
    /\ s.produced \in 0..N /\ s.taken \in 0..N /\ s.ended \in BOOLEAN
    /\ s.load \in {"none", "queued", "inflight", "done"} /\ s.loadWaker \in BOOLEAN
    /\ s.exec \in {"none", "pending", "ready"} /\ s.execWaker \in BOOLEAN
    /\ s.started \in 0..N /\ s.closed \in 0..N /\ s.open \in 0..1
    /\ s.consumer \in {"idle", "waiting", "gone"} /\ s.woken \in BOOLEAN
    /\ s.lastOut \in {"-", "pending", "some", "nil", "panic"}
    /\ s.panics \in 0..3

\* subscription_transition (None is "none").
Transition(p, e) ==
    CASE p = "created"   /\ e = "Polled"          -> "streaming"
      [] p = "executing" /\ e = "ResponseReady"   -> "streaming"
      [] p = "streaming" /\ e = "EventReceived"   -> "executing"
      [] p = "streaming" /\ e = "SourceCompleted" -> "completed"
      [] p = "streaming" /\ e = "SourceFailed"    -> "errored"
      [] p \in {"created", "streaming", "executing"} /\ e = "Cancel" -> "cancelled"
      [] p \in Terminal /\ e = "Cancel"            -> p
      [] OTHER -> "none"

\* Move x's phase by event e; never an undefined pair.
Go(x, e) == [x EXCEPT !.phase = Transition(x.phase, e)]
NoUndefinedTransition == s.phase /= "none"

Init ==
    \E endKind \in {"complete", "error"}, srcLoads \in BOOLEAN, panicky \in BOOLEAN,
      hasDispatcher \in BOOLEAN, inline \in BOOLEAN :
        /\ srcLoads => hasDispatcher
        /\ s = [hasDispatcher |-> hasDispatcher, inline |-> inline,
             phase |-> "created", srcAlive |-> TRUE, srcWaker |-> FALSE,
             produced |-> 0, taken |-> 0, ended |-> FALSE, endKind |-> endKind,
             srcLoads |-> srcLoads, load |-> "none", loadWaker |-> FALSE,
             exec |-> "none", execWaker |-> FALSE, panicky |-> panicky,
             started |-> 0, closed |-> 0, open |-> 0,
             responses |-> << >>, consumer |-> "idle", woken |-> FALSE,
             lastFrom |-> "created", lastOut |-> "-", panics |-> 0,
             droppedIn |-> "-"]

\* ---- one poll_next ---------------------------------------------------------

\* The execution of the current event after one poll of it (:590-601).
AfterExec(x, r) ==
    CASE r = "ready" ->
            [Go(x, "ResponseReady") EXCEPT !.responses = Append(x.responses, x.taken),
                      !.exec = "none", !.open = 0, !.closed = x.closed + 1,
                      !.execWaker = FALSE, !.lastOut = "some"]
      [] r = "pending" ->
            [x EXCEPT !.exec = "pending", !.execWaker = TRUE, !.lastOut = "pending"]
      \* A resolver panics: the unwind leaves the poll. The execution's
      \* locals are dropped by the unwind (ExecuteHooks::drop runs
      \* on_execute_cancelled; the event's scope goes), and so is the mapper
      \* ResponseStream moved out for the poll: Drop, Cancel.
      [] r = "panic" ->
            [Go(x, "Cancel") EXCEPT !.exec = "none", !.open = 0, !.closed = x.closed + 1,
                      !.srcAlive = FALSE, !.srcWaker = FALSE, !.execWaker = FALSE,
                      !.loadWaker = FALSE,
                      !.load = IF x.load \in {"queued", "inflight"} THEN "none" ELSE x.load,
                      !.panics = x.panics + 1, !.lastOut = "panic"]

ExecOutcomes(x, fresh) ==
    { AfterExec(x, r) :
        r \in (IF fresh /\ x.inline THEN {"ready"}
               ELSE IF fresh THEN {"ready", "pending"}
               ELSE IF x.exec = "ready" THEN {"ready"} ELSE {"pending"})
              \cup (IF x.panicky /\ x.exec /= "ready" THEN {"panic"} ELSE {}) }

\* The source yields its next event: a new execution starts (:565-575).
StartEvent(x) ==
    [Go(x, "EventReceived") EXCEPT !.taken = x.taken + 1, !.load = "none",
              !.started = x.started + 1, !.open = 1, !.exec = "pending",
              !.srcWaker = FALSE, !.loadWaker = FALSE]

\* The source has an event ready (its load, if any, done).
Pulled(x) == ExecOutcomes(StartEvent(x), TRUE)

SourceOutcomes(x) ==
    IF x.srcLoads /\ x.taken < x.produced /\ x.load \in {"none", "queued"}
    \* The source queues its key and is pending (the LoadFuture keeps the
    \* waker); the driver sees keys queued and starts a wave, which
    \* finishes at once (the source is polled again and yields) or later.
    THEN Pulled([x EXCEPT !.load = "done"])
         \cup {[x EXCEPT !.load = "inflight", !.loadWaker = TRUE, !.lastOut = "pending"]}
    \* The driver polls the wave in flight first.
    ELSE IF x.srcLoads /\ x.taken < x.produced /\ x.load = "inflight"
    THEN {[x EXCEPT !.loadWaker = TRUE, !.lastOut = "pending"]}
    ELSE IF x.taken < x.produced THEN Pulled(x)
    ELSE IF x.ended
    THEN IF x.endKind = "complete"
         THEN {[Go(x, "SourceCompleted") EXCEPT !.srcAlive = FALSE, !.srcWaker = FALSE,
                         !.loadWaker = FALSE, !.lastOut = "nil"]}
         ELSE {[Go(x, "SourceFailed") EXCEPT !.srcAlive = FALSE, !.srcWaker = FALSE,
                         !.loadWaker = FALSE, !.responses = Append(x.responses, 0),
                         !.lastOut = "some"]}
    ELSE {[x EXCEPT !.srcWaker = TRUE, !.lastOut = "pending"]}

PollOutcomes(x) ==
    CASE x.phase \in Terminal -> {[x EXCEPT !.lastOut = "nil"]}
      [] x.phase = "executing" -> ExecOutcomes(x, FALSE)
      [] OTHER -> SourceOutcomes(IF x.phase = "created" THEN Go(x, "Polled") ELSE x)

PollStep ==
    /\ s.consumer /= "gone" /\ s.panics < 3
    /\ \E n \in PollOutcomes([s EXCEPT !.woken = FALSE, !.lastFrom = s.phase]) :
         s' = [n EXCEPT !.consumer = IF n.lastOut = "pending" THEN "waiting" ELSE "idle"]

\* The executor polls the consumer's task once it was woken.
PollWoken == s.consumer = "waiting" /\ s.woken /\ PollStep
\* A new `next()` call, a spurious poll, or a poll after catching a panic.
Poll == PollStep

\* ---- environment ----------------------------------------------------------

WakeSource(x) ==
    IF x.srcWaker THEN [x EXCEPT !.srcWaker = FALSE, !.woken = TRUE] ELSE x

Produce ==
    /\ s.srcAlive /\ ~s.ended /\ s.produced < N
    /\ s' = WakeSource([s EXCEPT !.produced = s.produced + 1])

EndSource ==
    /\ s.srcAlive /\ ~s.ended
    /\ s' = WakeSource([s EXCEPT !.ended = TRUE])

\* The subscription's dispatch wave completes; the load resolves.
WaveDone ==
    /\ s.load = "inflight"
    /\ s' = [s EXCEPT !.load = "done", !.loadWaker = FALSE, !.woken = s.woken \/ s.loadWaker]

ExecDone ==
    /\ s.exec = "pending"
    /\ s' = [s EXCEPT !.exec = "ready", !.execWaker = FALSE, !.woken = s.woken \/ s.execWaker]

\* The consumer drops its pending `next()` future (it lost a select!).
Abandon ==
    /\ s.consumer = "waiting"
    /\ s' = [s EXCEPT !.consumer = "idle"]

\* Drop or close (:288, :611): the mapper's state goes, with the source, the
\* execution (its hooks report the cancellation), and every waker they
\* held; keys queued on the subscription's loaders are aborted with it.
Drop ==
    /\ s.consumer /= "gone"
    /\ s' = [s EXCEPT !.consumer = "gone",
                      !.phase = Transition(s.phase, "Cancel"),
                      !.srcAlive = FALSE, !.exec = "none", !.open = 0,
                      !.closed = s.closed + s.open,
                      !.srcWaker = FALSE, !.execWaker = FALSE, !.loadWaker = FALSE,
                      !.load = IF s.load \in {"queued", "inflight"} THEN "none" ELSE s.load,
                      !.droppedIn = s.phase]

Gone == s.consumer = "gone" /\ UNCHANGED vars

Next == Poll \/ Produce \/ EndSource \/ WaveDone \/ ExecDone \/ Abandon \/ Drop \/ Gone

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Produce \/ EndSource) /\ WF_vars(WaveDone) /\ WF_vars(ExecDone)
        /\ WF_vars(PollWoken)

-----------------------------------------------------------------------------
\* Properties.

NumEvents(seq) == Len(SelectSeq(seq, LAMBDA r : r > 0))

\* Exactly one response per source event, in source order; a source error
\* is one final response.
InOrderExactlyOnce ==
    \A i \in 1..Len(s.responses) :
        s.responses[i] = i \/ (s.responses[i] = 0 /\ i = Len(s.responses))
\* Completion and errors lose nothing that was produced before them.
NoneLost ==
    /\ s.phase = "completed" => Len(s.responses) = s.produced
    /\ s.phase = "errored" => NumEvents(s.responses) = s.produced
                              /\ s.responses[Len(s.responses)] = 0
\* The stream holds at most the event it is executing (the source buffers);
\* only a drop or a poll that unwinds discards it.
AtMostOneEventHeld ==
    (s.consumer /= "gone" /\ s.panics = 0) =>
        s.taken = NumEvents(s.responses) + (IF s.exec /= "none" THEN 1 ELSE 0)
\* A finished stream owns nothing: no source, no execution, no waker.
TerminalOwnsNothing ==
    s.phase \in Terminal =>
        ~s.srcAlive /\ s.exec = "none" /\ ~s.srcWaker /\ ~s.execWaker /\ ~s.loadWaker
\* Dropping or closing releases everything at once, in every phase,
\* including the subscription's queued keys.
DroppedOwnsNothing ==
    s.consumer = "gone" =>
        /\ s.phase \in Terminal /\ ~s.srcAlive /\ s.exec = "none"
        /\ s.load \notin {"queued", "inflight"}
\* Every execution's hooks run once: started = ended or cancelled + running.
HooksBalanced ==
    /\ s.started = s.closed + s.open
    /\ s.open = (IF s.exec \in {"pending", "ready"} THEN 1 ELSE 0)
\* Fused: a finished stream returns None.
FusedAfterTerminal == s.lastFrom \in Terminal => s.lastOut \in {"nil", "-"}
\* A poll that unwound leaves the stream finished, its source released
\* (a transport that catches the panic can poll or drop it safely).
UnwoundOwnsNothing == s.panics > 0 => s.phase \in Terminal /\ ~s.srcAlive
PollAfterPanicIsNone == s.panics <= 1
\* No response once finished.
NothingAfterTerminal ==
    [][s.phase \in Terminal => s'.responses = s.responses]_vars
\* No lost wake-up: a pending `next()` is eventually answered (or abandoned,
\* or the stream dropped), whatever the source awaits.
NextResolves == s.consumer = "waiting" ~> s.consumer /= "waiting"

\* The compiled plan completes each event within the poll that received it.
InlineNeverExecuting == s.inline => s.phase /= "executing" /\ s.exec = "none"

\* Probes: each must be violated (reachable).
ProbeCompleted == ~(s.phase = "completed" /\ Len(s.responses) = N)
ProbeErrored == ~(s.phase = "errored" /\ Len(s.responses) > 1)
ProbeExecutingWithNextQueued == ~(s.phase = "executing" /\ s.exec = "pending" /\ s.produced > s.taken)
ProbeDroppedMidEvent == ~(s.droppedIn = "executing")
ProbeDroppedWaiting == ~(s.droppedIn = "streaming")
ProbeDroppedUnpolled == ~(s.droppedIn = "created")
ProbeAbandonedMidEvent == ~(s.consumer = "idle" /\ s.exec = "pending" /\ s.execWaker)
ProbeSourceLoadInFlight == ~(s.load = "inflight" /\ s.consumer = "waiting")
ProbeSourceLoadDispatched == ~(s.srcLoads /\ Len(s.responses) = N)
ProbePanicked == ~(s.panics > 0)
ProbeFusedPoll == ~(s.lastFrom \in Terminal /\ s.lastOut = "nil")
ProbeInlineCompleted == ~(s.inline /\ s.phase = "completed" /\ Len(s.responses) = N)
ProbeInlinePanicked == ~(s.inline /\ s.panics > 0)
ProbeInlineSourceLoad == ~(s.inline /\ s.srcLoads /\ Len(s.responses) = N)
=============================================================================
