-------------------------- MODULE IncrementalDispatch --------------------------
\* Dataloader dispatch for incremental work: the publisher loop
\* (src/incremental/publisher.rs, `publish`) and the request's
\* `BatchDispatcher`, driven by a consumer that polls or stops polling,
\* including chained follow-up waves (`ChainedDispatch::run`) and cooperative
\* `Cancellation` on the top-of-loop resume path (CD-2).
\*
\* After the initial payload, a deferred grouped field set `g` waits on a
\* load (its key is queued on the request's loaders, and its `load_batch` may
\* chain into a downstream loader wave under a one-shot dispatcher) and a
\* stream `s` (an async list) may have its next item ready at every poll
\* (`Endless`) or wait for it like any source. The loop, as in the code:
\*   top     (CD-2, Fixes) if `cancelled`, return `None` immediately so no
\*           top-of-loop wave or stream batch starts after timeout;
\*           (I-6, Fixes) if a stream is about to resume, units are
\*           running and keys are queued, run a chained wave first
\*           (`ChainedDispatch::run(d, cancellation).await`);
\*           then resumed streams restart;
\*   start   poll every running unit once (`poll_once`, outside the
\*           driver): the stream's batch takes its item if one is ready;
\*           `g` finishes if its key was loaded;
\*   decide  a payload with entries is emitted (YieldOnce: suspended until
\*           the consumer polls again); else, with a stream to resume, back
\*           to top; else wait;
\*   wait    `drive(NextCompletions)`: DispatchDriver.tla's driver, which
\*           starts a chained wave when every running unit is pending with keys
\*           queued (unless cancelled), and otherwise returns Pending with the
\*           units' wakers registered.
\*
\* `Fixes = FALSE` (asis/IncrementalDispatchAsIs.cfg) is the loop without
\* the top-of-loop wave: an endless ready stream keeps the loop from ever
\* reaching `wait`, so `g`'s key is never dispatched (`DeferredLoadResolves`
\* fails). `Fixes = TRUE` (IncrementalDispatch.cfg) passes with chained waves
\* and cancellation verified.
EXTENDS Naturals

CONSTANT Fixes

VARIABLES pc, gst, sst, resume, entries, consumer, woken, endless, emitted,
          cancelled, waveWhileCancelled

vars == <<pc, gst, sst, resume, entries, consumer, woken, endless, emitted,
          cancelled, waveWhileCancelled>>

\* gst: "computing" (has not queued its key yet: it does at its next poll),
\*      "queued" (pending, primary key queued),
\*      "inflight" (primary wave in flight),
\*      "chained_queued" (primary wave suspended on a chained downstream key),
\*      "chained_inflight" (downstream chained wave in flight via ChainedDispatch),
\*      "loaded" (its waker fired: finishes when polled),
\*      "done" (delivered).
\* sst: "running" (batch waiting for an item), "ready" (an item is ready
\*      for the running batch), "resume" (batch done, in `graph.resume`).
\* consumer: "polling" (inside poll_next), "waiting" (got Pending, awaits
\*      its waker), "away" (holds the payload, not polling yet).
TypeOK ==
    /\ pc \in {"top", "dispatching", "start", "decide", "wait", "waveInWait",
               "emitted", "dropped", "cancelled"}
    /\ gst \in {"computing", "queued", "inflight", "chained_queued",
                "chained_inflight", "loaded", "done"}
    /\ sst \in {"running", "ready", "resume"}
    /\ resume \in BOOLEAN /\ entries \in BOOLEAN /\ woken \in BOOLEAN /\ endless \in BOOLEAN
    /\ consumer \in {"polling", "waiting", "away"}
    /\ emitted \in 0..3
    /\ cancelled \in BOOLEAN
    /\ waveWhileCancelled \in BOOLEAN

\* Right after the initial payload was taken: g is waiting on its key, the
\* stream's first batch is queued to start.
Init ==
    /\ pc = "top" /\ gst \in {"computing", "queued"} /\ sst = "resume" /\ resume = TRUE
    /\ entries = FALSE /\ consumer = "polling" /\ woken = FALSE
    /\ endless \in BOOLEAN /\ emitted = 0
    /\ cancelled = FALSE /\ waveWhileCancelled = FALSE

KeysQueued == gst = "queued"
GRunning == gst /= "done"

Top ==
    /\ pc = "top" /\ consumer = "polling"
    /\ IF Fixes /\ cancelled
       THEN \* CD-2: cooperative cancellation exits publish() before starting waves or streams.
            /\ pc' = "cancelled"
            /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted,
                           cancelled, waveWhileCancelled>>
       ELSE IF Fixes /\ resume /\ GRunning /\ KeysQueued
            THEN /\ pc' = "dispatching" /\ gst' = "inflight"
                 /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
                 /\ UNCHANGED <<sst, resume, entries, consumer, woken, endless, emitted, cancelled>>
            ELSE /\ pc' = "start"
                 /\ sst' = IF resume THEN "running" ELSE sst
                 /\ resume' = FALSE
                 /\ UNCHANGED <<gst, entries, consumer, woken, endless, emitted,
                                cancelled, waveWhileCancelled>>

\* `ChainedDispatch::run(d, cancellation).await` at the top:
\* - If primary queued a chained downstream key, spawn chained wave (unless cancelled).
\* - Pending until primary (and any chained wave) finishes.
DispatchSpawnChained ==
    /\ pc = "dispatching" /\ consumer = "polling" /\ gst = "chained_queued"
    /\ IF cancelled
       THEN \* Suppressed by cancellation -> Pending -> outer StreamTimeout aborts.
            /\ pc' = "cancelled"
            /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted,
                           cancelled, waveWhileCancelled>>
       ELSE /\ gst' = "chained_inflight"
            /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
            /\ UNCHANGED <<pc, sst, resume, entries, consumer, woken, endless, emitted, cancelled>>

DispatchPending ==
    /\ pc = "dispatching" /\ consumer = "polling" /\ gst \in {"inflight", "chained_inflight"}
    /\ consumer' = "waiting"
    /\ UNCHANGED <<pc, gst, sst, resume, entries, woken, endless, emitted,
                   cancelled, waveWhileCancelled>>

DispatchDone ==
    /\ pc = "dispatching" /\ consumer = "polling" /\ gst = "loaded"
    /\ pc' = "top"
    /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted,
                   cancelled, waveWhileCancelled>>

\* Primary wave either resolves directly or suspends on a chained downstream key
\* (only modeled under `Fixes = TRUE` so `asis/IncrementalDispatchAsIs.cfg` stays faithful to I-6).
PrimaryQueuesChained ==
    /\ Fixes
    /\ gst = "inflight"
    /\ gst' = "chained_queued"
    /\ woken' = TRUE
    /\ UNCHANGED <<pc, sst, resume, entries, consumer, endless, emitted,
                   cancelled, waveWhileCancelled>>

\* The batch loader finishes the wave (primary or chained): g's load resolves,
\* its waker (and the task polling the wave) is woken.
WaveDone ==
    /\ gst \in {"inflight", "chained_inflight"}
    /\ gst' = "loaded"
    /\ woken' = TRUE
    /\ UNCHANGED <<pc, sst, resume, entries, consumer, endless, emitted,
                   cancelled, waveWhileCancelled>>

\* The source produces an item for the running batch (an endless ready
\* source has one at every poll; see Start).
ItemArrives ==
    /\ sst = "running" /\ ~endless
    /\ sst' = "ready" /\ woken' = TRUE
    /\ UNCHANGED <<pc, gst, resume, entries, consumer, endless, emitted,
                   cancelled, waveWhileCancelled>>

\* poll_once over the running units.
Start ==
    /\ pc = "start" /\ consumer = "polling"
    /\ LET sDone == sst = "ready" \/ (sst = "running" /\ endless)
           gDone == gst = "loaded"
       IN /\ sst' = IF sDone THEN "resume" ELSE sst
          /\ resume' = sDone
          /\ gst' = CASE gDone -> "done" [] gst = "computing" -> "queued" [] OTHER -> gst
          /\ entries' = (sDone \/ gDone)
    /\ pc' = "decide"
    /\ UNCHANGED <<consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>

Decide ==
    /\ pc = "decide" /\ consumer = "polling"
    /\ IF entries
       THEN /\ pc' = "emitted" /\ entries' = FALSE /\ consumer' = "away"
            /\ emitted' = IF emitted < 3 THEN emitted + 1 ELSE emitted
            /\ UNCHANGED <<gst, sst, resume, woken, endless, cancelled, waveWhileCancelled>>
       ELSE IF resume
            THEN /\ pc' = "top" /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
            ELSE /\ pc' = "wait" /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>

\* drive(NextCompletions): a unit that can finish finishes; else, every unit
\* pending with keys queued starts a wave (unless cancelled); else Pending (wakers registered).
Wait ==
    /\ pc = "wait" /\ consumer = "polling"
    /\ IF sst = "ready" \/ gst = "loaded"
       THEN /\ pc' = "start" /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
       ELSE IF KeysQueued /\ ~cancelled
            THEN /\ pc' = "waveInWait" /\ gst' = "inflight"
                 /\ waveWhileCancelled' = (waveWhileCancelled \/ cancelled)
                 /\ UNCHANGED <<sst, resume, entries, consumer, woken, endless, emitted, cancelled>>
            ELSE IF KeysQueued /\ cancelled
                 THEN /\ pc' = "cancelled"
                      /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
                 ELSE /\ consumer' = "waiting"
                      /\ UNCHANGED <<pc, gst, sst, resume, entries, woken, endless, emitted, cancelled, waveWhileCancelled>>

WaveInWait ==
    /\ pc = "waveInWait" /\ consumer = "polling"
    /\ IF gst = "loaded"
       THEN pc' = "wait" /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
       ELSE IF gst = "chained_queued"
            THEN IF cancelled
                 THEN pc' = "cancelled" /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
                 ELSE gst' = "chained_inflight" /\ UNCHANGED <<pc, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
            ELSE consumer' = "waiting"
                 /\ UNCHANGED <<pc, gst, sst, resume, entries, woken, endless, emitted, cancelled, waveWhileCancelled>>

\* Consumer polling and cancellation actions.
TakeAndPoll ==
    /\ consumer = "away" /\ pc = "emitted"
    /\ consumer' = "polling" /\ pc' = "top" /\ woken' = FALSE
    /\ UNCHANGED <<gst, sst, resume, entries, endless, emitted, cancelled, waveWhileCancelled>>
WokenPoll ==
    /\ consumer = "waiting" /\ woken
    /\ consumer' = "polling" /\ woken' = FALSE
    /\ UNCHANGED <<pc, gst, sst, resume, entries, endless, emitted, cancelled, waveWhileCancelled>>
CancelFires ==
    /\ Fixes
    /\ ~cancelled
    /\ pc \notin {"dropped", "cancelled"}
    /\ gst /= "done"
    /\ cancelled' = TRUE
    /\ UNCHANGED <<pc, gst, sst, resume, entries, consumer, woken, endless, emitted, waveWhileCancelled>>
TimeoutAbortsWaiting ==
    /\ Fixes
    /\ cancelled
    /\ consumer \in {"waiting", "away"}
    /\ pc \notin {"dropped", "cancelled"}
    /\ pc' = "cancelled"
    /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>
Drop ==
    /\ pc \notin {"dropped", "cancelled"}
    /\ pc' = "dropped"
    /\ UNCHANGED <<gst, sst, resume, entries, consumer, woken, endless, emitted, cancelled, waveWhileCancelled>>

Finished == (pc \in {"dropped", "cancelled"} \/ gst = "done") /\ UNCHANGED vars

Next ==
    \/ Top \/ DispatchSpawnChained \/ DispatchPending \/ DispatchDone
    \/ PrimaryQueuesChained \/ WaveDone \/ ItemArrives \/ Start \/ Decide
    \/ Wait \/ WaveInWait \/ TakeAndPoll \/ WokenPoll
    \/ CancelFires \/ TimeoutAbortsWaiting \/ Drop \/ Finished

Fairness ==
    /\ WF_vars(Top) /\ WF_vars(DispatchSpawnChained) /\ WF_vars(DispatchPending)
    /\ WF_vars(DispatchDone) /\ WF_vars(WaveDone) /\ WF_vars(ItemArrives)
    /\ WF_vars(Start) /\ WF_vars(Decide) /\ WF_vars(Wait) /\ WF_vars(WaveInWait)
    /\ WF_vars(TakeAndPoll) /\ WF_vars(WokenPoll) /\ WF_vars(TimeoutAbortsWaiting)
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* A waiting consumer is never left without a wake-up while something it
\* waits for has happened (unless cancelled, where StreamTimeout aborts).
NoLostWakeup ==
    (consumer = "waiting" /\ ~cancelled /\ (gst = "loaded" \/ (sst = "ready" /\ pc \notin {"dispatching", "waveInWait", "dropped", "cancelled"})))
        => woken

\* CD-2: No wave may be started once cancellation has fired.
NoWaveStartedWhenCancelled == ~waveWhileCancelled

\* A deferred unit's load is dispatched and the unit delivered, unless the
\* stream is dropped or cancelled by timeout, as long as the consumer keeps polling.
DeferredLoadResolves == <>(gst = "done" \/ pc \in {"dropped", "cancelled"})

ProbeChainedWaveAtTop == ~(pc = "dispatching" /\ gst = "chained_inflight")
ProbeCancelledAtTop == ~(pc = "cancelled" /\ resume /\ KeysQueued)
ProbeEndlessItemsEmitted == ~(endless /\ emitted >= 2)
ProbeWaveAtTop == pc /= "dispatching"
ProbeWaveInWait == pc /= "waveInWait"
ProbeConsumerParked == ~(consumer = "waiting" /\ gst = "inflight")
ProbeDeferredDone == gst /= "done"
=============================================================================
