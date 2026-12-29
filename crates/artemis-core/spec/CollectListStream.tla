----------------------- MODULE CollectListStream ------------------------
\* Model of the explicit `CollectListStream` / `CollectStreamFuture` state
\* machine in `crates/artemis-core/src/incremental/list_stream.rs`.
\*
\* `CollectTransition(p, ev)` mirrors `collect_transition` row-for-row across
\* all 30 `(CollectPhase, CollectEvent)` pairs, pinned by
\* `incremental::list_stream::tests::collect_transition_agrees_with_spec_on_every_pair`.
EXTENDS Naturals

MaxItems == 2
MaxRepolls == 1

\* ---------------------------------------------------------------------------
\* Pure transition table (3 phases x 10 events = 30 pairs).

CollectTransition(p, ev) ==
    CASE p = "AwaitingStream" /\ ev = "PollEntered"     -> [ph |-> "AwaitingStream", act |-> "PollSetup"]
      [] p = "AwaitingStream" /\ ev = "CancelObserved"  -> [ph |-> "Done",           act |-> "ReturnCancelled"]
      [] p = "AwaitingStream" /\ ev = "SetupPending"    -> [ph |-> "AwaitingStream", act |-> "RestoreAndPend"]
      [] p = "AwaitingStream" /\ ev = "SetupReadyOk"    -> [ph |-> "Polling",        act |-> "DrainStream"]
      [] p = "AwaitingStream" /\ ev = "SetupReadyErr"   -> [ph |-> "Done",           act |-> "ReturnErr"]
      [] p = "AwaitingStream" /\ ev \in {"StreamPending", "StreamExhausted", "StreamError"}
                                                        -> [ph |-> "AwaitingStream", act |-> "Invalid"]
      [] p = "AwaitingStream" /\ ev = "PanicUnwind"     -> [ph |-> "Done",           act |-> "DisposeOnUnwind"]
      [] p = "AwaitingStream" /\ ev = "Drop"            -> [ph |-> "Done",           act |-> "DropResources"]

      [] p = "Polling" /\ ev = "PollEntered"            -> [ph |-> "Polling",        act |-> "DrainStream"]
      [] p = "Polling" /\ ev = "CancelObserved"         -> [ph |-> "Done",           act |-> "ReturnCancelled"]
      [] p = "Polling" /\ ev \in {"SetupPending", "SetupReadyOk", "SetupReadyErr"}
                                                        -> [ph |-> "Polling",        act |-> "Invalid"]
      [] p = "Polling" /\ ev = "StreamPending"          -> [ph |-> "Polling",        act |-> "RestoreAndPend"]
      [] p = "Polling" /\ ev = "StreamExhausted"        -> [ph |-> "Done",           act |-> "ReturnOk"]
      [] p = "Polling" /\ ev = "StreamError"            -> [ph |-> "Done",           act |-> "ReturnErr"]
      [] p = "Polling" /\ ev = "PanicUnwind"            -> [ph |-> "Done",           act |-> "DisposeOnUnwind"]
      [] p = "Polling" /\ ev = "Drop"                   -> [ph |-> "Done",           act |-> "DropResources"]

      [] p = "Done" /\ ev \in {"PollEntered", "CancelObserved"}
                                                        -> [ph |-> "Done",           act |-> "PanicPolledAfterDone"]
      [] p = "Done" /\ ev \in {"SetupPending", "SetupReadyOk", "SetupReadyErr",
                               "StreamPending", "StreamExhausted", "StreamError", "PanicUnwind"}
                                                        -> [ph |-> "Done",           act |-> "Invalid"]
      [] p = "Done" /\ ev = "Drop"                      -> [ph |-> "Done",           act |-> "Noop"]
      [] OTHER -> [ph |-> "invalid", act |-> "Invalid"]

\* Actions that release every owned `setup_fut`, `stream`, and `builder`. Poll and
\* drop effects below derive from the prescribed action, so a wrong row in
\* `CollectTransition` violates an invariant or loses a probe.
Releases(act) ==
    act \in {"ReturnOk", "ReturnErr", "ReturnCancelled", "DisposeOnUnwind", "DropResources"}

\* Outcome the caller observes after `act`.
OutcomeAfter(act, old) ==
    CASE act = "ReturnOk"        -> "Ok"
      [] act = "ReturnErr"       -> "Err"
      [] act = "ReturnCancelled" -> "Cancelled"
      [] act = "DisposeOnUnwind" -> "Panicked"
      [] act = "RestoreAndPend"  -> "Running"
      [] OTHER                   -> old

VARIABLES
    entry,             \* "SyncReady" | "SyncErr" | "AsyncSetup"
    futKind,           \* "Init" | "ReadyOk" | "ReadyErr" | "PendingFuture" | "Dropped"
    phase,             \* "None" | "AwaitingStream" | "Polling" | "Done"
    setupAlive,        \* BoxFuture<Result<ItemStream, FieldError>> owned
    streamAlive,       \* ItemStream owned
    streamState,       \* "None" | "Active" | "Exhausted" | "Errored" | "Panicked" | "Cancelled"
    builderItems,      \* items currently retained inside ResolvedListBuilder
    produced,          \* items yielded by ItemStream so far
    delivered,         \* items returned in Ok(ResolvedValue)
    outcome,           \* "Init" | "Running" | "Ok" | "Err" | "Cancelled" | "Panicked" | "Dropped"
    cancelled,         \* Cancellation::is_cancelled()
    polledDeadStream,  \* ItemStream::poll_next invoked after terminal/cancelled
    polledDeadSetup,   \* setup_fut.poll invoked after terminal/cancelled
    polledAfterCancel, \* setup_fut.poll or ItemStream::poll_next invoked when cancelled = TRUE
    repollTrapped,     \* hostile re-poll in Done hit PanicPolledAfterDone
    invalidTransition, \* CollectTransition ever returned Invalid
    repollCount        \* model-only bound on hostile re-polls in Done

vars == <<
    entry, futKind, phase, setupAlive, streamAlive, streamState, builderItems,
    produced, delivered, outcome, cancelled, polledDeadStream, polledDeadSetup,
    polledAfterCancel, repollTrapped, invalidTransition, repollCount
>>

TypeOK ==
    /\ entry \in {"SyncReady", "SyncErr", "AsyncSetup"}
    /\ futKind \in {"Init", "ReadyOk", "ReadyErr", "PendingFuture", "Dropped"}
    /\ phase \in {"None", "AwaitingStream", "Polling", "Done"}
    /\ setupAlive \in BOOLEAN
    /\ streamAlive \in BOOLEAN
    /\ streamState \in {"None", "Active", "Exhausted", "Errored", "Panicked", "Cancelled"}
    /\ builderItems \in 0..MaxItems
    /\ produced \in 0..MaxItems
    /\ delivered \in 0..MaxItems
    /\ outcome \in {"Init", "Running", "Ok", "Err", "Cancelled", "Panicked", "Dropped"}
    /\ cancelled \in BOOLEAN
    /\ polledDeadStream \in BOOLEAN
    /\ polledDeadSetup \in BOOLEAN
    /\ polledAfterCancel \in BOOLEAN
    /\ repollTrapped \in BOOLEAN
    /\ invalidTransition \in BOOLEAN
    /\ repollCount \in 0..MaxRepolls

Init ==
    /\ entry \in {"SyncReady", "SyncErr", "AsyncSetup"}
    /\ futKind = "Init"
    /\ phase = "None"
    /\ setupAlive = FALSE
    /\ streamAlive = FALSE
    /\ streamState = "None"
    /\ builderItems = 0
    /\ produced = 0
    /\ delivered = 0
    /\ outcome = "Init"
    /\ cancelled \in BOOLEAN
    /\ polledDeadStream = FALSE
    /\ polledDeadSetup = FALSE
    /\ polledAfterCancel = FALSE
    /\ repollTrapped = FALSE
    /\ invalidTransition = FALSE
    /\ repollCount = 0

\* Cooperative request cancellation may latch at any point before drop.
CancelLatch ==
    /\ ~cancelled
    /\ outcome /= "Dropped"
    /\ cancelled' = TRUE
    /\ UNCHANGED <<entry, futKind, phase, setupAlive, streamAlive, streamState, builderItems,
                   produced, delivered, outcome, polledDeadStream, polledDeadSetup,
                   polledAfterCancel, repollTrapped, invalidTransition, repollCount>>

\* ===========================================================================
\* CollectListStream::resolve entry transitions
\* ===========================================================================

\* Already cancelled before calling `resolve_stream(ctx)`: returns `Ready(Err(REQUEST_TIMEOUT))`
\* with zero heap allocation and without invoking user resolver or stream.
ResolveAlreadyCancelled ==
    /\ futKind = "Init"
    /\ cancelled
    /\ futKind' = "ReadyErr"
    /\ outcome' = "Cancelled"
    /\ UNCHANGED <<entry, phase, setupAlive, streamAlive, streamState, builderItems,
                   produced, delivered, cancelled, polledDeadStream, polledDeadSetup,
                   polledAfterCancel, repollTrapped, invalidTransition, repollCount>>

\* `resolve_stream(ctx)` returns `ListStreamFuture::Ready(Err(err))`.
ResolveSyncErr ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "SyncErr"
    /\ futKind' = "ReadyErr"
    /\ outcome' = "Err"
    /\ UNCHANGED <<entry, phase, setupAlive, streamAlive, streamState, builderItems,
                   produced, delivered, cancelled, polledDeadStream, polledDeadSetup,
                   polledAfterCancel, repollTrapped, invalidTransition, repollCount>>

\* `resolve_stream(ctx)` returns `ListStreamFuture::Ready(Ok(stream))` and
\* initial sync `drain_ready` finishes `Exhausted` -> `ResolveFuture::Ready(Ok)` (zero box).
ResolveSyncDrainOk ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "SyncReady"
    /\ \E n \in 0..MaxItems :
        /\ futKind' = "ReadyOk"
        /\ streamAlive' = FALSE
        /\ streamState' = "Exhausted"
        /\ builderItems' = 0
        /\ produced' = n
        /\ delivered' = n
        /\ outcome' = "Ok"
        /\ polledAfterCancel' = (polledAfterCancel \/ cancelled)
    /\ UNCHANGED <<entry, phase, setupAlive, cancelled, polledDeadStream, polledDeadSetup,
                   repollTrapped, invalidTransition, repollCount>>

\* Initial sync `drain_ready` hits `Error` -> `ResolveFuture::Ready(Err)` (zero box).
ResolveSyncDrainErr ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "SyncReady"
    /\ \E n \in 0..MaxItems :
        /\ futKind' = "ReadyErr"
        /\ streamAlive' = FALSE
        /\ streamState' = "Errored"
        /\ builderItems' = 0
        /\ produced' = n
        /\ outcome' = "Err"
        /\ polledAfterCancel' = (polledAfterCancel \/ cancelled)
    /\ UNCHANGED <<entry, phase, setupAlive, delivered, cancelled, polledDeadStream,
                   polledDeadSetup, repollTrapped, invalidTransition, repollCount>>

\* Cooperative cancellation latches mid-sync-drain (or right after `Pending`):
\* `stream` and `builder` are dropped immediately and `ResolveFuture::Ready(Err)` is returned (zero box).
ResolveSyncDrainCancelled ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "SyncReady"
    /\ \E n \in 0..MaxItems :
        /\ futKind' = "ReadyErr"
        /\ streamAlive' = FALSE
        /\ streamState' = "Cancelled"
        /\ builderItems' = 0
        /\ produced' = n
        /\ outcome' = "Cancelled"
        /\ cancelled' = TRUE
    /\ UNCHANGED <<entry, phase, setupAlive, delivered, polledDeadStream, polledDeadSetup,
                   polledAfterCancel, repollTrapped, invalidTransition, repollCount>>

\* Initial sync `drain_ready` returns `Pending` -> boxes `CollectStreamFuture::polling`.
ResolveSyncDrainPending ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "SyncReady"
    /\ \E n \in 0..MaxItems :
        /\ futKind' = "PendingFuture"
        /\ phase' = "Polling"
        /\ streamAlive' = TRUE
        /\ streamState' = "Active"
        /\ builderItems' = n
        /\ produced' = n
        /\ outcome' = "Running"
        /\ polledAfterCancel' = (polledAfterCancel \/ cancelled)
    /\ UNCHANGED <<entry, setupAlive, delivered, cancelled, polledDeadStream, polledDeadSetup,
                   repollTrapped, invalidTransition, repollCount>>

\* `resolve_stream(ctx)` returns `ListStreamFuture::Pending(fut)` -> single box
\* `CollectStreamFuture::awaiting` (or immediate `Ready(Err)` if cancellation latched
\* during `resolve_stream(ctx)`).
ResolveAsyncSetup ==
    /\ futKind = "Init"
    /\ ~cancelled
    /\ entry = "AsyncSetup"
    /\ \E cancelDuringResolve \in BOOLEAN :
        IF cancelDuringResolve
        THEN /\ futKind' = "ReadyErr"
             /\ phase' = "None"
             /\ setupAlive' = FALSE
             /\ outcome' = "Cancelled"
             /\ cancelled' = TRUE
        ELSE /\ futKind' = "PendingFuture"
             /\ phase' = "AwaitingStream"
             /\ setupAlive' = TRUE
             /\ outcome' = "Running"
             /\ UNCHANGED cancelled
    /\ UNCHANGED <<entry, streamAlive, streamState, builderItems, produced, delivered,
                   polledDeadStream, polledDeadSetup, polledAfterCancel,
                   repollTrapped, invalidTransition, repollCount>>

\* ===========================================================================
\* CollectStreamFuture::poll in AwaitingStream
\* ===========================================================================

\* Cooperative cancellation observed upon entering `poll` in `AwaitingStream`.
PollSetupCancelledOnEntry ==
    /\ futKind = "PendingFuture"
    /\ phase = "AwaitingStream"
    /\ cancelled
    /\ LET r == CollectTransition(phase, "CancelObserved")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ setupAlive' = (setupAlive /\ ~Releases(r.act))
          /\ polledAfterCancel' = (polledAfterCancel \/ r.act = "PollSetup")
          /\ outcome' = OutcomeAfter(r.act, outcome)
    /\ UNCHANGED <<entry, futKind, streamAlive, streamState, builderItems, produced,
                   delivered, cancelled, polledDeadStream, polledDeadSetup,
                   repollTrapped, repollCount>>

\* `setup_fut.poll(cx)` returns `Poll::Pending` (and optionally cancellation latches
\* during `setup_fut.poll`).
PollSetupPending ==
    /\ futKind = "PendingFuture"
    /\ phase = "AwaitingStream"
    /\ ~cancelled
    /\ \E cancelDuringPoll \in BOOLEAN :
        LET r0 == CollectTransition(phase, "PollEntered")
            ev == IF cancelDuringPoll THEN "CancelObserved" ELSE "SetupPending"
            r1 == CollectTransition(r0.ph, ev)
        IN /\ r0.act = "PollSetup"
           /\ phase' = r1.ph
           /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
           /\ polledDeadSetup' = (polledDeadSetup \/ (r0.act = "PollSetup" /\ ~setupAlive))
           /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "PollSetup" /\ cancelled))
           /\ cancelled' = cancelDuringPoll
           /\ setupAlive' = (setupAlive /\ ~Releases(r1.act))
           /\ outcome' = OutcomeAfter(r1.act, outcome)
           /\ UNCHANGED <<entry, futKind, streamAlive, streamState, builderItems, produced,
                          delivered, polledDeadStream, repollTrapped, repollCount>>

\* `setup_fut.poll(cx)` returns `Poll::Ready(Err(err))`: drops `setup_fut`, enters `Done`.
PollSetupReadyErr ==
    /\ futKind = "PendingFuture"
    /\ phase = "AwaitingStream"
    /\ ~cancelled
    /\ LET r0 == CollectTransition(phase, "PollEntered")
           r1 == CollectTransition(r0.ph, "SetupReadyErr")
       IN /\ r0.act = "PollSetup"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadSetup' = (polledDeadSetup \/ (r0.act = "PollSetup" /\ ~setupAlive))
          /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "PollSetup" /\ cancelled))
          /\ setupAlive' = (setupAlive /\ ~Releases(r1.act))
          /\ outcome' = OutcomeAfter(r1.act, outcome)
    /\ UNCHANGED <<entry, futKind, streamAlive, streamState, builderItems, produced,
                   delivered, cancelled, polledDeadStream, repollTrapped, repollCount>>

\* `setup_fut.poll(cx)` unwinds with a panic: `self.state` was already `Done`,
\* `setup_fut` drops on unwind.
PollSetupPanic ==
    /\ futKind = "PendingFuture"
    /\ phase = "AwaitingStream"
    /\ ~cancelled
    /\ LET r0 == CollectTransition(phase, "PollEntered")
           r1 == CollectTransition(r0.ph, "PanicUnwind")
       IN /\ r0.act = "PollSetup"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadSetup' = (polledDeadSetup \/ (r0.act = "PollSetup" /\ ~setupAlive))
          /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "PollSetup" /\ cancelled))
          /\ setupAlive' = (setupAlive /\ ~Releases(r1.act))
          /\ outcome' = OutcomeAfter(r1.act, outcome)
    /\ UNCHANGED <<entry, futKind, streamAlive, streamState, builderItems, produced,
                   delivered, cancelled, polledDeadStream, repollTrapped, repollCount>>

\* `setup_fut.poll(cx)` returns `Poll::Ready(Ok(stream))` -> drops `setup_fut`,
\* transitions to `Polling`, and drains immediately in the same poll with real `cx`!
\* Covers all 5 drain outcomes (`Exhausted`, `Error`, `Pending`, `Cancelled`, `Panic`).
PollSetupReadyOkAndDrain ==
    /\ futKind = "PendingFuture"
    /\ phase = "AwaitingStream"
    /\ ~cancelled
    /\ \E n \in 0..MaxItems,
          drainRes \in {"Exhausted", "Error", "Pending", "Cancelled", "Panic"} :
        LET r0 == CollectTransition(phase, "PollEntered")
            r1 == CollectTransition(r0.ph, "SetupReadyOk")
            ev2 == CASE drainRes = "Exhausted" -> "StreamExhausted"
                     [] drainRes = "Error"     -> "StreamError"
                     [] drainRes = "Pending"   -> "StreamPending"
                     [] drainRes = "Cancelled" -> "CancelObserved"
                     [] drainRes = "Panic"     -> "PanicUnwind"
            r2 == CollectTransition(r1.ph, ev2)
        IN /\ r0.act = "PollSetup"
           /\ phase' = r2.ph
           /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid"
                                                      \/ r1.act = "Invalid"
                                                      \/ r2.act = "Invalid")
           /\ polledDeadSetup' = (polledDeadSetup \/ (r0.act = "PollSetup" /\ ~setupAlive))
           /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "PollSetup" /\ cancelled))
           /\ setupAlive' = (r1.act /= "DrainStream")
           /\ streamAlive' = (r1.act = "DrainStream" /\ ~Releases(r2.act))
           /\ streamState' = CASE drainRes = "Exhausted" -> "Exhausted"
                               [] drainRes = "Error"     -> "Errored"
                               [] drainRes = "Pending"   -> "Active"
                               [] drainRes = "Cancelled" -> "Cancelled"
                               [] drainRes = "Panic"     -> "Panicked"
           /\ produced' = n
           /\ builderItems' = IF r1.act = "DrainStream" /\ ~Releases(r2.act) THEN n ELSE 0
           /\ delivered' = IF r2.act = "ReturnOk" THEN n ELSE delivered
           /\ outcome' = OutcomeAfter(r2.act, outcome)
           /\ cancelled' = IF drainRes = "Cancelled" THEN TRUE ELSE cancelled
           /\ UNCHANGED <<entry, futKind, polledDeadStream, repollTrapped, repollCount>>

\* ===========================================================================
\* CollectStreamFuture::poll in Polling
\* ===========================================================================

\* Cooperative cancellation observed upon entering `poll` in `Polling`.
PollDrainCancelledOnEntry ==
    /\ futKind = "PendingFuture"
    /\ phase = "Polling"
    /\ cancelled
    /\ LET r == CollectTransition(phase, "CancelObserved")
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ polledAfterCancel' = (polledAfterCancel \/ r.act = "DrainStream")
          /\ streamAlive' = (streamAlive /\ ~Releases(r.act))
          /\ streamState' = IF Releases(r.act) THEN "Cancelled" ELSE streamState
          /\ builderItems' = IF Releases(r.act) THEN 0 ELSE builderItems
          /\ outcome' = OutcomeAfter(r.act, outcome)
    /\ UNCHANGED <<entry, futKind, setupAlive, produced, delivered, cancelled,
                   polledDeadStream, polledDeadSetup, repollTrapped, repollCount>>

\* `drain_ready` yields 0 or 1 item (within bound) and hits `Pending` (optionally
\* cancellation latches during `poll_next` / mid-drain).
PollDrainPending ==
    /\ futKind = "PendingFuture"
    /\ phase = "Polling"
    /\ ~cancelled
    /\ \E delta \in 0..1, cancelDuringPoll \in BOOLEAN :
        /\ produced + delta <= MaxItems
        /\ LET r0 == CollectTransition(phase, "PollEntered")
               ev == IF cancelDuringPoll THEN "CancelObserved" ELSE "StreamPending"
               r1 == CollectTransition(r0.ph, ev)
           IN /\ r0.act = "DrainStream"
              /\ phase' = r1.ph
              /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
              /\ polledDeadStream' = (polledDeadStream \/ (r0.act = "DrainStream" /\ (~streamAlive \/ streamState /= "Active")))
              /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "DrainStream" /\ cancelled))
              /\ produced' = produced + delta
              /\ cancelled' = cancelDuringPoll
              /\ streamAlive' = (streamAlive /\ ~Releases(r1.act))
              /\ streamState' = IF Releases(r1.act) THEN "Cancelled" ELSE "Active"
              /\ builderItems' = IF Releases(r1.act) THEN 0 ELSE builderItems + delta
              /\ outcome' = OutcomeAfter(r1.act, outcome)
              /\ UNCHANGED <<entry, futKind, setupAlive, delivered, polledDeadSetup,
                             repollTrapped, repollCount>>

\* `drain_ready` reaches `Exhausted`: drops `stream`, returns `Ok(builder.into_resolved())`,
\* transitions to `Done`.
PollDrainExhausted ==
    /\ futKind = "PendingFuture"
    /\ phase = "Polling"
    /\ ~cancelled
    /\ \E delta \in 0..1 :
        /\ produced + delta <= MaxItems
        /\ LET r0 == CollectTransition(phase, "PollEntered")
               r1 == CollectTransition(r0.ph, "StreamExhausted")
           IN /\ r0.act = "DrainStream"
              /\ phase' = r1.ph
              /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
              /\ polledDeadStream' = (polledDeadStream \/ (r0.act = "DrainStream" /\ (~streamAlive \/ streamState /= "Active")))
              /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "DrainStream" /\ cancelled))
              /\ produced' = produced + delta
              /\ streamAlive' = (streamAlive /\ ~Releases(r1.act))
              /\ streamState' = "Exhausted"
              /\ delivered' = IF r1.act = "ReturnOk" THEN builderItems + delta ELSE delivered
              /\ builderItems' = IF Releases(r1.act) THEN 0 ELSE builderItems + delta
              /\ outcome' = OutcomeAfter(r1.act, outcome)
              /\ UNCHANGED <<entry, futKind, setupAlive, cancelled, polledDeadSetup,
                             repollTrapped, repollCount>>

\* `drain_ready` hits `Error`: drops `stream` AND `builder`, returns `Err`, transitions to `Done`.
PollDrainError ==
    /\ futKind = "PendingFuture"
    /\ phase = "Polling"
    /\ ~cancelled
    /\ LET r0 == CollectTransition(phase, "PollEntered")
           r1 == CollectTransition(r0.ph, "StreamError")
       IN /\ r0.act = "DrainStream"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadStream' = (polledDeadStream \/ (r0.act = "DrainStream" /\ (~streamAlive \/ streamState /= "Active")))
          /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "DrainStream" /\ cancelled))
          /\ streamAlive' = (streamAlive /\ ~Releases(r1.act))
          /\ streamState' = "Errored"
          /\ builderItems' = IF Releases(r1.act) THEN 0 ELSE builderItems
          /\ outcome' = OutcomeAfter(r1.act, outcome)
    /\ UNCHANGED <<entry, futKind, setupAlive, produced, delivered, cancelled,
                   polledDeadSetup, repollTrapped, repollCount>>

\* `stream.poll_next` or `builder.push` panics (caller catches unwind): `self.state`
\* was already `Done`, so `stream` AND `builder` drop immediately on unwind.
PollDrainPanic ==
    /\ futKind = "PendingFuture"
    /\ phase = "Polling"
    /\ ~cancelled
    /\ LET r0 == CollectTransition(phase, "PollEntered")
           r1 == CollectTransition(r0.ph, "PanicUnwind")
       IN /\ r0.act = "DrainStream"
          /\ phase' = r1.ph
          /\ invalidTransition' = (invalidTransition \/ r0.act = "Invalid" \/ r1.act = "Invalid")
          /\ polledDeadStream' = (polledDeadStream \/ (r0.act = "DrainStream" /\ (~streamAlive \/ streamState /= "Active")))
          /\ polledAfterCancel' = (polledAfterCancel \/ (r0.act = "DrainStream" /\ cancelled))
          /\ streamAlive' = (streamAlive /\ ~Releases(r1.act))
          /\ streamState' = "Panicked"
          /\ builderItems' = IF Releases(r1.act) THEN 0 ELSE builderItems
          /\ outcome' = OutcomeAfter(r1.act, outcome)
    /\ UNCHANGED <<entry, futKind, setupAlive, produced, delivered, cancelled,
                   polledDeadSetup, repollTrapped, repollCount>>

\* ===========================================================================
\* Re-polls in Done, plus Drop
\* ===========================================================================

\* Hostile caller re-polls after `Done` (after `Ok`, `Err`, `Cancelled`, or caught `Panicked`):
\* hits `PanicPolledAfterDone` without touching any user setup future or stream!
HostileRepollDone ==
    /\ futKind = "PendingFuture"
    /\ phase = "Done"
    /\ repollCount < MaxRepolls
    /\ LET ev == IF cancelled THEN "CancelObserved" ELSE "PollEntered"
           r == CollectTransition(phase, ev)
       IN /\ phase' = r.ph
          /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
          /\ polledDeadSetup' = (polledDeadSetup \/ r.act = "PollSetup")
          /\ polledDeadStream' = (polledDeadStream \/ r.act = "DrainStream")
          /\ repollTrapped' = (repollTrapped \/ r.act = "PanicPolledAfterDone")
          /\ repollCount' = repollCount + 1
    /\ UNCHANGED <<entry, futKind, setupAlive, streamAlive, streamState, builderItems,
                   produced, delivered, outcome, cancelled, polledAfterCancel>>

\* Caller drops the `ResolveFuture` / `CollectStreamFuture` at any point.
DropFuture ==
    /\ futKind /= "Init"
    /\ outcome /= "Dropped"
    /\ IF futKind = "PendingFuture"
       THEN LET r == CollectTransition(phase, "Drop")
            IN /\ phase' = r.ph
               /\ invalidTransition' = (invalidTransition \/ r.act = "Invalid")
               /\ setupAlive' = (setupAlive /\ ~Releases(r.act))
               /\ streamAlive' = (streamAlive /\ ~Releases(r.act))
               /\ builderItems' = IF Releases(r.act) THEN 0 ELSE builderItems
       ELSE UNCHANGED <<phase, invalidTransition, setupAlive, streamAlive, builderItems>>
    /\ futKind' = "Dropped"
    /\ outcome' = "Dropped"
    /\ UNCHANGED <<entry, streamState, produced, delivered, cancelled,
                   polledDeadStream, polledDeadSetup, polledAfterCancel,
                   repollTrapped, repollCount>>

Terminated ==
    /\ outcome = "Dropped"
    /\ UNCHANGED vars

Next ==
    \/ CancelLatch
    \/ ResolveAlreadyCancelled
    \/ ResolveSyncErr
    \/ ResolveSyncDrainOk
    \/ ResolveSyncDrainErr
    \/ ResolveSyncDrainCancelled
    \/ ResolveSyncDrainPending
    \/ ResolveAsyncSetup
    \/ PollSetupCancelledOnEntry
    \/ PollSetupPending
    \/ PollSetupReadyErr
    \/ PollSetupPanic
    \/ PollSetupReadyOkAndDrain
    \/ PollDrainCancelledOnEntry
    \/ PollDrainPending
    \/ PollDrainExhausted
    \/ PollDrainError
    \/ PollDrainPanic
    \/ HostileRepollDone
    \/ DropFuture
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* Safety invariants (every one must HOLD!)
\* ===========================================================================

NoInvalidTransition == ~invalidTransition

PhaseMatchesResources ==
    futKind = "PendingFuture" =>
        /\ (phase = "AwaitingStream" => (setupAlive /\ ~streamAlive /\ builderItems = 0))
        /\ (phase = "Polling"        => (~setupAlive /\ streamAlive))
        /\ (phase = "Done"           => (~setupAlive /\ ~streamAlive /\ builderItems = 0))

StreamDroppedOnReady ==
    outcome \in {"Ok", "Err", "Cancelled"} => (~setupAlive /\ ~streamAlive)

BuilderClearedOnErr ==
    outcome \in {"Err", "Cancelled"} => builderItems = 0

ResourcesDroppedOnPanic ==
    outcome = "Panicked" =>
        (~setupAlive /\ ~streamAlive /\ builderItems = 0 /\
         (futKind = "PendingFuture" => phase = "Done"))

ResourcesDroppedOnCancel ==
    outcome = "Cancelled" =>
        (~setupAlive /\ ~streamAlive /\ builderItems = 0 /\
         (futKind = "PendingFuture" => phase = "Done"))

ResourcesDroppedOnDrop ==
    outcome = "Dropped" => (~setupAlive /\ ~streamAlive /\ builderItems = 0)

NeverRepollDeadResource ==
    ~polledDeadStream /\ ~polledDeadSetup

NoPollAfterCancelled ==
    ~polledAfterCancel

ExactItemCountOnOk ==
    outcome = "Ok" => delivered = produced

\* The caller observes what the stream actually did: `Ok` only after exhaustion,
\* and stream errors, cancellations, and panics are never reported as anything else.
OutcomeMatchesStream ==
    /\ (outcome = "Ok" => streamState = "Exhausted")
    /\ (streamState = "Exhausted" => outcome \in {"Ok", "Dropped"})
    /\ (streamState = "Errored" => outcome \in {"Err", "Dropped"})
    /\ (streamState = "Cancelled" => outcome \in {"Cancelled", "Dropped"})
    /\ (streamState = "Panicked" => outcome \in {"Panicked", "Dropped"})

\* A boxed future that returned `Ready` (including cancellation), unwound, or
\* was dropped is `Done`.
TerminalIsDone ==
    /\ ((futKind = "PendingFuture" /\ outcome \in {"Ok", "Err", "Cancelled", "Panicked"}) => phase = "Done")
    /\ (futKind = "Dropped" => phase \in {"None", "Done"})

\* Temporal monotonicity: once `Done`, never leaves `Done` and never re-acquires resources.
DoneIsTerminal ==
    [][(futKind = "PendingFuture" /\ phase = "Done") =>
       (phase' = "Done" /\ ~setupAlive' /\ ~streamAlive' /\ builderItems' = 0)]_vars

\* ===========================================================================
\* Probes (every one must be REACHABLE; most specific first!)
\* ===========================================================================

ProbeSyncReadyOk == ~(futKind = "ReadyOk" /\ outcome = "Ok" /\ delivered = MaxItems)
ProbeSyncReadyErr == ~(entry = "SyncReady" /\ futKind = "ReadyErr" /\ outcome = "Err")
ProbeSyncErr == ~(entry = "SyncErr" /\ futKind = "ReadyErr" /\ outcome = "Err")
ProbeSyncCancelled == ~(entry = "SyncReady" /\ futKind = "ReadyErr" /\ outcome = "Cancelled")
ProbePendingOk == ~(entry = "SyncReady" /\ futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Ok" /\ delivered = MaxItems)
ProbePendingErr == ~(futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Err" /\ produced > 0)
ProbePendingCancelled == ~(futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Cancelled")
ProbePendingPanic == ~(entry = "SyncReady" /\ futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Panicked")
ProbeAsyncSetupOkInlineDrain == ~(entry = "AsyncSetup" /\ futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Ok" /\ delivered > 0)
ProbeAsyncSetupToPolling == ~(entry = "AsyncSetup" /\ futKind = "PendingFuture" /\ phase = "Polling")
ProbeAsyncSetupErr == ~(entry = "AsyncSetup" /\ futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Err" /\ produced = 0)
ProbeAsyncSetupPanic == ~(entry = "AsyncSetup" /\ futKind = "PendingFuture" /\ phase = "Done" /\ outcome = "Panicked")
ProbeCancelledDoneTrapped == ~(outcome = "Cancelled" /\ repollTrapped /\ phase = "Done")
ProbeRepollDoneTrapped == ~(outcome = "Ok" /\ repollTrapped /\ phase = "Done")
ProbeDropped == ~(outcome = "Dropped")
=============================================================================
