--------------------------- MODULE StreamLocal ---------------------------
\* Explicit canonical state machine for `@stream` list splitting and batch
\* continuation with `LocalContext` in `crates/artemis-core/src/incremental/exec.rs`:
\*   - `stream_split_plan` (12-row table over `(StreamSplitMode, LocalPresence, LocalPresence)`)
\*   - `stream_batch_transition` (36-pair table over `(StreamSourceKind, StreamBatchEvent)`)
\*   - `split_sync_list`, `canonicalize_item_locals`, `canonicalize_single_item_local`
\*   - `pull_sync_source`, `pull_async_ready`, `finish_stream_batch`
\*   - `start_stream_batch`, `run_stream_batch`, `run_stream_batch_body`
\*   - `BatchEnd::More(Box<StreamRecord>)` / `Exhausted` / `Failed` (`exec.rs`, `publisher.rs`)
\*
\* Bounds:
\*   - List length `itemCount` in 0..MaxItems (2 in StreamLocal.cfg; also
\*     verified with MaxItems = 3)
\*   - `initialCount` in 0..(MaxItems + 1) (covers 0, < len, == len, > len)
\*   - `perItem` patterns covering None, empty, shorter, equal, longer,
\*     all-None, prefix-only, tail-only, both, and non-canonical no-op trees
\*   - Item outcomes: Ok, Bubble (non-null item error), and (for AsyncStream)
\*     SrcErr (source stream error)
\*   - Execution modes: InlineSync (fast path with Poll::Pending handoff) and
\*     GeneralAsync (compiled/delegated/spine with wrap_execute short-circuit)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxItems

PerItemSlots == {"None", "Noop", "Tag1", "Tag2"}

EvalItemTag(t) == IF t \in {"None", "Noop"} THEN "None" ELSE t

SyncPerItemShapes == {
    <<>>,
    <<"Tag1">>,
    <<"None">>,
    <<"Noop">>,
    <<"Tag1", "Tag2">>,
    <<"Tag1", "None">>,
    <<"None", "Tag2">>,
    <<"None", "None">>,
    <<"Noop", "Noop">>,
    <<"Tag1", "None", "Tag2">>,
    <<"None", "None", "Tag2">>
}

AsyncItemLocalsFor(n) ==
    IF n = 0 THEN {<<>>}
    ELSE IF n = 1 THEN {<<"None">>, <<"Tag1">>, <<"Noop">>}
    ELSE IF n = 2 THEN {
        <<"None", "None">>,
        <<"Tag1", "None">>,
        <<"None", "Tag2">>,
        <<"Tag1", "Tag2">>,
        <<"Noop", "None">>,
        <<"None", "Noop">>
    }
    ELSE {
        <<"None", "None", "None">>,
        <<"Tag1", "Noop", "Tag2">>,
        <<"Noop", "None", "None">>
    }

ItemOutcomesFor(src, n) ==
    IF n = 0 THEN {<<>>}
    ELSE IF n = 1 THEN
        IF src = "AsyncStream"
        THEN {<<"Ok">>, <<"Bubble">>, <<"SrcErr">>}
        ELSE {<<"Ok">>, <<"Bubble">>}
    ELSE IF n = 2 THEN
        IF src = "AsyncStream"
        THEN {
            <<"Ok", "Ok">>,
            <<"Bubble", "Ok">>,
            <<"Ok", "Bubble">>,
            <<"SrcErr", "Ok">>,
            <<"Ok", "SrcErr">>
        }
        ELSE {
            <<"Ok", "Ok">>,
            <<"Bubble", "Ok">>,
            <<"Ok", "Bubble">>,
            <<"Bubble", "Bubble">>
        }
    ELSE
        IF src = "AsyncStream"
        THEN {
            <<"Ok", "Ok", "Ok">>,
            <<"Ok", "Bubble", "Ok">>,
            <<"Ok", "Ok", "SrcErr">>
        }
        ELSE {
            <<"Ok", "Ok", "Ok">>,
            <<"Ok", "Bubble", "Ok">>,
            <<"Ok", "Ok", "Bubble">>
        }

Min(a, b) == IF a <= b THEN a ELSE b

AnyRealUpTo(s, limit) ==
    \E i \in 1..Min(Len(s), limit) : EvalItemTag(s[i]) # "None"

DropPrefix(s, k) ==
    IF k >= Len(s) THEN <<>>
    ELSE SubSeq(s, k + 1, Len(s))

TakePrefix(s, k) ==
    IF k <= 0 THEN <<>>
    ELSE IF k >= Len(s) THEN s
    ELSE SubSeq(s, 1, k)

\* Canonicalize a per-item local-context slice for a list slice of length `len`
\* (mirrors `canonicalize_item_locals` in exec.rs):
\* truncates to `len`, converts "Noop" -> "None", and returns <<>> when all "None".
CanonicalizeLocals(s, len) ==
    LET truncated == TakePrefix(s, len)
        mapped == [i \in 1..Len(truncated) |-> EvalItemTag(truncated[i])]
    IN IF \E i \in 1..Len(mapped) : mapped[i] # "None"
       THEN mapped
       ELSE <<>>

FirstBubble(outcomes) ==
    IF \E i \in 1..Len(outcomes) : outcomes[i] = "Bubble"
    THEN CHOOSE i \in 1..Len(outcomes) :
        outcomes[i] = "Bubble" /\ \A j \in 1..(i - 1) : outcomes[j] # "Bubble"
    ELSE 0

ExpectedListCtx(src, upd) ==
    IF src = "AsyncStream" THEN "Parent"
    ELSE IF upd = "SetList" THEN "List"
    ELSE "Parent"

ExpectedItemCtx(src, hasPer, per, idx) ==
    IF ~hasPer THEN "None"
    ELSE IF idx <= Len(per) THEN EvalItemTag(per[idx])
    ELSE "None"

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE 1: stream_split_plan (exec.rs)
\* Exact 12-row table over (StreamSplitMode, LocalPresence, LocalPresence).
\* ---------------------------------------------------------------------------
SplitPlan(mode, prefixPres, tailPres) ==
    LET initPlan == IF prefixPres = "Some" THEN "Scoped" ELSE "None"
        srcPlan ==
            IF mode = "NoStream" THEN "NoStream"
            ELSE IF mode = "StreamEmptyTail" THEN "Empty"
            ELSE IF tailPres = "Some" THEN "SyncScoped"
            ELSE "Sync"
    IN [initialLocals |-> initPlan, source |-> srcPlan]

\* ---------------------------------------------------------------------------
\* EXPLICIT TRANSITION TABLE 2: stream_batch_transition (exec.rs)
\* Exact 36-pair table over (StreamSourceKind, StreamBatchEvent).
\* Returns "Invalid" for impossible pairs (Rust returns None).
\* ---------------------------------------------------------------------------
BatchTransition(srcKind, ev) ==
    IF ev \in {"WrapShortCircuit", "WrapCancelled"} THEN "FinishExhausted"
    ELSE IF srcKind = "Empty" THEN
        IF ev = "SyncItemsOk" THEN "FinishExhausted"
        ELSE "Invalid"
    ELSE IF srcKind \in {"Sync", "SyncScoped"} THEN
        IF ev = "SyncItemsOk" THEN "FinishExhausted"
        ELSE IF ev = "SyncItemsFailed" THEN "FinishFailed"
        ELSE "Invalid"
    ELSE \* srcKind = "Async"
        IF ev = "AsyncPending" THEN "HandoffToAsync"
        ELSE IF ev = "AsyncExhausted" THEN "FinishExhausted"
        ELSE IF ev = "AsyncSourceError" THEN "FinishFailed"
        ELSE IF ev = "AsyncItemOk" THEN "ContinueAsync"
        ELSE IF ev = "AsyncItemFailed" THEN "FinishFailed"
        ELSE "Invalid"

VARIABLES
    \* Immutable test-case configuration chosen in Init
    srcKind,                \* "SyncList" | "AsyncStream"
    initialCount,           \* 0..(MaxItems + 1)
    itemCount,              \* 0..MaxItems
    itemOutcomes,           \* Seq({"Ok", "Bubble", "SrcErr"}) of len itemCount
    listUpd,                \* "None" | "SetList" | "Noop"
    perItemPresent,         \* BOOLEAN
    perItem,                \* Seq(PerItemSlots)
    inlineEligible,         \* BOOLEAN (start_stream_batch vs run_stream_batch)
    \* Runtime state (explicit machine)
    phase,                  \* "Start" | "Streaming" | "PendingHandoff" | "Done"
    listLocal,              \* "Parent" | "List"
    initialVals,            \* Seq(1..MaxItems)
    initialLocalsPresent,   \* BOOLEAN
    initialLocals,          \* Seq({"None", "Tag1", "Tag2"})
    streamAnnounced,        \* BOOLEAN
    recordAlive,            \* BOOLEAN (StreamRecord only exists while live!)
    recordSourceKind,       \* "None" (when ~recordAlive) | "Empty" | "Sync" | "SyncScoped" | "Async"
    recordSourceVals,       \* Seq(1..MaxItems)
    recordSourceLocals,     \* Seq({"None", "Tag1", "Tag2"})
    recordLocal,            \* "Parent" | "List"
    recordNextIndex,        \* 0..MaxItems
    batchEnd,               \* "None" | "More" | "Exhausted" | "Failed"
    lastBatchVals,          \* Seq(1..MaxItems)
    lastBatchLocalsPresent, \* BOOLEAN
    lastBatchLocals,        \* Seq({"None", "Tag1", "Tag2"})
    lastOutcome,            \* "None" | "HandoffToAsync" | "ContinueAsync" | "FinishExhausted" | "FinishFailed" | "Invalid"
    delivered,              \* Seq([idx |-> 1..MaxItems, listCtx |-> ..., itemCtx |-> ...])
    failed,                 \* BOOLEAN
    shortCircuited,         \* BOOLEAN
    wrapCancelled,          \* BOOLEAN
    asyncCursor             \* 0..(MaxItems + 1)

vars == <<
    srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
    perItem, inlineEligible, phase, listLocal, initialVals,
    initialLocalsPresent, initialLocals, streamAnnounced, recordAlive,
    recordSourceKind, recordSourceVals, recordSourceLocals, recordLocal,
    recordNextIndex, batchEnd, lastBatchVals, lastBatchLocalsPresent,
    lastBatchLocals, lastOutcome, delivered, failed, shortCircuited,
    wrapCancelled, asyncCursor
>>

Init ==
    /\ srcKind \in {"SyncList", "AsyncStream"}
    /\ initialCount \in 0..(MaxItems + 1)
    /\ itemCount \in 0..MaxItems
    /\ itemOutcomes \in ItemOutcomesFor(srcKind, itemCount)
    /\ listUpd \in (IF srcKind = "SyncList" THEN {"None", "SetList", "Noop"} ELSE {"None"})
    /\ perItemPresent \in (IF srcKind = "SyncList" THEN BOOLEAN ELSE {TRUE})
    /\ perItem \in (
        IF srcKind = "AsyncStream" THEN AsyncItemLocalsFor(itemCount)
        ELSE IF perItemPresent THEN SyncPerItemShapes
        ELSE {<<>>}
       )
    /\ inlineEligible \in BOOLEAN
    /\ phase = "Start"
    /\ listLocal = "Parent"
    /\ initialVals = <<>>
    /\ initialLocalsPresent = FALSE
    /\ initialLocals = <<>>
    /\ streamAnnounced = FALSE
    /\ recordAlive = FALSE
    /\ recordSourceKind = "None"
    /\ recordSourceVals = <<>>
    /\ recordSourceLocals = <<>>
    /\ recordLocal = "Parent"
    /\ recordNextIndex = 0
    /\ batchEnd = "None"
    /\ lastBatchVals = <<>>
    /\ lastBatchLocalsPresent = FALSE
    /\ lastBatchLocals = <<>>
    /\ lastOutcome = "None"
    /\ delivered = <<>>
    /\ failed = FALSE
    /\ shortCircuited = FALSE
    /\ wrapCancelled = FALSE
    /\ asyncCursor = 0

\* ---------------------------------------------------------------------------
\* ACTION 1: complete_list + split_sync_list (driven by SplitPlan)
\* ---------------------------------------------------------------------------
CompleteSyncList ==
    /\ phase = "Start"
    /\ srcKind = "SyncList"
    /\ LET allIdxs == [i \in 1..itemCount |-> i]
           nextListLocal == IF listUpd = "SetList" THEN "List" ELSE "Parent"
           splitMode ==
               IF itemCount > initialCount THEN "StreamNonEmptyTail"
               ELSE IF itemCount = initialCount THEN "StreamEmptyTail"
               ELSE "NoStream"
           initIdxs == IF splitMode = "StreamNonEmptyTail"
                       THEN TakePrefix(allIdxs, initialCount)
                       ELSE allIdxs
           restIdxs == IF splitMode = "StreamNonEmptyTail"
                       THEN DropPrefix(allIdxs, initialCount)
                       ELSE <<>>
           prefixRaw == IF ~perItemPresent THEN <<>>
                        ELSE IF splitMode = "StreamNonEmptyTail"
                        THEN TakePrefix(perItem, initialCount)
                        ELSE perItem
           tailRaw == IF ~perItemPresent \/ splitMode # "StreamNonEmptyTail" THEN <<>>
                      ELSE DropPrefix(perItem, initialCount)
           prefixCanon == CanonicalizeLocals(prefixRaw, Len(initIdxs))
           tailCanon == CanonicalizeLocals(tailRaw, Len(restIdxs))
           prefixPres == IF Len(prefixCanon) > 0 THEN "Some" ELSE "None"
           tailPres == IF Len(tailCanon) > 0 THEN "Some" ELSE "None"
           plan == SplitPlan(splitMode, prefixPres, tailPres)
           initLocPresent == plan.initialLocals = "Scoped"
           initLocs == IF initLocPresent THEN prefixCanon ELSE <<>>
           initOutcomes == [i \in 1..Len(initIdxs) |-> itemOutcomes[initIdxs[i]]]
           bubbleAt == FirstBubble(initOutcomes)
       IN
       /\ listLocal' = nextListLocal
       /\ initialVals' = initIdxs
       /\ initialLocalsPresent' = initLocPresent
       /\ initialLocals' = initLocs
       /\ IF bubbleAt > 0 THEN
            /\ phase' = "Done"
            /\ streamAnnounced' = FALSE
            /\ recordAlive' = FALSE
            /\ recordSourceKind' = "None"
            /\ recordSourceVals' = <<>>
            /\ recordSourceLocals' = <<>>
            /\ recordLocal' = "Parent"
            /\ recordNextIndex' = 0
            /\ delivered' = <<>>
            /\ failed' = TRUE
          ELSE
            LET initDelivered == [i \in 1..Len(initIdxs) |->
                    [idx |-> initIdxs[i],
                     listCtx |-> nextListLocal,
                     itemCtx |-> IF initLocPresent /\ i <= Len(initLocs)
                                 THEN initLocs[i]
                                 ELSE "None"]]
            IN
            /\ delivered' = initDelivered
            /\ failed' = FALSE
            /\ IF plan.source # "NoStream" THEN
                 /\ phase' = "Streaming"
                 /\ streamAnnounced' = TRUE
                 /\ recordAlive' = TRUE
                 /\ recordSourceKind' = plan.source
                 /\ recordSourceVals' = IF plan.source = "Empty" THEN <<>> ELSE restIdxs
                 /\ recordSourceLocals' = IF plan.source = "SyncScoped" THEN tailCanon ELSE <<>>
                 /\ recordLocal' = nextListLocal
                 /\ recordNextIndex' = Len(initDelivered)
               ELSE
                 /\ phase' = "Done"
                 /\ streamAnnounced' = FALSE
                 /\ recordAlive' = FALSE
                 /\ recordSourceKind' = "None"
                 /\ recordSourceVals' = <<>>
                 /\ recordSourceLocals' = <<>>
                 /\ recordLocal' = "Parent"
                 /\ recordNextIndex' = 0
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, batchEnd, lastBatchVals,
        lastBatchLocalsPresent, lastBatchLocals, lastOutcome, shortCircuited,
        wrapCancelled, asyncCursor
       >>

\* ---------------------------------------------------------------------------
\* ACTION 2: complete_list for Resolved::Stream (canonicalizes each item tree)
\* ---------------------------------------------------------------------------
CompleteAsyncList ==
    /\ phase = "Start"
    /\ srcKind = "AsyncStream"
    /\ LET pullLimit == Min(initialCount, itemCount)
           hasSrcErr == \E i \in 1..pullLimit : itemOutcomes[i] = "SrcErr"
           firstSrcErr == IF hasSrcErr
                          THEN CHOOSE i \in 1..pullLimit :
                              itemOutcomes[i] = "SrcErr"
                              /\ \A j \in 1..(i - 1) : itemOutcomes[j] # "SrcErr"
                          ELSE 0
       IN
       IF hasSrcErr THEN
         /\ phase' = "Done"
         /\ listLocal' = "Parent"
         /\ initialVals' = <<>>
         /\ initialLocalsPresent' = FALSE
         /\ initialLocals' = <<>>
         /\ streamAnnounced' = FALSE
         /\ recordAlive' = FALSE
         /\ recordSourceKind' = "None"
         /\ recordSourceVals' = <<>>
         /\ recordSourceLocals' = <<>>
         /\ recordLocal' = "Parent"
         /\ recordNextIndex' = 0
         /\ delivered' = <<>>
         /\ failed' = TRUE
         /\ asyncCursor' = firstSrcErr
       ELSE
         LET exhausted == itemCount < initialCount
             polls == IF exhausted THEN itemCount + 1 ELSE pullLimit
             initIdxs == [i \in 1..pullLimit |-> i]
             initCanon == CanonicalizeLocals(perItem, pullLimit)
             initLocPresent == Len(initCanon) > 0
             initOutcomes == [i \in 1..pullLimit |-> itemOutcomes[i]]
             bubbleAt == FirstBubble(initOutcomes)
         IN
         /\ listLocal' = "Parent"
         /\ initialVals' = initIdxs
         /\ initialLocalsPresent' = initLocPresent
         /\ initialLocals' = initCanon
         /\ asyncCursor' = polls
         /\ IF bubbleAt > 0 THEN
              /\ phase' = "Done"
              /\ streamAnnounced' = FALSE
              /\ recordAlive' = FALSE
              /\ recordSourceKind' = "None"
              /\ recordSourceVals' = <<>>
              /\ recordSourceLocals' = <<>>
              /\ recordLocal' = "Parent"
              /\ recordNextIndex' = 0
              /\ delivered' = <<>>
              /\ failed' = TRUE
            ELSE
              LET initDelivered == [i \in 1..pullLimit |->
                      [idx |-> i,
                       listCtx |-> "Parent",
                       itemCtx |-> IF initLocPresent /\ i <= Len(initCanon)
                                   THEN initCanon[i]
                                   ELSE "None"]]
              IN
              /\ delivered' = initDelivered
              /\ failed' = FALSE
              /\ IF ~exhausted THEN
                   /\ phase' = "Streaming"
                   /\ streamAnnounced' = TRUE
                   /\ recordAlive' = TRUE
                   /\ recordSourceKind' = "Async"
                   /\ recordSourceVals' = <<>>
                   /\ recordSourceLocals' = <<>>
                   /\ recordLocal' = "Parent"
                   /\ recordNextIndex' = Len(initDelivered)
                 ELSE
                   /\ phase' = "Done"
                   /\ streamAnnounced' = FALSE
                   /\ recordAlive' = FALSE
                   /\ recordSourceKind' = "None"
                   /\ recordSourceVals' = <<>>
                   /\ recordSourceLocals' = <<>>
                   /\ recordLocal' = "Parent"
                   /\ recordNextIndex' = 0
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, batchEnd, lastBatchVals,
        lastBatchLocalsPresent, lastBatchLocals, lastOutcome, shortCircuited,
        wrapCancelled
       >>

\* ---------------------------------------------------------------------------
\* ACTION 3: start_stream_batch hits Poll::Pending on Async source
\* Driven by BatchTransition("Async", "AsyncPending") -> "HandoffToAsync".
\* ---------------------------------------------------------------------------
InlineAsyncPending ==
    /\ phase = "Streaming"
    /\ inlineEligible
    /\ recordAlive
    /\ recordSourceKind = "Async"
    /\ LET outcome == BatchTransition(recordSourceKind, "AsyncPending") IN
       /\ lastOutcome' = outcome
       /\ phase' = "PendingHandoff"
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, listLocal, initialVals, initialLocalsPresent,
        initialLocals, streamAnnounced, recordAlive, recordSourceKind,
        recordSourceVals, recordSourceLocals, recordLocal, recordNextIndex,
        batchEnd, lastBatchVals, lastBatchLocalsPresent, lastBatchLocals,
        delivered, failed, shortCircuited, wrapCancelled, asyncCursor
       >>

\* ---------------------------------------------------------------------------
\* ACTION 4: Sync batch execution (Empty / Sync / SyncScoped)
\* Driven by BatchTransition(recordSourceKind, SyncItemsOk | SyncItemsFailed).
\* ---------------------------------------------------------------------------
PollSyncBatch ==
    /\ phase = "Streaming"
    /\ recordAlive
    /\ recordSourceKind \in {"Empty", "Sync", "SyncScoped"}
    /\ LET raw == recordSourceVals
           batchLocPresent == recordSourceKind = "SyncScoped"
           batchLocs == IF batchLocPresent THEN recordSourceLocals ELSE <<>>
           outcomes == [i \in 1..Len(raw) |-> itemOutcomes[raw[i]]]
           bubbleAt == FirstBubble(outcomes)
           ev == IF bubbleAt > 0 THEN "SyncItemsFailed" ELSE "SyncItemsOk"
           outcome == BatchTransition(recordSourceKind, ev)
           keptLen == IF bubbleAt > 0 THEN bubbleAt - 1 ELSE Len(raw)
           kept == [i \in 1..keptLen |->
               [idx |-> raw[i],
                listCtx |-> recordLocal,
                itemCtx |-> IF batchLocPresent /\ i <= Len(batchLocs)
                            THEN batchLocs[i]
                            ELSE "None"]]
       IN
       /\ lastOutcome' = outcome
       /\ phase' = "Done"
       /\ recordAlive' = FALSE
       /\ recordSourceKind' = "None"
       /\ recordSourceVals' = <<>>
       /\ recordSourceLocals' = <<>>
       /\ recordNextIndex' = recordNextIndex + keptLen
       /\ batchEnd' = IF outcome = "FinishFailed" THEN "Failed" ELSE "Exhausted"
       /\ lastBatchVals' = raw
       /\ lastBatchLocalsPresent' = batchLocPresent
       /\ lastBatchLocals' = batchLocs
       /\ delivered' = delivered \o kept
       /\ failed' = (outcome = "FinishFailed")
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, listLocal, initialVals, initialLocalsPresent,
        initialLocals, streamAnnounced, recordLocal, shortCircuited,
        wrapCancelled, asyncCursor
       >>

\* ---------------------------------------------------------------------------
\* ACTION 5: Async batch execution (both inline fast path & async/general path)
\* Driven by BatchTransition("Async", AsyncExhausted | AsyncSourceError |
\*   AsyncItemOk | AsyncItemFailed).
\* ---------------------------------------------------------------------------
PollAsyncBatch ==
    /\ phase \in {"Streaming", "PendingHandoff"}
    /\ recordAlive
    /\ recordSourceKind = "Async"
    /\ LET nextPos == asyncCursor + 1 IN
       IF nextPos > itemCount THEN
         LET outcome == BatchTransition("Async", "AsyncExhausted") IN
         /\ lastOutcome' = outcome
         /\ phase' = "Done"
         /\ recordAlive' = FALSE
         /\ recordSourceKind' = "None"
         /\ batchEnd' = "Exhausted"
         /\ lastBatchVals' = <<>>
         /\ lastBatchLocalsPresent' = FALSE
         /\ lastBatchLocals' = <<>>
         /\ asyncCursor' = nextPos
         /\ UNCHANGED <<recordNextIndex, delivered, failed>>
       ELSE IF itemOutcomes[nextPos] = "SrcErr" THEN
         LET outcome == BatchTransition("Async", "AsyncSourceError") IN
         /\ lastOutcome' = outcome
         /\ phase' = "Done"
         /\ recordAlive' = FALSE
         /\ recordSourceKind' = "None"
         /\ batchEnd' = "Failed"
         /\ lastBatchVals' = <<>>
         /\ lastBatchLocalsPresent' = FALSE
         /\ lastBatchLocals' = <<>>
         /\ failed' = TRUE
         /\ asyncCursor' = nextPos
         /\ UNCHANGED <<recordNextIndex, delivered>>
       ELSE
         LET canonTag == EvalItemTag(perItem[nextPos])
             batchLocPresent == canonTag # "None"
             batchLocs == IF batchLocPresent THEN <<canonTag>> ELSE <<>>
             bubbles == itemOutcomes[nextPos] = "Bubble"
             ev == IF bubbles THEN "AsyncItemFailed" ELSE "AsyncItemOk"
             outcome == BatchTransition("Async", ev)
         IN
         /\ lastOutcome' = outcome
         /\ lastBatchVals' = <<nextPos>>
         /\ lastBatchLocalsPresent' = batchLocPresent
         /\ lastBatchLocals' = batchLocs
         /\ asyncCursor' = nextPos
         /\ IF outcome = "FinishFailed" THEN
              /\ phase' = "Done"
              /\ recordAlive' = FALSE
              /\ recordSourceKind' = "None"
              /\ batchEnd' = "Failed"
              /\ failed' = TRUE
              /\ UNCHANGED <<recordNextIndex, delivered>>
            ELSE
              LET elem == [idx |-> nextPos,
                           listCtx |-> recordLocal,
                           itemCtx |-> canonTag]
              IN
              /\ phase' = "Streaming"
              /\ recordAlive' = TRUE
              /\ recordSourceKind' = "Async"
              /\ recordNextIndex' = recordNextIndex + 1
              /\ batchEnd' = "More"
              /\ delivered' = Append(delivered, elem)
              /\ UNCHANGED failed
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, listLocal, initialVals, initialLocalsPresent,
        initialLocals, streamAnnounced, recordSourceVals, recordSourceLocals,
        recordLocal, shortCircuited, wrapCancelled
       >>

\* ---------------------------------------------------------------------------
\* ACTION 6: wrap_execute short-circuit in run_stream_batch
\* Driven by BatchTransition(recordSourceKind, "WrapShortCircuit").
\* ---------------------------------------------------------------------------
WrapExecuteShortCircuit ==
    /\ phase = "Streaming"
    /\ ~inlineEligible
    /\ recordAlive
    /\ LET outcome == BatchTransition(recordSourceKind, "WrapShortCircuit") IN
       /\ lastOutcome' = outcome
       /\ phase' = "Done"
       /\ recordAlive' = FALSE
       /\ recordSourceKind' = "None"
       /\ recordSourceVals' = <<>>
       /\ recordSourceLocals' = <<>>
       /\ batchEnd' = "Exhausted"
       /\ shortCircuited' = TRUE
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, listLocal, initialVals, initialLocalsPresent,
        initialLocals, streamAnnounced, recordLocal, recordNextIndex,
        lastBatchVals, lastBatchLocalsPresent, lastBatchLocals, delivered,
        failed, wrapCancelled, asyncCursor
       >>

\* ---------------------------------------------------------------------------
\* ACTION 7: wrap_execute cancels/drops pending batch body mid-flight (or
\* catches an unwind) in run_stream_batch_instrumented.
\* Driven by BatchTransition(recordSourceKind, "WrapCancelled").
\* ---------------------------------------------------------------------------
WrapExecuteCancelled ==
    /\ phase = "Streaming"
    /\ ~inlineEligible
    /\ recordAlive
    /\ recordSourceKind \in {"Sync", "SyncScoped", "Async"}
    /\ LET outcome == BatchTransition(recordSourceKind, "WrapCancelled") IN
       /\ lastOutcome' = outcome
       /\ phase' = "Done"
       /\ recordAlive' = FALSE
       /\ recordSourceKind' = "None"
       /\ recordSourceVals' = <<>>
       /\ recordSourceLocals' = <<>>
       /\ batchEnd' = "Exhausted"
       /\ wrapCancelled' = TRUE
    /\ UNCHANGED <<
        srcKind, initialCount, itemCount, itemOutcomes, listUpd, perItemPresent,
        perItem, inlineEligible, listLocal, initialVals, initialLocalsPresent,
        initialLocals, streamAnnounced, recordLocal, recordNextIndex,
        lastBatchVals, lastBatchLocalsPresent, lastBatchLocals, delivered,
        failed, shortCircuited, asyncCursor
       >>

Terminated ==
    /\ phase = "Done"
    /\ UNCHANGED vars

Next ==
    \/ CompleteSyncList
    \/ CompleteAsyncList
    \/ InlineAsyncPending
    \/ PollSyncBatch
    \/ PollAsyncBatch
    \/ WrapExecuteShortCircuit
    \/ WrapExecuteCancelled
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* INVARIANTS
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ phase \in {"Start", "Streaming", "PendingHandoff", "Done"}
    /\ listLocal \in {"Parent", "List"}
    /\ recordLocal \in {"Parent", "List"}
    /\ recordSourceKind \in {"None", "Empty", "Sync", "SyncScoped", "Async"}
    /\ batchEnd \in {"None", "More", "Exhausted", "Failed"}
    /\ lastOutcome \in {"None", "HandoffToAsync", "ContinueAsync", "FinishExhausted", "FinishFailed", "Invalid"}
    /\ recordNextIndex \in 0..MaxItems
    /\ asyncCursor \in 0..(MaxItems + 1)

NoInvalidBatchTransition ==
    lastOutcome # "Invalid"

DeliveredContextMatchesNonStreamed ==
    \A i \in 1..Len(delivered) :
        /\ delivered[i].listCtx = ExpectedListCtx(srcKind, listUpd)
        /\ delivered[i].itemCtx = ExpectedItemCtx(srcKind, perItemPresent, perItem, delivered[i].idx)

DeliveredInOrderNoGaps ==
    \A i \in 1..Len(delivered) : delivered[i].idx = i

NextIndexMatchesDelivered ==
    streamAnnounced => recordNextIndex = Len(delivered)

\* Type-enforced record ownership: StreamRecord exists iff Streaming/PendingHandoff
\* and carries a non-optional live StreamSource; dropped on Exhausted/Failed.
RecordOwnershipValid ==
    /\ recordAlive <=> (phase \in {"Streaming", "PendingHandoff"})
    /\ recordAlive <=> (recordSourceKind # "None")
    /\ (batchEnd = "More" /\ phase # "Done") => (recordAlive /\ recordSourceKind = "Async")
    /\ (batchEnd \in {"Exhausted", "Failed"}) => ~recordAlive

CanonicalInitialLocals ==
    initialLocalsPresent =>
        /\ Len(initialLocals) <= Len(initialVals)
        /\ AnyRealUpTo(initialLocals, Len(initialVals))

CanonicalSyncSource ==
    /\ (recordSourceKind = "Empty") =>
        (Len(recordSourceVals) = 0 /\ Len(recordSourceLocals) = 0)
    /\ (recordSourceKind = "Sync") =>
        (Len(recordSourceVals) > 0 /\ Len(recordSourceLocals) = 0)
    /\ (recordSourceKind = "SyncScoped") =>
        (Len(recordSourceVals) > 0
         /\ Len(recordSourceLocals) <= Len(recordSourceVals)
         /\ AnyRealUpTo(recordSourceLocals, Len(recordSourceVals)))

CanonicalBatchItemLocals ==
    lastBatchLocalsPresent =>
        /\ Len(lastBatchLocals) <= Len(lastBatchVals)
        /\ AnyRealUpTo(lastBatchLocals, Len(lastBatchVals))

ExactTerminalCount ==
    (phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled) => Len(delivered) = itemCount

\* ---------------------------------------------------------------------------
\* PROBES (ordered most-specific to least-specific; all must be REACHABLE)
\* ---------------------------------------------------------------------------

ProbeAsyncMultiBatch == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ srcKind = "AsyncStream" /\ itemCount = 2 /\ initialCount = 0)
ProbeInlinePendingHandoff == ~(phase = "PendingHandoff")
ProbeBatchBubbleFailure == ~(phase = "Done" /\ failed /\ batchEnd = "Failed" /\ Len(delivered) = 1)
ProbeAsyncSourceError == ~(phase = "Done" /\ failed /\ srcKind = "AsyncStream" /\ batchEnd = "Failed" /\ Len(lastBatchVals) = 0)
ProbeWrapShortCircuit == ~(phase = "Done" /\ shortCircuited)
ProbeWrapCancelled == ~(phase = "Done" /\ wrapCancelled)
ProbeNoopCollapsed == ~(phase = "Streaming" /\ srcKind = "SyncList" /\ perItemPresent /\ perItem = <<"Noop", "Noop">> /\ ~initialLocalsPresent /\ recordSourceKind = "Sync")
ProbeSyncSplitEmpty == ~(phase = "Streaming" /\ recordSourceKind = "Empty")
ProbeSyncSplitScoped == ~(phase = "Streaming" /\ recordSourceKind = "SyncScoped")
ProbeSyncSplitPlain == ~(phase = "Streaming" /\ recordSourceKind = "Sync")
ProbeInitialEqualsLen == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ streamAnnounced /\ initialCount = itemCount /\ itemCount = 2)
ProbeInitialExceedsLen == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ ~streamAnnounced /\ initialCount > itemCount /\ itemCount = 2)
ProbeShorterPerItem == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ srcKind = "SyncList" /\ perItemPresent /\ Len(perItem) = 1 /\ itemCount = 2 /\ streamAnnounced)
ProbeLongerPerItem == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ srcKind = "SyncList" /\ perItemPresent /\ Len(perItem) = 3 /\ itemCount = 2 /\ streamAnnounced)
ProbeInitialZero == ~(phase = "Done" /\ ~failed /\ ~shortCircuited /\ ~wrapCancelled /\ initialCount = 0 /\ itemCount = 2)

=============================================================================
