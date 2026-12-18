-------------------- MODULE DetachedListWorkAsIs --------------------
\* As-is model of detached + boxed concurrent list & stream-item execution in
\* `crates/artemis-core`:
\*   - `src/executor/complete.rs`: `DetachedListWork` (613-621),
\*     `finalize_list_mixed_detached` (1906-1969), `finalize_list_detached` (1971-2059)
\*   - `src/executor/stream_items.rs`: `PendingStreamItems` (254-399),
\*     `StreamItemsPending` (401-408), `complete_stream_items_inner` (420-691),
\*     `await_stream_items_pending` (694-904)
\*   - `src/executor/fields.rs`: `PendingObjectFields` (136-147),
\*     `DISCARDED_SLOT` (4281), `complete_detached_field_step` (2786-2870)
\*
\* Models a 2-item list (indices 0, 1) across both `Complete` and `Stream` entry
\* points and all four detached/pending shapes:
\*   - `OneDetached`:   item 0 is detached; item 1 completed synchronously
\*   - `PureDetached`:  items 0 and 1 are both detached
\*   - `MixedDetFirst`: item 0 is detached; item 1 is multi-pending (boxed)
\*   - `MixedPenFirst`: item 0 is multi-pending (boxed); item 1 is detached
\*
\* Every guard and write matches the current code line-for-line, including:
\*   1. `stream_items.rs:761-847` (`ManyDetached` mixed): polls `det_join` and
\*      `pen_join` until BOTH complete before running `complete_detached_field_step`
\*      and `child_futs` for detached items (unlike `complete.rs:1906-1969`, which
\*      merges both in list-index order into one `JoinAll`).
\*   2. Missing `ctx.is_cancelled()` check between Stage 1 (`detached_futs` /
\*      `fut.await`) and Stage 2 (`complete_detached_field_step` + `child_futs`)
\*      in `complete.rs:1941-1948`, `complete.rs:1999-2051`, and
\*      `stream_items.rs:719-727, 805-874`.
EXTENDS Sequences, Naturals

Entries == {"Complete", "Stream"}
Shapes == {"OneDetached", "PureDetached", "MixedDetFirst", "MixedPenFirst"}
\* Item outcome classes:
\*   "OkSync":      Stage 1 resolves, Stage 2 completes synchronously Ok
\*   "OkChildWave": Stage 1 resolves, Stage 2 queues a child DataLoader load (extra wave)
\*   "ErrStage1":   Stage 1 fails (pushes error + bubbles non-null)
\*   "PreBubbled":  Item's object already bubbled a prior non-null field (`meta.bubbled = TRUE`,
\*                  `slot_idx = DISCARDED_SLOT`); Stage 1 resolves Ok
Item0Kinds == {"OkChildWave", "ErrStage1", "PreBubbled"}
Item1Kinds == {"OkSync", "OkChildWave", "ErrStage1"}

IsDetached(sh, i) ==
    \/ (sh = "OneDetached" /\ i = 0)
    \/ sh = "PureDetached"
    \/ (sh = "MixedDetFirst" /\ i = 0)
    \/ (sh = "MixedPenFirst" /\ i = 1)

IsPending(sh, i) ==
    \/ (sh = "MixedDetFirst" /\ i = 1)
    \/ (sh = "MixedPenFirst" /\ i = 0)

IsMixed(sh) == sh \in {"MixedDetFirst", "MixedPenFirst"}

\* Whether item `i` produces a non-null bubble when `itemNonNull` is considered.
\* Note: `PreBubbled` means the object itself bubbled a non-null field -> item yields NullBubble.
ItemBubbles(kind) == kind \in {"ErrStage1", "PreBubbled"}

\* Expected `first_failed` relative index (2 means None) when `itemNonNull = TRUE`.
ExpectedFirstFailed(sh, k0, k1, nn) ==
    IF ~nn THEN 2
    ELSE IF ItemBubbles(k0) THEN 0
    ELSE IF ItemBubbles(k1) THEN 1
    ELSE 2

\* Helper to append an error tag for item `i` to `errLog` (bounded length <= 2).
AppendErr(log, i) == Append(log, i)

MinIdx(a, b) == IF a < b THEN a ELSE b

VARIABLES
    \* Immutable scenario chosen in Init
    entry,              \* "Complete" | "Stream"
    shape,              \* Shapes
    itemNonNull,        \* BOOLEAN
    k0,                 \* Item0Kinds
    k1,                 \* Item1Kinds
    \* Execution phase of the list/stream-item collector
    pc,                 \* "Stage1" | "StreamMixedWaitPen" | "Stage2Step" | "Stage2Child" | "Done"
    \* Per-item completion state: "Init" | "DetReady" | "ChildPending" | "Done"
    s0, s1,
    \* Cooperative cancellation flag (hostile environment may set TRUE at any await boundary)
    cancelled,          \* BOOLEAN
    \* Observable properties
    wavesUsed,          \* 0..3 (DataLoader dispatch waves consumed)
    errLog,             \* Seq of {0, 1} in exact push order
    stage2AfterCancel,  \* BOOLEAN (TRUE if complete_detached_field_step or child_futs ran while cancelled)
    wroteDiscardedSlot, \* BOOLEAN (TRUE if `result_map.set_value_at(DISCARDED_SLOT, _)` was called)
    bubbled,            \* BOOLEAN (`complete.rs` list bubble flag)
    failRel,            \* 0 | 1 | 2 (`stream_items.rs` `fail_rel`; 2 = None)
    finalOutcome        \* "Running" | "Ok" | "Bubbled" | "Cancelled"

vars == <<
    entry, shape, itemNonNull, k0, k1, pc, s0, s1, cancelled,
    wavesUsed, errLog, stage2AfterCancel, wroteDiscardedSlot,
    bubbled, failRel, finalOutcome
>>

TypeOK ==
    /\ entry \in Entries
    /\ shape \in Shapes
    /\ itemNonNull \in BOOLEAN
    /\ k0 \in Item0Kinds
    /\ k1 \in Item1Kinds
    /\ pc \in {"Stage1", "StreamMixedWaitPen", "Stage2Step", "Stage2Child", "Done"}
    /\ s0 \in {"Init", "DetReady", "ChildPending", "Done"}
    /\ s1 \in {"Init", "DetReady", "ChildPending", "Done"}
    /\ cancelled \in BOOLEAN
    /\ wavesUsed \in 0..3
    /\ Len(errLog) <= 2
    /\ \A j \in 1..Len(errLog) : errLog[j] \in {0, 1}
    /\ stage2AfterCancel \in BOOLEAN
    /\ wroteDiscardedSlot \in BOOLEAN
    /\ bubbled \in BOOLEAN
    /\ failRel \in 0..2
    /\ finalOutcome \in {"Running", "Ok", "Bubbled", "Cancelled"}

Init ==
    /\ entry \in Entries
    /\ shape \in Shapes
    /\ itemNonNull \in BOOLEAN
    /\ k0 \in Item0Kinds
    /\ k1 \in Item1Kinds
    \* `PreBubbled` is only meaningful on a detached object item (tracks `meta.bubbled` / `DISCARDED_SLOT`)
    /\ (k0 = "PreBubbled") => IsDetached(shape, 0)
    /\ pc = "Stage1"
    /\ s0 = "Init"
    \* For OneDetached, item 1 already completed synchronously during accumulation (`complete.rs:1014`, `stream_items.rs:555`).
    /\ s1 = IF shape = "OneDetached" THEN "Done" ELSE "Init"
    /\ cancelled = FALSE
    /\ wavesUsed = 0
    /\ errLog = IF shape = "OneDetached" /\ k1 = "ErrStage1" THEN <<1>> ELSE <<>>
    /\ stage2AfterCancel = FALSE
    /\ wroteDiscardedSlot = FALSE
    /\ bubbled = (shape = "OneDetached" /\ itemNonNull /\ ItemBubbles(k1))
    /\ failRel = IF shape = "OneDetached" /\ itemNonNull /\ ItemBubbles(k1) THEN 1 ELSE 2
    /\ finalOutcome = "Running"

\* ---------------------------------------------------------------------------
\* Hostile environment: cooperative cancellation (timeout deadline elapsed) can
\* latch while Stage 1 futures are awaiting before Stage 2 starts.
\* ---------------------------------------------------------------------------
TriggerCancel ==
    /\ pc \in {"Stage1", "StreamMixedWaitPen", "Stage2Step", "Stage2Child"}
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<
        entry, shape, itemNonNull, k0, k1, pc, s0, s1,
        wavesUsed, errLog, stage2AfterCancel, wroteDiscardedSlot,
        bubbled, failRel, finalOutcome
       >>

\* ---------------------------------------------------------------------------
\* PATH A: `complete.rs::finalize_list_mixed_detached` (1906-1969)
\* Merges detached + pending in list-index order into ONE `JoinAll([0, 1])`.
\* Wave 1 resolves both items' Stage 1 in list-index order (0 then 1):
\*   - Each detached item immediately calls `complete_detached_field_step`
\*     (NO `ctx.is_cancelled()` check at `complete.rs:1943`!) and starts its
\*     child future in the SAME poll pass as the pending item!
\*   - Both items' Stage-2 child loads coalesce into Wave 2.
\* ---------------------------------------------------------------------------
CompleteMixedWave1 ==
    /\ entry = "Complete"
    /\ IsMixed(shape)
    /\ pc = "Stage1"
    /\ wavesUsed' = 1
    \* NO `ctx.is_cancelled()` check at `complete.rs:1943` before `complete_detached_field_step`:
    /\ stage2AfterCancel' = (stage2AfterCancel \/ cancelled)
    \* Merged `JoinAll` polls index 0 then index 1: errors are pushed in list-index order!
    /\ errLog' =
        LET e0 == IF k0 = "ErrStage1" THEN Append(errLog, 0) ELSE errLog
        IN  IF k1 = "ErrStage1" THEN Append(e0, 1) ELSE e0
    /\ s0' = IF k0 = "OkChildWave" THEN "ChildPending" ELSE "Done"
    /\ s1' = IF k1 = "OkChildWave" THEN "ChildPending" ELSE "Done"
    /\ bubbled' =
        (bubbled \/ (itemNonNull /\ ((k0 # "OkChildWave" /\ ItemBubbles(k0))
                                  \/ (k1 # "OkChildWave" /\ ItemBubbles(k1)))))
    /\ pc' = IF k0 = "OkChildWave" \/ k1 = "OkChildWave" THEN "Stage2Child" ELSE "Done"
    /\ finalOutcome' =
        IF k0 = "OkChildWave" \/ k1 = "OkChildWave" THEN "Running"
        ELSE IF (bubbled \/ (itemNonNull /\ (ItemBubbles(k0) \/ ItemBubbles(k1))))
             THEN "Bubbled"
             ELSE "Ok"
    \* `complete.rs:1951` checks `if meta.bubbled` before `set_value_at` -> never writes DISCARDED_SLOT
    /\ UNCHANGED <<entry, shape, itemNonNull, k0, k1, cancelled, wroteDiscardedSlot, failRel>>

\* ---------------------------------------------------------------------------
\* PATH B: `complete.rs::finalize_list_detached` (1971-2059) — pure detached &
\* single detached (`pending_futs.is_empty()`), AND `stream_items.rs:718-751`
\* (`OneDetached`) + `stream_items.rs:758-875` (`ManyDetached` with `futs.is_empty()`).
\* Stage 1: awaits `detached_futs` (single or `JoinAll`). Neither item pushes
\* errors yet (detached futures return `Result<ResolvedValue, FieldError>`).
\* ---------------------------------------------------------------------------
PureDetachedWave1 ==
    /\ ~IsMixed(shape)
    /\ pc = "Stage1"
    /\ wavesUsed' = 1
    /\ s0' = "DetReady"
    /\ s1' = IF shape = "PureDetached" THEN "DetReady" ELSE s1
    /\ pc' = "Stage2Step"
    /\ UNCHANGED <<
        entry, shape, itemNonNull, k0, k1, cancelled,
        errLog, stage2AfterCancel, wroteDiscardedSlot,
        bubbled, failRel, finalOutcome
       >>

\* ---------------------------------------------------------------------------
\* PATH C: `stream_items.rs:761-798` (`ManyDetached` mixed: `!futs.is_empty()`).
\* AS-IS BUG 1: `poll_fn` joins `det_join` AND `pen_join` and blocks until BOTH
\* finish BEFORE calling `complete_detached_field_step` for detached items!
\*
\* Wave 1:
\*   - `det_join` resolves detached item into `det_out = Some(...)` (does NOT
\*     run `complete_detached_field_step` yet -> NO error pushed, NO child queued!).
\*   - `pen_join` resolves pending item's Stage 1:
\*       * If pending item errors (`ErrStage1`), it pushes its error NOW (BEFORE
\*         the detached item's error, even when detached item has index 0!).
\*       * If pending item needs a child wave (`OkChildWave`), `pen_join` is
\*         still pending, so `poll_fn` returns `Poll::Pending` and dispatches
\*         Wave 2 for ONLY the pending item while detached item sits idle!
\* ---------------------------------------------------------------------------
StreamMixedWave1 ==
    /\ entry = "Stream"
    /\ IsMixed(shape)
    /\ pc = "Stage1"
    /\ wavesUsed' = 1
    /\ LET detIdx == IF shape = "MixedDetFirst" THEN 0 ELSE 1
           penIdx == IF shape = "MixedDetFirst" THEN 1 ELSE 0
           penKind == IF penIdx = 0 THEN k0 ELSE k1
       IN /\ s0' = IF detIdx = 0 THEN "DetReady"
                   ELSE IF penKind = "OkChildWave" THEN "ChildPending"
                   ELSE "Done"
          /\ s1' = IF detIdx = 1 THEN "DetReady"
                   ELSE IF penKind = "OkChildWave" THEN "ChildPending"
                   ELSE "Done"
          \* Pending item pushes its error inside `pen_join` BEFORE detached Stage 2!
          /\ errLog' = IF penKind = "ErrStage1" THEN AppendErr(errLog, penIdx) ELSE errLog
          /\ failRel' = IF penKind = "ErrStage1" /\ itemNonNull
                        THEN MinIdx(failRel, penIdx)
                        ELSE failRel
          \* If pending item needs a child wave, `poll_fn` waits for `pen_join` to finish first!
          /\ pc' = IF penKind = "OkChildWave" THEN "StreamMixedWaitPen" ELSE "Stage2Step"
    /\ UNCHANGED <<
        entry, shape, itemNonNull, k0, k1, cancelled,
        stage2AfterCancel, wroteDiscardedSlot, bubbled, finalOutcome
       >>

\* AS-IS BUG 1b: In `stream_items.rs:765-784`, `pen_join` finishes its child wave
\* (Wave 2) BEFORE `det_out` is even handed to `complete_detached_field_step`!
StreamMixedPenChildWave ==
    /\ entry = "Stream"
    /\ IsMixed(shape)
    /\ pc = "StreamMixedWaitPen"
    /\ wavesUsed' = wavesUsed + 1
    /\ LET penIdx == IF shape = "MixedDetFirst" THEN 1 ELSE 0
       IN /\ s0' = IF penIdx = 0 THEN "Done" ELSE s0
          /\ s1' = IF penIdx = 1 THEN "Done" ELSE s1
    /\ pc' = "Stage2Step"
    /\ UNCHANGED <<
        entry, shape, itemNonNull, k0, k1, cancelled,
        errLog, stage2AfterCancel, wroteDiscardedSlot, bubbled, failRel, finalOutcome
       >>

\* ---------------------------------------------------------------------------
\* Stage 2a: `complete_detached_field_step` loop over resolved detached items
\* (`complete.rs:1999-2025`, `stream_items.rs:721-727, 805-844`).
\* AS-IS BUG 2: NO `ctx.is_cancelled()` check before entering this step!
\* ---------------------------------------------------------------------------
RunStage2Step ==
    /\ pc = "Stage2Step"
    \* AS-IS: no `~cancelled` guard! If cancelled is TRUE, Stage 2 still runs!
    /\ stage2AfterCancel' = (stage2AfterCancel \/ cancelled)
    /\ LET det0 == IsDetached(shape, 0)
           det1 == IsDetached(shape, 1)
           e0 == IF det0 /\ k0 = "ErrStage1" THEN AppendErr(errLog, 0) ELSE errLog
           e1 == IF det1 /\ k1 = "ErrStage1" THEN AppendErr(e0, 1) ELSE e0
           c0 == det0 /\ k0 = "OkChildWave"
           c1 == det1 /\ k1 = "OkChildWave"
           b0 == det0 /\ ~c0 /\ ItemBubbles(k0)
           b1 == det1 /\ ~c1 /\ ItemBubbles(k1)
           newBub == bubbled \/ (itemNonNull /\ (b0 \/ b1))
           f0 == IF b0 /\ itemNonNull THEN MinIdx(failRel, 0) ELSE failRel
           f1 == IF b1 /\ itemNonNull THEN MinIdx(f0, 1) ELSE f0
       IN /\ errLog' = e1
          /\ s0' = IF det0 THEN (IF c0 THEN "ChildPending" ELSE "Done") ELSE s0
          /\ s1' = IF det1 THEN (IF c1 THEN "ChildPending" ELSE "Done") ELSE s1
          /\ bubbled' = newBub
          /\ failRel' = f1
          /\ pc' = IF c0 \/ c1 THEN "Stage2Child" ELSE "Done"
          /\ finalOutcome' =
                IF c0 \/ c1 THEN "Running"
                ELSE IF entry = "Complete"
                     THEN (IF newBub THEN "Bubbled" ELSE "Ok")
                     ELSE (IF f1 < 2 THEN "Bubbled" ELSE "Ok")
    /\ UNCHANGED <<entry, shape, itemNonNull, k0, k1, cancelled, wavesUsed, wroteDiscardedSlot>>

\* ---------------------------------------------------------------------------
\* Stage 2b: `JoinAll::new(child_futs).await` (`complete.rs:2029`,
\* `stream_items.rs:725, 847`) or Stage 2 of `finalize_list_mixed_detached`.
\* AS-IS BUG 2: NO `ctx.is_cancelled()` check before awaiting `child_futs`!
\* ---------------------------------------------------------------------------
RunStage2Child ==
    /\ pc = "Stage2Child"
    /\ stage2AfterCancel' = (stage2AfterCancel \/ cancelled)
    /\ wavesUsed' = wavesUsed + 1
    /\ s0' = "Done"
    /\ s1' = "Done"
    /\ pc' = "Done"
    /\ finalOutcome' =
        IF entry = "Complete"
        THEN (IF bubbled THEN "Bubbled" ELSE "Ok")
        ELSE (IF failRel < 2 THEN "Bubbled" ELSE "Ok")
    /\ UNCHANGED <<
        entry, shape, itemNonNull, k0, k1, cancelled,
        errLog, wroteDiscardedSlot, bubbled, failRel
       >>

Terminated ==
    /\ pc = "Done"
    /\ UNCHANGED vars

Next ==
    \/ TriggerCancel
    \/ CompleteMixedWave1
    \/ PureDetachedWave1
    \/ StreamMixedWave1
    \/ StreamMixedPenChildWave
    \/ RunStage2Step
    \/ RunStage2Child
    \/ Terminated

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(CompleteMixedWave1)
    /\ WF_vars(PureDetachedWave1)
    /\ WF_vars(StreamMixedWave1)
    /\ WF_vars(StreamMixedPenChildWave)
    /\ WF_vars(RunStage2Step)
    /\ WF_vars(RunStage2Child)

\* ===========================================================================
\* PROPERTIES (Intended rules)
\* ===========================================================================

\* Rule 1a: When both item 0 and item 1 emit Stage-1 errors, error order MUST
\* match list-index order `<<0, 1>>` (for both Complete and Stream paths).
ErrorOrderMatchesListIndex ==
    (pc = "Done" /\ k0 = "ErrStage1" /\ k1 = "ErrStage1" /\ shape # "OneDetached")
        => errLog = <<0, 1>>

\* Rule 1b: In mixed detached + pending mode where both items have Stage-2 child
\* DataLoader loads, Stage-2 child loads MUST coalesce into Wave 2 (`wavesUsed <= 2`),
\* never stalling detached items until pending items finish (`wavesUsed = 3`).
MixedWavesCoalesced ==
    (pc = "Done" /\ IsMixed(shape) /\ k0 = "OkChildWave" /\ k1 = "OkChildWave")
        => wavesUsed <= 2

\* Rule 2: Once cooperative cancellation has latched (`cancelled = TRUE`),
\* Stage 2 (`complete_detached_field_step` and `child_futs`) MUST NOT run.
NoStage2WorkWhenCancelled ==
    ~stage2AfterCancel

\* Rule 3: `DISCARDED_SLOT` (`PreBubbled` / `meta.bubbled = TRUE`) is never written.
DiscardedSlotNeverWritten ==
    ~wroteDiscardedSlot

\* Rule 4: Non-null bubbling & `first_failed` exactness on uncancelled completions.
NonNullBubbleExact ==
    (pc = "Done" /\ ~cancelled) =>
        /\ (entry = "Complete" =>
                (finalOutcome = "Bubbled" <=> (itemNonNull /\ (ItemBubbles(k0) \/ ItemBubbles(k1)))))
        /\ (entry = "Stream" =>
                /\ failRel = ExpectedFirstFailed(shape, k0, k1, itemNonNull)
                /\ (finalOutcome = "Bubbled" <=> failRel < 2))

\* Liveness: every execution eventually terminates.
EventuallyDone == <>(pc = "Done")

\* ===========================================================================
\* PROBES (must all be reachable)
\* ===========================================================================
ProbeCompletePureDetachedDone == ~(pc = "Done" /\ entry = "Complete" /\ shape = "PureDetached" /\ ~cancelled)
ProbeCompleteMixedDone        == ~(pc = "Done" /\ entry = "Complete" /\ shape = "MixedDetFirst" /\ ~cancelled)
ProbeStreamOneDetachedDone    == ~(pc = "Done" /\ entry = "Stream" /\ shape = "OneDetached" /\ ~cancelled)
ProbeStreamPureDetachedDone   == ~(pc = "Done" /\ entry = "Stream" /\ shape = "PureDetached" /\ ~cancelled)
ProbeStreamMixedDetFirstDone  == ~(pc = "Done" /\ entry = "Stream" /\ shape = "MixedDetFirst" /\ ~cancelled)
ProbeStreamMixedPenFirstDone  == ~(pc = "Done" /\ entry = "Stream" /\ shape = "MixedPenFirst" /\ ~cancelled)
ProbePreBubbledDone           == ~(pc = "Done" /\ k0 = "PreBubbled" /\ ~cancelled)
ProbeCancelBeforeStage2       == ~(pc = "Stage2Step" /\ cancelled /\ ~stage2AfterCancel)

=============================================================================
