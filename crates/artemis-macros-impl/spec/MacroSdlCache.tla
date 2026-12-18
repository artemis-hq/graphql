--------------------------- MODULE MacroSdlCache ----------------------------
\* Explicit state machine for the process-global SDL caches in
\* crates/artemis-macros-impl/src/sdl.rs:
\*   - CONFIG / crate_schema_with  (sdl.rs)
\*   - CACHE  / load_cached_with   (sdl.rs)
\*
\* Mirrors the pure `const fn` tables row-for-row:
\*   - CheckHit        <-> sdl::check_cached_hit   (6 rows)
\*   - VerifyReadStamp <-> sdl::verify_read_stamp  (8 rows)
\*   - TransitionSlot  <-> sdl::transition_slot    (12 rows)
\* Pinned by sdl::tests::cache_state_machine_tables_agree_with_model.
\*
\* The as-is model is asis/MacroSdlCacheAsIs.tla.
\*
\* Models two concurrent proc-macro worker threads accessing the same cache
\* slot while the filesystem undergoes valid edits, invalid edits, deletion,
\* transient metadata() failures, and mutex poisoning (recovered via
\* `PoisonError::into_inner`).
EXTENDS Integers, FiniteSets

Workers == {"w1", "w2"}
Kinds == {"config", "schema"}
MaxEdits == 2
MaxCalls == 3    \* model-only bound on total worker invocations

VARIABLES
    kind,                \* "config" (CONFIG/crate_schema) or "schema" (CACHE/load_cached)
    \* --- Filesystem state ---
    diskVer,             \* monotonic content version on disk (1..1+MaxEdits)
    diskState,           \* "valid" | "invalid" | "deleted"
    edits,               \* model-only bound counter (0..MaxEdits)
    \* --- Explicit cache slot state (CacheSlot / SlotState in sdl.rs) ---
    poisoned,            \* whether std::sync::Mutex was poisoned (recovered on lock)
    slotStatus,          \* "empty" | "ready" (SlotStatus)
    slotGen,             \* monotonic slot generation counter
    cacheStamp,          \* verified FileStamp (0 iff slotStatus = "empty")
    cacheVal,            \* content version parsed into value (0 iff slotStatus = "empty")
    \* --- Per-worker state across lock/FS gaps ---
    pc,                  \* "idle" | "looked_up" | "statted" | "read" | "post_statted"
    wHasCached,          \* whether Lock #1 saw SlotStatus::Ready
    wCachedStamp,        \* cached stamp cloned in Lock #1
    wObservedGen,        \* slotGen captured in Lock #1
    wPreStamp,           \* pre-read Option<FileStamp> (0 = None, >=1 = Some(ver))
    wReadVal,            \* diskVer read by read_to_string
    wVerdict,            \* "none" | "consistent" | "uncacheable" (StampVerdict)
    calls,               \* model-only bound on total invocations started
    \* --- Safety & probe witnesses ---
    regressed,           \* TRUE if a commit overwrote cacheVal with an older version
    falseHit,            \* TRUE if CheckHit returned "hit" on deleted/unavailable file
    staleRetainedOnErr,  \* TRUE if an error retained the observed stale Ready slot
    everHit,             \* probe witness: a legitimate cache hit occurred
    everHitAfterPoison,  \* probe witness: a cache hit occurred after mutex poisoning
    everErr,             \* probe witness: a load returned Err
    everSuperseded,      \* probe witness: a stale commit was ignored via gen mismatch
    everUncacheable,     \* probe witness: a TOCTOU / unavailable-stamp read was not cached
    everInvalidated      \* probe witness: a Ready slot was evicted to Empty on error/uncacheable

vars == <<kind, diskVer, diskState, edits, poisoned, slotStatus, slotGen,
          cacheStamp, cacheVal, pc, wHasCached, wCachedStamp, wObservedGen,
          wPreStamp, wReadVal, wVerdict, calls, regressed, falseHit,
          staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
          everSuperseded, everUncacheable, everInvalidated>>

\* ---------------------------------------------------------------------------
\* Pure decision tables (mirror sdl.rs row-for-row)
\* ---------------------------------------------------------------------------

\* sdl::check_cached_hit (6 rows)
CheckHit(status, stampMatch) ==
    IF status = "ready" /\ stampMatch = "matched"
    THEN "hit"
    ELSE "reload"

\* sdl::verify_read_stamp (8 rows)
VerifyReadStamp(preValid, postValid, stampsEqual) ==
    IF preValid /\ postValid /\ stampsEqual
    THEN "consistent"
    ELSE "uncacheable"

\* sdl::transition_slot (12 rows)
TransitionSlot(status, genMatches, event) ==
    IF ~genMatches THEN
        [next |-> status, action |-> "ignore"]
    ELSE IF event = "store_consistent" THEN
        [next |-> "ready", action |-> "write_and_bump"]
    ELSE IF status = "ready" THEN
        [next |-> "empty", action |-> "invalidate_and_bump"]
    ELSE
        [next |-> "empty", action |-> "ignore"]

ResetWorker(w) ==
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = FALSE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = 0]
    /\ wObservedGen' = [wObservedGen EXCEPT ![w] = 0]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = 0]
    /\ wReadVal' = [wReadVal EXCEPT ![w] = 0]
    /\ wVerdict' = [wVerdict EXCEPT ![w] = "none"]

Init ==
    /\ kind \in Kinds
    /\ diskVer = 1
    /\ diskState = "valid"
    /\ edits = 0
    /\ poisoned = FALSE
    /\ slotStatus = "empty"
    /\ slotGen = 0
    /\ cacheStamp = 0
    /\ cacheVal = 0
    /\ pc = [w \in Workers |-> "idle"]
    /\ wHasCached = [w \in Workers |-> FALSE]
    /\ wCachedStamp = [w \in Workers |-> 0]
    /\ wObservedGen = [w \in Workers |-> 0]
    /\ wPreStamp = [w \in Workers |-> 0]
    /\ wReadVal = [w \in Workers |-> 0]
    /\ wVerdict = [w \in Workers |-> "none"]
    /\ calls = 0
    /\ regressed = FALSE
    /\ falseHit = FALSE
    /\ staleRetainedOnErr = FALSE
    /\ everHit = FALSE
    /\ everHitAfterPoison = FALSE
    /\ everErr = FALSE
    /\ everSuperseded = FALSE
    /\ everUncacheable = FALSE
    /\ everInvalidated = FALSE

TypeOK ==
    /\ kind \in Kinds
    /\ diskVer \in 1..(1 + MaxEdits)
    /\ diskState \in {"valid", "invalid", "deleted"}
    /\ edits \in 0..MaxEdits
    /\ poisoned \in BOOLEAN
    /\ slotStatus \in {"empty", "ready"}
    /\ slotGen \in 0..MaxCalls
    /\ cacheStamp \in 0..(1 + MaxEdits)
    /\ cacheVal \in 0..(1 + MaxEdits)
    /\ pc \in [Workers -> {"idle", "looked_up", "statted", "read", "post_statted"}]
    /\ wHasCached \in [Workers -> BOOLEAN]
    /\ wCachedStamp \in [Workers -> 0..(1 + MaxEdits)]
    /\ wObservedGen \in [Workers -> 0..MaxCalls]
    /\ wPreStamp \in [Workers -> 0..(1 + MaxEdits)]
    /\ wReadVal \in [Workers -> 0..(1 + MaxEdits)]
    /\ wVerdict \in [Workers -> {"none", "consistent", "uncacheable"}]
    /\ calls \in 0..MaxCalls
    /\ regressed \in BOOLEAN
    /\ falseHit \in BOOLEAN
    /\ staleRetainedOnErr \in BOOLEAN
    /\ everHit \in BOOLEAN
    /\ everHitAfterPoison \in BOOLEAN
    /\ everErr \in BOOLEAN
    /\ everSuperseded \in BOOLEAN
    /\ everUncacheable \in BOOLEAN
    /\ everInvalidated \in BOOLEAN

\* ---------------------------------------------------------------------------
\* Environment actions: filesystem edits & mutex poisoning
\* ---------------------------------------------------------------------------

EditDiskValid ==
    /\ edits < MaxEdits
    /\ diskVer' = diskVer + 1
    /\ diskState' = "valid"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, slotStatus, slotGen, cacheStamp, cacheVal,
                   pc, wHasCached, wCachedStamp, wObservedGen, wPreStamp,
                   wReadVal, wVerdict, calls, regressed, falseHit,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everSuperseded, everUncacheable, everInvalidated>>

EditDiskInvalid ==
    /\ edits < MaxEdits
    /\ diskState /= "invalid"
    /\ diskVer' = diskVer + 1
    /\ diskState' = "invalid"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, slotStatus, slotGen, cacheStamp, cacheVal,
                   pc, wHasCached, wCachedStamp, wObservedGen, wPreStamp,
                   wReadVal, wVerdict, calls, regressed, falseHit,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everSuperseded, everUncacheable, everInvalidated>>

DeleteDisk ==
    /\ edits < MaxEdits
    /\ diskState /= "deleted"
    /\ diskVer' = diskVer + 1
    /\ diskState' = "deleted"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, slotStatus, slotGen, cacheStamp, cacheVal,
                   pc, wHasCached, wCachedStamp, wObservedGen, wPreStamp,
                   wReadVal, wVerdict, calls, regressed, falseHit,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everSuperseded, everUncacheable, everInvalidated>>

PoisonMutex ==
    /\ ~poisoned
    /\ poisoned' = TRUE
    /\ UNCHANGED <<kind, diskVer, diskState, edits, slotStatus, slotGen,
                   cacheStamp, cacheVal, pc, wHasCached, wCachedStamp,
                   wObservedGen, wPreStamp, wReadVal, wVerdict, calls,
                   regressed, falseHit, staleRetainedOnErr, everHit,
                   everHitAfterPoison, everErr, everSuperseded,
                   everUncacheable, everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 1: Lock #1 lookup (recovers poisoned mutex via into_inner)
\* ---------------------------------------------------------------------------
LookupReady(w) ==
    /\ pc[w] = "idle"
    /\ calls < MaxCalls
    /\ slotStatus = "ready"
    /\ calls' = calls + 1
    /\ pc' = [pc EXCEPT ![w] = "looked_up"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = TRUE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = cacheStamp]
    /\ wObservedGen' = [wObservedGen EXCEPT ![w] = slotGen]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wPreStamp, wReadVal,
                   wVerdict, regressed, falseHit, staleRetainedOnErr,
                   everHit, everHitAfterPoison, everErr, everSuperseded,
                   everUncacheable, everInvalidated>>

LookupEmpty(w) ==
    /\ pc[w] = "idle"
    /\ calls < MaxCalls
    /\ slotStatus = "empty"
    /\ calls' = calls + 1
    /\ pc' = [pc EXCEPT ![w] = "looked_up"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = FALSE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = 0]
    /\ wObservedGen' = [wObservedGen EXCEPT ![w] = slotGen]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wPreStamp, wReadVal,
                   wVerdict, regressed, falseHit, staleRetainedOnErr,
                   everHit, everHitAfterPoison, everErr, everSuperseded,
                   everUncacheable, everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 2a: Pre-read metadata() succeeds -> CheckHit
\* ---------------------------------------------------------------------------
PreStatOkHit(w) ==
    /\ pc[w] = "looked_up"
    /\ diskState /= "deleted"
    /\ LET status == IF wHasCached[w] THEN "ready" ELSE "empty"
           sm == IF wHasCached[w] /\ diskVer = wCachedStamp[w]
                 THEN "matched" ELSE "mismatched"
       IN CheckHit(status, sm) = "hit"
    /\ ResetWorker(w)
    /\ everHit' = TRUE
    /\ everHitAfterPoison' = (everHitAfterPoison \/ poisoned)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, calls, regressed, falseHit,
                   staleRetainedOnErr, everErr, everSuperseded,
                   everUncacheable, everInvalidated>>

PreStatOkReload(w) ==
    /\ pc[w] = "looked_up"
    /\ diskState /= "deleted"
    /\ LET status == IF wHasCached[w] THEN "ready" ELSE "empty"
           sm == IF wHasCached[w] /\ diskVer = wCachedStamp[w]
                 THEN "matched" ELSE "mismatched"
       IN CheckHit(status, sm) = "reload"
    /\ pc' = [pc EXCEPT ![w] = "statted"]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = diskVer]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wHasCached, wCachedStamp,
                   wObservedGen, wReadVal, wVerdict, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everErr, everSuperseded, everUncacheable, everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 2b: Pre-read metadata() fails (deleted OR transient stat error)
\*   - config: file_stamp returns None -> CheckHit(status, "unavailable") = "reload"
\*   - schema: collect_files returns Err -> commits CommitEvent::LoadFailed
\* ---------------------------------------------------------------------------
PreStatFailConfig(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "config"
    /\ LET status == IF wHasCached[w] THEN "ready" ELSE "empty"
       IN /\ falseHit' = (falseHit \/ (CheckHit(status, "unavailable") = "hit"))
          /\ CheckHit(status, "unavailable") = "reload"
    /\ pc' = [pc EXCEPT ![w] = "statted"]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = 0]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wHasCached, wCachedStamp,
                   wObservedGen, wReadVal, wVerdict, calls, regressed,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everSuperseded, everUncacheable, everInvalidated>>

PreStatFailSchemaInvalidate(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "schema"
    /\ LET tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, "load_failed")
       IN tr.action = "invalidate_and_bump"
    /\ slotStatus' = "empty"
    /\ slotGen' = slotGen + 1
    /\ cacheStamp' = 0
    /\ cacheVal' = 0
    /\ everErr' = TRUE
    /\ everInvalidated' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everSuperseded, everUncacheable>>

PreStatFailSchemaIgnore(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "schema"
    /\ LET tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, "load_failed")
       IN tr.action = "ignore"
    /\ staleRetainedOnErr' = (staleRetainedOnErr \/
                              (wHasCached[w] /\ slotStatus = "ready" /\
                               wObservedGen[w] = slotGen))
    /\ everErr' = TRUE
    /\ everSuperseded' = (everSuperseded \/ (wObservedGen[w] /= slotGen))
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, calls, regressed, falseHit,
                   everHit, everHitAfterPoison, everUncacheable,
                   everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 3: read_to_string + parse
\* ---------------------------------------------------------------------------
ReadAndParseOk(w) ==
    /\ pc[w] = "statted"
    /\ diskState = "valid"
    /\ pc' = [pc EXCEPT ![w] = "read"]
    /\ wReadVal' = [wReadVal EXCEPT ![w] = diskVer]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wHasCached, wCachedStamp,
                   wObservedGen, wPreStamp, wVerdict, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everErr, everSuperseded, everUncacheable, everInvalidated>>

ReadAndParseErrInvalidate(w) ==
    /\ pc[w] = "statted"
    /\ diskState \in {"invalid", "deleted"}
    /\ LET tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, "load_failed")
       IN tr.action = "invalidate_and_bump"
    /\ slotStatus' = "empty"
    /\ slotGen' = slotGen + 1
    /\ cacheStamp' = 0
    /\ cacheVal' = 0
    /\ everErr' = TRUE
    /\ everInvalidated' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everSuperseded, everUncacheable>>

ReadAndParseErrIgnore(w) ==
    /\ pc[w] = "statted"
    /\ diskState \in {"invalid", "deleted"}
    /\ LET tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, "load_failed")
       IN tr.action = "ignore"
    /\ staleRetainedOnErr' = (staleRetainedOnErr \/
                              (wHasCached[w] /\ slotStatus = "ready" /\
                               wObservedGen[w] = slotGen))
    /\ everErr' = TRUE
    /\ everSuperseded' = (everSuperseded \/ (wObservedGen[w] /= slotGen))
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, calls, regressed, falseHit,
                   everHit, everHitAfterPoison, everUncacheable,
                   everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 4: Post-read stamp verification (VerifyReadStamp)
\* ---------------------------------------------------------------------------
PostStatOk(w) ==
    /\ pc[w] = "read"
    /\ diskState /= "deleted"
    /\ pc' = [pc EXCEPT ![w] = "post_statted"]
    /\ wVerdict' = [wVerdict EXCEPT ![w] =
                    VerifyReadStamp(wPreStamp[w] /= 0, TRUE, wPreStamp[w] = diskVer)]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wHasCached, wCachedStamp,
                   wObservedGen, wPreStamp, wReadVal, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everErr, everSuperseded, everUncacheable, everInvalidated>>

PostStatFail(w) ==
    /\ pc[w] = "read"
    /\ pc' = [pc EXCEPT ![w] = "post_statted"]
    /\ wVerdict' = [wVerdict EXCEPT ![w] =
                    VerifyReadStamp(wPreStamp[w] /= 0, FALSE, FALSE)]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, wHasCached, wCachedStamp,
                   wObservedGen, wPreStamp, wReadVal, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everErr, everSuperseded, everUncacheable, everInvalidated>>

\* ---------------------------------------------------------------------------
\* Worker Step 5: Lock #2 commit via TransitionSlot (recovers poison)
\* ---------------------------------------------------------------------------
CommitWrite(w) ==
    /\ pc[w] = "post_statted"
    /\ LET ev == IF wVerdict[w] = "consistent" THEN "store_consistent" ELSE "store_uncacheable"
           tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, ev)
       IN tr.action = "write_and_bump"
    /\ regressed' = (regressed \/ (slotStatus = "ready" /\ wReadVal[w] < cacheVal))
    /\ slotStatus' = "ready"
    /\ slotGen' = slotGen + 1
    /\ cacheStamp' = wPreStamp[w]
    /\ cacheVal' = wReadVal[w]
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, calls, falseHit,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everSuperseded, everUncacheable, everInvalidated>>

CommitInvalidate(w) ==
    /\ pc[w] = "post_statted"
    /\ LET ev == IF wVerdict[w] = "consistent" THEN "store_consistent" ELSE "store_uncacheable"
           tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, ev)
       IN tr.action = "invalidate_and_bump"
    /\ slotStatus' = "empty"
    /\ slotGen' = slotGen + 1
    /\ cacheStamp' = 0
    /\ cacheVal' = 0
    /\ everUncacheable' = (everUncacheable \/ (wVerdict[w] = "uncacheable"))
    /\ everInvalidated' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, calls, regressed,
                   falseHit, staleRetainedOnErr, everHit, everHitAfterPoison,
                   everErr, everSuperseded>>

CommitIgnore(w) ==
    /\ pc[w] = "post_statted"
    /\ LET ev == IF wVerdict[w] = "consistent" THEN "store_consistent" ELSE "store_uncacheable"
           tr == TransitionSlot(slotStatus, wObservedGen[w] = slotGen, ev)
       IN tr.action = "ignore"
    /\ everSuperseded' = (everSuperseded \/ (wObservedGen[w] /= slotGen))
    /\ everUncacheable' = (everUncacheable \/ (wVerdict[w] = "uncacheable"))
    /\ ResetWorker(w)
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, slotStatus,
                   slotGen, cacheStamp, cacheVal, calls, regressed, falseHit,
                   staleRetainedOnErr, everHit, everHitAfterPoison, everErr,
                   everInvalidated>>

Terminated ==
    /\ calls = MaxCalls
    /\ \A w \in Workers : pc[w] = "idle"
    /\ UNCHANGED vars

Next ==
    \/ EditDiskValid
    \/ EditDiskInvalid
    \/ DeleteDisk
    \/ PoisonMutex
    \/ \E w \in Workers : LookupReady(w)
    \/ \E w \in Workers : LookupEmpty(w)
    \/ \E w \in Workers : PreStatOkHit(w)
    \/ \E w \in Workers : PreStatOkReload(w)
    \/ \E w \in Workers : PreStatFailConfig(w)
    \/ \E w \in Workers : PreStatFailSchemaInvalidate(w)
    \/ \E w \in Workers : PreStatFailSchemaIgnore(w)
    \/ \E w \in Workers : ReadAndParseOk(w)
    \/ \E w \in Workers : ReadAndParseErrInvalidate(w)
    \/ \E w \in Workers : ReadAndParseErrIgnore(w)
    \/ \E w \in Workers : PostStatOk(w)
    \/ \E w \in Workers : PostStatFail(w)
    \/ \E w \in Workers : CommitWrite(w)
    \/ \E w \in Workers : CommitInvalidate(w)
    \/ \E w \in Workers : CommitIgnore(w)
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Safety invariants (must ALL hold across the entire state space)
\* ---------------------------------------------------------------------------

\* Bug 1 fixed: a slower worker never overwrites a newer cached version with an older one.
NoStaleOverwrite == ~regressed

\* Bug 2 fixed: every Ready slot's stamp equals the content version it was parsed from.
CacheStampMatchesContent == slotStatus = "ready" => cacheStamp = cacheVal

\* Bug 3a fixed: unavailable / sentinel stamp (0) is never stored in a Ready slot.
NoSentinelStampCached == slotStatus = "ready" => cacheStamp /= 0

\* Structural invariant: Empty slots retain no stale payload.
EmptySlotHasNoPayload == slotStatus = "empty" => (cacheStamp = 0 /\ cacheVal = 0)

\* Bug 3b fixed: a missing or unreadable file never produces a cache hit.
NoFalseHitOnMissingOrUnreadable == ~falseHit

\* Bug 4a fixed: an error never leaves the observed stale Ready slot intact.
NoStaleEntryRetainedOnError == ~staleRetainedOnErr

\* ---------------------------------------------------------------------------
\* Reachability probes (must all report REACHABLE)
\* ---------------------------------------------------------------------------
ProbeConfigHit == ~(kind = "config" /\ everHit)
ProbeSchemaHit == ~(kind = "schema" /\ everHit)
ProbeConfigErr == ~(kind = "config" /\ everErr)
ProbeSchemaErr == ~(kind = "schema" /\ everErr)
ProbeSupersededCommitIgnored == ~everSuperseded
ProbeUncacheableReadRejected == ~everUncacheable
ProbeInvalidatedOnError == ~everInvalidated
ProbeHitAfterPoison == ~everHitAfterPoison
ProbeBothWorkersActive == ~(pc["w1"] /= "idle" /\ pc["w2"] /= "idle")
=============================================================================
