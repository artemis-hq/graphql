------------------------- MODULE MacroSdlCacheAsIs --------------------------
\* As-is model of the process-global SDL caches in
\* crates/artemis-macros-impl/src/sdl.rs:
\*   - CONFIG / crate_schema  (sdl.rs:827-891)
\*   - CACHE  / load_cached   (sdl.rs:1011-1115)
\*
\* Models two concurrent proc-macro worker threads accessing the same key
\* while the filesystem is edited (valid edits, invalid edits, deletion),
\* metadata() may transiently fail (e.g. atomic rename window), and the
\* mutex may be poisoned by a panic.
\*
\* Every guard and lock gap matches sdl.rs as written, with file:line citations.
EXTENDS Integers, FiniteSets

Workers == {"w1", "w2"}
Kinds == {"config", "schema"}
MaxEdits == 2
MaxCalls == 3    \* model-only bound on total worker invocations

VARIABLES
    kind,                \* "config" (CONFIG/crate_schema) or "schema" (CACHE/load_cached)
    \* --- Filesystem state ---
    diskVer,             \* monotonic version of file content on disk (1..1+MaxEdits)
    diskState,           \* "valid" | "invalid" | "deleted"
    edits,               \* model-only bound counter (0..MaxEdits)
    \* --- Process-global cache state (sdl.rs:837-845, 1011-1020) ---
    poisoned,            \* whether std::sync::Mutex is poisoned
    cachePresent,        \* whether an entry exists for this key
    cacheStamp,          \* cached FileStamp (0 represents sentinel (None, 0); >=1 valid ver)
    cacheVal,            \* content version parsed into cached value (0 when absent)
    cacheEpoch,          \* model-only counter bumped on every cache write (for observation tracking)
    \* --- Per-worker state across lock/FS gaps ---
    pc,                  \* "idle" | "looked_up" | "statted" | "read"
    wHasCached,          \* whether Lock #1 saw an entry
    wCachedStamp,        \* stamp cloned in Lock #1
    wObservedEpoch,      \* cacheEpoch seen in Lock #1
    wPreStamp,           \* stamp captured before read_to_string
    wReadVal,            \* diskVer read by read_to_string
    calls,               \* model-only bound on total invocations started
    \* --- Observers / bug witnesses ---
    regressed,           \* TRUE if a commit overwrote cacheVal with a strictly older value
    falseHit,            \* TRUE if a worker got a cache hit when disk was deleted or stat failed
    staleRetainedOnErr,  \* TRUE if an error left the observed stale cache entry intact
    poisonDroppedWrite,  \* TRUE if a clean commit was silently dropped due to mutex poison
    everHit,             \* probe witness: a legitimate cache hit occurred
    everErr              \* probe witness: a load returned Err

vars == <<kind, diskVer, diskState, edits, poisoned, cachePresent, cacheStamp,
          cacheVal, cacheEpoch, pc, wHasCached, wCachedStamp,
          wObservedEpoch, wPreStamp, wReadVal, calls, regressed, falseHit,
          staleRetainedOnErr, poisonDroppedWrite, everHit, everErr>>

ResetWorker(w) ==
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = FALSE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = 0]
    /\ wObservedEpoch' = [wObservedEpoch EXCEPT ![w] = 0]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = 0]
    /\ wReadVal' = [wReadVal EXCEPT ![w] = 0]

Init ==
    /\ kind \in Kinds
    /\ diskVer = 1
    /\ diskState = "valid"
    /\ edits = 0
    /\ poisoned = FALSE
    /\ cachePresent = FALSE
    /\ cacheStamp = 0
    /\ cacheVal = 0
    /\ cacheEpoch = 0
    /\ pc = [w \in Workers |-> "idle"]
    /\ wHasCached = [w \in Workers |-> FALSE]
    /\ wCachedStamp = [w \in Workers |-> 0]
    /\ wObservedEpoch = [w \in Workers |-> 0]
    /\ wPreStamp = [w \in Workers |-> 0]
    /\ wReadVal = [w \in Workers |-> 0]
    /\ calls = 0
    /\ regressed = FALSE
    /\ falseHit = FALSE
    /\ staleRetainedOnErr = FALSE
    /\ poisonDroppedWrite = FALSE
    /\ everHit = FALSE
    /\ everErr = FALSE

TypeOK ==
    /\ kind \in Kinds
    /\ diskVer \in 1..(1 + MaxEdits)
    /\ diskState \in {"valid", "invalid", "deleted"}
    /\ edits \in 0..MaxEdits
    /\ poisoned \in BOOLEAN
    /\ cachePresent \in BOOLEAN
    /\ cacheStamp \in 0..(1 + MaxEdits)
    /\ cacheVal \in 0..(1 + MaxEdits)
    /\ cacheEpoch \in 0..MaxCalls
    /\ pc \in [Workers -> {"idle", "looked_up", "statted", "read"}]
    /\ wHasCached \in [Workers -> BOOLEAN]
    /\ wCachedStamp \in [Workers -> 0..(1 + MaxEdits)]
    /\ wObservedEpoch \in [Workers -> 0..MaxCalls]
    /\ wPreStamp \in [Workers -> 0..(1 + MaxEdits)]
    /\ wReadVal \in [Workers -> 0..(1 + MaxEdits)]
    /\ calls \in 0..MaxCalls
    /\ regressed \in BOOLEAN
    /\ falseHit \in BOOLEAN
    /\ staleRetainedOnErr \in BOOLEAN
    /\ poisonDroppedWrite \in BOOLEAN
    /\ everHit \in BOOLEAN
    /\ everErr \in BOOLEAN

\* ---------------------------------------------------------------------------
\* Environment actions: filesystem edits & mutex poisoning
\* ---------------------------------------------------------------------------

EditDiskValid ==
    /\ edits < MaxEdits
    /\ diskVer' = diskVer + 1
    /\ diskState' = "valid"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, cachePresent, cacheStamp, cacheVal, cacheEpoch,
                   pc, wHasCached, wCachedStamp, wObservedEpoch,
                   wPreStamp, wReadVal, calls, regressed, falseHit,
                   staleRetainedOnErr, poisonDroppedWrite, everHit, everErr>>

EditDiskInvalid ==
    /\ edits < MaxEdits
    /\ diskState /= "invalid"
    /\ diskVer' = diskVer + 1
    /\ diskState' = "invalid"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, cachePresent, cacheStamp, cacheVal, cacheEpoch,
                   pc, wHasCached, wCachedStamp, wObservedEpoch,
                   wPreStamp, wReadVal, calls, regressed, falseHit,
                   staleRetainedOnErr, poisonDroppedWrite, everHit, everErr>>

DeleteDisk ==
    /\ edits < MaxEdits
    /\ diskState /= "deleted"
    /\ diskVer' = diskVer + 1
    /\ diskState' = "deleted"
    /\ edits' = edits + 1
    /\ UNCHANGED <<kind, poisoned, cachePresent, cacheStamp, cacheVal, cacheEpoch,
                   pc, wHasCached, wCachedStamp, wObservedEpoch,
                   wPreStamp, wReadVal, calls, regressed, falseHit,
                   staleRetainedOnErr, poisonDroppedWrite, everHit, everErr>>

PoisonMutex ==
    /\ ~poisoned
    /\ poisoned' = TRUE
    /\ UNCHANGED <<kind, diskVer, diskState, edits, cachePresent, cacheStamp,
                   cacheVal, cacheEpoch, pc, wHasCached, wCachedStamp,
                   wObservedEpoch, wPreStamp, wReadVal, calls, regressed,
                   falseHit, staleRetainedOnErr, poisonDroppedWrite, everHit,
                   everErr>>

\* ---------------------------------------------------------------------------
\* Worker Step 1: Lock #1 lookup, then release mutex
\*   - crate_schema: sdl.rs:857-862 (`cache.lock().ok()...`)
\*   - load_cached:  sdl.rs:1029-1034 (`cache.lock().ok()...`)
\* ---------------------------------------------------------------------------
LookupPresent(w) ==
    /\ pc[w] = "idle"
    /\ calls < MaxCalls
    /\ ~poisoned
    /\ cachePresent
    /\ calls' = calls + 1
    /\ pc' = [pc EXCEPT ![w] = "looked_up"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = TRUE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = cacheStamp]
    /\ wObservedEpoch' = [wObservedEpoch EXCEPT ![w] = cacheEpoch]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, wPreStamp, wReadVal,
                   regressed, falseHit, staleRetainedOnErr, poisonDroppedWrite,
                   everHit, everErr>>

LookupAbsentOrPoisoned(w) ==
    /\ pc[w] = "idle"
    /\ calls < MaxCalls
    /\ (poisoned \/ ~cachePresent)
    /\ calls' = calls + 1
    /\ pc' = [pc EXCEPT ![w] = "looked_up"]
    /\ wHasCached' = [wHasCached EXCEPT ![w] = FALSE]
    /\ wCachedStamp' = [wCachedStamp EXCEPT ![w] = 0]
    /\ wObservedEpoch' = [wObservedEpoch EXCEPT ![w] = cacheEpoch]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, wPreStamp, wReadVal,
                   regressed, falseHit, staleRetainedOnErr, poisonDroppedWrite,
                   everHit, everErr>>

\* ---------------------------------------------------------------------------
\* Worker Step 2a: metadata() succeeds before read_to_string
\*   - crate_schema: sdl.rs:864-873 (`file_stamp(&path)` + `stamp == cached_stamp`)
\*   - load_cached:  sdl.rs:1035-1070 (`regular_file_stamp` / `collect_files`)
\* ---------------------------------------------------------------------------
StatOkHit(w) ==
    /\ pc[w] = "looked_up"
    /\ diskState /= "deleted"
    /\ wHasCached[w]
    /\ diskVer = wCachedStamp[w]
    /\ ResetWorker(w)
    /\ everHit' = TRUE
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, calls,
                   regressed, falseHit, staleRetainedOnErr, poisonDroppedWrite,
                   everErr>>

StatOkMiss(w) ==
    /\ pc[w] = "looked_up"
    /\ diskState /= "deleted"
    /\ ~(wHasCached[w] /\ diskVer = wCachedStamp[w])
    /\ pc' = [pc EXCEPT ![w] = "statted"]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = diskVer]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, wHasCached, wCachedStamp,
                   wObservedEpoch, wReadVal, calls, regressed,
                   falseHit, staleRetainedOnErr, poisonDroppedWrite, everHit,
                   everErr>>

\* ---------------------------------------------------------------------------
\* Worker Step 2b: metadata() fails (deleted file OR transient stat error)
\*   - crate_schema: sdl.rs:828 returns sentinel (None, 0) (modeled as 0)
\*                   sdl.rs:865 compares `0 == cached_stamp` -> FALSE HIT if cached was 0!
\*   - load_cached:  sdl.rs:968 `collect_files` returns Err, leaving stale entry intact
\* ---------------------------------------------------------------------------
StatFailConfigFalseHit(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "config"
    /\ wHasCached[w]
    /\ wCachedStamp[w] = 0
    /\ ResetWorker(w)
    /\ falseHit' = TRUE
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, calls,
                   regressed, staleRetainedOnErr, poisonDroppedWrite, everHit,
                   everErr>>

StatFailConfigMiss(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "config"
    /\ ~(wHasCached[w] /\ wCachedStamp[w] = 0)
    /\ pc' = [pc EXCEPT ![w] = "statted"]
    /\ wPreStamp' = [wPreStamp EXCEPT ![w] = 0]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, wHasCached, wCachedStamp,
                   wObservedEpoch, wReadVal, calls, regressed,
                   falseHit, staleRetainedOnErr, poisonDroppedWrite, everHit,
                   everErr>>

StatFailSchemaErr(w) ==
    /\ pc[w] = "looked_up"
    /\ kind = "schema"
    /\ ResetWorker(w)
    /\ everErr' = TRUE
    /\ staleRetainedOnErr' = (staleRetainedOnErr \/
                              (wHasCached[w] /\ cachePresent /\
                               wObservedEpoch[w] = cacheEpoch))
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, calls,
                   regressed, falseHit, poisonDroppedWrite, everHit>>

\* ---------------------------------------------------------------------------
\* Worker Step 3: read_to_string + parse
\*   - crate_schema: sdl.rs:874-876
\*   - load_cached:  sdl.rs:1071-1095
\* ---------------------------------------------------------------------------
ReadAndParseOk(w) ==
    /\ pc[w] = "statted"
    /\ diskState = "valid"
    /\ pc' = [pc EXCEPT ![w] = "read"]
    /\ wReadVal' = [wReadVal EXCEPT ![w] = diskVer]
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, wHasCached, wCachedStamp,
                   wObservedEpoch, wPreStamp, calls, regressed,
                   falseHit, staleRetainedOnErr, poisonDroppedWrite, everHit,
                   everErr>>

ReadAndParseErr(w) ==
    /\ pc[w] = "statted"
    /\ diskState \in {"invalid", "deleted"}
    /\ ResetWorker(w)
    /\ everErr' = TRUE
    \* Returns Err without invalidating the stale entry (sdl.rs:874-876, 1080-1089)
    /\ staleRetainedOnErr' = (staleRetainedOnErr \/
                              (wHasCached[w] /\ cachePresent /\
                               wObservedEpoch[w] = cacheEpoch))
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, calls,
                   regressed, falseHit, poisonDroppedWrite, everHit>>

\* ---------------------------------------------------------------------------
\* Worker Step 4: Lock #2 unconditional overwrite (or silent skip if poisoned)
\*   - crate_schema: sdl.rs:877-889
\*   - load_cached:  sdl.rs:1096-1113
\* ---------------------------------------------------------------------------
CommitOk(w) ==
    /\ pc[w] = "read"
    /\ ~poisoned
    /\ ResetWorker(w)
    /\ regressed' = (regressed \/ (cachePresent /\ wReadVal[w] < cacheVal))
    /\ cachePresent' = TRUE
    /\ cacheStamp' = wPreStamp[w]
    /\ cacheVal' = wReadVal[w]
    /\ cacheEpoch' = cacheEpoch + 1
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, calls, falseHit,
                   staleRetainedOnErr, poisonDroppedWrite, everHit, everErr>>

CommitPoisoned(w) ==
    /\ pc[w] = "read"
    /\ poisoned
    /\ ResetWorker(w)
    \* cache.lock().ok() fails silently: cache disabled forever!
    /\ poisonDroppedWrite' = TRUE
    /\ UNCHANGED <<kind, diskVer, diskState, edits, poisoned, cachePresent,
                   cacheStamp, cacheVal, cacheEpoch, calls,
                   regressed, falseHit, staleRetainedOnErr, everHit, everErr>>

Terminated ==
    /\ calls = MaxCalls
    /\ \A w \in Workers : pc[w] = "idle"
    /\ UNCHANGED vars

Next ==
    \/ EditDiskValid
    \/ EditDiskInvalid
    \/ DeleteDisk
    \/ PoisonMutex
    \/ \E w \in Workers : LookupPresent(w)
    \/ \E w \in Workers : LookupAbsentOrPoisoned(w)
    \/ \E w \in Workers : StatOkHit(w)
    \/ \E w \in Workers : StatOkMiss(w)
    \/ \E w \in Workers : StatFailConfigFalseHit(w)
    \/ \E w \in Workers : StatFailConfigMiss(w)
    \/ \E w \in Workers : StatFailSchemaErr(w)
    \/ \E w \in Workers : ReadAndParseOk(w)
    \/ \E w \in Workers : ReadAndParseErr(w)
    \/ \E w \in Workers : CommitOk(w)
    \/ \E w \in Workers : CommitPoisoned(w)
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Intended safety invariants (violated by the as-is code)
\* ---------------------------------------------------------------------------

\* Bug 1: A slower worker must never overwrite a newer cached version with an older one.
NoStaleOverwrite == ~regressed

\* Bug 2: A cached entry's valid stamp must match the content version it was parsed from.
CacheStampMatchesContent == (cachePresent /\ cacheStamp /= 0) => cacheStamp = cacheVal

\* Bug 3a: A failed metadata() sentinel (None, 0) must never be stored as a valid stamp.
NoSentinelStampCached == cachePresent => cacheStamp /= 0

\* Bug 3b: A missing or unreadable file must never get a cache hit.
NoFalseHitOnMissingOrUnreadable == ~falseHit

\* Bug 4a: An error on a key must not retain the observed stale entry.
NoStaleEntryRetainedOnError == ~staleRetainedOnErr

\* Bug 4b: Mutex poisoning must not silently disable caching permanently.
PoisonDoesNotDisableCache == ~poisonDroppedWrite

\* ---------------------------------------------------------------------------
\* Reachability probes (must all fail / report REACHABLE)
\* ---------------------------------------------------------------------------
ProbeConfigHit == ~(kind = "config" /\ everHit)
ProbeSchemaHit == ~(kind = "schema" /\ everHit)
ProbeConfigErr == ~(kind = "config" /\ everErr)
ProbeSchemaErr == ~(kind = "schema" /\ everErr)
ProbeBothWorkersActive == ~(pc["w1"] /= "idle" /\ pc["w2"] /= "idle")
ProbePoisoned == ~poisoned
=============================================================================
