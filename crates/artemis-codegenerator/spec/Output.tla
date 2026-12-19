---------------------------- MODULE Output ------------------------------
\* One build-script run (src/generator.rs `generate`, src/output.rs): read
\* the sources and generate (`run`), print `cargo:rerun-if-changed` for
\* every path read, then, if generation succeeded, compare with the file
\* and, when the content differs, replace it (`write_atomically`): write a
\* temporary file of this process next to it (two halves here: a `write`
\* can be cut short), then rename it over the file. Covered by the
\* `write_to` tests in tests/suite/generator.rs.
\*
\* The environment: two runs of the build script at once (cargo and
\* rust-analyzer's `cargo check` share the `write_to` path of a committed
\* file), rustc reading the file at any moment (another build's
\* `include!` / `mod`), a run killed at any step (Ctrl-C, OOM), and a
\* write that fails (disk full). A file is a pair of halves; "none" is past
\* the end of the file and "zero" a hole a write past the end leaves.
EXTENDS Naturals

Procs == {"p1", "p2"}
Contents == {"v0", "v1"}          \* v0: the file's content before the runs
Results == {"v0", "v1", "fail"}   \* what a run generates (or a failure)
Whole(c) == <<c, c>>
Empty == <<"none", "none">>

VARIABLES file, tmp, gen, pc, rerun, obs, wrote
vars == <<file, tmp, gen, pc, rerun, obs, wrote>>
NoTmp == <<"absent", "absent">>

Init ==
    /\ file = Whole("v0")
    /\ tmp = [p \in Procs |-> NoTmp]
    /\ gen \in [Procs -> Results]
    /\ pc = [p \in Procs |-> "start"]
    /\ rerun = [p \in Procs |-> FALSE]
    /\ obs = {}
    /\ wrote = [p \in Procs |-> FALSE]

\* `run` then the rerun-if-changed loop (generator.rs `generate`), before
\* `code?`: printed on success and on failure.
Run(p) ==
    /\ pc[p] = "start"
    /\ rerun' = [rerun EXCEPT ![p] = TRUE]
    /\ pc' = [pc EXCEPT ![p] = IF gen[p] = "fail" THEN "failed" ELSE "compare"]
    /\ UNCHANGED <<file, tmp, gen, obs, wrote>>

\* `Output::Compared`: the file already has this content, or not.
Compare(p) ==
    /\ pc[p] = "compare"
    /\ pc' = [pc EXCEPT ![p] = IF file = Whole(gen[p]) THEN "done" ELSE "open"]
    /\ UNCHANGED <<file, tmp, gen, rerun, obs, wrote>>

\* `create_new` of `.{file}.{pid}.tmp`: this process's own temporary file.
Open(p) ==
    /\ pc[p] = "open"
    /\ tmp' = [tmp EXCEPT ![p] = Empty]
    /\ pc' = [pc EXCEPT ![p] = "write1"]
    /\ UNCHANGED <<file, gen, rerun, obs, wrote>>

Write1(p) ==
    /\ pc[p] = "write1"
    /\ tmp' = [tmp EXCEPT ![p] = <<gen[p], tmp[p][2]>>]
    /\ pc' = [pc EXCEPT ![p] = "write2"]
    /\ UNCHANGED <<file, gen, rerun, obs, wrote>>

Write2(p) ==
    /\ pc[p] = "write2"
    /\ tmp' = [tmp EXCEPT ![p] = <<tmp[p][1], gen[p]>>]
    /\ pc' = [pc EXCEPT ![p] = "rename"]
    /\ UNCHANGED <<file, gen, rerun, obs, wrote>>

\* `std::fs::rename`: atomically replaces the file.
Rename(p) ==
    /\ pc[p] = "rename"
    /\ file' = tmp[p]
    /\ tmp' = [tmp EXCEPT ![p] = NoTmp]
    /\ wrote' = [wrote EXCEPT ![p] = TRUE]
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ UNCHANGED <<gen, rerun, obs>>

\* A write or the rename fails: the temporary file is removed and the
\* error returned; the file is untouched.
WriteFails(p) ==
    /\ pc[p] \in {"write1", "write2", "rename"}
    /\ tmp' = [tmp EXCEPT ![p] = NoTmp]
    /\ pc' = [pc EXCEPT ![p] = "failed"]
    /\ UNCHANGED <<file, gen, rerun, obs, wrote>>

Crash(p) ==
    /\ pc[p] \notin {"done", "failed", "dead"}
    /\ pc' = [pc EXCEPT ![p] = "dead"]
    /\ UNCHANGED <<file, tmp, gen, rerun, obs, wrote>>

\* rustc (another build) reads the file.
Read ==
    /\ file \notin obs
    /\ obs' = obs \cup {file}
    /\ UNCHANGED <<file, tmp, gen, pc, rerun, wrote>>

Finished == \A p \in Procs : pc[p] \in {"done", "failed", "dead"}
Terminated == Finished /\ UNCHANGED vars

Next ==
    \/ \E p \in Procs : Run(p) \/ Compare(p) \/ Open(p) \/ Write1(p) \/ Write2(p)
                        \/ Rename(p) \/ WriteFails(p) \/ Crash(p)
    \/ Read
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
IsWhole(f) == \E c \in Contents : f = Whole(c)

\* rustc never reads a torn, empty or holed file.
ReadersSeeWhole == \A o \in obs : IsWhole(o)
\* Once no run is writing, the file holds one complete output: a killed
\* or failed run leaves the previous one.
WholeAtRest == Finished => IsWhole(file)
\* Fixing the schema re-runs the build script: every run that ended
\* printed its rerun-if-changed lines.
RerunPrinted == \A p \in Procs : pc[p] \in {"done", "failed"} => rerun[p]
\* An unchanged output is not rewritten (no mtime churn): only a run that
\* found other content writes.
NoChurn == \A p \in Procs : (wrote[p] /\ gen[p] = "v0") => \E q \in Procs : q # p /\ gen[q] = "v1"
\* When every run succeeded, the file is their output.
UpToDate ==
    (\A p \in Procs : pc[p] = "done")
        => \/ \A p \in Procs : file = Whole(gen[p])
           \/ \E p, q \in Procs : gen[p] # gen[q]

\* A temporary file is left behind only by a run that was killed.
LeftoverOnlyAfterCrash ==
    \A p \in Procs : (tmp[p] # NoTmp) => pc[p] \in {"write1", "write2", "rename", "dead"}

ProbeRewritten == ~(Finished /\ file = Whole("v1"))
ProbeUnchanged == ~(\A p \in Procs : pc[p] = "done" /\ ~wrote[p])
ProbeFailed == ~(\E p \in Procs : pc[p] = "failed" /\ gen[p] = "fail")
ProbeConcurrent == ~(\A p \in Procs : pc[p] \in {"write1", "write2"})
ProbeLeftover == ~(\E p \in Procs : pc[p] = "dead" /\ tmp[p] # NoTmp)
=============================================================================
