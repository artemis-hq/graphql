---------------------------- MODULE SchemaSource ----------------------------
\* Where a macro gets its schema, and how long it believes it (src/sdl.rs):
\* `decide_source` (`Decide` below), `crate_schema` (the
\* per-process cache of the Cargo.toml config, now stamped like the SDL
\* cache), `load_cached` (the per-process cache of parsed SDL, stamped
\* with each file's mtime and size) and `Loaded::tracking` (the
\* `include_str!` of every file the expansion depends on, now including
\* Cargo.toml whenever its metadata was consulted).
\*
\* One crate, one macro, whose schema comes from `schema = "a.graphql"`
\* (src = "explicit") or from `[package.metadata.artemis] schema` (src =
\* "crate"), with or without CARGO_MANIFEST_DIR (mdir). The environment
\* edits Cargo.toml's metadata (absent / "a" / "b") and the SDL files, and
\* runs two kinds of expansion:
\*   Cargo  `cargo build`: a fresh rustc process (empty caches), run only
\*          when Cargo thinks the crate is dirty: never built, last build
\*          failed, or a file in its dep-info (the tracked files) changed.
\*          A `[package.metadata]` edit does not dirty a crate (checked
\*          with cargo 1.100: the crate stays `Fresh`).
\*   Ide    a long-lived proc-macro server (rust-analyzer) re-expanding
\*          the macro with its caches kept.
\* Every edit is assumed to change the file's (mtime, size) stamp: the same
\* assumption Cargo's own mtime fingerprints make.
EXTENDS Integers, FiniteSets

Files == {"a", "b"}
Cfgs == {"absent", "a", "b"}
MaxEdits == 3

VARIABLES src, mdir, cfg, sdl, edits,
          cfgCache,     \* the process's cached config: [val, at] (at: cfgVer when read)
          cfgVer,       \* Cargo.toml's stamp (bumped by every edit)
          sdlCache,     \* the process's cached SDL version per file (-1: none)
          cargo,        \* the last Cargo build: result + what Cargo tracks
          ide,          \* the last IDE expansion's result
          last          \* the last step: "init", "edit", "cargo", "ide"

vars == <<src, mdir, cfg, sdl, edits, cfgCache, cfgVer, sdlCache, cargo, ide, last>>

\* A result: kind "unchecked" (no SDL checks), "checked" (against file
\* `path` at version `ver`) or "error" (a compile error).
Unchecked == [kind |-> "unchecked", path |-> "none", ver |-> -1]
Checked(f, v) == [kind |-> "checked", path |-> f, ver |-> v]
Error == [kind |-> "error", path |-> "none", ver |-> -1]

\* What the macro should check against now (the fixed semantics).
Want ==
    IF src = "explicit" THEN (IF mdir THEN Checked("a", sdl["a"]) ELSE Error)
    ELSE IF ~mdir \/ cfg = "absent" THEN Unchecked
    ELSE Checked(cfg, sdl[cfg])

\* decide_source: "unchecked", "load" or "error", and whether Cargo.toml
\* is tracked.
Decide ==
    IF src = "explicit" THEN (IF mdir THEN [act |-> "load", toml |-> FALSE]
                              ELSE [act |-> "error", toml |-> FALSE])
    ELSE IF ~mdir THEN [act |-> "unchecked", toml |-> FALSE]
    ELSE IF cfg = "absent" THEN [act |-> "unchecked", toml |-> TRUE]
    ELSE [act |-> "load", toml |-> TRUE]

\* SchemaSource::load_from with the given caches: the result, the new
\* caches and the tracked files ("toml" is Cargo.toml).
Expand(cc, sc) ==
    LET d == Decide
        \* crate_schema: a hit only while Cargo.toml's stamp is unchanged
        conf == IF src = "explicit" THEN "a"
                ELSE IF cc.at = cfgVer THEN cc.val ELSE cfg
        cc2 == IF src = "crate" /\ mdir THEN [val |-> conf, at |-> cfgVer] ELSE cc
        toml == IF d.toml THEN {"toml"} ELSE {}
    IN IF d.act = "error" THEN [res |-> Error, cc |-> cc, sc |-> sc, tracked |-> {}]
       ELSE IF d.act = "unchecked" THEN [res |-> Unchecked, cc |-> cc2, sc |-> sc, tracked |-> toml]
       ELSE [res |-> Checked(conf, sdl[conf]), cc |-> cc2,
             sc |-> [sc EXCEPT ![conf] = sdl[conf]], tracked |-> toml \cup {conf}]

NoCache == [f \in Files |-> -1]
NoCfg == [val |-> "none", at |-> -1]

Init ==
    /\ src \in {"explicit", "crate"} /\ mdir \in BOOLEAN
    /\ cfg \in Cfgs /\ sdl = [f \in Files |-> 0] /\ edits = 0
    /\ cfgCache = NoCfg /\ cfgVer = 0 /\ sdlCache = NoCache
    /\ cargo = [built |-> FALSE, res |-> Unchecked, tracked |-> {}, seen |-> sdl, seenCfg |-> 0]
    /\ ide = Unchecked
    /\ last = "init"

EditCfg(c) ==
    /\ edits < MaxEdits /\ c /= cfg
    /\ cfg' = c /\ cfgVer' = cfgVer + 1 /\ edits' = edits + 1 /\ last' = "edit"
    /\ UNCHANGED <<src, mdir, sdl, cfgCache, sdlCache, cargo, ide>>

EditSdl(f) ==
    /\ edits < MaxEdits
    /\ sdl' = [sdl EXCEPT ![f] = @ + 1] /\ edits' = edits + 1 /\ last' = "edit"
    /\ UNCHANGED <<src, mdir, cfg, cfgCache, cfgVer, sdlCache, cargo, ide>>

Dirty ==
    \/ ~cargo.built
    \/ cargo.res.kind = "error"
    \/ \E f \in cargo.tracked \ {"toml"} : sdl[f] /= cargo.seen[f]
    \/ ("toml" \in cargo.tracked /\ cfgVer /= cargo.seenCfg)

CargoBuild ==
    /\ last' = "cargo"
    /\ IF Dirty
       THEN LET e == Expand(NoCfg, NoCache) IN    \* a fresh rustc process
            cargo' = [built |-> TRUE, res |-> e.res, tracked |-> e.tracked, seen |-> sdl,
                      seenCfg |-> cfgVer]
       ELSE UNCHANGED cargo                         \* `Fresh`: macros do not run
    /\ UNCHANGED <<src, mdir, cfg, sdl, edits, cfgCache, cfgVer, sdlCache, ide>>

IdeExpand ==
    /\ LET e == Expand(cfgCache, sdlCache) IN
       /\ ide' = e.res /\ cfgCache' = e.cc /\ sdlCache' = e.sc
    /\ last' = "ide"
    /\ UNCHANGED <<src, mdir, cfg, sdl, edits, cfgVer, cargo>>

Next == (\E c \in Cfgs : EditCfg(c)) \/ (\E f \in Files : EditSdl(f)) \/ CargoBuild \/ IdeExpand
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* An explicit `schema = ...` is never silently skipped.
ExplicitNeverIgnored ==
    /\ (last = "cargo" /\ src = "explicit") => cargo.res.kind /= "unchecked"
    /\ (last = "ide" /\ src = "explicit") => ide.kind /= "unchecked"
\* Right after a `cargo build` the crate was checked against what is on
\* disk now (else Cargo reports the crate fresh with stale checks).
CargoUpToDate == last = "cargo" => cargo.res = Want
\* Right after an IDE expansion the result reflects the disk.
IdeUpToDate == last = "ide" => ide = Want

ProbeCargoChecked == ~(last = "cargo" /\ cargo.res.kind = "checked" /\ cargo.res.ver > 0)
ProbeCargoUnchecked == ~(last = "cargo" /\ cargo.res.kind = "unchecked")
ProbeIdeCheckedB == ~(last = "ide" /\ ide.kind = "checked" /\ ide.path = "b")
ProbeCargoError == ~(last = "cargo" /\ cargo.res.kind = "error")
ProbeIdeAfterCfgEdit == ~(last = "ide" /\ ide.kind = "checked" /\ cfgVer > 0 /\ cfgCache.at = cfgVer)
ProbeIdeAfterSdlEdit == ~(last = "ide" /\ ide.kind = "checked" /\ ide.ver > 0)
=============================================================================
