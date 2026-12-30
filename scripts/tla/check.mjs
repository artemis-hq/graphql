#!/usr/bin/env node
// Repo-owned TLA+ model-checking runner for Artemis.
//
// Usage:
//   node scripts/tla/check.mjs --canary
//   node scripts/tla/check.mjs --changed <base-ref>
//   node scripts/tla/check.mjs --all [--include-negative] [--include-heavy]
//   node scripts/tla/check.mjs --check-no-asis
//   node scripts/tla/check.mjs <path/to/Spec.tla|Config.cfg> [...]
//
// Options:
//   --jobs <n>, -j <n>   Max concurrent `tla` processes (default: min(4, CPUs))
//   --include-negative   Include negative/planted-bug configs in --all
//   --include-heavy      Include heavy configs (e.g. WsOpTable.cfg)
//   --list               Print resolved configs and exit without running `tla`
//   --help, -h           Show this usage summary
//
// Every invocation:
//   1. Fails if any `.asis` file is tracked in git (`git ls-files '*.asis'`).
//   2. Validates `scripts/tla/manifest.mjs` against all tracked and untracked
//      (non-ignored) `.tla`/`.cfg` files so new extra configs, helper modules,
//      or probes cannot be silently skipped.
//   3. Runs `scripts/tla/node_modules/.bin/tla` with `-noGenerateSpecTE` (and
//      `-continue` for positive/standard runs), isolated `-metadir` temp dirs,
//      and removes any temporary `.asis` files afterward.
//   4. Fails if any `.asis` file remains in the repository at exit.
//
// Exit status: 0 everything passed, 1 a check failed, 2 usage, manifest, or
// environment error, 128+N killed by signal N.

import { execFileSync, spawn } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { constants as osConstants, cpus, tmpdir } from "node:os";
import { basename, dirname, join, relative, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import {
  CANARY_CONFIGS,
  DEFAULT_CONFIG_OVERRIDES,
  EXTRA_CONFIGS,
  HELPER_MODULES,
  INFRA_TRIGGER_PREFIXES,
  SPEC_DEPENDENTS,
} from "./manifest.mjs";

const SCRIPT_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(SCRIPT_DIR, "..", "..");
const TLA_BIN = join(SCRIPT_DIR, "node_modules", ".bin", "tla");

const VIOLATION_HEADERS = [
  [/^Error: Invariant (\S+) is violated/, "invariant"],
  [/^Error: Property (\S+) is violated by the initial state/, "property"],
  [/^Error: Action property (\S+) is violated/, "action property"],
  [/^Error: Temporal property (\S+) was violated/, "temporal property"],
  [/^Error: Temporal properties (.+) were violated/, "temporal property"],
  [/^Error: Temporal properties were violated/, "temporal property"],
  [/^Error: Deadlock reached/, "deadlock"],
];
const TRACE_LINE =
  /^(State \d+:|\/\\ |Back to state|Error: The (behavior up to this point is|following behavior constitutes a counter-example):?|\s|$)/;
const isProbeName = (name) => /^probe/i.test(name ?? "");

// Exit codes of a run that explored the model: no error, deadlock, safety
// violation, liveness violation. Anything else is the checker failing.
const FINISHED_EXIT_CODES = new Set([0, 11, 12, 13]);

const ENTRY_KINDS = new Set(["positive", "probes", "negative"]);

// Directories never scanned for `.asis` files.
const ASIS_SCAN_SKIP = new Set([".git", "node_modules", "target"]);

/** Live `tla` processes and temp dirs, released on exit or on a signal. */
const liveChildren = new Set();
const liveTempDirs = new Set();

function makeTempDir(prefix) {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  liveTempDirs.add(dir);
  return dir;
}

function removeTempDir(dir) {
  liveTempDirs.delete(dir);
  try {
    rmSync(dir, { recursive: true, force: true });
  } catch {
    // best-effort temp cleanup
  }
}

function toPosix(p) {
  return p.replace(/\\/g, "/");
}

/** Run a git command whose output is NUL-separated paths (`-z`). Throws on failure. */
function gitPaths(args) {
  return execFileSync("git", args, {
    cwd: REPO_ROOT,
    encoding: "utf8",
    maxBuffer: 256 * 1024 * 1024,
    stdio: ["ignore", "pipe", "pipe"],
  })
    .split("\0")
    .filter(Boolean);
}

/** Tracked plus untracked (non-ignored) files that exist in the working tree. */
function workingTreeFiles(pattern) {
  return new Set(
    gitPaths([
      "ls-files",
      "-z",
      "--cached",
      "--others",
      "--exclude-standard",
      "--",
      pattern,
    ]).filter((p) => existsSync(join(REPO_ROOT, p))),
  );
}

function getTlaVersion() {
  try {
    const pkg = JSON.parse(
      readFileSync(join(SCRIPT_DIR, "node_modules", "tla", "package.json"), "utf8"),
    );
    return pkg.version ?? "unknown";
  } catch {
    return "unknown";
  }
}

const CFG_KEYWORD_RE =
  /^(SPECIFICATION|INIT|NEXT|CONSTANTS?|INVARIANTS?|PROPERTIES|PROPERTY|VIEW|SYMMETRY|CONSTRAINTS?|ACTION_CONSTRAINTS?|CHECK_DEADLOCK|ALIAS|POSTCONDITION)$/;
const CFG_CHECK_KEYWORD_RE = /^(INVARIANTS?|PROPERTIES|PROPERTY)$/;

/**
 * Split `.cfg` text into `{ keyword, text }` sections with comments (`\* ...`
 * and nestable `(* ... *)`) removed. Section keywords are recognized anywhere on
 * a line, as `tla` does, and never inside comments or strings.
 */
function parseCfgSections(source) {
  const sections = [{ keyword: "", text: "" }];
  // Strings and line comments mean nothing inside a block comment.
  const CODE_TOKEN_RE = /"(?:[^"\\\n]|\\.)*"|\\\*.*|\(\*|\w+|[\s\S]/y;
  const COMMENT_TOKEN_RE = /\(\*|\*\)|[\s\S]/y;
  let commentDepth = 0;
  for (let at = 0; at < source.length; ) {
    const re = commentDepth > 0 ? COMMENT_TOKEN_RE : CODE_TOKEN_RE;
    re.lastIndex = at;
    const [token] = re.exec(source);
    at += token.length;
    if (token === "(*") {
      commentDepth += 1;
    } else if (commentDepth > 0) {
      if (token === "*)") commentDepth -= 1;
    } else if (token.startsWith("\\*")) {
      // line comment
    } else if (CFG_KEYWORD_RE.test(token)) {
      sections.push({ keyword: token, text: token });
    } else {
      sections.at(-1).text += token;
    }
    // A block comment separates tokens like a space does.
    if (token === "*)") sections.at(-1).text += " ";
  }
  return sections;
}

/** Names listed under `INVARIANT(S)` / `PROPERTY` / `PROPERTIES`, in order. */
function declaredChecksFromCfg(cfgAbsPath) {
  return parseCfgSections(readFileSync(cfgAbsPath, "utf8"))
    .filter(({ keyword }) => CFG_CHECK_KEYWORD_RE.test(keyword))
    .flatMap(({ keyword, text }) =>
      (text.slice(keyword.length).match(/\w+/g) ?? []).map((name) => ({
        name,
        isInvariant: keyword.startsWith("INVARIANT"),
      })),
    );
}

/** `Probe*` checks declared in a `.cfg` file (comments and constants excluded). */
function declaredProbesFromCfg(cfgAbsPath) {
  return [
    ...new Set(
      declaredChecksFromCfg(cfgAbsPath)
        .map((c) => c.name)
        .filter(isProbeName),
    ),
  ];
}

/**
 * Produce a copy of a `.cfg` file with `INVARIANTS`, `INVARIANT`, `PROPERTIES`,
 * and `PROPERTY` blocks removed, so an individual probe can be checked cleanly
 * via `-inv <Probe>` without other invariants/probes masking it or slowing down
 * the search.
 */
function stripChecksFromCfg(cfgAbsPath) {
  return (
    parseCfgSections(readFileSync(cfgAbsPath, "utf8"))
      .filter(({ keyword }) => !CFG_CHECK_KEYWORD_RE.test(keyword))
      .map(({ text }) => text)
      .join("\n") + "\n"
  );
}

/**
 * Discover all `.tla` and `.cfg` files (tracked, plus untracked files that are
 * not ignored, so a new spec is checked before `git add`) and validate manifest
 * integrity.
 * Returns `{ entriesByCfg, entriesBySpec, specDirs }`.
 */
function discoverAndValidateCatalog() {
  const knownTlas = workingTreeFiles("*.tla");
  const knownCfgs = workingTreeFiles("*.cfg");
  const errors = [];

  // Every helper module must exist and have no matching `.cfg`.
  for (const helperPath of Object.keys(HELPER_MODULES)) {
    if (!knownTlas.has(helperPath)) {
      errors.push(`manifest HELPER_MODULES entry not found in repository: ${helperPath}`);
    }
    const matchingCfg = helperPath.replace(/\.tla$/, ".cfg");
    if (knownCfgs.has(matchingCfg)) {
      errors.push(
        `manifest HELPER_MODULES entry unexpectedly has a matching .cfg: ${matchingCfg}`,
      );
    }
  }

  // Every `.tla` file without a matching `.cfg` must be listed in HELPER_MODULES.
  for (const tlaPath of knownTlas) {
    const matchingCfg = tlaPath.replace(/\.tla$/, ".cfg");
    if (!knownCfgs.has(matchingCfg) && !(tlaPath in HELPER_MODULES)) {
      errors.push(
        `.tla has no matching .cfg and is not in HELPER_MODULES: ${tlaPath}`,
      );
    }
  }

  // Every EXTRA_CONFIGS entry must exist, point to an existing `.tla`,
  // and carry the expectations its kind is judged by (none may pass vacuously).
  for (const [cfgPath, meta] of Object.entries(EXTRA_CONFIGS)) {
    if (!knownCfgs.has(cfgPath)) {
      errors.push(`manifest EXTRA_CONFIGS entry not found in repository: ${cfgPath}`);
    }
    if (!knownTlas.has(meta.spec)) {
      errors.push(
        `manifest EXTRA_CONFIGS entry ${cfgPath} references missing spec: ${meta.spec}`,
      );
    }
    if (knownTlas.has(cfgPath.replace(/\.cfg$/, ".tla"))) {
      errors.push(
        `manifest EXTRA_CONFIGS entry has a matching .tla (use DEFAULT_CONFIG_OVERRIDES): ${cfgPath}`,
      );
    }
    if (!ENTRY_KINDS.has(meta.kind)) {
      errors.push(`manifest EXTRA_CONFIGS entry ${cfgPath} has unknown kind: ${meta.kind}`);
    }
    if (meta.kind === "probes" && !meta.probes?.length) {
      errors.push(`manifest EXTRA_CONFIGS "probes" entry lists no probes: ${cfgPath}`);
    }
    if (meta.kind === "negative" && !meta.expectedViolations?.length) {
      errors.push(
        `manifest EXTRA_CONFIGS "negative" entry lists no expectedViolations: ${cfgPath}`,
      );
    }
  }

  // Every DEFAULT_CONFIG_OVERRIDES entry must exist.
  for (const cfgPath of Object.keys(DEFAULT_CONFIG_OVERRIDES)) {
    if (!knownCfgs.has(cfgPath)) {
      errors.push(
        `manifest DEFAULT_CONFIG_OVERRIDES entry not found in repository: ${cfgPath}`,
      );
    }
  }

  // Every SPEC_DEPENDENTS key and target must exist.
  for (const [src, deps] of Object.entries(SPEC_DEPENDENTS)) {
    if (!knownTlas.has(src)) {
      errors.push(`manifest SPEC_DEPENDENTS key not found in repository: ${src}`);
    }
    for (const dep of deps) {
      if (!knownTlas.has(dep)) {
        errors.push(`manifest SPEC_DEPENDENTS target not found in repository: ${dep}`);
      }
    }
  }

  // Every `.cfg` file without a matching `.tla` must be listed in EXTRA_CONFIGS.
  for (const cfgPath of knownCfgs) {
    const matchingTla = cfgPath.replace(/\.cfg$/, ".tla");
    if (!knownTlas.has(matchingTla) && !(cfgPath in EXTRA_CONFIGS)) {
      errors.push(
        `.cfg has no matching .tla and is not in EXTRA_CONFIGS: ${cfgPath}`,
      );
    }
  }

  // Build unified catalog of entries.
  const entriesByCfg = new Map();
  const entriesBySpec = new Map();

  const registerEntry = (entry) => {
    entriesByCfg.set(entry.cfg, entry);
    if (!entriesBySpec.has(entry.spec)) entriesBySpec.set(entry.spec, []);
    entriesBySpec.get(entry.spec).push(entry);
  };

  for (const tlaPath of [...knownTlas].sort()) {
    const cfgPath = tlaPath.replace(/\.tla$/, ".cfg");
    if (!knownCfgs.has(cfgPath)) continue;
    const override = DEFAULT_CONFIG_OVERRIDES[cfgPath] ?? {};
    registerEntry({
      spec: tlaPath,
      cfg: cfgPath,
      kind: "positive",
      extraArgs: override.extraArgs ?? [],
      maskedProbes: override.maskedProbes ?? [],
      separateProbes: override.separateProbes ?? [],
      heavy: Boolean(override.heavy),
      nodeOptions: override.nodeOptions,
      reason: override.reason,
      continueOnError: true,
    });
  }

  for (const cfgPath of Object.keys(EXTRA_CONFIGS).sort()) {
    const meta = EXTRA_CONFIGS[cfgPath];
    if (!knownCfgs.has(cfgPath)) continue;
    registerEntry({
      spec: meta.spec,
      cfg: cfgPath,
      kind: meta.kind,
      extraArgs: meta.extraArgs ?? [],
      probes: meta.probes ?? [],
      separateProbes: meta.separateProbes ?? [],
      maskedProbes: meta.maskedProbes ?? [],
      expectedViolations: meta.expectedViolations ?? [],
      heavy: Boolean(meta.heavy),
      nodeOptions: meta.nodeOptions,
      reason: meta.reason,
      continueOnError: meta.continueOnError ?? true,
    });
  }

  // Every CANARY_CONFIGS entry must resolve in the catalog.
  for (const cfgPath of CANARY_CONFIGS) {
    if (!entriesByCfg.has(cfgPath)) {
      errors.push(`manifest CANARY_CONFIGS entry not found in catalog: ${cfgPath}`);
    }
  }

  // `-continue` reports only the first invariant a state violates, in `.cfg`
  // order, so a rule listed after a probe could be violated without being seen.
  for (const entry of entriesByCfg.values()) {
    if (entry.kind !== "positive") continue;
    const names = declaredChecksFromCfg(join(REPO_ROOT, entry.cfg))
      .filter((c) => c.isInvariant)
      .map((c) => c.name);
    const firstProbe = names.findIndex(isProbeName);
    const hidden = firstProbe < 0 ? [] : names.slice(firstProbe).filter((n) => !isProbeName(n));
    if (hidden.length > 0) {
      errors.push(
        `invariant(s) listed after a probe, which can mask them, in ${entry.cfg}: ${hidden.join(", ")}`,
      );
    }
  }

  // Every probe a spec defines must be checked by at least one of its configs.
  for (const [specPath, entries] of entriesBySpec) {
    if (!knownTlas.has(specPath)) continue;
    const checked = new Set(
      entries.flatMap((entry) => [
        ...declaredProbesFromCfg(join(REPO_ROOT, entry.cfg)),
        ...(entry.probes ?? []),
        ...entry.separateProbes,
      ]),
    );
    const source = readFileSync(join(REPO_ROOT, specPath), "utf8");
    for (const [, probe] of source.matchAll(/^(Probe\w*)\s*==/gm)) {
      if (!checked.has(probe)) {
        errors.push(`probe defined in ${specPath} is not checked by any config: ${probe}`);
      }
    }
  }

  if (errors.length > 0) {
    console.error("TLA+ manifest validation failed:");
    for (const err of errors) console.error(`  - ${err}`);
    console.error("Update scripts/tla/manifest.mjs to classify every spec/config explicitly.");
    process.exit(2);
  }

  const specDirs = new Set([REPO_ROOT]);
  for (const p of [...knownTlas, ...knownCfgs]) {
    specDirs.add(join(REPO_ROOT, dirname(p)));
  }

  return { entriesByCfg, entriesBySpec, specDirs };
}

function findCommittedAsis() {
  return gitPaths(["ls-files", "-z", "--", "*.asis"]);
}

/**
 * Every `.asis` file in the working tree, at any depth. Walks the filesystem
 * because `.asis` is gitignored. Build output, dependencies, and nested git
 * checkouts are not scanned.
 */
function findFilesystemAsis() {
  const found = [];
  const visit = (dir) => {
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return; // removed while walking
    }
    if (dir !== REPO_ROOT && entries.some((e) => e.name === ".git")) return;
    for (const entry of entries) {
      if (entry.isDirectory()) {
        if (!ASIS_SCAN_SKIP.has(entry.name)) visit(join(dir, entry.name));
      } else if (entry.name.endsWith(".asis")) {
        found.push(toPosix(relative(REPO_ROOT, join(dir, entry.name))));
      }
    }
  };
  visit(REPO_ROOT);
  return found.sort();
}

/**
 * Remove temporary `.asis` files: any in a spec directory (including leftovers
 * of an interrupted run), and any elsewhere that did not exist before this run.
 */
function cleanupAsisFiles(specDirs, preexisting) {
  let removed = 0;
  for (const rel of findFilesystemAsis()) {
    const abs = join(REPO_ROOT, rel);
    if (preexisting.has(rel) && !specDirs.has(dirname(abs))) continue;
    try {
      unlinkSync(abs);
      removed += 1;
    } catch {
      // already deleted, or not deletable: `enforceNoLeftoverAsis` reports it
    }
  }
  return removed;
}

function enforceNoCommittedAsis() {
  const committed = findCommittedAsis();
  if (committed.length > 0) {
    console.error("FAIL: committed .asis file(s) found in git index:");
    for (const f of committed) console.error(`  - ${f}`);
    console.error("Remove them with `git rm` (`.asis` files are temporary TLC artifacts).");
    process.exit(1);
  }
}

function enforceNoLeftoverAsis() {
  const committed = findCommittedAsis();
  const untracked = findFilesystemAsis();
  if (committed.length > 0 || untracked.length > 0) {
    console.error("FAIL: stray .asis file(s) present in repository:");
    for (const f of new Set([...committed, ...untracked])) {
      console.error(`  - ${f}`);
    }
    process.exit(1);
  }
}

function createSemaphore(limit) {
  let active = 0;
  const waiters = [];
  return {
    async acquire() {
      if (active < limit) {
        active += 1;
        return;
      }
      await new Promise((resolveWait) => waiters.push(resolveWait));
    },
    release() {
      // Hand the permit straight to the next waiter. Freeing it first would let
      // an `acquire()` that runs before the waiter resumes exceed the limit.
      const next = waiters.shift();
      if (next) next();
      else active -= 1;
    },
  };
}

/** Names in a violation header; one liveness trace may violate several properties. */
function violatedNames(list) {
  return (list ?? "").split(/,\s*(?:and\s+)?|\s+and\s+/);
}

/**
 * Parse `tla` output lines into structured violations, state counts, and
 * checker errors.
 */
function createOutputParser() {
  const findings = new Map();
  const notes = [];
  const failure = [];
  let current;
  let isFailing = false;
  let stats = "";
  let depth = "";

  const handleLine = (line) => {
    for (const [pattern, kind] of VIOLATION_HEADERS) {
      const match = line.match(pattern);
      if (!match) continue;
      current = { lines: [] };
      for (const name of violatedNames(match[1])) {
        const key = `${kind}:${name}`;
        const seen = findings.get(key);
        if (seen) seen.count += 1;
        else findings.set(key, { kind, name, lines: current.lines, count: 1 });
      }
      return;
    }
    if (current && TRACE_LINE.test(line)) {
      if (!line.startsWith("Error:") && !(line === "" && current.lines.at(-1) === "")) {
        current.lines.push(line);
      }
      return;
    }
    current = undefined;
    const counts = line.match(/^\d+ states generated, (\d+) distinct states found/);
    if (counts) stats = `${counts[1]} distinct states`;
    const depthMatch = line.match(/depth of the complete state graph search is (\d+)/);
    if (depthMatch) depth = `, depth ${depthMatch[1]}`;
    if (/^Warning: The stuttering/.test(line)) notes.push(line);
    if (/^\w*Error: /.test(line)) isFailing = true;
    if (
      isFailing &&
      failure.length < 16 &&
      line !== "" &&
      !/^(State \d+:|\/\\ |\w+ = )/.test(line)
    ) {
      failure.push(line.slice(0, 400));
    }
  };

  return {
    handleLine,
    finish: () => ({ findings: [...findings.values()], notes, failure, stats, depth }),
  };
}

/**
 * Why a run cannot be trusted as a complete check, or `undefined`. Fails closed:
 * an exit code or `Error:` line this script does not understand is never a pass.
 */
function checkerErrorReason({ exit, parsed }) {
  if (exit.kind === "spawn-error") return `could not run ${TLA_BIN}: ${exit.message}`;
  if (exit.kind === "signal") return `killed by ${exit.signal}`;
  if (!FINISHED_EXIT_CODES.has(exit.code)) return `exit ${exit.code}`;
  if (parsed.failure.length > 0) return `unrecognized error, exit ${exit.code}`;
  if (exit.code !== 0 && parsed.findings.length === 0) {
    return `exit ${exit.code} without a recognized violation`;
  }
  if (exit.code === 0 && parsed.stats === "") return "exit 0 without a state count";
  return undefined;
}

/** Spawn `tla` with an isolated `-metadir` and parse its stdout/stderr. */
async function runTlaProcess({
  specAbs,
  cfgAbs,
  extraArgs = [],
  continueOnError = true,
  nodeOptions,
  semaphore,
}) {
  await semaphore.acquire();
  let metaDir;
  let child;
  try {
    metaDir = makeTempDir("artemis-tla-meta-");
    const args = [basename(specAbs)];
    if (continueOnError) args.push("-continue");
    args.push("-noGenerateSpecTE", "-metadir", metaDir, "-config", cfgAbs, ...extraArgs);

    const env = { ...process.env };
    if (nodeOptions) {
      env.NODE_OPTIONS = env.NODE_OPTIONS ? `${env.NODE_OPTIONS} ${nodeOptions}` : nodeOptions;
    }

    const start = Date.now();
    child = spawn(TLA_BIN, args, {
      cwd: dirname(specAbs),
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    liveChildren.add(child);

    const parser = createOutputParser();
    const stderr = [];
    createInterface({ input: child.stdout }).on("line", parser.handleLine);
    createInterface({ input: child.stderr }).on("line", (line) => {
      if (!line.startsWith("npm warn") && line !== "") stderr.push(line);
    });

    const exit = await new Promise((resolveExit) => {
      child.on("error", (err) => resolveExit({ kind: "spawn-error", message: err.message }));
      child.on("close", (code, signal) =>
        resolveExit(signal ? { kind: "signal", signal } : { kind: "code", code }),
      );
    });
    const parsed = parser.finish();
    return {
      ...parsed,
      stderr,
      ms: Date.now() - start,
      checkerError: checkerErrorReason({ exit, parsed }),
    };
  } finally {
    if (child) liveChildren.delete(child);
    if (metaDir) removeTempDir(metaDir);
    semaphore.release();
  }
}

function describeCheckerError(res) {
  return [res.checkerError, ...res.failure, ...res.stderr].join(" | ");
}

async function checkIsolatedProbes({
  specAbs,
  cfgAbs,
  probes,
  extraArgs = [],
  nodeOptions,
  semaphore,
}) {
  const tempDir = makeTempDir("artemis-tla-probes-");
  const reached = [];
  const unreached = [];
  const checkerErrors = [];
  const wallStart = Date.now();

  try {
    const strippedCfg = join(tempDir, basename(cfgAbs));
    writeFileSync(strippedCfg, stripChecksFromCfg(cfgAbs), "utf8");
    const outcomes = await Promise.all(
      probes.map(async (probe) => {
        const res = await runTlaProcess({
          specAbs,
          cfgAbs: strippedCfg,
          extraArgs: [...extraArgs, "-inv", probe],
          continueOnError: false,
          nodeOptions,
          semaphore,
        });
        return { probe, res };
      }),
    );
    for (const { probe, res } of outcomes) {
      if (res.checkerError) {
        checkerErrors.push(`CHECKER ERROR on probe ${probe}: ${describeCheckerError(res)}`);
        continue;
      }
      const hit = res.findings.some(
        (f) => f.kind === "invariant" && f.name.toLowerCase() === probe.toLowerCase(),
      );
      if (hit) {
        reached.push(probe);
      } else if (res.findings.length > 0) {
        // The run stops at its first finding, so the probe was not decided.
        const found = res.findings.map((f) => `${f.kind} ${f.name}`.trim()).join(", ");
        checkerErrors.push(`CHECKER ERROR on probe ${probe}: run stopped at ${found}`);
      } else {
        unreached.push(probe);
      }
    }
  } finally {
    removeTempDir(tempDir);
  }

  return { reached, unreached, checkerErrors, totalMs: Date.now() - wallStart };
}

async function runEntry(entry, semaphore) {
  const specAbs = join(REPO_ROOT, entry.spec);
  const cfgAbs = join(REPO_ROOT, entry.cfg);

  if (entry.kind === "probes") {
    const { reached, unreached, checkerErrors, totalMs } = await checkIsolatedProbes({
      specAbs,
      cfgAbs,
      probes: entry.probes,
      extraArgs: entry.extraArgs,
      nodeOptions: entry.nodeOptions,
      semaphore,
    });
    const ok = unreached.length === 0 && checkerErrors.length === 0;
    return {
      entry,
      ok,
      ms: totalMs,
      summary: `${reached.length}/${entry.probes.length} probes reached`,
      details: [
        ...unreached.map((p) => `UNREACHABLE  ${p}`),
        ...checkerErrors,
      ],
    };
  }

  const res = await runTlaProcess({
    specAbs,
    cfgAbs,
    extraArgs: entry.extraArgs,
    continueOnError: entry.continueOnError,
    nodeOptions: entry.nodeOptions,
    semaphore,
  });

  if (res.checkerError) {
    return {
      entry,
      ok: false,
      ms: res.ms,
      summary: `checker error (${res.checkerError})`,
      details: [...res.failure, ...res.stderr],
    };
  }

  if (entry.kind === "negative") {
    const observed = new Set(res.findings.map((f) => f.name || f.kind));
    const missing = entry.expectedViolations.filter((name) => !observed.has(name));
    const unexpected = [...observed].filter(
      (name) => !isProbeName(name) && !entry.expectedViolations.includes(name),
    );
    const ok = missing.length === 0 && unexpected.length === 0;
    return {
      entry,
      ok,
      ms: res.ms,
      summary: `negative (${entry.expectedViolations.length - missing.length}/${entry.expectedViolations.length} expected violations observed${res.stats ? `, ${res.stats}` : ""})`,
      details: [
        ...(missing.length > 0
          ? [
              `EXPECTED VIOLATION(S) NOT OBSERVED: ${missing.join(", ")}`,
              `Observed violations: ${[...observed].join(", ") || "(none)"}`,
            ]
          : []),
        ...(unexpected.length > 0 ? [`UNEXPECTED VIOLATION(S): ${unexpected.join(", ")}`] : []),
      ],
    };
  }

  // Positive config: 0 non-probe violations and every declared + separate probe reachable.
  const real = res.findings.filter((f) => !isProbeName(f.name));
  const reached = new Map(
    res.findings
      .filter((f) => isProbeName(f.name))
      .map((f) => [f.name.toLowerCase(), f]),
  );

  const declaredProbes = declaredProbesFromCfg(cfgAbs);
  let unreached = declaredProbes.filter((p) => !reached.has(p.toLowerCase()));
  let extraMs = 0;
  const details = [];

  // Re-check explicitly documented masked probes in isolation when `-continue`
  // reported an earlier probe on the same state.
  const maskedSet = new Set((entry.maskedProbes ?? []).map((p) => p.toLowerCase()));
  const toRecheck = unreached.filter((p) => maskedSet.has(p.toLowerCase()));
  if (toRecheck.length > 0 && real.length === 0) {
    const iso = await checkIsolatedProbes({
      specAbs,
      cfgAbs,
      probes: toRecheck,
      extraArgs: entry.extraArgs,
      nodeOptions: entry.nodeOptions,
      semaphore,
    });
    extraMs += iso.totalMs;
    const hitSet = new Set(iso.reached.map((p) => p.toLowerCase()));
    unreached = unreached.filter((p) => !hitSet.has(p.toLowerCase()));
    details.push(...iso.checkerErrors);
  }

  // Check separate probes (e.g. `ProbePlanted` on artemis-test plant configs,
  // or `HttpRequestOpenEnv.cfg`'s 7 OpenEnv probes).
  let separateCount = 0;
  if ((entry.separateProbes ?? []).length > 0 && real.length === 0) {
    separateCount = entry.separateProbes.length;
    const iso = await checkIsolatedProbes({
      specAbs,
      cfgAbs,
      probes: entry.separateProbes,
      extraArgs: entry.extraArgs,
      nodeOptions: entry.nodeOptions,
      semaphore,
    });
    extraMs += iso.totalMs;
    unreached.push(...iso.unreached);
    details.push(...iso.checkerErrors);
  }

  for (const f of real) {
    const title =
      f.kind === "deadlock"
        ? "DEADLOCK  a reachable state has no enabled action"
        : `VIOLATED  ${f.kind} ${f.name}`;
    const repeats = f.count > 1 ? ` (${f.count} violating states; shortest trace shown)` : "";
    details.push(`${title}${repeats}\n${f.lines.join("\n").trim()}`);
  }
  if (real.length > 0) details.push(...res.notes);
  for (const probe of unreached) {
    details.push(`UNREACHABLE  ${probe}`);
  }

  const totalProbes = declaredProbes.length + separateCount;
  const reachedProbes = totalProbes - unreached.length;
  const ok = real.length === 0 && unreached.length === 0 && details.length === 0;
  const probeText = totalProbes > 0 ? `, ${reachedProbes}/${totalProbes} probes` : "";
  return {
    entry,
    ok,
    ms: res.ms + extraMs,
    summary: `${res.stats || "no state count"}${res.depth}${probeText}`,
    details,
  };
}

function getChangedFiles(baseRef) {
  let base;
  try {
    base = execFileSync(
      "git",
      ["rev-parse", "--verify", "--quiet", "--end-of-options", `${baseRef}^{commit}`],
      { cwd: REPO_ROOT, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
    ).trim();
  } catch {
    // An unknown base must never look like "nothing changed".
    console.error(`check.mjs: base ref "${baseRef}" is not a commit in this repository`);
    process.exit(2);
  }
  let diffFiles;
  try {
    diffFiles = gitPaths(["diff", "--name-only", "-z", `${base}...HEAD`]);
  } catch {
    // No merge base (unrelated or shallow history): compare the trees directly.
    diffFiles = gitPaths(["diff", "--name-only", "-z", base, "HEAD"]);
  }
  // Include local unstaged/staged/untracked changes when running locally.
  return [
    ...new Set([
      ...diffFiles,
      ...gitPaths(["diff", "--name-only", "-z"]),
      ...gitPaths(["diff", "--cached", "--name-only", "-z"]),
      ...gitPaths(["ls-files", "-z", "--others", "--exclude-standard"]),
    ]),
  ];
}

function selectChangedEntries(baseRef, catalog, { includeHeavy }) {
  const changed = getChangedFiles(baseRef);
  const selected = new Map();
  const skippedHeavy = [];
  let infraChanged = false;

  const addEntry = (entry) => {
    if (entry.heavy && !includeHeavy) {
      skippedHeavy.push(entry);
      return;
    }
    selected.set(entry.cfg, entry);
  };

  const addSpecWithDependents = (specPath, visited = new Set()) => {
    if (visited.has(specPath)) return;
    visited.add(specPath);

    for (const entry of catalog.entriesBySpec.get(specPath) ?? []) {
      addEntry(entry);
    }
    const helper = HELPER_MODULES[specPath];
    if (helper) {
      for (const dep of helper.dependents) addSpecWithDependents(dep, visited);
    }
    for (const dep of SPEC_DEPENDENTS[specPath] ?? []) {
      addSpecWithDependents(dep, visited);
    }
  };

  for (const file of changed) {
    if (INFRA_TRIGGER_PREFIXES.some((prefix) => file === prefix || file.startsWith(prefix))) {
      infraChanged = true;
    }
    if (!existsSync(join(REPO_ROOT, file))) continue;
    if (file.endsWith(".cfg")) {
      const entry = catalog.entriesByCfg.get(file);
      if (entry) addEntry(entry);
    } else if (file.endsWith(".tla")) {
      addSpecWithDependents(file);
    }
  }

  if (infraChanged) {
    for (const cfgPath of CANARY_CONFIGS) {
      const entry = catalog.entriesByCfg.get(cfgPath);
      if (entry) addEntry(entry);
    }
  }

  return {
    entries: [...selected.values()].sort((a, b) => a.cfg.localeCompare(b.cfg)),
    skippedHeavy: [...new Map(skippedHeavy.map((e) => [e.cfg, e])).values()],
    infraChanged,
    changedCount: changed.length,
  };
}

function selectDirectTargets(targets, catalog) {
  const selected = new Map();
  for (const rawTarget of targets) {
    const abs = resolve(rawTarget);
    if (!existsSync(abs)) {
      console.error(`check.mjs: no such file: ${rawTarget}`);
      process.exit(2);
    }
    const rel = toPosix(relative(REPO_ROOT, abs));
    if (rel.endsWith(".cfg")) {
      const entry = catalog.entriesByCfg.get(rel);
      if (!entry) {
        console.error(`check.mjs: config not in catalog: ${rel}`);
        process.exit(2);
      }
      selected.set(entry.cfg, entry);
    } else if (rel.endsWith(".tla")) {
      const entries = catalog.entriesBySpec.get(rel);
      if (!entries || entries.length === 0) {
        console.error(`check.mjs: spec has no runnable configs (helper module?): ${rel}`);
        process.exit(2);
      }
      for (const entry of entries) selected.set(entry.cfg, entry);
    } else {
      console.error(`check.mjs: expected a .tla or .cfg file, got: ${rawTarget}`);
      process.exit(2);
    }
  }
  return [...selected.values()].sort((a, b) => a.cfg.localeCompare(b.cfg));
}

function parseArgs(argv) {
  const opts = {
    mode: null,
    baseRef: null,
    jobs: Math.min(4, Math.max(1, cpus().length)),
    includeNegative: false,
    includeHeavy: false,
    listOnly: false,
    targets: [],
  };

  const setMode = (mode) => {
    if (opts.mode && opts.mode !== mode) {
      console.error(`check.mjs: --${opts.mode} and --${mode} cannot be combined`);
      process.exit(2);
    }
    opts.mode = mode;
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--help" || arg === "-h") {
      console.log(
        [
          "Usage: node scripts/tla/check.mjs <mode|files...> [options]",
          "",
          "Modes:",
          "  --canary             Run the curated fast cross-crate canary set",
          "  --changed <base>     Run configs affected by changes since <base>",
          "  --all                Run all non-heavy positive and probe configs",
          "  --check-no-asis      Verify 0 .asis files and manifest completeness only",
          "  <file.tla|file.cfg>  Run specific spec(s) or config(s)",
          "",
          "Options:",
          "  --jobs <n>, -j <n>   Max concurrent tla processes (default: min(4, CPUs))",
          "  --include-negative   Include negative/planted-bug configs in --all",
          "  --include-heavy      Include heavy configs (e.g. WsOpTable.cfg)",
          "  --list               Print resolved configs without running tla",
        ].join("\n"),
      );
      process.exit(0);
    } else if (arg === "--canary") {
      setMode("canary");
    } else if (arg === "--all") {
      setMode("all");
    } else if (arg === "--check-no-asis") {
      setMode("check-no-asis");
    } else if (arg === "--changed") {
      setMode("changed");
      opts.baseRef = argv[++i];
      if (!opts.baseRef || opts.baseRef.startsWith("-")) {
        console.error("check.mjs: --changed requires a <base-ref> argument");
        process.exit(2);
      }
    } else if (arg === "--jobs" || arg === "-j") {
      const n = Number(argv[++i]);
      if (!Number.isInteger(n) || n < 1) {
        console.error("check.mjs: --jobs requires a positive integer");
        process.exit(2);
      }
      opts.jobs = n;
    } else if (arg === "--include-negative") {
      opts.includeNegative = true;
    } else if (arg === "--include-heavy") {
      opts.includeHeavy = true;
    } else if (arg === "--list") {
      opts.listOnly = true;
    } else if (arg.startsWith("-")) {
      console.error(`check.mjs: unknown option: ${arg}`);
      process.exit(2);
    } else {
      opts.targets.push(arg);
    }
  }

  if (opts.targets.length > 0) {
    if (opts.mode) {
      console.error(`check.mjs: --${opts.mode} does not take file paths: ${opts.targets.join(" ")}`);
      process.exit(2);
    }
    opts.mode = "files";
  }
  if (!opts.mode) {
    console.error("check.mjs: specify --canary, --changed <base>, --all, --check-no-asis, or file paths");
    process.exit(2);
  }
  return opts;
}

/**
 * Run entries with bounded concurrency while serializing configs that share the
 * same `.tla` file so temporary TLC files never race in the same directory.
 */
async function runWithConcurrency(entries, maxJobs) {
  const semaphore = createSemaphore(maxJobs);
  const buckets = new Map();
  for (const entry of entries) {
    if (!buckets.has(entry.spec)) buckets.set(entry.spec, []);
    buckets.get(entry.spec).push(entry);
  }
  const queue = [...buckets.values()];
  const results = [];

  async function worker() {
    while (queue.length > 0) {
      const bucket = queue.shift();
      for (const entry of bucket) {
        const res = await runEntry(entry, semaphore).catch((err) => ({
          entry,
          ok: false,
          ms: 0,
          summary: "runner error",
          details: [String(err?.stack ?? err)],
        }));
        results.push(res);
        const tag = res.ok ? "PASS" : "FAIL";
        const secs = (res.ms / 1000).toFixed(2).padStart(5);
        console.log(`  [${tag}] ${secs}s  ${entry.cfg}  (${res.summary})`);
        if (!res.ok) {
          for (const d of res.details) {
            for (const line of d.split("\n")) console.error(`         ${line}`);
          }
        }
      }
    }
  }

  const workerCount = Math.min(maxJobs, queue.length);
  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}

/**
 * On Ctrl-C or CI cancellation, stop every `tla` process and remove temp dirs
 * and `.asis` files, which `finally` blocks never get to do.
 */
function installSignalHandlers(specDirs, preexistingAsis) {
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"]) {
    process.once(signal, () => {
      for (const child of liveChildren) child.kill("SIGKILL");
      for (const dir of liveTempDirs) removeTempDir(dir);
      cleanupAsisFiles(specDirs, preexistingAsis);
      console.error(`check.mjs: interrupted by ${signal}`);
      process.exit(128 + osConstants.signals[signal]);
    });
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));

  // Always enforce zero committed `.asis` files and manifest completeness.
  enforceNoCommittedAsis();
  const catalog = discoverAndValidateCatalog();

  if (opts.mode === "check-no-asis") {
    enforceNoLeftoverAsis();
    console.log(
      `PASS: 0 .asis files and manifest complete (${catalog.entriesByCfg.size} configs across ${catalog.entriesBySpec.size} specs).`,
    );
    return;
  }

  let entries = [];
  let skippedHeavy = [];

  if (opts.mode === "canary") {
    entries = CANARY_CONFIGS.map((cfg) => catalog.entriesByCfg.get(cfg));
  } else if (opts.mode === "changed") {
    const sel = selectChangedEntries(opts.baseRef, catalog, {
      includeHeavy: opts.includeHeavy,
    });
    entries = sel.entries;
    skippedHeavy = sel.skippedHeavy;
    console.log(
      `Changed selection vs ${opts.baseRef}: ${entries.length} config(s)` +
        (sel.infraChanged ? " (includes canary due to TLA+ CI/runner changes)" : ""),
    );
  } else if (opts.mode === "all") {
    for (const entry of catalog.entriesByCfg.values()) {
      if (entry.kind === "negative" && !opts.includeNegative) continue;
      if (entry.heavy && !opts.includeHeavy) {
        skippedHeavy.push(entry);
        continue;
      }
      entries.push(entry);
    }
    entries.sort((a, b) => a.cfg.localeCompare(b.cfg));
  } else if (opts.mode === "files") {
    entries = selectDirectTargets(opts.targets, catalog);
  }

  if (skippedHeavy.length > 0) {
    for (const e of skippedHeavy) {
      console.log(`  [SKIP] heavy config ${e.cfg} (pass --include-heavy to run): ${e.reason ?? ""}`);
    }
  }

  if (opts.listOnly) {
    for (const e of entries) {
      console.log(`${e.kind.padEnd(8)} ${e.cfg} -> ${e.spec}`);
    }
    return;
  }

  if (entries.length === 0) {
    enforceNoLeftoverAsis();
    console.log("PASS: no TLA+ specs affected; 0 .asis files and manifest valid.");
    return;
  }

  if (!existsSync(TLA_BIN)) {
    console.error(`check.mjs: missing ${TLA_BIN}. Run \`npm ci --prefix scripts/tla\` first.`);
    process.exit(2);
  }

  console.log(
    `Running ${entries.length} TLA+ config(s) with tla@${getTlaVersion()} (jobs=${opts.jobs})...`,
  );
  const start = Date.now();
  const preexistingAsis = new Set(findFilesystemAsis());
  installSignalHandlers(catalog.specDirs, preexistingAsis);
  let results;
  try {
    results = await runWithConcurrency(entries, opts.jobs);
  } finally {
    const removed = cleanupAsisFiles(catalog.specDirs, preexistingAsis);
    if (removed > 0) {
      console.log(`Cleaned up ${removed} temporary .asis file(s).`);
    }
  }

  enforceNoLeftoverAsis();

  const failed = results.filter((r) => !r.ok);
  const wall = ((Date.now() - start) / 1000).toFixed(2);
  console.log(
    `\nSummary: ${results.length - failed.length}/${results.length} passed in ${wall}s.`,
  );
  if (failed.length > 0) {
    console.error("Failed configs:");
    for (const r of failed) console.error(`  - ${r.entry.cfg}`);
    process.exit(1);
  }
}

try {
  await main();
} catch (err) {
  console.error(`check.mjs: ${err?.stack ?? err}`);
  process.exit(2);
}
