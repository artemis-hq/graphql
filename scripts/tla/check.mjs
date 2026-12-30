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
//   2. Validates `scripts/tla/manifest.mjs` against all tracked `.tla`/`.cfg`
//      files so new extra configs or helper modules cannot be silently skipped.
//   3. Runs `scripts/tla/node_modules/.bin/tla` with `-noGenerateSpecTE` (and
//      `-continue` for positive/standard runs), isolated `-metadir` temp dirs,
//      and removes any temporary `.asis` files afterward.
//   4. Fails if any `.asis` file remains in the repository at exit.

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
import { cpus, tmpdir } from "node:os";
import { basename, dirname, join, relative, resolve } from "node:path";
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
  [/^Error: Action property (\S+) is violated/, "action property"],
  [/^Error: Temporal property (\S+) was violated/, "temporal property"],
  [/^Error: Temporal properties were violated/, "temporal property"],
  [/^Error: Deadlock reached/, "deadlock"],
];
const TRACE_LINE =
  /^(State \d+:|\/\\ |Back to state|Error: The (behavior up to this point is|following behavior constitutes a counter-example):?|\s|$)/;
const isProbeName = (name) => /^probe/i.test(name ?? "");

function toPosix(p) {
  return p.replace(/\\/g, "/");
}

function git(args, { allowFailure = false } = {}) {
  try {
    return execFileSync("git", args, {
      cwd: REPO_ROOT,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (err) {
    if (allowFailure) return null;
    throw err;
  }
}

function gitLines(args, opts) {
  const out = git(args, opts);
  if (!out) return [];
  return out
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);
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

/**
 * Strip TLA+ comments (`(* ... *)` and `\* ...`) and extract declared `Probe*`
 * invariant identifiers from a `.cfg` file.
 */
function declaredProbesFromCfg(cfgAbsPath) {
  const text = readFileSync(cfgAbsPath, "utf8")
    .replace(/\(\*[\s\S]*?\*\)/g, " ")
    .replace(/\\\*.*/g, "");
  return [...new Set(text.match(/\bprobe\w*/gi) ?? [])];
}

/**
 * Produce a copy of a `.cfg` file with `INVARIANTS`, `INVARIANT`, `PROPERTIES`,
 * and `PROPERTY` blocks removed, so an individual probe can be checked cleanly
 * via `-inv <Probe>` without other invariants/probes masking it or slowing down
 * the search.
 */
function stripChecksFromCfg(cfgAbsPath) {
  const lines = readFileSync(cfgAbsPath, "utf8").split(/\r?\n/);
  const out = [];
  let skipping = false;
  const SECTION_RE =
    /^\s*(SPECIFICATION|INIT|NEXT|CONSTANTS?|INVARIANTS?|PROPERTIES|PROPERTY|VIEW|SYMMETRY|CONSTRAINT|ACTION_CONSTRAINT|CHECK_DEADLOCK|ALIAS|POSTCONDITION)\b/;
  const SKIP_SECTION_RE = /^\s*(INVARIANTS?|PROPERTIES|PROPERTY)\b/;

  for (const line of lines) {
    if (SECTION_RE.test(line)) {
      skipping = SKIP_SECTION_RE.test(line);
      if (skipping) continue;
    }
    if (!skipping) out.push(line);
  }
  return out.join("\n") + "\n";
}

/**
 * Discover all tracked `.tla` and `.cfg` files and validate manifest integrity.
 * Returns `{ entriesByCfg, entriesBySpec, specDirs }`.
 */
function discoverAndValidateCatalog() {
  const trackedTlas = new Set(gitLines(["ls-files", "*.tla"]));
  const trackedCfgs = new Set(gitLines(["ls-files", "*.cfg"]));
  const errors = [];

  // Every helper module must exist in tracked `.tla` files and have no matching `.cfg`.
  for (const helperPath of Object.keys(HELPER_MODULES)) {
    if (!trackedTlas.has(helperPath)) {
      errors.push(`manifest HELPER_MODULES entry not tracked in git: ${helperPath}`);
    }
    const matchingCfg = helperPath.replace(/\.tla$/, ".cfg");
    if (trackedCfgs.has(matchingCfg)) {
      errors.push(
        `manifest HELPER_MODULES entry unexpectedly has a matching .cfg: ${matchingCfg}`,
      );
    }
  }

  // Every `.tla` file without a matching `.cfg` must be listed in HELPER_MODULES.
  for (const tlaPath of trackedTlas) {
    const matchingCfg = tlaPath.replace(/\.tla$/, ".cfg");
    if (!trackedCfgs.has(matchingCfg) && !(tlaPath in HELPER_MODULES)) {
      errors.push(
        `tracked .tla has no matching .cfg and is not in HELPER_MODULES: ${tlaPath}`,
      );
    }
  }

  // Every EXTRA_CONFIGS entry must exist in git and point to a tracked `.tla`.
  for (const [cfgPath, meta] of Object.entries(EXTRA_CONFIGS)) {
    if (!trackedCfgs.has(cfgPath)) {
      errors.push(`manifest EXTRA_CONFIGS entry not tracked in git: ${cfgPath}`);
    }
    if (!trackedTlas.has(meta.spec)) {
      errors.push(
        `manifest EXTRA_CONFIGS entry ${cfgPath} references missing spec: ${meta.spec}`,
      );
    }
  }

  // Every DEFAULT_CONFIG_OVERRIDES entry must exist in git.
  for (const cfgPath of Object.keys(DEFAULT_CONFIG_OVERRIDES)) {
    if (!trackedCfgs.has(cfgPath)) {
      errors.push(
        `manifest DEFAULT_CONFIG_OVERRIDES entry not tracked in git: ${cfgPath}`,
      );
    }
  }

  // Every SPEC_DEPENDENTS key and target must exist in git.
  for (const [src, deps] of Object.entries(SPEC_DEPENDENTS)) {
    if (!trackedTlas.has(src)) {
      errors.push(`manifest SPEC_DEPENDENTS key not tracked in git: ${src}`);
    }
    for (const dep of deps) {
      if (!trackedTlas.has(dep)) {
        errors.push(`manifest SPEC_DEPENDENTS target not tracked in git: ${dep}`);
      }
    }
  }

  // Every `.cfg` file without a matching `.tla` must be listed in EXTRA_CONFIGS.
  for (const cfgPath of trackedCfgs) {
    const matchingTla = cfgPath.replace(/\.cfg$/, ".tla");
    if (!trackedTlas.has(matchingTla) && !(cfgPath in EXTRA_CONFIGS)) {
      errors.push(
        `tracked .cfg has no matching .tla and is not in EXTRA_CONFIGS: ${cfgPath}`,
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

  for (const tlaPath of [...trackedTlas].sort()) {
    const cfgPath = tlaPath.replace(/\.tla$/, ".cfg");
    if (!trackedCfgs.has(cfgPath)) continue;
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
    if (!trackedCfgs.has(cfgPath)) continue;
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

  if (errors.length > 0) {
    console.error("TLA+ manifest validation failed:");
    for (const err of errors) console.error(`  - ${err}`);
    console.error("Update scripts/tla/manifest.mjs to classify every spec/config explicitly.");
    process.exit(2);
  }

  const specDirs = new Set([REPO_ROOT]);
  for (const p of [...trackedTlas, ...trackedCfgs]) {
    specDirs.add(join(REPO_ROOT, dirname(p)));
  }

  return { entriesByCfg, entriesBySpec, specDirs };
}

function findCommittedAsis() {
  return gitLines(["ls-files", "*.asis"]);
}

function findFilesystemAsis(specDirs) {
  const found = [];
  for (const dir of specDirs) {
    if (!existsSync(dir)) continue;
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.isFile() && entry.name.endsWith(".asis")) {
        found.push(toPosix(relative(REPO_ROOT, join(dir, entry.name))));
      }
    }
  }
  return found.sort();
}

function cleanupAsisFiles(specDirs, committedSet) {
  let removed = 0;
  for (const rel of findFilesystemAsis(specDirs)) {
    if (committedSet.has(rel)) continue;
    try {
      unlinkSync(join(REPO_ROOT, rel));
      removed += 1;
    } catch {
      // ignore race if already deleted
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

function enforceNoLeftoverAsis(specDirs) {
  const committed = findCommittedAsis();
  const untracked = findFilesystemAsis(specDirs);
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
      active += 1;
    },
    release() {
      active -= 1;
      const next = waiters.shift();
      if (next) next();
    },
  };
}

/**
 * Spawn `tla` with an isolated `-metadir` and parse its stdout/stderr into
 * structured violations, state counts, and checker errors.
 */
async function runTlaProcess({
  specAbs,
  cfgAbs,
  extraArgs = [],
  continueOnError = true,
  nodeOptions,
  semaphore,
}) {
  if (semaphore) await semaphore.acquire();
  return new Promise((resolveRun) => {
    const metaDir = mkdtempSync(join(tmpdir(), "artemis-tla-meta-"));
    const args = [basename(specAbs)];
    if (continueOnError) args.push("-continue");
    args.push("-noGenerateSpecTE", "-metadir", metaDir, "-config", cfgAbs, ...extraArgs);

    const env = { ...process.env };
    if (nodeOptions) {
      env.NODE_OPTIONS = env.NODE_OPTIONS ? `${env.NODE_OPTIONS} ${nodeOptions}` : nodeOptions;
    }

    const start = Date.now();
    const child = spawn(TLA_BIN, args, {
      cwd: dirname(specAbs),
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });

    const findings = new Map();
    const other = [];
    const failure = [];
    const stderr = [];
    let current;
    let isFailing = false;
    let stats = "";
    let depth = "";

    const handleLine = (line) => {
      const header = VIOLATION_HEADERS.find(([pattern]) => pattern.test(line));
      if (header) {
        const name = line.match(header[0])[1] ?? "";
        const key = `${header[1]}:${name}`;
        const seen = findings.get(key);
        if (seen) {
          seen.count += 1;
          current = { lines: [] };
        } else {
          current = { kind: header[1], name, lines: [], count: 1 };
          findings.set(key, current);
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
      if (/^Warning: The stuttering/.test(line)) other.push(line);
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

    let stdoutBuf = "";
    child.stdout.on("data", (chunk) => {
      stdoutBuf += chunk.toString("utf8");
      let nl;
      while ((nl = stdoutBuf.indexOf("\n")) !== -1) {
        handleLine(stdoutBuf.slice(0, nl).replace(/\r$/, ""));
        stdoutBuf = stdoutBuf.slice(nl + 1);
      }
    });

    let stderrBuf = "";
    child.stderr.on("data", (chunk) => {
      stderrBuf += chunk.toString("utf8");
      let nl;
      while ((nl = stderrBuf.indexOf("\n")) !== -1) {
        const line = stderrBuf.slice(0, nl).replace(/\r$/, "");
        if (!line.startsWith("npm warn") && line !== "") stderr.push(line);
        stderrBuf = stderrBuf.slice(nl + 1);
      }
    });

    let settled = false;
    const finalize = (result) => {
      if (settled) return;
      settled = true;
      if (semaphore) semaphore.release();
      try {
        rmSync(metaDir, { recursive: true, force: true });
      } catch {
        // best-effort temp cleanup
      }
      resolveRun(result);
    };

    child.on("error", (err) => {
      finalize({
        code: 2,
        isFinished: false,
        ms: Date.now() - start,
        findings: [],
        stats,
        depth,
        other,
        failure: [`could not run ${TLA_BIN}: ${err.message}`],
        stderr,
      });
    });

    child.on("close", (code) => {
      if (stdoutBuf.length > 0) handleLine(stdoutBuf.replace(/\r$/, ""));
      if (stderrBuf.length > 0 && !stderrBuf.startsWith("npm warn")) {
        stderr.push(stderrBuf.replace(/\r$/, ""));
      }
      const isFinished = [0, 11, 12, 13].includes(code);
      finalize({
        code,
        isFinished,
        ms: Date.now() - start,
        findings: [...findings.values()],
        stats,
        depth,
        other,
        failure,
        stderr,
      });
    });
  });
}

async function checkIsolatedProbes({
  specAbs,
  cfgAbs,
  probes,
  extraArgs = [],
  nodeOptions,
  semaphore,
}) {
  const tempDir = mkdtempSync(join(tmpdir(), "artemis-tla-probes-"));
  const strippedCfg = join(tempDir, basename(cfgAbs));
  writeFileSync(strippedCfg, stripChecksFromCfg(cfgAbs), "utf8");

  const reached = [];
  const unreached = [];
  const checkerErrors = [];
  const wallStart = Date.now();

  try {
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
      if (!res.isFinished) {
        checkerErrors.push({ probe, res });
        continue;
      }
      const hit = res.findings.some(
        (f) => f.kind === "invariant" && f.name.toLowerCase() === probe.toLowerCase(),
      );
      if (hit) reached.push(probe);
      else unreached.push(probe);
    }
  } finally {
    try {
      rmSync(tempDir, { recursive: true, force: true });
    } catch {
      // best-effort temp cleanup
    }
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
        ...checkerErrors.map(
          ({ probe, res }) =>
            `CHECKER ERROR on ${probe} (exit ${res.code}): ${[...res.failure, ...res.stderr].join(" | ")}`,
        ),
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

  if (!res.isFinished) {
    return {
      entry,
      ok: false,
      ms: res.ms,
      summary: `checker error (exit ${res.code})`,
      details: [...res.failure, ...res.stderr],
    };
  }

  if (entry.kind === "negative") {
    const violatedNames = new Set(res.findings.map((f) => f.name));
    const missing = entry.expectedViolations.filter((name) => !violatedNames.has(name));
    const ok = missing.length === 0;
    return {
      entry,
      ok,
      ms: res.ms,
      summary: `negative (${entry.expectedViolations.length - missing.length}/${entry.expectedViolations.length} expected violations observed${res.stats ? `, ${res.stats}` : ""})`,
      details: ok
        ? []
        : [
            `EXPECTED VIOLATION(S) NOT OBSERVED: ${missing.join(", ")}`,
            `Observed violations: ${[...violatedNames].join(", ") || "(none)"}`,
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
    for (const { probe, res: pRes } of iso.checkerErrors) {
      details.push(
        `CHECKER ERROR on masked probe ${probe} (exit ${pRes.code}): ${[...pRes.failure, ...pRes.stderr].join(" | ")}`,
      );
    }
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
    for (const { probe, res: pRes } of iso.checkerErrors) {
      details.push(
        `CHECKER ERROR on separate probe ${probe} (exit ${pRes.code}): ${[...pRes.failure, ...pRes.stderr].join(" | ")}`,
      );
    }
  }

  for (const f of real) {
    const title =
      f.kind === "deadlock"
        ? "DEADLOCK  a reachable state has no enabled action"
        : `VIOLATED  ${f.kind} ${f.name}`;
    const repeats = f.count > 1 ? ` (${f.count} violating states; shortest trace shown)` : "";
    details.push(`${title}${repeats}\n${f.lines.join("\n").trim()}`);
  }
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
    summary: `${res.stats || "checked"}${res.depth}${probeText}`,
    details,
  };
}

function getChangedFiles(baseRef) {
  let diffFiles = gitLines(["diff", "--name-only", `${baseRef}...HEAD`], {
    allowFailure: true,
  });
  if (diffFiles === null) {
    diffFiles = gitLines(["diff", "--name-only", baseRef, "HEAD"], {
      allowFailure: true,
    });
  }
  if (diffFiles === null) {
    console.error(`check.mjs: could not diff against base ref "${baseRef}"`);
    process.exit(2);
  }
  // Include local unstaged/staged/untracked changes when running locally.
  const localUnstaged = gitLines(["diff", "--name-only"], { allowFailure: true }) ?? [];
  const localStaged = gitLines(["diff", "--cached", "--name-only"], { allowFailure: true }) ?? [];
  const localUntracked =
    gitLines(["ls-files", "--others", "--exclude-standard"], { allowFailure: true }) ?? [];
  return [...new Set([...diffFiles, ...localUnstaged, ...localStaged, ...localUntracked])];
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
      opts.mode = "canary";
    } else if (arg === "--all") {
      opts.mode = "all";
    } else if (arg === "--check-no-asis") {
      opts.mode = "check-no-asis";
    } else if (arg === "--changed") {
      opts.mode = "changed";
      opts.baseRef = argv[++i];
      if (!opts.baseRef) {
        console.error("check.mjs: --changed requires a <base-ref> argument");
        process.exit(2);
      }
    } else if (arg === "--jobs" || arg === "-j") {
      const n = Number.parseInt(argv[++i], 10);
      if (!Number.isFinite(n) || n < 1) {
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

  if (!opts.mode && opts.targets.length > 0) {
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
        const res = await runEntry(entry, semaphore);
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

async function main() {
  const opts = parseArgs(process.argv.slice(2));

  // Always enforce zero committed `.asis` files and manifest completeness.
  enforceNoCommittedAsis();
  const catalog = discoverAndValidateCatalog();

  if (opts.mode === "check-no-asis") {
    enforceNoLeftoverAsis(catalog.specDirs);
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
    enforceNoLeftoverAsis(catalog.specDirs);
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
  const committedSet = new Set(findCommittedAsis());
  let results;
  try {
    results = await runWithConcurrency(entries, opts.jobs);
  } finally {
    const removed = cleanupAsisFiles(catalog.specDirs, committedSet);
    if (removed > 0) {
      console.log(`Cleaned up ${removed} temporary .asis file(s).`);
    }
  }

  enforceNoLeftoverAsis(catalog.specDirs);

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

await main();
