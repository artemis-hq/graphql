// Explicit manifest of non-default TLA+ configs, helper modules, per-spec CLI
// options, cross-spec dependencies, and the CI canary set.
//
// Standard `<Spec>.tla` + `<Spec>.cfg` pairs are discovered automatically from
// `git ls-files`. Every `.tla` file without a matching `.cfg` MUST be listed in
// `HELPER_MODULES`, and every `.cfg` file without a matching `.tla` MUST be
// listed in `EXTRA_CONFIGS`; `check.mjs` fails fast if a new file is left
// unclassified or a manifest entry becomes stale.

/**
 * Helper `.tla` modules that do not have a `.cfg` of their own because they are
 * instantiated by other specs (typically via symlinks across crates).
 *
 * Each entry lists the spec(s) that instantiate it so `--changed` checks them
 * whenever the helper changes.
 */
export const HELPER_MODULES = {
  "crates/artemis-test/spec/SseResponse.tla": {
    reason: "Symlink to crates/artemis-axum/spec/SseResponse.tla; instantiated by SseReader.tla",
    dependents: ["crates/artemis-test/spec/SseReader.tla"],
  },
  "crates/artemis-test/spec/WsConnection.tla": {
    reason: "Symlink to crates/artemis-axum/spec/WsConnection.tla; instantiated by WsClient.tla",
    dependents: ["crates/artemis-test/spec/WsClient.tla"],
  },
};

/**
 * Cross-crate spec dependencies: modifying a source `.tla` also triggers the
 * listed downstream `.tla` spec(s) during `--changed` runs.
 */
export const SPEC_DEPENDENTS = {
  "crates/artemis-axum/spec/SseResponse.tla": ["crates/artemis-test/spec/SseReader.tla"],
  "crates/artemis-axum/spec/WsConnection.tla": ["crates/artemis-test/spec/WsClient.tla"],
};

/**
 * Overrides for standard `<Spec>.tla` + `<Spec>.cfg` pairs.
 *
 * - `extraArgs`: additional flags passed to `tla` (e.g. `-deadlock` for models
 *   whose terminal states do not loop/stutter).
 * - `maskedProbes`: probes that may be masked by an earlier probe in `.cfg`
 *   order under `-continue` and are re-verified in isolation if unreached.
 * - `heavy`: skipped by default in `--changed` / `--all` unless
 *   `--include-heavy` is passed.
 * - `nodeOptions`: optional `NODE_OPTIONS` passed when running this config.
 */
export const DEFAULT_CONFIG_OVERRIDES = {
  "crates/artemis-axum/spec/WsOpTable.cfg": {
    heavy: true,
    nodeOptions: "--max-old-space-size=32000",
    reason:
      "92.7M distinct states (~10 min, multi-GB heap); WsOpTableLiveness.cfg and WsOpTableProbes.cfg run by default",
  },
  "crates/artemis-test/spec/BlockOn.cfg": {
    extraArgs: ["-deadlock"],
  },
  "crates/artemis-test/spec/IncrementalMerge.cfg": {
    extraArgs: ["-deadlock"],
  },
  "crates/artemis-test/spec/SseReader.cfg": {
    extraArgs: ["-deadlock"],
  },
  "crates/artemis-test/spec/SseStream.cfg": {
    extraArgs: ["-deadlock"],
  },
  "crates/artemis-test/spec/TestStream.cfg": {
    extraArgs: ["-deadlock"],
  },
  "crates/artemis-test/spec/WsClient.cfg": {
    extraArgs: ["-deadlock"],
    maskedProbes: ["ProbeClosedAsExpected"],
  },
  "crates/artemis-test/spec/WsSocket.cfg": {
    extraArgs: ["-deadlock"],
  },
};

/**
 * Every `.cfg` file in the repository whose basename does not match a `.tla`
 * file in the same directory.
 *
 * Kinds:
 * - `"positive"`: must finish with 0 non-probe violations and every declared
 *   `Probe*` invariant reachable.
 * - `"probes"`: probe-only `.cfg` without `INVARIANTS`; each probe in `probes`
 *   is checked individually with `-inv <probe>` and must be violated (reached).
 * - `"negative"`: intentional planted-bug or broken-assumption `.cfg` expected
 *   to violate every invariant/property listed in `expectedViolations`.
 */
export const EXTRA_CONFIGS = {
  // --- artemis-axum ---------------------------------------------------------
  "crates/artemis-axum/spec/HttpRequestOpenEnv.cfg": {
    spec: "crates/artemis-axum/spec/HttpRequest.tla",
    kind: "positive",
    separateProbes: [
      "ProbeLateRefusal",
      "ProbeLateRefusalExtractor",
      "ProbeLateRefusalHead",
      "ProbeLateRefusalStream",
      "ProbeLateRefusalMultipart",
      "ProbeLateRefusalCustom",
      "ProbeSubscriptionStreamsOverGet",
    ],
  },
  "crates/artemis-axum/spec/HttpRequestProbes.cfg": {
    spec: "crates/artemis-axum/spec/HttpRequest.tla",
    kind: "probes",
    probes: [
      "ProbeSubscriptionOverGet",
      "ProbeSubscriptionOverPost",
      "ProbeSubscriptionStreams",
      "ProbeStreamedRequestError",
      "ProbeStreamRejected",
      "ProbeOkGql",
      "ProbeOkJson",
      "ProbeRequestError",
      "ProbeMalformed",
      "ProbeMutationOverGet",
      "ProbeMethod",
      "ProbeNotAcceptable",
      "ProbeTooLarge",
      "ProbeUnsupportedType",
      "ProbeHookRejects",
      "ProbePage",
      "ProbeMultipart",
      "ProbeMultipartRequestError",
      "ProbeApqRetry",
      "ProbeNotInList",
      "ProbeUnsupported",
      "ProbePersistedHitOverGet",
      "ProbePersistedMutationRefused",
      "ProbeExtractorRefuses",
      "ProbeEmptyQuery",
      "ProbePersistedMutationOverPost",
      "ProbeApqRetryStreams",
      "ProbeApqRetryUnderMultipart",
      "ProbeCustomResolver",
      "ProbeRequestTimeout408",
      "ProbeContextTimeout504",
      "ProbeContextTimeoutSse",
      "ProbeExecTimeout504",
      "ProbeMultipartTimeout504",
      "ProbeSseExecTimeout",
    ],
  },
  "crates/artemis-axum/spec/WsOpTableLiveness.cfg": {
    spec: "crates/artemis-axum/spec/WsOpTable.tla",
    kind: "positive",
  },
  "crates/artemis-axum/spec/WsOpTableProbes.cfg": {
    spec: "crates/artemis-axum/spec/WsOpTable.tla",
    kind: "probes",
    probes: [
      "ProbeIndexBuilt",
      "ProbeShrunkWithIndex",
      "ProbeSlotReused",
      "ProbeCollapsedAndRegrown",
      "ProbeStaleFired",
      "ProbeStaleEntry",
      "ProbeDuplicateEntry",
      "ProbeParkedBlocked",
      "ProbeRefusedAtLimit",
      "ProbeClosed",
    ],
  },
  "crates/artemis-axum/spec/ConnWakePlantDropLocked.cfg": {
    spec: "crates/artemis-axum/spec/ConnWake.tla",
    kind: "negative",
    extraArgs: ["-deadlock"],
    expectedViolations: ["NoSelfDeadlock", "NoDropUnderLock"],
  },
  "crates/artemis-axum/spec/ConnWakePlantWakeLocked.cfg": {
    spec: "crates/artemis-axum/spec/ConnWake.tla",
    kind: "negative",
    extraArgs: ["-deadlock"],
    expectedViolations: ["NoSelfDeadlock", "NoWakeUnderLock"],
  },
  "crates/artemis-axum/spec/MultipartBodyNoRefCheck.cfg": {
    spec: "crates/artemis-axum/spec/MultipartBody.tla",
    kind: "negative",
    continueOnError: false,
    expectedViolations: ["FramesIntact"],
  },
  "crates/artemis-axum/spec/WsOpTableSharedWaker.cfg": {
    spec: "crates/artemis-axum/spec/WsOpTable.tla",
    kind: "negative",
    expectedViolations: ["ReadNoticed"],
  },
  "crates/artemis-axum/spec/WsInitHookPlantCatchUnwind.cfg": {
    spec: "crates/artemis-axum/spec/WsInitHook.tla",
    kind: "negative",
    expectedViolations: ["NoUncaughtPanic", "NoRepollAfterDone"],
  },
  "crates/artemis-axum/spec/WsInitHookPlantMoveBeforeCatch.cfg": {
    spec: "crates/artemis-axum/spec/WsInitHook.tla",
    kind: "negative",
    expectedViolations: ["NoDoublePanicAbort"],
  },

  // --- artemis-core ---------------------------------------------------------
  "crates/artemis-core/spec/TimerWorkerPlantIgnoredSpawnErr.cfg": {
    spec: "crates/artemis-core/spec/TimerWorker.tla",
    kind: "negative",
    extraArgs: ["-deadlock"],
    expectedViolations: ["PendingHasWorker"],
  },
  "crates/artemis-core/spec/TimerWorkerPlantUncaughtWake.cfg": {
    spec: "crates/artemis-core/spec/TimerWorker.tla",
    kind: "negative",
    extraArgs: ["-deadlock"],
    expectedViolations: ["PendingHasWorker"],
  },

  // --- artemis-dataloader ---------------------------------------------------
  "crates/artemis-dataloader/spec/LoadManyFuturePlantDrainInPlace.cfg": {
    spec: "crates/artemis-dataloader/spec/LoadManyFuture.tla",
    kind: "negative",
    expectedViolations: [
      "UserPanicMarksCompleted",
      "PendingHasEntries",
      "UserCodeRunsAfterMoveOut",
    ],
  },
  "crates/artemis-dataloader/spec/WakerDropPlantDropLocked.cfg": {
    spec: "crates/artemis-dataloader/spec/WakerDrop.tla",
    kind: "negative",
    extraArgs: ["-deadlock"],
    expectedViolations: ["NoSelfDeadlock"],
  },

  // --- artemis-federation ---------------------------------------------------
  "crates/artemis-federation/spec/TraceEncoderUnordered.cfg": {
    spec: "crates/artemis-federation/spec/TraceEncoder.tla",
    kind: "negative",
    expectedViolations: ["NoStaleRead", "LengthsRight"],
  },

  // --- artemis-parser -------------------------------------------------------
  "crates/artemis-parser/spec/TokenStreamCallSites.cfg": {
    spec: "crates/artemis-parser/spec/TokenStream.tla",
    kind: "positive",
  },

  // --- artemis-server -------------------------------------------------------
  "crates/artemis-server/spec/BuildSubscriptions.cfg": {
    spec: "crates/artemis-server/spec/Build.tla",
    kind: "positive",
  },
  "crates/artemis-server/spec/BuildWireSchema.cfg": {
    spec: "crates/artemis-server/spec/Build.tla",
    kind: "positive",
  },

  // --- artemis-test ---------------------------------------------------------
  // Unlike negative planted-bug configs above, these plant a buggy *server*
  // into the client test helper and assert that the helper catches every
  // planted bug (`AcceptedMeansValid` / `PlantCaught` must hold with 0
  // violations).
  "crates/artemis-test/spec/SseReaderPlantCommentAfterComplete.cfg": {
    spec: "crates/artemis-test/spec/SseReader.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/SseReaderPlantEventAfterComplete.cfg": {
    spec: "crates/artemis-test/spec/SseReader.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/SseReaderPlantNoComplete.cfg": {
    spec: "crates/artemis-test/spec/SseReader.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/SseReaderPlantOtherEvent.cfg": {
    spec: "crates/artemis-test/spec/SseReader.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantCompleteAfterError.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantDuplicateAck.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantErrorForStreaming.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantFrameAfterClose.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantKeepServingDuplicate.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantNextAfterCancel.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantNextAfterComplete.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantNextBeforeAck.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantUnknownId.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantWriteAfterPeerClose.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
  "crates/artemis-test/spec/WsClientPlantWrongCloseCode.cfg": {
    spec: "crates/artemis-test/spec/WsClient.tla",
    kind: "positive",
    extraArgs: ["-deadlock"],
    separateProbes: ["ProbePlanted"],
  },
};

/**
 * Curated fast cross-crate canary set run on `push` to `main` and whenever
 * `scripts/tla/**` or `.github/workflows/ci.yml` changes in a PR.
 *
 * Covers all 11 crates with `spec/` directories, temporal properties, multi-cfg
 * specs, `-deadlock` test-harness specs, test-harness plant configs, and
 * representative negative/planted-bug configs in ~10s wall-clock time.
 */
export const CANARY_CONFIGS = [
  // artemis-axum (positive + temporal + negative)
  "crates/artemis-axum/spec/SseResponse.cfg",
  "crates/artemis-axum/spec/ShutdownDrain.cfg",
  "crates/artemis-axum/spec/WsFrameBuf.cfg",
  "crates/artemis-axum/spec/ConnWakePlantDropLocked.cfg",
  // artemis-code-first
  "crates/artemis-code-first/spec/TypeRegistration.cfg",
  "crates/artemis-code-first/spec/SchemaEmission.cfg",
  // artemis-codegenerator
  "crates/artemis-codegenerator/spec/Options.cfg",
  "crates/artemis-codegenerator/spec/Output.cfg",
  // artemis-core (positive + negative)
  "crates/artemis-core/spec/ResolveFuture.cfg",
  "crates/artemis-core/spec/HookClose.cfg",
  "crates/artemis-core/spec/ParseValidation.cfg",
  "crates/artemis-core/spec/StreamTimeout.cfg",
  "crates/artemis-core/spec/TimerWorkerPlantUncaughtWake.cfg",
  // artemis-dataloader (positive + temporal + negative)
  "crates/artemis-dataloader/spec/BatchTable.cfg",
  "crates/artemis-dataloader/spec/LoadManyFuture.cfg",
  "crates/artemis-dataloader/spec/WaveDispatch.cfg",
  "crates/artemis-dataloader/spec/LoadManyFuturePlantDrainInPlace.cfg",
  // artemis-federation (positive + negative)
  "crates/artemis-federation/spec/SubgraphBuilder.cfg",
  "crates/artemis-federation/spec/TraceEncoderUnordered.cfg",
  // artemis-macros-impl
  "crates/artemis-macros-impl/spec/Expansion.cfg",
  "crates/artemis-macros-impl/spec/EntityJoin.cfg",
  // artemis-opentelemetry
  "crates/artemis-opentelemetry/spec/SpanLifecycle.cfg",
  "crates/artemis-opentelemetry/spec/RequestTrace.cfg",
  // artemis-parser (default + multi-cfg)
  "crates/artemis-parser/spec/Diagnostics.cfg",
  "crates/artemis-parser/spec/TokenStreamCallSites.cfg",
  // artemis-server (positive + temporal)
  "crates/artemis-server/spec/CompositeDispatcher.cfg",
  "crates/artemis-server/spec/JoinAllFutures.cfg",
  // artemis-test (-deadlock + positive test-plant with separate ProbePlanted)
  "crates/artemis-test/spec/TestStream.cfg",
  "crates/artemis-test/spec/SseStream.cfg",
  "crates/artemis-test/spec/SseReaderPlantNoComplete.cfg",
];

/**
 * Infra paths whose modification in a PR triggers the canary set in addition to
 * any changed `.tla`/`.cfg` specs.
 */
export const INFRA_TRIGGER_PREFIXES = [
  "scripts/tla/",
  ".github/workflows/ci.yml",
];
