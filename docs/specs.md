# Model-checked state machines (TLA+)

The concurrency- and lifecycle-heavy parts of Artemis are written as
explicit state machines: an enum of phases, an enum of events and one
transition function. Each one has a TLA+ model in its crate's `spec/`
directory. Where a unit test pins the Rust transition table to the model's
table, pair by pair, the crate's `spec/README.md` names it. The other models
rely on regression tests and on being re-run when their code changes. Each
`spec/README.md` also lists the modules, the properties they check, the
reachability probes, how to run them and when to re-run them. Historical
pre-fix models are preserved in git history.

| Crate | Models |
|---|---|
| `artemis-parser` | `TokenStream`, `Nesting`, `StringScan`, `Diagnostics` |
| `artemis-dataloader` | `BatchTable`, `KeyCache`, `BatchWaiters`, `WakerDrop`, `ChunkedDispatch`, `LoadManyFuture`, `WaveDispatch`, `PendingQueue`, `RunDriver` |
| `artemis-core` | `DispatchDriver`, `DefaultCoercion`, `FieldTiming`, `SubscriptionStream`, `IncrementalDispatch`, `Publisher`, `HookClose`, `RequestEntry`, `RequestInstrumentations`, `ParseValidation`, `PersistedApq`, `PersistedOperations`, `DocumentCacheTable`, `LocalContextTree`, `StreamLocal`, `StreamBatchHandoff`, `IncrementalExecuteHandoff`, `SubscriptionEventLocal`, `ResolverRegistry`, `CacheControl`, `ResponseHeaders`, `Timeout`, `TimerWorker`, `StreamTimeout`, `TimedIncrementalCommit`, `TimedExecute`, `DetachedListWork`, `CollectListStream`, `ObjectFieldStaging`, `ResolveFuture`, `WrappedField` |
| `artemis-federation` | `Entities`, `LinkResolution`, `TraceLifecycle`, `TraceTree`, `TraceEncoder`, `SubgraphBuilder`, `TransformRoots` |
| `artemis-server` | `Build`, `RequestScope`, `SubscriptionScope`, `Pipeline`, `JoinAllFutures`, `CompositeDispatcher`, `SdlIndex` |
| `artemis-opentelemetry` | `ParentContext`, `SpanLifecycle`, `RequestTrace`, `OperationMetadata`, `Traceparent` |
| `artemis-axum` | `HttpRequest`, `Negotiation`, `ExtractorResponse`, `RequestTimeout`, `ContextHookChain`, `ResponseBuf`, `SseResponse`, `MultipartBody`, `ShutdownWait`, `ShutdownDrain`, `WsConnection`, `WsDriver`, `WsDriverPoll`, `WsFrameBuf`, `WsInitHook`, `WsOpTable`, `ConnWake` |
| `artemis-macros-impl` | `AttrArgs`, `Params`, `ObjectAttrs`, `InputFields`, `Expansion`, `EntityJoin`, `SchemaSource`, `SchemaIndex`, `MacroSdlCache` |
| `artemis-code-first` | `TypeRegistration`, `SchemaEmission` |
| `artemis-codegenerator` | `ModelBuild`, `Classification`, `Naming`, `Options`, `Output` |
| `artemis-test` | `BlockOn`, `TestStream`, `IncrementalMerge`, `WsClient`, `WsConnection`, `WsSocket`, `SseReader`, `SseResponse`, `SseStream` |

## Running them

Running them needs Node only. The checker is the `tla` npm package, a
reimplementation of TLC, fetched by `npx`. For example:

```bash
npx --yes tla@0.0.11 -continue crates/artemis-dataloader/spec/KeyCache.tla \
  | grep "is violated" | sort | uniq -c
```

Invariants named `Probe*` are reachability probes and are *supposed* to be
reported as violated. Each one proves that the model reaches that
situation. Any other name is a bug in the code or in the model. Drop the
`grep` to see its trace. Some models (the incremental publisher, the
WebSocket operation table) have several configurations, or print too much
under `-continue`. Their READMEs give the exact commands.

The models are small: a few keys, batches, events or operations. Some
larger bounds were not run to completion. See
[known limitations](known-limitations.md#verification-limits).

## External specification conformance (`graphql-tla`)

Separately from the internal state-machine models above, Artemis is checked in
CI against the external `@0no-co/graphql-tla` conformance kit (TLA+ references
for §2–§7 of the GraphQL specification, September 2026 profile) through the
unpublished adapter in `conformance/graphql-tla/`. All six covered areas
(`execution`, `validate`, `parse`, `schema`, `introspect`, `coerce`) run in
strict mode via `./conformance/graphql-tla/run.sh`. The execution area also
checks the incremental streams Artemis produces for `@defer` and `@stream`
against the kit's reference for the incremental delivery proposal
(graphql-spec#1110). Those two checks are informational in the kit, and
`run.sh` fails on them itself. See `conformance/graphql-tla/README.md` for the current counts
and what is not covered.
