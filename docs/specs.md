# Model-checked state machines (TLA+)

The concurrency- and lifecycle-heavy parts of Artemis are written as
explicit state machines: an enum of phases, an enum of events and one
transition function. Each one has a TLA+ model in its crate's `spec/`
directory. A unit test pins the Rust transition table to the model's
table, pair by pair, so the two cannot drift apart silently. Each
`spec/README.md` lists the modules, the properties they check, the
reachability probes, how to run them and when to re-run them. `spec/asis/`
keeps models of the code as it was before a fix. They violate the
properties on purpose, as evidence of the bug.

| Crate | Models |
|---|---|
| `artemis-parser` | token stream, nesting, string scanning, diagnostics |
| `artemis-dataloader` | key cache, batch waiters |
| `artemis-core` | dispatch driver, default-value coercion, field timing, subscription stream, incremental dispatch, publisher, hook close, request entry, persisted queries (APQ), document cache table |
| `artemis-federation` | entities, `@link` resolution, `ftv1` trace lifecycle, trace tree, trace encoder |
| `artemis-server` | build, request scope, subscription scope, instrumentation pipeline and request routes |
| `artemis-opentelemetry` | span lifecycle, request trace mode, operation metadata, `traceparent` scanner |
| `artemis-axum` | HTTP request lifecycle (with persisted operations: GET mutation check, APQ status and `Cache-Control`), negotiation, SSE, multipart body, shutdown, WebSocket connection, driver and operation table |
| `artemis-macros-impl` | attribute arguments, parameters, input fields, expansion, entity join, schema source |
| `artemis-code-first` | type registration, schema emission |
| `artemis-codegenerator` | classification, naming, options, build-script output |
| `artemis-test` | `block_on`, stream observation, the incremental merge's protocol checker, the WebSocket client's protocol checker (against the server's model), the SSE reader (against the server's model) |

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
