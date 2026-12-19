# Known limitations and what is unverified

Artemis is in alpha (`0.1.0-alpha.4` on crates.io). This page collects what
is known not to work, what was deliberately left out, and what was written
without being checked against an external source or tool. The numbers in
parentheses are the pull requests that describe each item. Some conformance
statements in the crate docs refer to suites that were *ported* into this
repository rather than run as published. Read them with this page in mind.

## Conformance and interoperability

- **Federation composition was never run.** `rover` was not available while
  the federation crate and the example subgraph were built. Composition with
  `rover supergraph compose`, and execution through a real router, have not
  been run (#16, #20). The `rover_composes` test in
  `examples/subgraph/tests/end_to_end.rs` is `#[ignore]`d. Run it by hand
  where `rover` is installed:
  `cargo test -p artemis-example-subgraph --test end_to_end -- --ignored`.
- **The Apollo subgraph compatibility suite** was ported as in-process checks
  of its `products` subgraph. It was not run as the real harness (#16).
- **Federated tracing (`ftv1`) and OpenTelemetry** have been verified in
  process against `reports.proto` (using independent `prost` and `base64`
  decoders) and `opentelemetry_sdk`'s `InMemorySpanExporter`, plus end-to-end
  through `artemis-axum`. They have not been run against a real Apollo Router,
  Apollo Studio, or a live OTLP collector.
- **Composition-only rules are out of scope.** `@external` is enforced only
  on top-level `@requires` / `@provides` fields, and only in Federation 2
  (#16).
- **Router behaviour with `@defer`** in subgraph responses comes from memory
  of Apollo Router's documentation. It was not verified against a source
  (#39).
- **Incremental delivery (`@defer` / `@stream`)** follows the current
  `pending` / `incremental` / `completed` format as graphql-js 17 produces
  it. The graphql-js 17 `defer`/`stream` test expectations, validation
  messages and multipart framing were written from memory, not from
  vendored or fetched sources (#39). #40 corrected the test-file headers
  against graphql-js 17 and the RFC. It is not clear whether every
  expectation was re-checked. The `graphql-tla` conformance kit now checks
  `@defer` and `@stream` execution in queries against a TLA+ reference of the
  proposal (see [specs](specs.md)). It does not cover mutations, item sources
  that fail or never end, cancellation, the validation rules or the
  transports.
- **WebSocket and SSE protocols.** The `graphql-transport-ws` close codes
  and init timeout, and the GraphQL over SSE framing and keep-alive, were
  first written from memory (#36). They were later checked against the
  fetched graphql-ws and graphql-sse sources (#37). The RFC 6455 details
  quoted in the code are from memory (#37).
- **GraphQL over HTTP.** Rules were quoted from the draft as fetched on
  2026-12-05 (#22). The optional `422` and `294` behaviours were not adopted
  (#22).
- **Persisted operations and APQ interoperability.** The wire protocol, error
  messages, extension codes, HTTP status codes, `Cache-Control` headers, and
  manifest format were verified against fetched sources on 2026-12-06 (Apollo
  Server, Apollo Router, GraphQL-over-HTTP Appendix A PR #264, and GraphQL
  Yoga), and SHA-256 was tested against published FIPS 180-4 / RFC 6234 test
  vectors. End-to-end execution against a live Apollo Client or Apollo Router
  binary has not been run locally.
- **graphql-js ports are partial.** The subscription ports skip the
  JavaScript-only cases, and the PRs list deliberate deviations (#32).

## Not implemented

- SSE *single connection* mode, the legacy `subscriptions-transport-ws`
  protocol, WebSocket compression, `Last-Event-ID` resumption, and HTTP/2
  extended CONNECT (#36).
- Directive wirings cover the `FIELD_DEFINITION`, `ARGUMENT_DEFINITION`
  (object field arguments), and `OBJECT` locations only (#18). On root
  subscription fields they wrap the per-event resolver, not the subscribe
  (source-stream) resolver.
- `artemis-schema-first` checks names, `@key` fields, argument types, and
  `SimpleObject` / `InputObject` / `Enum` definitions syntactically against
  the SDL at compile time (nested `@key` fields are checked only at the top
  level, and nullability is checked leniently); full semantic verification
  runs at startup in `ServerBuilder::build`. With no schema configured,
  nothing is checked at compile time (#24).
- `artemis-codegenerator` does not reflect directives other than
  federation's, `@deprecated` and `@oneOf` in generated code. It does not
  check types replaced with `map_type`, and its output is rustfmt-like, not
  rustfmt-identical (#26). It has no typed client-side query builders (see
  [testing](testing.md)).
- Introspection cannot be turned off. There is no builder option. An
  instrumentation's `on_validate_end` can reject `__schema` and `__type`
  selections (see [instrumentation and limits](limits.md)).
- The GraphiQL page loads GraphiQL from unpkg (#20).
- `Shutdown` has no awaitable drain. The WebSocket init timeout does not
  bound an async init hook (#37).

## Known bugs and behaviours

- **Execution depth is capped at `DEFAULT_MAX_DEPTH` (50) by default.**
  Execution recurses with selection nesting, so `ExecutionRequest::max_depth`
  and `ServerBuilder::max_depth` reject deeper operations before execution
  with a normal GraphQL request error without installing any instrumentation.
  Raising or disabling the limit (`max_depth(None)`) on a server that accepts
  untrusted queries re-exposes the stack to deep documents (worst-case
  nested-list `@defer`/`@stream` execution overflows a 2 MiB debug thread at
  depth 77; plain synchronous execution overflows at 129 in debug and 337 in
  release). The instrumented and field-wrapped routes keep the default
  safe: on a 2 MiB debug thread with `max_depth(None)`, nested objects
  overflow past depth 247 with a `FieldWrapper` installed (255 without),
  and nested lists past 242 with a wrapper, 87 with field callbacks alone
  and 96 uninstrumented (`crates/artemis-core/tests/limits_and_dispatch/default_depth_guard.rs`
  checks every combination at the default limit, #64). See
  [instrumentation and limits](limits.md).
- **Siblings are not cancelled when a null propagates.** Sibling fields that
  are still pending run to completion and report their own errors. Changing
  this would change responses, so #44 left it as is.
- **A `DataLoader` outside the request scope is never dispatched.** A
  load on it waits forever. This is documented and accepted
  (`ProbeForeignLoaderStuck`, #19), and it also applies to a subscription's
  scope (#33).
- A custom `BatchDispatcher` must not report `is_active() == false` while it
  can still receive keys (#35).
- A GET request whose document defines a mutation next to the selected
  query is parsed twice on a cache miss (or when the server's document cache
  is disabled, or when using the `GraphQLRequest` extractor, which decodes
  before seeing `&Server`); with the default document cache enabled on
  `Server`, repeat GET requests through `GraphQL` reuse the cached AST for
  both the mutation check and execution (#20, #22, #29). For the same reason,
  the `GraphQLRequest` extractor cannot inspect the server's
  persisted-operation store during `FromRequest`: it checks a GET naming a
  persisted operation in `GraphQLRequest::execute` instead (`405`). A
  handler that executes `into_parts()` itself is still covered: the
  request carries `Request::allowed_operations` without mutations, and the
  server refuses a mutation at execution (`OPERATION_NOT_ALLOWED`; turn the
  response into a `GraphQLResponse` to send the `405`).
- An APQ retry signal to a request that negotiated `multipart/mixed` is
  `200` labelled `application/graphql-response+json`, which the client may
  not have listed: "200 in the negotiated media type" has no JSON type to
  use there (`crates/artemis-axum/spec/README.md`, M-1).
- The macros' SDL cache keys files by modification time and size, and does
  not notice a file added to a schema directory (#25).
- The trybuild UI tests fail when `CARGO_TARGET_DIR` is set to a custom
  directory (#24).

## Verification limits

- **The TLA+ models are small.** For example, the dataloader model is
  bounded to 1 batch, 2 slots and 2 futures, and it does not model weak
  memory effects beyond the fences (#12). A federation model run with 4
  applications did not finish (#17). The larger `Publisher.tla` bound was
  still running when its session ended (#40). No model covers the
  null-propagation and fragment-cycle fixes of #44.
- **`artemis-server`'s pipeline model abstracts the persisted
  decision** (`spec/Pipeline.tla`) to the kind of answer `artemis-core`
  gives. That the persisted fast path of `Server::execute` and the full
  instrumentation chain give the same responses and cache statistics is
  checked on the real server for five configurations and one script of 21
  requests, not exhaustively. On the fast path, a cold manifest entry or a
  custom `OperationStore` source used to run the decision twice (P-2,
  fixed in #64: the decision is carried to the hook).
  `Server::handles_persisted_requests` trusts each instrumentation's
  `Instrumentation::supplies_documents`: a hook that resolves requests
  without `query` text but does not say so gets
  `PERSISTED_QUERY_NOT_SUPPORTED` from the transports instead.
  A resolver's `Ctx::request_extensions` sees the request's `extensions` as
  sent, not as a `REQUEST` hook rewrote them with
  `RequestContext::extensions_mut` (`ResolveContext` does not expose the
  rewritten map).
- **The `artemis-opentelemetry` models** (`crates/artemis-opentelemetry/spec/`)
  check one span site at a time and abstract the tracer to four behaviours
  (recording, unsampled, no-op, shut down). They do not model span
  parenting (covered by integration tests), an initialiser of the
  per-request operation metadata that panics, or baggage in a raw
  `Context` passed as request data when the request is skipped. The
  concurrent-callers race in the old operation metadata is not reachable
  through artemis-core today, so it has no regression test.
- **`artemis-core`'s models of the wrapping hooks, persisted operations and
  `DocumentCache` (#64) are bounded.** `HookClose.tla` closes 3 hooks with up
  to 2 panicking hook calls; `RequestEntry.tla` covers 2 hooks with the
  phases abstracted into two groups (the Rust pinning test enumerates all
  64 phase sets); `PersistedApq.tla` models one document, one caller
  validator and every order of the three hooks, not the request-shape
  decision (`decide_parts`, covered instead by an exhaustive test comparing
  `__resolve_for_server` with the hook route); `DocumentCacheTable.tla`
  models one shard with 3 colliding keys, up to 3 entries and the TinyLFU
  sketch abstracted to "any frequency". That bound cannot catch a repair of
  only the first hole of a multi-victim eviction (4 keys did not finish in
  ten minutes); the unit test
  `cache::tests::multi_victim_eviction_keeps_every_resident_findable`
  covers that case on the real table instead. Concurrency between shards (`clear`,
  `len` and `stats` are not atomic across shards) and the sketch's counters
  are not modelled. The field-wrapping fast paths (`wraps_field`,
  `any_collected_field_wrapped`, the inline incremental units) were audited
  by reading and the existing tests, not modelled. `execute_document`
  ignores `RequestContext::set_query` by design, so a `PersistedOperations`
  hook on `execute_document` resolves an id but runs the caller's document.
- **The differential tests do not cover** multi-threaded runtimes, resolver
  panics on the inline paths, federation entities under `@defer` (there is
  only a targeted test), or invalid and cyclic generated documents (#43,
  #44).
- **CI uses the latest stable Rust.** The trybuild `.stderr` snapshots were
  recorded with 1.100.0, so a newer compiler can change them (#24, #26).
  The minimum supported Rust version is checked separately (see the
  [README](../README.md#minimum-supported-rust-version)).
- **The benchmarks only compile in CI. They are never run there.** Every
  number in the pull requests was measured on a developer machine. There
  are no comparative benchmarks against other GraphQL implementations in
  this repository (#36).
- **`artemis-axum`'s persisted-operation rows of `HttpRequest.tla`** model
  the store as "a peek sees the stored operation or a miss": the APQ
  cache's eviction, the trusted manifest's cold and warm slots and
  `artemis-core`'s resolution order are taken from the code, not modelled.
  The per-transport table in that crate's `spec/README.md` was checked by
  reading and by the tests named there; the WebSocket rows are not in a
  model (`WsConnection.tla` abstracts message contents). The `ftv1` header
  translation has no state and is not modelled.
- **`ftv1` (`artemis-federation`).** The trace models are small: one
  query shape of 5 fields for the trace tree, trees of 8 nodes with a
  1-slot inline stack for the encoder, and 2 subscription events for the
  lifecycle (see `crates/artemis-federation/spec/README.md`). Not modeled
  or not fixed:
  - When an instrumentation registered before
    `FederatedTracingInstrumentation` answers `wrap_subscribe` itself and
    the source stream fails before its first event, nothing tells ftv1
    that the request is a subscription, so that error response carries a
    trace holding only the error (accepted in `TraceLifecycle.tla`).
  - With any `FieldWrapper` installed (for example `artemis-opentelemetry`'s
    field spans), artemis-core's concurrent wrapped-field path runs
    `on_field_end` for async sibling fields only after the slowest sibling
    resolves, so ftv1 (and every field-timing instrumentation) reports the
    batch's time for each of them. Measured: a 1 ms field next to a 40 ms
    one is reported as 43 ms. The fix belongs in core
    (`execute_compiled_fields_wrapped`).
  - `@defer` / `@stream` requests record every field until the stream ends
    and then discard the trace (no `ftv1` is emitted on streaming
    responses), so they pay the tracing cost for nothing. Core gives an
    instrumentation no cheap way to know at request start that a request
    is incremental.
  - Traces nested more than about 99 nodes deep (fields plus list indices;
    the parser's nesting limit allows up to about 128 fields) are encoded
    correctly but exceed `prost`'s default decode recursion limit of 100,
    which Rust consumers such as Apollo Router use.
  - In a debug build, an instrumented query about 120 fields deep overflows
    a 2 MiB thread stack in core's instrumented executor path with or
    without ftv1 (release builds are fine).
- A boxed async future stores the user's future twice
  (rust-lang/rust#62958). Fixing that would need `unsafe` or a new
  dependency (#28).
