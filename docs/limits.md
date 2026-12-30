# Instrumentation and limits

Custom instrumentations, `MaxDepthInstrumentation`, and
`MaxComplexityInstrumentation` live in `artemis-core`; HTTP and WebSocket
transport limits live in `artemis-axum`:

```toml
[dependencies]
artemis-server = "0.2.0"
artemis-core = "0.2.0"
artemis-axum = "0.2.0"
```

## Parser limits

Every `Server` and `ExecutionRequest` parses incoming documents with
`DEFAULT_PARSE_OPTIONS`, which bounds source length, tokens (excluding
comments and EOF), comments, and parser nesting (defaults in the
[summary](#summary-of-limits)).
Configure these with `ServerBuilder::parse_options` (or
`ExecutionRequest::parse_options`). Start from `DEFAULT_PARSE_OPTIONS` to
adjust individual fields, or pass `ParseOptions::default()` to lift the
source, token, and comment caps:

```rust
use artemis_server::{DEFAULT_PARSE_OPTIONS, ParseOptions, Server};
use artemis_test::{ExpectedError, Tester};

let server = Server::builder()
    .sdl("type Query { a: Int b: Int c: Int }")
    .query("a", |_| Ok(1))
    .query("b", |_| Ok(2))
    .query("c", |_| Ok(3))
    .parse_options(ParseOptions {
        max_tokens: Some(4),
        ..DEFAULT_PARSE_OPTIONS
    })
    .build()
    .unwrap();
let tester = Tester::new(server);

tester.execute_blocking("{ a }").assert_ok();
tester
    .execute_blocking("{ a b c }")
    .assert_request_error()
    .assert_error(ExpectedError::message(
        "document contains more than 4 tokens; parsing aborted",
    ));
```

## Default depth limit

Every `Server` and `ExecutionRequest` enforces a default selection-set depth
limit of `DEFAULT_MAX_DEPTH` (`50`) before execution, without installing any
`Instrumentation` — so an uninstrumented server keeps its zero-overhead
per-field fast path. The guard expands fragments iteratively, handles
fragment cycles, and runs across `execute`, `execute_document`, `subscribe`,
and `execute_incremental` (including when `ExecutionRequest::validate` is
`false`). A deeper operation is rejected as a normal GraphQL request error
before any resolvers run.

Configure or disable the built-in limit with `ServerBuilder::max_depth` (or
`ExecutionRequest::max_depth` in `artemis-core`):

```rust
use artemis_server::{DEFAULT_MAX_DEPTH, Server};
use artemis_test::{ExpectedError, Tester};

let server = Server::builder()
    .sdl("type Query { node: Node } type Node { child: Node name: String }")
    .query("node", |_| Ok(None::<String>))
    .max_depth(Some(3))
    .build()
    .unwrap();
assert_eq!(DEFAULT_MAX_DEPTH, 50);
let tester = Tester::new(server);

tester.execute_blocking("{ node { child { name } } }").assert_ok();
tester
    .execute_blocking("{ node { child { child { name } } } }")
    .assert_request_error()
    .assert_error(ExpectedError::message("Query depth 4 exceeds maximum allowed depth of 3."));
```

Pass `.max_depth(None)` to turn the built-in limit off (only do this for
trusted queries, since execution recurses with selection depth and deep
documents can overflow the thread stack).

## Depth and complexity instrumentations

For tighter per-server depth rules (such as ignoring introspection subtrees)
and static complexity limits, install `MaxDepthInstrumentation` and
`MaxComplexityInstrumentation`. When both the built-in `max_depth` and
`MaxDepthInstrumentation` are active, **both limits are enforced — the
stricter one wins** (without producing duplicate errors when validation
already rejected the query). To allow queries deeper than
`DEFAULT_MAX_DEPTH`, raise or disable `max_depth` in addition to setting
`MaxDepthInstrumentation`:

```rust
use artemis_core::{MaxComplexityInstrumentation, MaxDepthInstrumentation};
use artemis_server::Server;
use artemis_test::{ExpectedError, Tester};

let server = Server::builder()
    .sdl("type Query { node: Node } type Node { child: Node name: String items(first: Int): [Node!]! }")
    .query("node", |_| Ok(None::<String>))
    .resolver("Node", "items", |_| Ok(Vec::<String>::new()))
    .instrumentation(MaxDepthInstrumentation::new(3).ignore_introspection(true))
    .instrumentation(MaxComplexityInstrumentation::new(50).list_multiplier(10))
    .build()
    .unwrap();
let tester = Tester::new(server);

tester.execute_blocking("{ node { child { name } } }").assert_ok();
tester
    .execute_blocking("{ node { child { child { name } } } }")
    .assert_request_error()
    .assert_error(ExpectedError::message("Query depth 4 exceeds maximum allowed depth of 3."));
tester
    .execute_blocking("{ node { items { items { name } } } }")
    .assert_request_error()
    .assert_error(ExpectedError::message_containing("exceeds maximum allowed complexity of 50"));
```

Both instrumentations run in `on_validate_end`, before any resolver. They
expand fragments iteratively and guard against fragment cycles. Complexity is
measured statically. A list limit argument (`first`, `last`, `limit`) given as
a literal multiplies its children's cost. One given as a variable is charged
`with_variable_list_multiplier` (100 by default), so a client cannot get
around the limit by moving the page size into a variable.

To score the operation that is actually executing, for example to attach a
warning instead of rejecting the request, call
`artemis_core::compute_query_complexity` from `Instrumentation::wrap_execute`
with `ctx.info.operation` and `Some(ctx.variables)`. With variables, a limit
given as `$n` is charged its real value (or the
`ComplexityConfig::variable_list_multiplier` fallback when it is missing or
not a positive integer), and `@skip`/`@include` are evaluated. With `None`,
it scores the operation exactly as `MaxComplexityInstrumentation` does.

## Transport limits

`artemis-axum` limits what reaches the server (see the
[summary](#summary-of-limits)). `GraphQL::timeout` inherits `Server::timeout`
unless set. Request bodies and variables are decoded by `artemis_core::json`,
which limits nesting. A context hook
(`GraphQL::context`, `GraphQLWs::on_operation`) can reject any request before it
executes, for example a query that is too long.

## Summary of limits

| Limit | Default | Setter | Resulting error |
|---|---|---|---|
| Source length | `DEFAULT_MAX_SOURCE_LENGTH` (`1 MiB`) | `ServerBuilder::parse_options` (`max_source_bytes`) | GraphQL parse error (`source contains more than N bytes; parsing aborted`) |
| Token count | `DEFAULT_MAX_TOKENS` (`15,000`) | `ServerBuilder::parse_options` (`max_tokens`) | GraphQL parse error (`document contains more than N tokens; parsing aborted`) |
| Comment count | `DEFAULT_MAX_COMMENTS` (`1,000`) | `ServerBuilder::parse_options` (`max_comments`) | GraphQL parse error (`document contains more than N comments; parsing aborted`) |
| Parser nesting | `256` | `ServerBuilder::parse_options` (`max_nesting_depth`) | GraphQL parse error (`maximum parser nesting depth of N exceeded`) |
| Selection depth (built-in) | `DEFAULT_MAX_DEPTH` (`50`) | `ServerBuilder::max_depth` | GraphQL request error (`Query depth M exceeds maximum allowed depth of N.`) |
| Selection depth (instrumentation) | off | `MaxDepthInstrumentation::new` | GraphQL request error (stricter of built-in and instrumentation wins) |
| Query complexity | off | `MaxComplexityInstrumentation::new` | GraphQL request error (`Query complexity M exceeds maximum allowed complexity of N.`) |
| JSON nesting | `json::DEFAULT_MAX_NESTING` (`128`) | built-in | HTTP `400` / JSON decode error |
| HTTP body size | `DEFAULT_BODY_LIMIT` (`2 MiB`) | `GraphQL::body_limit` | HTTP `413` |
| WS message size | `DEFAULT_BODY_LIMIT` (`2 MiB`) | `GraphQLWs::max_message_size` | WS close `1009` |
| WS concurrent operations | `256` per connection | `GraphQLWs::max_operations` | WS `error` message for that operation |
| WS `connection_init` timeout | `3 s` | `GraphQLWs::connection_init_timeout` | WS close `4408` |
| Request timeout | `None` | `ServerBuilder::timeout` / `GraphQL::timeout` / `Request::timeout` | HTTP `408` (body read) or `504` (`extensions.code = "REQUEST_TIMEOUT"`) |

## Request timeouts and work abortion

Set a server-wide timeout with `ServerBuilder::timeout` (or per request with
`Request::timeout` / `Request::deadline`, or per HTTP endpoint with
`GraphQL::timeout`) to match your gateway, router, or client timeout and stop
doing work once the caller has given up:

```rust
use std::time::Duration;
use artemis_server::{Request, Server, is_timeout_response};

let server = Server::builder()
    .sdl("type Query { slow: String! }")
    .timeout(Some(Duration::from_millis(25)))
    .query("slow", |ctx| {
        // Propagate remaining budget to downstream SQL / HTTP / gRPC clients,
        // or move `ctx.cancellation()` into spawned/blocking tasks.
        let _remaining = ctx.remaining_timeout();
        async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("too late")
        }
    })
    .build()
    .unwrap();

let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
let response = rt.block_on(server.execute(Request::new("{ slow }")));
assert!(is_timeout_response(&response));
```

When a timeout expires:

- **In-flight async work is dropped immediately:** pending field resolvers,
  federation `_entities` batches, `DataLoader` `BatchLoader::load_batch` calls,
  async context hooks, slow POST body reads, and `@defer`/`@stream` units
  (including async `stream::Stream` list resolvers) are dropped at once.
- **Synchronous work stops at execution boundaries:** remaining sibling fields,
  serial mutation fields, list elements, synchronous entity batches, and new
  dataloader dispatch waves are skipped once the deadline has elapsed.
- **Cooperative cancellation:** `Ctx::deadline`, `Ctx::remaining_timeout`,
  `Ctx::is_cancelled`, and `Ctx::cancellation` (and the same methods on
  `EntityCtx` and `ResolveContext`) let resolvers pass bounded timeouts to
  downstream services and abort spawned or blocking tasks via
  `cancel.is_cancelled()` or `cancel.cancelled().await` (also signalled on
  client disconnect).
- **Instrumentation:** `on_execute_cancelled` and `on_request_cancelled` run
  inner-to-outer (not `on_*_end`), so `OpenTelemetryInstrumentation` ends open
  spans with `graphql.cancelled = true` and `FederatedTracingInstrumentation`
  and `FieldTimingInstrumentation` release per-request state cleanly.
- **HTTP status codes (`artemis-axum`):** a slow POST body read returns
  `408 Request Timeout`; an async context hook or execution timeout returns
  `504 Gateway Timeout` with `application/graphql-response+json` and
  `extensions.code = "REQUEST_TIMEOUT"`. `GraphQL` starts one shared deadline
  on HTTP arrival across body read, context hook, and execution, and
  automatically uses `TokioTimer`.
- **Incremental delivery and subscriptions:** for `@defer`/`@stream`, an
  already-streaming `multipart/mixed` response aborts pending work, emits a
  final timeout payload (`hasNext: false`), and writes the close delimiter. For
  subscriptions, the timeout bounds initial setup (`CreateSourceEventStream`)
  and each individual event execution independently without terminating idle
  subscriptions waiting for events.

> **Gotchas:** Rust cannot preempt a single synchronous resolver blocked on I/O
> or a tight CPU loop that never checks `ctx.is_cancelled()`, nor a detached
> `tokio::spawn` / `spawn_blocking` task that does not observe
> `ctx.cancellation()`. Earlier root mutation fields that already completed
> before a timeout keep their side effects. When testing `Server::execute`
> directly under `tokio::time::pause()`, install `artemis_axum::TokioTimer`
> via `ServerBuilder::timer` so the timeout uses tokio's virtual clock instead
> of the built-in `std` timer thread.

## Writing an instrumentation

`artemis_core::Instrumentation` has hooks for parse, validate, execute and
each field. Every hook has a no-op default. A server with no
instrumentation takes a fast path with no per-field overhead.
`on_execute_end` can add response extensions. Exactly one of
`on_execute_end` and `on_execute_cancelled` follows every
`on_execute_start`, so per-execution state can always be released. With
`@defer` and `@stream`, every initial result, deferred fragment and stream
batch is its own execution, with its own `ExecutionId`.

`FieldTimingInstrumentation::new(true)` records each field's duration and
adds the timings to `extensions.tracing.resolvers`:

```rust
use artemis_core::FieldTimingInstrumentation;
use artemis_server::{Server, Value};
use artemis_test::Tester;

let server = Server::builder()
    .sdl("type Query { a: Int }")
    .query("a", |_| Ok(1))
    .instrumentation(FieldTimingInstrumentation::new(true))
    .build()
    .unwrap();
let r = Tester::new(server).execute_blocking("{ a }");
let tracing = r.response().extensions.get("tracing").and_then(Value::as_object);
let resolvers = tracing.and_then(|t| t.get("resolvers"));
assert!(matches!(resolvers, Some(Value::List(l)) if l.len() == 1));
```

To disable introspection globally on a server (`__schema` and `__type`, while
always allowing `__typename`), use `ServerBuilder::introspection(false)` (or
`ExecutionRequest::introspection(false)` per request), which rejects
introspection selections with `codes::INTROSPECTION_DISABLED` even on
`DocumentCache` hits. For conditional or role-based introspection rules, push
an error from `on_validate_end` (see
[document cache](document-cache.md#rule-for-request-dependent-validation-hooks)
for how custom validation hooks interact with the default document cache).

## Wrapping phases, short-circuiting and per-request state

Beyond observing hooks, `Instrumentation` can wrap, replace, or
short-circuit every phase of a request, and attach per-request state
without a global map keyed by `ExecutionId`:

| Phase | Hook | What it can do |
|---|---|---|
| Request | `on_request_start` / `on_request_end` / `on_request_cancelled` | Read/mutate `query`, `operation_name`, `variables`, `extensions`, `data`, `validate`; attach per-request state (`ctx.set_state`); short-circuit with `RequestAction::Respond`; attach response `extensions` at request end (including on errors). |
| Parse | `wrap_parse(ctx, next) -> ParseResult` | Supply an `Arc<ast::Document>` via `ParseResult::Parsed` (skip parsing) or `ParseResult::Validated` (skip parsing and built-in validation), abort with `ParseResult::Errors`, or wrap `next.run(ctx)` and match on the returned `Parsed` / `Validated` / `Errors` variant. |
| Validate | `wrap_validate(ctx, next) -> ValidateResult` | Wrap, replace, or skip validation; read `ctx.document_arc()` on a cache miss to store a validated `Arc<ast::Document>` after all inner validators (including depth/complexity limits) succeed. |
| Subscribe | `wrap_subscribe(ctx, next)` | Wrap, replace, or short-circuit `CreateSourceEventStream` for subscription operations. Each event then runs through the execute and field hooks. |
| Execute | `wrap_execute(ctx, next) -> ExecuteAction` | Return `ExecuteAction::Continue` (zero future allocation), `ExecuteAction::Respond` (short-circuit immediately), or `ExecuteAction::future` to run async code around `next.run(ctx).await` and transform the response. |
| Field | `field_wrapper() -> Option<&dyn FieldWrapper>` | Wrap, replace, or short-circuit individual field resolvers (custom, default, and introspection) synchronously or asynchronously via `ResolveFuture`. |

### Composition order and guarantees

- **Five rings (outermost to innermost).** `Server` assembles built-in and
  user instrumentations into five fixed rings:
  1. `outer_instrumentation` / `optional_outer_instrumentation` (in registration order)
  2. `federated_tracing` (if enabled)
  3. persisted operations (`apq`, `trusted_operations`, or `persisted_operations`, if enabled)
  4. `document_cache` (enabled by default)
  5. `instrumentation` / `optional_instrumentation` (in registration order) and `cache_control` (if enabled)

  Entering a phase (`on_*_start`, code before `next`) runs outer-to-inner;
  exiting (`on_*_end`, `on_*_cancelled`, code after `next`) runs
  inner-to-outer. Use `outer_instrumentation` for observers (such as
  telemetry or latency timers) that need `wrap_parse` to run on
  `DocumentCache` hits as well as misses. `optional_instrumentation`
  and `optional_outer_instrumentation` accept `Option<I>` and are zero-cost
  no-ops on `None`, preserving the uninstrumented fast path.
- **HTTP response serialization hooks.** To measure or inspect single-response
  JSON encoding in `artemis-axum`, attach `GraphQL::on_response_serialized`
  (or `and_on_response_serialized`), which receives `ResponseSerializeMetrics`
  (`duration`, `encoded_bytes`, `status`) immediately after encoding and
  before `GraphQL::on_response` (see [HTTP and context](http-and-context.md)).
- **Short-circuiting.** Returning `RequestAction::Respond`, skipping
  `next` in `wrap_*`, or returning `ExecuteAction::Respond` skips all
  inner instrumentations and the core phase while still closing outer
  instrumentations that already entered.
- **Pairing under cancellation.** For every instrumentation whose
  `on_request_start` returned `RequestAction::Continue`, exactly one of
  `on_request_end` and `on_request_cancelled` runs (including when a
  future is dropped, a resolver panics, or a streaming `ResponseStream`
  from `subscribe` or `execute_incremental` is dropped before completion —
  even before its first poll). Likewise, every `on_execute_start` is closed
  by exactly one of `on_execute_end` and `on_execute_cancelled`, inner to
  outer (`on_execute_cancelled` before `on_request_cancelled`).
- **Fast paths.** A server with no instrumentation (or only parse/validate
  instrumentations such as the default `DocumentCache`,
  `MaxDepthInstrumentation`, and `MaxComplexityInstrumentation`, which narrow
  `Instrumentation::phases()`) keeps the zero-overhead execution, field, and
  compiled subscription fast paths. Observing-only instrumentations (returning
  `None` from `field_wrapper()` and `ExecuteAction::Continue` from
  `wrap_execute`) keep the executor on its allocation-free observing path
  without constructing `ResolveContext` for default fields or boxing execution
  futures.

The first example uses per-request state (`set_state` / `state`),
`on_request_start` short-circuiting, and `on_request_end` to time requests
and reject empty queries:

```rust
use std::time::Instant;

use artemis_core::{
    ExecutionResponse, GraphQLError, Instrumentation, InstrumentationPhases, RequestAction,
    RequestContext, RequestEndContext, Value,
};
use artemis_server::Server;
use artemis_test::{ExpectedError, Tester};

struct RequestStart(Instant);
struct RequestTimer;

impl Instrumentation for RequestTimer {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if ctx.query().trim().is_empty() {
            return RequestAction::Respond(ExecutionResponse::from_errors(vec![
                GraphQLError::new("empty query"),
            ]));
        }
        ctx.set_state(RequestStart(Instant::now()));
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        if let (Some(started), Some(resp)) = (ctx.state::<RequestStart>(), response) {
            let elapsed_ns = i64::try_from(started.0.elapsed().as_nanos()).unwrap_or(i64::MAX);
            resp.extensions
                .insert("elapsedNs".to_owned(), Value::Int(elapsed_ns));
        }
    }
}

let server = Server::builder()
    .sdl("type Query { hello: String! }")
    .query("hello", |_| Ok("world"))
    .outer_instrumentation(RequestTimer)
    .build()
    .unwrap();
let tester = Tester::new(server);

let r = tester.execute_blocking("{ hello }");
r.assert_ok();
assert!(r.response().extensions.get("elapsedNs").is_some());

tester
    .execute_blocking("")
    .assert_request_error()
    .assert_error(ExpectedError::message("empty query"));
```

The second example installs a `FieldWrapper` to guard a field before its
resolver runs:

```rust
use artemis_core::{
    FieldError, FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases,
    NextField, ResolveFuture,
};
use artemis_server::Server;
use artemis_test::{ExpectedError, Tester};

struct BlockSecret;

impl FieldWrapper for BlockSecret {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        if ctx.resolve.field_def.name == "secret" {
            return ResolveFuture::err(FieldError::new("forbidden"));
        }
        next.resolve(ctx)
    }
}

impl Instrumentation for BlockSecret {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

let server = Server::builder()
    .sdl("type Query { hello: String! secret: String }")
    .query("hello", |_| Ok("world"))
    .query("secret", |_| Ok(Some("hidden")))
    .instrumentation(BlockSecret)
    .build()
    .unwrap();
let tester = Tester::new(server);

tester.execute_blocking("{ hello }").assert_data(r#"{"hello":"world"}"#);
tester
    .execute_blocking("{ secret }")
    .assert_error(ExpectedError::message("forbidden"));
```
