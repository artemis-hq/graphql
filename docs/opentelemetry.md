# OpenTelemetry tracing

`artemis-opentelemetry` is an optional first-party crate that emits
OpenTelemetry spans using `artemis-core`'s public `Instrumentation` hooks. It
depends only on the `opentelemetry` API crate (no SDK or exporter dependency),
so `artemis-core` and `artemis-server` stay free of telemetry dependencies and
you bring whichever SDK and exporter your service uses.

```toml
[dependencies]
artemis-server = "0.3.0"
artemis-opentelemetry = "0.3.0"
opentelemetry = "0.33"
opentelemetry_sdk = "0.33"
# plus an exporter such as `opentelemetry-otlp`
```

## Installing the instrumentation

Attach `OpenTelemetryInstrumentation` to your `ServerBuilder` with
`outer_instrumentation` (or directly to an `ExecutionRequest`). Use
`OpenTelemetryInstrumentation::global()` to read the global OpenTelemetry
tracer, or `OpenTelemetryInstrumentation::new(tracer)` for an explicit
`Tracer`.

Prefer `outer_instrumentation` over `instrumentation`: in the outer ring,
`graphql.parse` runs on document-cache hits and misses and covers cache
lookups and persisted-operation resolution. An inner instrumentation sits
inside the `DocumentCache` (see
[ring order](limits.md#composition-order-and-guarantees)), so it emits
`graphql.parse` on cache misses only.

```rust
use artemis_opentelemetry::{DocumentRecording, FieldSpans, OpenTelemetryInstrumentation};
use artemis_server::{Request, Server};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

let exporter = InMemorySpanExporter::default();
let provider = SdkTracerProvider::builder()
    .with_simple_exporter(exporter.clone())
    .build();

let server = Server::builder()
    .sdl("type Query { book(id: ID!): String! }")
    .query("book", |ctx| {
        let id: String = ctx.arg("id")?;
        Ok(format!("Book {id}"))
    })
    .outer_instrumentation(
        OpenTelemetryInstrumentation::new(provider.tracer("books-subgraph"))
            .document_recording(DocumentRecording::Sanitized)
            .field_spans(FieldSpans::Resolvers),
    )
    .build()
    .unwrap();

let resp = artemis_test::block_on(
    server.execute(Request::new(r#"query GetBook { book(id: "42") }"#)),
);
assert!(resp.is_ok());

let spans = exporter.get_finished_spans().unwrap();
assert!(spans.iter().any(|s| s.name == "query"));
assert!(spans.iter().any(|s| s.name == "graphql.parse"));
assert!(spans.iter().any(|s| s.name == "graphql.validate"));
assert!(spans.iter().any(|s| s.name == "graphql.execute"));
assert!(spans.iter().any(|s| s.name == "Query.book"));
```

## Span structure and semantic conventions

`artemis-opentelemetry` follows the OpenTelemetry GraphQL server semantic
conventions:

| Span | Kind | Parent | Notes |
|---|---|---|---|
| `{graphql.operation.type}` (or `semconv::SPAN_REQUEST_FALLBACK`, `"GraphQL Operation"`, when unknown) | `SERVER` | Incoming trace context (if present) | Request span. Sets `graphql.operation.type`, `graphql.operation.name`, and opt-in `graphql.document`. Enable `include_operation_name_in_span_name(true)` to include the operation name in the request span name (off by default to avoid high span-name cardinality). |
| `graphql.parse` | `INTERNAL` | Request span | Wraps document parsing (and cache lookup when installed with `outer_instrumentation`). |
| `graphql.validate` | `INTERNAL` | Request span | Wraps schema validation and depth/complexity guards. |
| `graphql.execute` | `INTERNAL` | Request span | Wraps query/mutation execution. |
| `graphql.subscribe` | `INTERNAL` | Request span | Wraps `CreateSourceEventStream` for subscriptions. |
| `graphql.subscription.event` | `INTERNAL` | Request span | One span per yielded subscription event. |
| `{ParentType}.{fieldName}` | `INTERNAL` | Execute / event span | Opt-in via `FieldSpans`; sets `graphql.field.parent_type`, `graphql.field.name`, `graphql.field.return_type`, and `graphql.field.path`. |

### Document recording

`graphql.document` is **off by default** (`DocumentRecording::Off`) because
raw GraphQL documents can contain literal credentials, tokens, or PII:

- `DocumentRecording::Off` (default): omits `graphql.document`.
- `DocumentRecording::Sanitized`: prints the parsed AST with string, integer,
  and float literals redacted to `?` (for example
  `query GetBook { book(id: ?) }`), omitting the attribute on parse errors.
- `DocumentRecording::Raw`: records the raw query string verbatim.

### Opt-in field spans

Per-field spans are **off by default** (`FieldSpans::Off`), which
keeps `artemis-core` on its zero-overhead per-field fast path (`phases()`
excludes `InstrumentationPhases::FIELD` and `field_wrapper` returns `None`).
Choose a filter when you want resolver-level spans:

- `FieldSpans::Resolvers`: only fields backed by a custom registered resolver
  (skips default property lookups and introspection).
- `FieldSpans::MaxDepth(n)`: all fields up to selection depth `n` (`0` behaves
  like `FieldSpans::Off`).
- `FieldSpans::ResolversMaxDepth(n)`: custom-resolved fields up to depth `n`
  (`0` behaves like `FieldSpans::Off`).
- `FieldSpans::All`: every resolved field.
- `FieldSpans::Filter(...)`: arbitrary `FieldSpanFilter` predicate on a
  `FieldSpanCandidate` (`parent_type`, `field_def`, `has_custom_resolver`,
  `depth`).

### Custom span attributes

Attach custom attributes with three optional hooks on `OpenTelemetryOptions`
(or directly on `OpenTelemetryInstrumentation`). When unset, they add zero
overhead:

| Hook | Runs | Signature / notes |
|---|---|---|
| `request_attributes` | In `on_request_start`, **before** the request span starts | `Fn(&RequestContext<'_>, &mut Vec<KeyValue>)`. Runs at span creation so head-based samplers can inspect the attributes when deciding whether to sample. |
| `response_attributes` | Once in `on_request_end` on recording spans | `Fn(&RequestEndContext<'_>, Option<&ExecutionResponse>, &mut Vec<KeyValue>)`. Receives `None` when a subscription ends; `ctx.document_cache_hit()` reports cache hits. |
| `field_attributes` | Before each selected field span starts | `Fn(&FieldSpanCandidate<'_>, &RequestData, &mut Vec<KeyValue>)`. Only called for fields enabled by `field_spans` on recording spans. |

```rust
use artemis_opentelemetry::{FieldSpans, OpenTelemetryInstrumentation, OpenTelemetryOptions};
use artemis_server::{Request, Server};
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

struct Tenant(&'static str);

let exporter = InMemorySpanExporter::default();
let provider = SdkTracerProvider::builder()
    .with_simple_exporter(exporter.clone())
    .build();

let opts = OpenTelemetryOptions::new()
    .field_spans(FieldSpans::Resolvers)
    .request_attributes(|ctx, attrs| {
        if let Some(t) = ctx.data_opt::<Tenant>() {
            attrs.push(KeyValue::new("app.tenant", t.0));
        }
    })
    .response_attributes(|ctx, _resp, attrs| {
        if let Some(hit) = ctx.document_cache_hit() {
            attrs.push(KeyValue::new("graphql.document_cache.hit", hit));
        }
    })
    .field_attributes(|candidate, _data, attrs| {
        attrs.push(KeyValue::new("graphql.field.depth", candidate.depth as i64));
    });

let server = Server::builder()
    .sdl("type Query { ok: Boolean! }")
    .query("ok", |_| Ok(true))
    .outer_instrumentation(OpenTelemetryInstrumentation::with_options(
        provider.tracer("app"),
        opts,
    ))
    .build()
    .unwrap();

artemis_test::block_on(server.execute(Request::new("{ ok }").data(Tenant("acme"))));

let spans = exporter.get_finished_spans().unwrap();
let root = spans.iter().find(|s| s.name == "query").unwrap();
assert!(root.attributes.iter().any(|kv| kv.key.as_str() == "app.tenant"));
assert!(root.attributes.iter().any(|kv| kv.key.as_str() == "graphql.document_cache.hit"));
```

### Errors and cancellation

Parse, validation, subscribe, execution, and field errors set the span status
to `Error`, set `error.type` (`graphql.parse`, `graphql.validate`,
`graphql.subscribe`, `graphql.execute`, `graphql.field`, and `graphql.error` on
the root request span), and record `graphql.error` events (with
`exception.message`, `graphql.error.path`, and `graphql.error.code` when
present). Dropping an in-flight query, subscription stream, or async field
future (even one that was never polled), or a panic unwinding through a
resolver or an inner instrumentation, closes every open span exactly once
and tags it with `graphql.cancelled = true`.

## Context propagation

- **Inbound.** Instrumentations never read HTTP headers directly. In your
  transport's context hook (such as `artemis_axum::GraphQL::context` or
  `GraphQLWs::on_operation`), extract the incoming W3C `traceparent` / `tracestate`
  headers into a typed `ParentTraceContext` with
  `ParentTraceContext::from_headers(&parts.headers)` (or
  `ParentTraceContext::from_headers_with` for a custom `TextMapPropagator`, or
  `ParentTraceContext::extract` / `ParentTraceContext::extract_with` for
  non-HTTP transports):

  ```rust
  use artemis_axum::GraphQL;
  use artemis_opentelemetry::ParentTraceContext;
  use artemis_server::Server;

  let server = Server::builder()
      .sdl("type Query { ok: Boolean! }")
      .query("ok", |_| Ok(true))
      .build()
      .unwrap();

  let graphql = GraphQL::new(server).context(|parts, mut request| {
      if let Some(parent) = ParentTraceContext::from_headers(&parts.headers) {
          request = request.data(parent);
      }
      Ok(request)
  });
  # let _ = graphql;
  ```

  `OpenTelemetryInstrumentation` links the request span to
  `ParentTraceContext` (or a raw `opentelemetry::Context`) in `RequestData`,
  falling back to an active ambient `opentelemetry::Context::current()` (for
  example from an outer HTTP tracing middleware) or a new root trace.
- **Outbound from resolvers.** While resolvers run, the active GraphQL span
  context (field span if enabled, else `graphql.execute` /
  `graphql.subscription.event` / `graphql.subscribe`) is attached to
  `opentelemetry::Context::current()`. Resolvers can call
  `artemis_opentelemetry::current_context()`,
  `artemis_opentelemetry::current_span_context()`,
  `artemis_opentelemetry::inject_current_context(...)`, or read
  `ctx.data::<RequestTraceContext>()` to link outbound HTTP, gRPC, or database
  calls under the GraphQL trace.
- **When no span is emitted.** If the tracer cannot produce a span for the
  request (its provider was shut down, telemetry is suppressed in the
  parent context, or a custom tracer returns invalid spans) but the caller
  sent a valid trace context or suppression, the instrumentation starts no
  spans and makes the caller's context current while resolvers run, so
  outbound calls continue the caller's trace and suppression stays in
  force; `RequestTraceContext` holds the same context. An unsampled caller
  is traced as usual by a sampling SDK (the spans are not recorded, but
  their context, with the unsampled flag, propagates). With a no-op tracer
  and nothing to carry, the instrumentation opts out of the request
  entirely (`RequestAction::Skip`).
- **Malformed `traceparent`.** `W3cTraceContextPropagator` accepts exactly
  the W3C Trace Context syntax (lowercase hex fields of 2, 32, 16 and 2
  digits; any extension only after a version above `00`); anything else is
  ignored and the request starts a new trace.
