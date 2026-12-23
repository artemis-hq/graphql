# artemis-opentelemetry

OpenTelemetry tracing instrumentation for Artemis GraphQL servers.

`artemis-opentelemetry` depends only on the `opentelemetry` API crate (no SDK
or exporter dependency), keeping `artemis-core` and `artemis-server` free of
telemetry dependencies.

## Features

- Request (`SpanKind::Server`), `graphql.parse`, `graphql.validate`,
  `graphql.execute`, `graphql.subscribe`, and per-event
  `graphql.subscription.event` spans with parent-child linkage.
- Opt-in, configurable field spans (`FieldSpans::Off` by default,
  `Resolvers`, `MaxDepth`, `ResolversMaxDepth`, `All`, or `Filter`), plus
  optional custom span attribute hooks on `OpenTelemetryOptions`
  (`request_attributes`, `response_attributes`, and `field_attributes`) with
  zero overhead when unset.
- Follows the OpenTelemetry GraphQL semantic conventions
  (`graphql.operation.type`, `graphql.operation.name`, `graphql.document`),
  with document recording off by default and AST-based literal sanitization
  available (`DocumentRecording::Sanitized`).
- Incoming W3C `traceparent`/`tracestate` context propagation via typed
  `ParentTraceContext` (or `opentelemetry::Context`) placed in `RequestData`
  by the transport's context hook, with `ParentTraceContext::from_headers` /
  `ParentTraceContext::extract` constructors, plus active span context
  propagation into resolvers so outbound calls link cleanly.
- Error status and event recording, and guaranteed span closure on request,
  subscription, or field cancellation.

Artemis is in release candidate (`0.1.0-rc`): its API can still change before `0.1.0`.
