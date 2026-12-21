//! OpenTelemetry tracing instrumentation for Artemis GraphQL servers.
//!
//! `artemis-opentelemetry` is an optional first-party crate that depends only
//! on the `opentelemetry` API crate (never an SDK or exporter), built entirely
//! on [`artemis_core::Instrumentation`].
//!
//! # Spans
//!
//! - **Request span** (`SpanKind::Server`): named `{graphql.operation.type}`
//!   (`"query"`, `"mutation"`, `"subscription"`, or `"GraphQL Operation"` when
//!   unavailable), with `graphql.operation.type`, `graphql.operation.name`,
//!   opt-in `graphql.document`, and optional custom attributes via
//!   [`OpenTelemetryOptions::request_attributes`] (applied before span start so
//!   head-based samplers can inspect them) and
//!   [`OpenTelemetryOptions::response_attributes`] (applied on request end).
//! - **Phase spans** (`SpanKind::Internal`, children of the request span):
//!   `graphql.parse`, `graphql.validate`, `graphql.execute`,
//!   `graphql.subscribe`, and one `graphql.subscription.event` per yielded
//!   subscription event.
//! - **Field spans** (opt-in via [`FieldSpans`], children of the execute /
//!   event span): `{ParentType}.{fieldName}`, with optional custom attributes
//!   via [`OpenTelemetryOptions::field_attributes`]. Off by default so
//!   `artemis-core` stays on its zero-overhead per-field fast path.
//!
//! # Context propagation
//!
//! Instrumentations do not read HTTP headers directly. Instead, the transport's
//! context hook (for example `artemis_axum::GraphQL::context`) extracts an
//! incoming W3C `traceparent` header into a [`ParentTraceContext`] via
//! [`ParentTraceContext::from_headers`] (or [`ParentTraceContext::extract`] for
//! non-HTTP transports) and attaches it to request data.
//! `OpenTelemetryInstrumentation` links the request span as a child of that
//! [`ParentTraceContext`] (or an `opentelemetry::Context` in request data, or
//! ambient `Context::current()`). While resolvers execute, the active span
//! context is attached so resolvers can call [`current_context`],
//! [`current_span_context`], [`inject_current_context`], or
//! [`request_context`] to link outbound HTTP, gRPC, or database spans.

mod instrumentation;
mod lifecycle;
mod propagation;
mod sanitize;
pub mod semconv;

pub use instrumentation::{
    DocumentRecording, FieldAttributesFn, FieldSpanCandidate, FieldSpanFilter, FieldSpans,
    OpenTelemetryInstrumentation, OpenTelemetryOptions, RequestAttributesFn, ResponseAttributesFn,
};
#[cfg(feature = "http")]
pub use propagation::HeaderMapExtractor;
pub use propagation::{
    ParentTraceContext, RequestTraceContext, W3cTraceContextPropagator, current_context,
    current_span_context, inject_current_context, request_context,
};
pub use sanitize::sanitize_document;
