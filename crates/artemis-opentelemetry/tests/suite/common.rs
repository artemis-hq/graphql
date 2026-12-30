//! Shared test helpers for the `artemis-opentelemetry` integration suite.

use artemis_opentelemetry::W3cTraceContextPropagator;
use opentelemetry::Context;
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::TraceContextExt;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};

pub(crate) fn test_tracer() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

pub(crate) fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::String(s) => Some(s.as_str()),
                _ => None,
            }
        } else {
            None
        }
    })
}

pub(crate) fn attr_bool(span: &SpanData, key: &str) -> Option<bool> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::Bool(b) => Some(*b),
                _ => None,
            }
        } else {
            None
        }
    })
}

pub(crate) fn attr_i64(span: &SpanData, key: &str) -> Option<i64> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::I64(n) => Some(*n),
                _ => None,
            }
        } else {
            None
        }
    })
}

pub(crate) fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans.iter().find(|s| s.name == name).unwrap_or_else(|| {
        panic!(
            "missing span `{name}` in {:?}",
            spans.iter().map(|s| &s.name).collect::<Vec<_>>()
        )
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AmbientTag(pub(crate) &'static str);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PropagatorTag(pub(crate) &'static str);

#[derive(Debug)]
pub(crate) struct TaggingW3cPropagator(pub(crate) W3cTraceContextPropagator);

impl TextMapPropagator for TaggingW3cPropagator {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        self.0.inject_context(cx, injector);
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        let next = self.0.extract_with_context(cx, extractor);
        if extractor.get("traceparent").is_some() && next.span().span_context().is_valid() {
            next.with_value(PropagatorTag("from-propagator"))
        } else {
            next
        }
    }

    fn fields(&self) -> FieldIter<'_> {
        self.0.fields()
    }
}
