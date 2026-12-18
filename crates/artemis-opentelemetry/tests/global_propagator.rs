//! Integration test exercising `ParentTraceContext::extract` with a registered
//! global `TextMapPropagator`. Kept in its own test binary so setting the
//! process-global propagator cannot leak state into other integration tests.

use std::collections::HashMap;

use artemis_opentelemetry::{ParentTraceContext, W3cTraceContextPropagator};
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanId, TraceContextExt, TraceId, Tracer, TracerProvider};
use opentelemetry::{Context, global};
use opentelemetry_sdk::trace::SdkTracerProvider;

#[derive(Debug, PartialEq, Eq)]
struct AmbientTag(&'static str);

#[derive(Debug, PartialEq, Eq)]
struct GlobalPropagatorTag(&'static str);

#[derive(Debug)]
struct GlobalTaggingW3cPropagator(W3cTraceContextPropagator);

impl TextMapPropagator for GlobalTaggingW3cPropagator {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        self.0.inject_context(cx, injector);
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        let next = self.0.extract_with_context(cx, extractor);
        if extractor.get("traceparent").is_some() && next.span().span_context().is_valid() {
            next.with_value(GlobalPropagatorTag("from-global"))
        } else {
            cx.clone()
        }
    }

    fn fields(&self) -> FieldIter<'_> {
        self.0.fields()
    }
}

#[test]
fn extract_via_registered_global_propagator_preserves_ambient_values_and_ignores_ambient_span() {
    global::set_text_map_propagator(GlobalTaggingW3cPropagator(W3cTraceContextPropagator::new()));

    let incoming_trace_id = "0af7651916cd43dd8448eb211c80319c";
    let incoming_parent_id = "b7ad6b7169203331";
    let expected_trace = TraceId::from_hex(incoming_trace_id).unwrap();
    let expected_span = SpanId::from_hex(incoming_parent_id).unwrap();

    let mut carrier = HashMap::new();
    carrier.insert(
        "traceparent".to_owned(),
        format!("00-{incoming_trace_id}-{incoming_parent_id}-01"),
    );
    let empty = HashMap::<String, String>::new();

    // 1. Custom value in ambient context + valid traceparent header.
    {
        let _guard = Context::new()
            .with_value(AmbientTag("from-middleware"))
            .attach();

        let parent = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        let cx = parent.context();
        assert_eq!(cx.get::<AmbientTag>(), Some(&AmbientTag("from-middleware")));
        assert_eq!(
            cx.get::<GlobalPropagatorTag>(),
            Some(&GlobalPropagatorTag("from-global"))
        );
        let span = cx.span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert!(sc.is_remote());
        assert_eq!(sc.trace_id(), expected_trace);
        assert_eq!(sc.span_id(), expected_span);
    }

    // 2. Valid local ambient span + custom value + valid traceparent header.
    {
        let provider = SdkTracerProvider::builder().build();
        let ambient_span = provider.tracer("outer").start("http.request");
        let _guard = Context::new()
            .with_span(ambient_span)
            .with_value(AmbientTag("from-middleware"))
            .attach();

        let parent = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        let cx = parent.context();
        assert_eq!(cx.get::<AmbientTag>(), Some(&AmbientTag("from-middleware")));
        assert_eq!(
            cx.get::<GlobalPropagatorTag>(),
            Some(&GlobalPropagatorTag("from-global"))
        );
        let span = cx.span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert!(sc.is_remote());
        assert_eq!(sc.trace_id(), expected_trace);
        assert_eq!(sc.span_id(), expected_span);

        // With the same valid ambient span and no headers, extract returns None.
        assert!(ParentTraceContext::extract(&empty).is_none());
    }

    // 3. No ambient span: empty headers -> None, valid header -> remote span.
    {
        let _guard = Context::new().attach();
        assert!(ParentTraceContext::extract(&empty).is_none());

        let parent = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        let cx = parent.context();
        assert_eq!(
            cx.get::<GlobalPropagatorTag>(),
            Some(&GlobalPropagatorTag("from-global"))
        );
        let span = cx.span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert!(sc.is_remote());
        assert_eq!(sc.trace_id(), expected_trace);
        assert_eq!(sc.span_id(), expected_span);
    }

    // 4. Ambient already carries the exact same remote SpanContext as the carrier:
    //    `extract` must still use the global propagator (preserving its values)
    //    instead of falling back to bare `W3cTraceContextPropagator`.
    {
        let same_sc = opentelemetry::trace::SpanContext::new(
            expected_trace,
            expected_span,
            opentelemetry::trace::TraceFlags::SAMPLED,
            true,
            opentelemetry::trace::TraceState::default(),
        );
        let _guard = Context::new()
            .with_remote_span_context(same_sc)
            .with_value(AmbientTag("from-middleware"))
            .attach();

        let parent = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        let cx = parent.context();
        assert_eq!(cx.get::<AmbientTag>(), Some(&AmbientTag("from-middleware")));
        assert_eq!(
            cx.get::<GlobalPropagatorTag>(),
            Some(&GlobalPropagatorTag("from-global"))
        );
        assert!(ParentTraceContext::extract(&empty).is_none());
    }
}
