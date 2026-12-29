//! Regression tests for the findings of the implicit-state pass (see
//! `spec/README.md`). Each test drives the public API through a trace
//! from the TLA+ models in `spec/` and failed before the fix.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_core::{
    ExecutionResponse, FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases,
    NextField, NextValidate, RequestAction, RequestContext, RequestEndContext, ResolveFuture,
    ValidateContext, ValidateResult,
};
use artemis_opentelemetry::{
    FieldSpans, OpenTelemetryInstrumentation, ParentTraceContext, RequestTraceContext,
    W3cTraceContextPropagator, current_context, inject_current_context, semconv,
};
use artemis_server::{Request, Server, stream};
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{
    FutureExt, Span, SpanBuilder, SpanContext, SpanId, Status, TraceContextExt, TraceFlags,
    TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData, SpanProcessor,
};

const TRACE_ID: &str = "0af7651916cd43dd8448eb211c80319c";
const PARENT_ID: &str = "b7ad6b7169203331";

fn test_tracer() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans.iter().find(|s| s.name == name).unwrap_or_else(|| {
        panic!(
            "missing span `{name}` in {:?}",
            spans.iter().map(|s| &s.name).collect::<Vec<_>>()
        )
    })
}

fn cancelled(span: &SpanData) -> bool {
    span.attributes.iter().any(|kv| {
        kv.key.as_str() == semconv::GRAPHQL_CANCELLED
            && kv.value == opentelemetry::Value::Bool(true)
    })
}

fn parse_traceparent(value: &str) -> Option<ParentTraceContext> {
    let mut headers = HashMap::new();
    headers.insert("traceparent".to_owned(), value.to_owned());
    ParentTraceContext::extract_with(&headers, &W3cTraceContextPropagator::new())
}

fn incoming_parent(flags: &str) -> ParentTraceContext {
    parse_traceparent(&format!("00-{TRACE_ID}-{PARENT_ID}-{flags}")).expect("valid traceparent")
}

// --- Traceparent (spec/Traceparent.tla: `AcceptsOnlyValid`) ----------------

#[test]
fn traceparent_rejects_fields_of_the_wrong_length_or_with_a_sign() {
    for header in [
        // short trace-id and parent-id (the shortest counterexample trace)
        "00-abc-def-01",
        &format!("00-{}-{PARENT_ID}-01", &TRACE_ID[1..]),
        &format!("00-{TRACE_ID}-{}-01", &PARENT_ID[1..]),
        // long fields that still fit after a leading zero
        &format!("00-0{TRACE_ID}-{PARENT_ID}-01"),
        &format!("00-{TRACE_ID}-0{PARENT_ID}-01"),
        // `from_str_radix` accepts a leading '+'
        &format!("00-+{}-{PARENT_ID}-01", &TRACE_ID[1..]),
        &format!("00-{TRACE_ID}-+{}-01", &PARENT_ID[1..]),
        &format!("+0-{TRACE_ID}-{PARENT_ID}-01"),
        &format!("00-{TRACE_ID}-{PARENT_ID}-+1"),
        // a future version must still have exactly 2 flag digits, then '-' or end
        &format!("01-{TRACE_ID}-{PARENT_ID}-01x"),
        &format!("01-{TRACE_ID}-{PARENT_ID}-"),
    ] {
        assert!(
            parse_traceparent(header).is_none(),
            "accepted malformed traceparent `{header}`"
        );
    }
}

#[test]
fn traceparent_keeps_accepting_every_valid_form() {
    for (header, sampled) in [
        (format!("00-{TRACE_ID}-{PARENT_ID}-01"), true),
        (format!("00-{TRACE_ID}-{PARENT_ID}-00"), false),
        (format!("00-{TRACE_ID}-{PARENT_ID}-ff"), true),
        (format!("01-{TRACE_ID}-{PARENT_ID}-01"), true),
        (
            format!("01-{TRACE_ID}-{PARENT_ID}-01-what-the-future-holds"),
            true,
        ),
        (format!("fe-{TRACE_ID}-{PARENT_ID}-00-"), false),
        (format!("  00-{TRACE_ID}-{PARENT_ID}-01\t"), true),
    ] {
        let parent = parse_traceparent(&header)
            .unwrap_or_else(|| panic!("rejected valid traceparent `{header}`"));
        let sc = parent.context().span().span_context().clone();
        assert_eq!(sc.trace_id().to_string(), TRACE_ID, "{header}");
        assert_eq!(sc.span_id().to_string(), PARENT_ID, "{header}");
        assert_eq!(sc.is_sampled(), sampled, "{header}");
    }
    for header in [
        format!("ff-{TRACE_ID}-{PARENT_ID}-01"),
        format!("00-{TRACE_ID}-{PARENT_ID}-01-extra"),
        format!("00-{}-{PARENT_ID}-01", "0".repeat(32)),
        format!("00-{TRACE_ID}-{}-01", "0".repeat(16)),
        format!("00-{}-{PARENT_ID}-01", TRACE_ID.to_uppercase()),
        format!("00-{TRACE_ID}-{PARENT_ID}-0g"),
        format!("00_{TRACE_ID}-{PARENT_ID}-01"),
    ] {
        assert!(
            parse_traceparent(&header).is_none(),
            "accepted invalid traceparent `{header}`"
        );
    }
}

// --- Span lifecycle (spec/SpanLifecycle.tla) -------------------------------

fn panicking_server(
    provider: &SdkTracerProvider,
    extra: Option<Arc<dyn Instrumentation>>,
) -> Server {
    let mut builder = Server::builder()
        .sdl("type Query { boom: Int! slow: Int! plain: Plain! } type Plain { value: Int! }")
        .query("boom", |_| -> Result<i64, artemis_server::Error> {
            panic!("resolver panicked")
        })
        .query("slow", |_| async move {
            tokio::task::yield_now().await;
            Ok(1_i64)
        })
        .query("plain", |_| {
            Ok(artemis_server::Value::object([(
                "value",
                artemis_server::Value::Int(1),
            )]))
        })
        .document_cache(None)
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test")).field_spans(FieldSpans::All),
        );
    if let Some(extra) = extra {
        builder = builder.instrumentation(extra);
    }
    builder.build().expect("valid server")
}

async fn run_to_panic(server: Server, query: &'static str) {
    let joined = tokio::spawn(async move { server.execute(Request::new(query)).await }).await;
    assert!(joined.is_err(), "`{query}` was expected to panic");
}

/// Trace: Start (fieldB), `UnwindInCall`. A synchronous resolver panics inside
/// `next.resolve`; the field span had no guard and was dropped unended.
#[tokio::test]
async fn a_panicking_sync_resolver_ends_its_field_span_as_cancelled() {
    let (provider, exporter) = test_tracer();
    run_to_panic(panicking_server(&provider, None), "{ boom }").await;
    let spans = exporter.get_finished_spans().unwrap();
    assert!(cancelled(find_span(&spans, "Query.boom")));
    assert!(cancelled(find_span(&spans, semconv::SPAN_EXECUTE)));
}

/// Trace: Start (fieldB), `ReturnPending`, Abandon before the first poll. The
/// sibling `boom` panics in the same poll that created `slow`'s future, so
/// `slow`'s guard (created inside the `async move` block) never existed.
#[tokio::test]
async fn an_unpolled_sibling_field_span_ends_as_cancelled() {
    let (provider, exporter) = test_tracer();
    run_to_panic(panicking_server(&provider, None), "{ slow boom }").await;
    let spans = exporter.get_finished_spans().unwrap();
    let slow = find_span(&spans, "Query.slow");
    assert!(cancelled(slow), "unpolled field span exported as a success");
}

struct PanickingValidator;

impl Instrumentation for PanickingValidator {
    fn wrap_validate<'a>(
        &'a self,
        _ctx: ValidateContext<'a>,
        _next: NextValidate<'a>,
    ) -> ValidateResult {
        panic!("validator panicked")
    }
}

/// Trace: Start (parse/validate), `UnwindInCall`. An inner instrumentation
/// panics inside `next.run` of `wrap_validate`.
#[tokio::test]
async fn a_panicking_inner_validator_ends_the_validate_span_as_cancelled() {
    let (provider, exporter) = test_tracer();
    let server = panicking_server(&provider, Some(Arc::new(PanickingValidator)));
    run_to_panic(server, "{ slow }").await;
    let spans = exporter.get_finished_spans().unwrap();
    assert!(cancelled(find_span(&spans, semconv::SPAN_VALIDATE)));
}

struct PanickingFieldWrapper;

impl FieldWrapper for PanickingFieldWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        assert!(
            ctx.resolve.field_def.name != "value",
            "inner wrapper panicked"
        );
        next.resolve(ctx)
    }
}

impl Instrumentation for PanickingFieldWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

/// Trace: Start (fieldA), `UnwindInCall`. Route A (a default field, no
/// context attach) with an inner field wrapper that panics.
#[tokio::test]
async fn a_panic_under_a_default_field_span_ends_it_as_cancelled() {
    let (provider, exporter) = test_tracer();
    let server = panicking_server(&provider, Some(Arc::new(PanickingFieldWrapper)));
    run_to_panic(server, "{ plain { value } }").await;
    let spans = exporter.get_finished_spans().unwrap();
    assert!(cancelled(find_span(&spans, "Plain.value")));
}

// --- Request trace mode (spec/RequestTrace.tla) ----------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    span_id: String,
    trace_id: String,
    valid: bool,
    suppressed: bool,
    injected: Option<String>,
    request_context_span: Option<String>,
}

fn observing_server(
    inst: OpenTelemetryInstrumentation<opentelemetry_sdk::trace::SdkTracer>,
    seen: Arc<Mutex<Vec<Seen>>>,
) -> Server {
    let sub_seen = Arc::clone(&seen);
    let observe = move |data: Option<&RequestTraceContext>, sink: &Mutex<Vec<Seen>>| {
        let cx = current_context();
        let sc = cx.span().span_context().clone();
        let mut carrier = HashMap::new();
        inject_current_context(&mut carrier);
        sink.lock().unwrap().push(Seen {
            span_id: sc.span_id().to_string(),
            trace_id: sc.trace_id().to_string(),
            valid: sc.is_valid(),
            suppressed: cx.is_telemetry_suppressed(),
            injected: carrier.get("traceparent").cloned(),
            request_context_span: data.map(|r| r.span_context().span_id().to_string()),
        });
    };
    let observe = Arc::new(observe);
    let observe_sub = Arc::clone(&observe);
    Server::builder()
        .sdl("type Query { probe: Int! } type Subscription { ticks: Int! }")
        .query("probe", move |ctx| {
            observe(ctx.data_opt::<RequestTraceContext>(), &seen);
            Ok(1_i64)
        })
        .subscription("ticks", move |ctx| {
            observe_sub(ctx.data_opt::<RequestTraceContext>(), &sub_seen);
            Ok(stream::iter(1..=1_i64))
        })
        .instrumentation(inst)
        .build()
        .expect("valid server")
}

/// Trace (`spec/RequestTrace.tla`): tracer "shutdown", parent
/// "sampled", `RequestStart` (skip), Execute. The caller's trace context was
/// lost: resolvers saw no span, while `RequestTraceContext` held the parent.
#[tokio::test]
async fn a_shut_down_tracer_still_propagates_the_incoming_trace() {
    for flags in ["01", "00"] {
        let (provider, _exporter) = test_tracer();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let server = observing_server(
            OpenTelemetryInstrumentation::new(provider.tracer("test")),
            Arc::clone(&seen),
        );
        provider.shutdown().unwrap();

        let resp = server
            .execute(Request::new("{ probe }").data(incoming_parent(flags)))
            .await;
        assert!(resp.is_ok(), "{:?}", resp.errors);
        let mut stream = server
            .subscribe(Request::new("subscription { ticks }").data(incoming_parent(flags)))
            .await
            .expect("subscribed");
        while stream.next().await.is_some() {}

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for s in seen.iter() {
            assert!(s.valid, "resolver lost the incoming trace: {s:?}");
            assert_eq!(s.trace_id, TRACE_ID);
            assert_eq!(s.span_id, PARENT_ID);
            assert_eq!(
                s.injected.as_deref(),
                Some(format!("00-{TRACE_ID}-{PARENT_ID}-{flags}").as_str())
            );
            assert_eq!(s.request_context_span.as_deref(), Some(PARENT_ID));
        }
    }
}

/// Trace (`spec/RequestTrace.tla`): tracer "recording", parent
/// "suppressedSpan", `RequestStart` (traced), Execute. The SDK gives a
/// suppressed parent an empty span, and `request_cx = parent.with_span(..)`
/// hid the caller's span from resolvers.
#[tokio::test]
async fn a_suppressed_parent_is_propagated_and_stays_suppressed() {
    let (provider, exporter) = test_tracer();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = observing_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test")),
        Arc::clone(&seen),
    );
    let parent: Context = incoming_parent("01")
        .into_inner()
        .with_telemetry_suppressed();
    let resp = server.execute(Request::new("{ probe }").data(parent)).await;
    assert!(resp.is_ok());
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);

    let seen = seen.lock().unwrap();
    let s = &seen[0];
    assert!(s.suppressed, "suppression lost inside resolvers: {s:?}");
    assert!(s.valid, "resolver lost the incoming trace: {s:?}");
    assert_eq!(s.span_id, PARENT_ID);
    assert_eq!(s.request_context_span.as_deref(), Some(PARENT_ID));
}

/// Passing case kept as a regression guard (RequestTrace.tla
/// `ProbeUnsampledParent`): an unsampled caller's trace continues through a
/// sampling SDK tracer, unsampled, into outbound calls.
#[tokio::test]
async fn an_unsampled_parent_is_propagated_unsampled() {
    let (provider, exporter) = test_tracer();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = observing_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test")),
        Arc::clone(&seen),
    );
    let resp = server
        .execute(Request::new("{ probe }").data(incoming_parent("00")))
        .await;
    assert!(resp.is_ok());
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);
    let seen = seen.lock().unwrap();
    let s = &seen[0];
    assert!(s.valid);
    assert_eq!(s.trace_id, TRACE_ID);
    let injected = s.injected.as_deref().expect("traceparent injected");
    assert!(
        injected.starts_with(&format!("00-{TRACE_ID}-")),
        "{injected}"
    );
    assert!(injected.ends_with("-00"), "{injected}");
}

// --- Field span tree (both routes of `wrap_field`) -------------------------

/// Passing guard for the README's "What they do not cover": field spans of
/// both routes (default fields: detached; custom resolvers: attached), at
/// every depth and list index, are children of the execute span (flat, as
/// documented), and a custom resolver sees its own field span as current,
/// never a sibling's, across an await.
#[tokio::test]
async fn field_spans_of_both_routes_are_children_of_the_execute_span() {
    let (provider, exporter) = test_tracer();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_item = Arc::clone(&seen);
    let server = Server::builder()
        .sdl(
            "type Query { items: [Item!]! }
             type Item { id: Int! label: String! child: Item }",
        )
        .query("items", |_| {
            Ok(vec![
                artemis_server::Value::object([("id", artemis_server::Value::Int(1))]),
                artemis_server::Value::object([("id", artemis_server::Value::Int(2))]),
            ])
        })
        .resolver("Item", "label", move |ctx| {
            let id: i64 = ctx.parent_field("id").unwrap();
            let seen = Arc::clone(&seen_item);
            let before = current_context().span().span_context().span_id();
            async move {
                tokio::task::yield_now().await;
                let after = current_context().span().span_context().span_id();
                seen.lock().unwrap().push((id, before, after));
                Ok(format!("item-{id}"))
            }
        })
        .resolver("Item", "child", |ctx| {
            let id: i64 = ctx.parent_field("id").unwrap();
            Ok(Some(artemis_server::Value::object([(
                "id",
                artemis_server::Value::Int(id * 10),
            )])))
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test")).field_spans(FieldSpans::All),
        )
        .build()
        .unwrap();
    let resp = server
        .execute(Request::new("{ items { id label child { id label } } }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let spans = exporter.get_finished_spans().unwrap();
    let execute = find_span(&spans, semconv::SPAN_EXECUTE);
    let fields: Vec<&SpanData> = spans
        .iter()
        .filter(|s| !s.name.starts_with("graphql.") && s.name.contains('.'))
        .collect();
    // items, 2 x (id, label, child), 2 x child { id, label }
    assert_eq!(fields.len(), 1 + 2 * 3 + 2 * 2);
    for field in &fields {
        assert_eq!(
            field.parent_span_id,
            execute.span_context.span_id(),
            "{} is not a child of graphql.execute",
            field.name
        );
        assert!(!cancelled(field), "{}", field.name);
    }

    // Each label resolver saw its own span before and after the await.
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 4);
    for (id, before, after) in seen.iter() {
        assert_eq!(before, after, "label of {id} saw another span after await");
        let own = fields
            .iter()
            .find(|s| s.span_context.span_id() == *before)
            .unwrap_or_else(|| panic!("label of {id} did not see a field span"));
        assert_eq!(own.name, "Item.label");
    }
    let distinct: std::collections::HashSet<_> = seen.iter().map(|(_, before, _)| before).collect();
    assert_eq!(distinct.len(), 4, "two labels saw the same span");
}

// --- Parent context resolution & TracedRequest span ownership --------------
// (spec/ParentContext.tla)

/// Trace (`spec/ParentContext.tla`: `AmbientSuppressionPreserved`):
/// ambient `Context::current()` has `is_telemetry_suppressed() == true` with
/// no active valid span, and no `ParentTraceContext`/`Context` is in
/// `RequestData`. `resolve_parent_context` discarded it and returned
/// `Context::new()`, leaking spans and losing suppression in resolvers.
#[tokio::test]
async fn ambient_telemetry_suppression_without_span_is_preserved() {
    let (provider, exporter) = test_tracer();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let req_cx_suppressed = Arc::new(Mutex::new(Vec::new()));
    let req_cx_suppressed_q = Arc::clone(&req_cx_suppressed);
    let req_cx_suppressed_s = Arc::clone(&req_cx_suppressed);
    let seen_q = Arc::clone(&seen);
    let seen_s = Arc::clone(&seen);

    let server = Server::builder()
        .sdl("type Query { probe: Int! } type Subscription { ticks: Int! }")
        .query("probe", move |ctx| {
            let cx = current_context();
            let sc = cx.span().span_context().clone();
            seen_q.lock().unwrap().push(Seen {
                span_id: sc.span_id().to_string(),
                trace_id: sc.trace_id().to_string(),
                valid: sc.is_valid(),
                suppressed: cx.is_telemetry_suppressed(),
                injected: None,
                request_context_span: None,
            });
            req_cx_suppressed_q.lock().unwrap().push(
                ctx.data_opt::<RequestTraceContext>()
                    .map(|r| r.context().is_telemetry_suppressed()),
            );
            Ok(1_i64)
        })
        .subscription("ticks", move |ctx| {
            let cx = current_context();
            let sc = cx.span().span_context().clone();
            seen_s.lock().unwrap().push(Seen {
                span_id: sc.span_id().to_string(),
                trace_id: sc.trace_id().to_string(),
                valid: sc.is_valid(),
                suppressed: cx.is_telemetry_suppressed(),
                injected: None,
                request_context_span: None,
            });
            req_cx_suppressed_s.lock().unwrap().push(
                ctx.data_opt::<RequestTraceContext>()
                    .map(|r| r.context().is_telemetry_suppressed()),
            );
            Ok(stream::iter(1..=1_i64))
        })
        .instrumentation(OpenTelemetryInstrumentation::new(provider.tracer("test")))
        .build()
        .expect("valid server");

    let suppressed_ambient = Context::new().with_telemetry_suppressed();

    let resp = server
        .execute(Request::new("{ probe }"))
        .with_context(suppressed_ambient.clone())
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let mut sub = server
        .subscribe(Request::new("subscription { ticks }"))
        .with_context(suppressed_ambient.clone())
        .await
        .expect("subscribed");
    while sub
        .next()
        .with_context(suppressed_ambient.clone())
        .await
        .is_some()
    {}

    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        0,
        "ambient telemetry suppression leaked spans"
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for s in seen.iter() {
        assert!(
            s.suppressed,
            "ambient telemetry suppression lost inside resolver: {s:?}"
        );
        assert!(!s.valid, "unexpected span created under suppression: {s:?}");
    }
    for flag in req_cx_suppressed.lock().unwrap().iter() {
        assert_eq!(
            *flag,
            Some(true),
            "RequestTraceContext lost ambient telemetry suppression"
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AmbientTag(&'static str);

/// Trace (`spec/ParentContext.tla`: `AmbientValuesPreserved`):
/// ambient `Context::current()` carries custom values / baggage with no active
/// valid span. `resolve_parent_context` replaced it with `Context::new()`,
/// wiping out the ambient values inside resolvers and `RequestTraceContext`.
#[tokio::test]
async fn ambient_context_values_without_span_are_preserved() {
    let (provider, _exporter) = test_tracer();
    let observed = Arc::new(Mutex::new(
        Vec::<(Option<AmbientTag>, Option<AmbientTag>)>::new(),
    ));
    let observed_q = Arc::clone(&observed);

    let server = Server::builder()
        .sdl("type Query { probe: Int! }")
        .query("probe", move |ctx| {
            let current_val = current_context().get::<AmbientTag>().cloned();
            let req_val = ctx
                .data_opt::<RequestTraceContext>()
                .and_then(|r| r.context().get::<AmbientTag>().cloned());
            observed_q.lock().unwrap().push((current_val, req_val));
            Ok(1_i64)
        })
        .instrumentation(OpenTelemetryInstrumentation::new(provider.tracer("test")))
        .build()
        .expect("valid server");

    let ambient = Context::new().with_value(AmbientTag("tenant-42"));
    let resp = server
        .execute(Request::new("{ probe }"))
        .with_context(ambient)
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let observed = observed.lock().unwrap();
    assert_eq!(
        observed.as_slice(),
        &[(Some(AmbientTag("tenant-42")), Some(AmbientTag("tenant-42")))]
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PropagatorValue(&'static str);

#[derive(Debug)]
struct AlwaysTaggingW3cPropagator(W3cTraceContextPropagator);

impl TextMapPropagator for AlwaysTaggingW3cPropagator {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        self.0.inject_context(cx, injector);
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        let next = self.0.extract_with_context(cx, extractor);
        if extractor.get("traceparent").is_some() {
            next.with_value(PropagatorValue("from-propagator"))
        } else {
            next
        }
    }

    fn fields(&self) -> FieldIter<'_> {
        self.0.fields()
    }
}

/// Trace (`spec/ParentContext.tla`: `ExtractConsistentWithCarrier`):
/// ambient `Context::current()` already holds the same remote `SpanContext` as
/// the incoming `traceparent` header. `extract_from_ambient` checked
/// `extracted_sc != ambient_sc` and returned `None` (making `extract_with`
/// disagree with `extract` and causing `extract` to drop propagator values).
#[test]
fn extract_with_accepts_carrier_even_when_matching_ambient_span() {
    let sc = SpanContext::new(
        TraceId::from_hex(TRACE_ID).unwrap(),
        SpanId::from_hex(PARENT_ID).unwrap(),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    let _guard = Context::new()
        .with_remote_span_context(sc)
        .with_value(AmbientTag("outer"))
        .attach();

    let mut carrier = HashMap::new();
    carrier.insert(
        "traceparent".to_owned(),
        format!("00-{TRACE_ID}-{PARENT_ID}-01"),
    );

    let extracted = ParentTraceContext::extract_with(
        &carrier,
        &AlwaysTaggingW3cPropagator(W3cTraceContextPropagator::new()),
    )
    .expect("carrier with valid traceparent must be extracted even when matching ambient span");
    assert_eq!(
        extracted.context().get::<PropagatorValue>(),
        Some(&PropagatorValue("from-propagator"))
    );
    assert_eq!(
        extracted.context().get::<AmbientTag>(),
        Some(&AmbientTag("outer"))
    );

    // An empty carrier under the same valid ambient span still returns None.
    let empty = HashMap::<String, String>::new();
    assert!(
        ParentTraceContext::extract_with(
            &empty,
            &AlwaysTaggingW3cPropagator(W3cTraceContextPropagator::new()),
        )
        .is_none()
    );
}

#[derive(Default)]
struct RecordedSpanState {
    ends: AtomicUsize,
    cancelled: AtomicBool,
    recording: AtomicBool,
}

type RecordedSpanLog = Arc<Mutex<Vec<(String, Arc<RecordedSpanState>)>>>;

#[derive(Clone)]
struct CountingTracer {
    spans: RecordedSpanLog,
}

impl CountingTracer {
    fn new() -> Self {
        Self {
            spans: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn snapshot(&self) -> Vec<(String, usize, bool)> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .map(|(name, st)| {
                (
                    name.clone(),
                    st.ends.load(Ordering::SeqCst),
                    st.cancelled.load(Ordering::SeqCst),
                )
            })
            .collect()
    }
}

struct CountingSpan {
    sc: SpanContext,
    state: Arc<RecordedSpanState>,
}

impl Span for CountingSpan {
    fn add_event_with_timestamp<T>(
        &mut self,
        _name: T,
        _timestamp: std::time::SystemTime,
        _attributes: Vec<KeyValue>,
    ) where
        T: Into<std::borrow::Cow<'static, str>>,
    {
    }

    fn span_context(&self) -> &SpanContext {
        &self.sc
    }

    fn is_recording(&self) -> bool {
        self.state.recording.load(Ordering::SeqCst)
    }

    fn set_attribute(&mut self, attribute: KeyValue) {
        if attribute.key.as_str() == semconv::GRAPHQL_CANCELLED
            && attribute.value == opentelemetry::Value::Bool(true)
        {
            self.state.cancelled.store(true, Ordering::SeqCst);
        }
    }

    fn set_status(&mut self, _status: Status) {}

    fn update_name<T>(&mut self, _new_name: T)
    where
        T: Into<std::borrow::Cow<'static, str>>,
    {
    }

    fn add_link(&mut self, _span_context: SpanContext, _attributes: Vec<KeyValue>) {}

    fn end_with_timestamp(&mut self, _timestamp: std::time::SystemTime) {
        self.state.ends.fetch_add(1, Ordering::SeqCst);
        self.state.recording.store(false, Ordering::SeqCst);
    }
}

impl Tracer for CountingTracer {
    type Span = CountingSpan;

    fn build_with_context(&self, builder: SpanBuilder, _parent_cx: &Context) -> Self::Span {
        let state = Arc::new(RecordedSpanState {
            ends: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
            recording: AtomicBool::new(true),
        });
        let id = self.spans.lock().unwrap().len() as u64 + 1;
        self.spans
            .lock()
            .unwrap()
            .push((builder.name.into_owned(), Arc::clone(&state)));
        let sc = SpanContext::new(
            TraceId::from(u128::from(id)),
            SpanId::from(id),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        );
        CountingSpan { sc, state }
    }
}

struct PanickingStartWrapper<T> {
    inner: OpenTelemetryInstrumentation<T>,
}

impl<T> Instrumentation for PanickingStartWrapper<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    fn phases(&self) -> InstrumentationPhases {
        self.inner.phases()
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        let _ = self.inner.on_request_start(ctx);
        panic!("wrapper panicked after inner on_request_start stored TracedRequest");
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        self.inner.on_request_end(ctx, response);
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.inner.on_request_cancelled(ctx);
    }
}

/// Trace (`spec/ParentContext.tla`: `RequestSpanEndedOnce` &
/// `DroppedWithoutHookIsCancelled`): `TracedRequest` is stored in request state
/// during `on_request_start` and then dropped without `on_request_end` or
/// `on_request_cancelled` firing (here because a wrapping instrumentation
/// panics before returning `Continue`). Without RAII `SpanGuard` ownership, a
/// non-drop-ending tracer leaks the span (`ends == 0`), and `opentelemetry_sdk`
/// exports it without `graphql.cancelled = true`.
#[tokio::test]
async fn traced_request_dropped_without_close_hook_ends_span_as_cancelled() {
    // 1. Custom tracer whose Span does not auto-end on Drop: span must still end once as cancelled.
    let counting = CountingTracer::new();
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(PanickingStartWrapper {
            inner: OpenTelemetryInstrumentation::new(counting.clone()),
        })
        .build()
        .expect("valid server");
    run_to_panic(server, "{ ok }").await;

    let spans = counting.snapshot();
    assert_eq!(spans.len(), 1, "expected request span: {spans:?}");
    assert_eq!(
        spans[0].1, 1,
        "TracedRequest leaked its request span unended on drop: {spans:?}"
    );
    assert!(
        spans[0].2,
        "TracedRequest dropped without close hook must mark span cancelled: {spans:?}"
    );

    // 2. SDK tracer: span must be exported with `graphql.cancelled = true`, not as a success.
    let (provider, exporter) = test_tracer();
    let sdk_server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(PanickingStartWrapper {
            inner: OpenTelemetryInstrumentation::new(provider.tracer("test")),
        })
        .build()
        .expect("valid server");
    run_to_panic(sdk_server, "{ ok }").await;

    let sdk_spans = exporter.get_finished_spans().unwrap();
    assert_eq!(sdk_spans.len(), 1);
    assert!(
        cancelled(&sdk_spans[0]),
        "SDK request span dropped without close hook exported as success instead of cancelled"
    );
}

struct DoubleCloseWrapper<T> {
    inner: OpenTelemetryInstrumentation<T>,
}

impl<T> Instrumentation for DoubleCloseWrapper<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    fn phases(&self) -> InstrumentationPhases {
        self.inner.phases()
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        self.inner.on_request_start(ctx)
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        self.inner.on_request_end(ctx, response);
        // Hostile duplicate calls: second end + spurious cancel after end.
        self.inner.on_request_end(ctx, None);
        self.inner.on_request_cancelled(ctx);
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.inner.on_request_cancelled(ctx);
    }
}

/// Trace (`spec/ParentContext.tla`: `NoDoubleEnd` & `OutcomeNotCorrupted`):
/// calling `on_request_end` twice or `on_request_cancelled` after
/// `on_request_end` must not call `span.end()` more than once or overwrite the
/// completed span with `graphql.cancelled = true`.
#[tokio::test]
async fn duplicate_request_close_hooks_end_request_span_at_most_once() {
    let counting = CountingTracer::new();
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(DoubleCloseWrapper {
            inner: OpenTelemetryInstrumentation::new(counting.clone()),
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ ok }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let spans = counting.snapshot();
    assert_eq!(spans.len(), 1, "expected request span: {spans:?}");
    assert_eq!(
        spans[0].1, 1,
        "request span was ended multiple times: {spans:?}"
    );
    assert!(
        !spans[0].2,
        "completed request span was corrupted by late on_request_cancelled: {spans:?}"
    );
}

#[tokio::test]
async fn duplicate_request_close_hooks_invoke_response_attributes_at_most_once() {
    let (provider, exporter) = test_tracer();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(DoubleCloseWrapper {
            inner: OpenTelemetryInstrumentation::new(provider.tracer("test")).response_attributes(
                move |_ctx, _resp, attrs| {
                    calls_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.done", true));
                },
            ),
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ ok }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let root = find_span(&spans, semconv::SPAN_REQUEST_FALLBACK);
    assert!(!cancelled(root));
    assert!(root.attributes.iter().any(|kv| {
        kv.key.as_str() == "custom.done" && kv.value == opentelemetry::Value::Bool(true)
    }));
}

struct CancelThenEndWrapper<T> {
    inner: OpenTelemetryInstrumentation<T>,
}

impl<T> Instrumentation for CancelThenEndWrapper<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    fn phases(&self) -> InstrumentationPhases {
        self.inner.phases()
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        self.inner.on_request_start(ctx)
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        // Hostile out-of-order close: cancellation wins, then a late end.
        self.inner.on_request_cancelled(ctx);
        self.inner.on_request_end(ctx, response);
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.inner.on_request_cancelled(ctx);
    }
}

/// `on_request_cancelled` followed by a late `on_request_end` must keep the
/// span cancelled and never run `response_attributes`.
#[tokio::test]
async fn response_attributes_skipped_when_cancel_precedes_late_end() {
    let (provider, exporter) = test_tracer();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(CancelThenEndWrapper {
            inner: OpenTelemetryInstrumentation::new(provider.tracer("test")).response_attributes(
                move |_ctx, _resp, attrs| {
                    calls_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.done", true));
                },
            ),
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ ok }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, semconv::SPAN_REQUEST_FALLBACK);
    assert!(cancelled(root), "late end overwrote a cancelled span");
    assert!(
        root.attributes
            .iter()
            .all(|kv| kv.key.as_str() != "custom.done"),
        "response_attributes ran on a cancelled request: {root:?}"
    );
}

/// A panicking `response_attributes` on both the success (`complete_with`)
/// and failure (`fail_with`) close paths still ends the span once, cancelled.
#[tokio::test]
async fn panicking_response_attributes_still_ends_request_span_as_cancelled() {
    for query in ["{ ok }", "{ fail }"] {
        let (provider, exporter) = test_tracer();
        let server = Server::builder()
            .sdl("type Query { ok: Int! fail: Int }")
            .query("ok", |_| Ok(1_i64))
            .query("fail", |_| {
                Err::<Option<i64>, _>(artemis_server::Error::public(
                    artemis_server::FieldError::new("boom"),
                ))
            })
            .instrumentation(
                OpenTelemetryInstrumentation::new(provider.tracer("test")).response_attributes(
                    |_ctx, _resp, _attrs| {
                        panic!("response_attributes panicked");
                    },
                ),
            )
            .build()
            .expect("valid server");

        run_to_panic(server, query).await;

        let spans = exporter.get_finished_spans().unwrap();
        let roots: Vec<&SpanData> = spans.iter().filter(|s| s.name == "query").collect();
        assert_eq!(roots.len(), 1, "`{query}`: {spans:?}");
        assert!(
            cancelled(roots[0]),
            "`{query}`: request span whose response_attributes panicked must end as cancelled"
        );
    }
}

/// A panicking `request_attributes` unwinds before any span is started.
#[tokio::test]
async fn panicking_request_attributes_starts_no_span() {
    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test")).request_attributes(
                |_ctx, _attrs| {
                    panic!("request_attributes panicked");
                },
            ),
        )
        .build()
        .expect("valid server");

    run_to_panic(server, "{ ok }").await;

    let spans = exporter.get_finished_spans().unwrap();
    assert!(spans.is_empty(), "{spans:?}");
}

/// A panicking `field_attributes` unwinds before the field span starts; the
/// enclosing execute and request spans still end exactly once, cancelled.
#[tokio::test]
async fn panicking_field_attributes_ends_enclosing_spans_as_cancelled() {
    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::All)
                .field_attributes(|_candidate, _data, _attrs| {
                    panic!("field_attributes panicked");
                }),
        )
        .build()
        .expect("valid server");

    run_to_panic(server, "{ ok }").await;

    let spans = exporter.get_finished_spans().unwrap();
    assert!(
        spans.iter().all(|s| s.name != "Query.ok"),
        "field span started despite its attribute hook panicking: {spans:?}"
    );
    for name in [semconv::SPAN_EXECUTE, "query"] {
        let matching: Vec<&SpanData> = spans.iter().filter(|s| s.name == name).collect();
        assert_eq!(matching.len(), 1, "{name}: {spans:?}");
        assert!(cancelled(matching[0]), "{name} not cancelled: {spans:?}");
    }
}

#[tokio::test]
async fn suppressed_parent_skips_custom_attribute_hooks() {
    let (provider, exporter) = test_tracer();
    let req_calls = Arc::new(AtomicUsize::new(0));
    let resp_calls = Arc::new(AtomicUsize::new(0));
    let field_calls = Arc::new(AtomicUsize::new(0));
    let req_cb = Arc::clone(&req_calls);
    let resp_cb = Arc::clone(&resp_calls);
    let field_cb = Arc::clone(&field_calls);

    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::All)
                .request_attributes(move |_ctx, attrs| {
                    req_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.req", true));
                })
                .response_attributes(move |_ctx, _resp, attrs| {
                    resp_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.resp", true));
                })
                .field_attributes(move |_candidate, _data, attrs| {
                    field_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.field", true));
                }),
        )
        .build()
        .expect("valid server");

    let suppressed = Context::new().with_telemetry_suppressed();
    let resp = server
        .execute(Request::new("{ ok }").data(suppressed))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(req_calls.load(Ordering::Relaxed), 0);
    assert_eq!(resp_calls.load(Ordering::Relaxed), 0);
    assert_eq!(field_calls.load(Ordering::Relaxed), 0);
    let spans = exporter.get_finished_spans().unwrap();
    assert!(
        spans.is_empty(),
        "suppressed request emitted spans: {spans:?}"
    );
}

/// Trace (`spec/RequestTrace.tla`, `RequestMode::PropagateSpan`): when a
/// sampler drops the request (`Sampler::AlwaysOff`), `request_attributes`
/// still runs for the head-based sampler, no spans are exported,
/// `field_attributes` and `response_attributes` are skipped, and resolvers
/// still see the valid unsampled `SpanContext` agreeing with
/// `RequestTraceContext` across both queries and subscriptions.
#[tokio::test]
async fn unsampled_request_propagates_valid_span_context_and_skips_field_and_response_hooks() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .with_simple_exporter(exporter.clone())
        .build();

    let req_calls = Arc::new(AtomicUsize::new(0));
    let resp_calls = Arc::new(AtomicUsize::new(0));
    let field_calls = Arc::new(AtomicUsize::new(0));
    let req_cb = Arc::clone(&req_calls);
    let resp_cb = Arc::clone(&resp_calls);
    let field_cb = Arc::clone(&field_calls);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let inst = OpenTelemetryInstrumentation::new(provider.tracer("test"))
        .field_spans(FieldSpans::All)
        .request_attributes(move |_ctx, attrs| {
            req_cb.fetch_add(1, Ordering::Relaxed);
            attrs.push(KeyValue::new("custom.req", true));
        })
        .response_attributes(move |_ctx, _resp, attrs| {
            resp_cb.fetch_add(1, Ordering::Relaxed);
            attrs.push(KeyValue::new("custom.resp", true));
        })
        .field_attributes(move |_candidate, _data, attrs| {
            field_cb.fetch_add(1, Ordering::Relaxed);
            attrs.push(KeyValue::new("custom.field", true));
        });
    let server = observing_server(inst, Arc::clone(&seen));

    let resp = server.execute(Request::new("{ probe }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let mut sub = server
        .subscribe(Request::new("subscription { ticks }"))
        .await
        .expect("subscribed");
    while sub.next().await.is_some() {}

    assert_eq!(req_calls.load(Ordering::Relaxed), 2);
    assert_eq!(resp_calls.load(Ordering::Relaxed), 0);
    assert_eq!(field_calls.load(Ordering::Relaxed), 0);
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for s in seen.iter() {
        assert!(s.valid, "resolver lost unsampled span context: {s:?}");
        assert_eq!(
            s.request_context_span.as_deref(),
            Some(s.span_id.as_str()),
            "RequestTraceContext and Context::current() must agree: {s:?}"
        );
        let injected = s.injected.as_deref().expect("traceparent injected");
        assert!(
            injected.ends_with("-00"),
            "unsampled trace must inject -00 flags: {injected}"
        );
    }
}

/// Trace (`spec/RequestTrace.tla`, `RequestMode::PropagateSpan`): a no-op
/// tracer with an incoming valid `ParentTraceContext` reuses the parent
/// context directly, propagates the incoming trace to resolvers, and skips
/// `field_attributes` and `response_attributes`.
#[tokio::test]
async fn noop_tracer_with_valid_parent_propagates_parent_and_skips_field_hooks() {
    use opentelemetry::trace::noop::NoopTracerProvider;

    let provider = NoopTracerProvider::new();
    let resp_calls = Arc::new(AtomicUsize::new(0));
    let field_calls = Arc::new(AtomicUsize::new(0));
    let resp_cb = Arc::clone(&resp_calls);
    let field_cb = Arc::clone(&field_calls);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let server = Server::builder()
        .sdl("type Query { probe: Int! }")
        .query("probe", move |ctx| {
            let cx = current_context();
            let sc = cx.span().span_context().clone();
            let mut carrier = HashMap::new();
            inject_current_context(&mut carrier);
            seen_cb.lock().unwrap().push(Seen {
                span_id: sc.span_id().to_string(),
                trace_id: sc.trace_id().to_string(),
                valid: sc.is_valid(),
                suppressed: cx.is_telemetry_suppressed(),
                injected: carrier.get("traceparent").cloned(),
                request_context_span: ctx
                    .data_opt::<RequestTraceContext>()
                    .map(|r| r.span_context().span_id().to_string()),
            });
            Ok(1_i64)
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("noop"))
                .field_spans(FieldSpans::All)
                .response_attributes(move |_ctx, _resp, attrs| {
                    resp_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.resp", true));
                })
                .field_attributes(move |_candidate, _data, attrs| {
                    field_cb.fetch_add(1, Ordering::Relaxed);
                    attrs.push(KeyValue::new("custom.field", true));
                }),
        )
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ probe }").data(incoming_parent("01")))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(resp_calls.load(Ordering::Relaxed), 0);
    assert_eq!(field_calls.load(Ordering::Relaxed), 0);

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let s = &seen[0];
    assert!(s.valid);
    assert_eq!(s.trace_id, TRACE_ID);
    assert_eq!(s.span_id, PARENT_ID);
    assert_eq!(s.request_context_span.as_deref(), Some(PARENT_ID));
    assert_eq!(
        s.injected.as_deref(),
        Some(format!("00-{TRACE_ID}-{PARENT_ID}-01").as_str())
    );
}

/// Trace (`spec/SpanLifecycle.tla`: `SharedBeginWith -> SharedAnnotatePanic -> DropAfterEnd`):
/// using a custom `CountingTracer` whose `Span` does NOT auto-end on `Drop`, a
/// panicking `response_attributes` hook on both the success (`complete_with`)
/// and failure (`fail_with`) close paths must still call `end()` exactly once
/// with `graphql.cancelled = true` (even if `TracedRequest` is subsequently
/// dropped during unwinding).
#[tokio::test]
async fn panicking_response_attributes_calls_end_exactly_once_as_cancelled_on_counting_tracer() {
    for query in ["{ ok }", "{ fail }"] {
        let counting = CountingTracer::new();
        let server = Server::builder()
            .sdl("type Query { ok: Int! fail: Int }")
            .query("ok", |_| Ok(1_i64))
            .query("fail", |_| {
                Err::<Option<i64>, _>(artemis_server::Error::public(
                    artemis_server::FieldError::new("boom"),
                ))
            })
            .instrumentation(
                OpenTelemetryInstrumentation::new(counting.clone()).response_attributes(
                    |_ctx, _resp, _attrs| {
                        panic!("response_attributes panicked");
                    },
                ),
            )
            .build()
            .expect("valid server");

        run_to_panic(server, query).await;

        let spans = counting.snapshot();
        // The first span started is always the root request span.
        assert!(!spans.is_empty(), "`{query}`: no spans recorded");
        assert_eq!(
            spans[0].1, 1,
            "`{query}`: root request span must end exactly once, got {spans:?}"
        );
        assert!(
            spans[0].2,
            "`{query}`: root request span must be marked cancelled on panic, got {spans:?}"
        );
    }
}

/// Trace (`spec/ParentContext.tla`: `PrecedenceRespected`):
/// `resolve_parent_context` resolves `ParentTraceContext` > raw `Context` >
/// ambient `Context::current()` end-to-end through `Server::execute`.
#[tokio::test]
async fn resolve_parent_context_precedence_end_to_end() {
    let (provider, _exporter) = test_tracer();
    let seen = Arc::new(Mutex::new(Vec::<Option<AmbientTag>>::new()));
    let seen_q = Arc::clone(&seen);

    let server = Server::builder()
        .sdl("type Query { probe: Int! }")
        .query("probe", move |_| {
            seen_q
                .lock()
                .unwrap()
                .push(current_context().get::<AmbientTag>().cloned());
            Ok(1_i64)
        })
        .instrumentation(OpenTelemetryInstrumentation::new(provider.tracer("test")))
        .build()
        .expect("valid server");

    let parent_tag = ParentTraceContext::new(Context::new().with_value(AmbientTag("parent-trace")));
    let raw_tag = Context::new().with_value(AmbientTag("raw-context"));
    let ambient_tag = Context::new().with_value(AmbientTag("ambient"));

    // 1. ParentTraceContext wins over both raw Context and ambient Context.
    let resp = server
        .execute(
            Request::new("{ probe }")
                .data(parent_tag)
                .data(raw_tag.clone()),
        )
        .with_context(ambient_tag.clone())
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    // 2. Raw Context wins over ambient Context when ParentTraceContext is absent.
    let resp = server
        .execute(Request::new("{ probe }").data(raw_tag))
        .with_context(ambient_tag.clone())
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    // 3. Ambient Context is used when neither is attached to RequestData.
    let resp = server
        .execute(Request::new("{ probe }"))
        .with_context(ambient_tag)
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            Some(AmbientTag("parent-trace")),
            Some(AmbientTag("raw-context")),
            Some(AmbientTag("ambient")),
        ]
    );
}

/// Regression guard for `CachedDoc` / `SoleOperation`: repeated execution of
/// cached unnamed, sole-named, and multi-operation documents with sanitized
/// recording produces exact operation type, name, and sanitized document attrs.
#[tokio::test]
async fn cached_doc_sole_operation_metadata_is_consistent_across_requests() {
    use artemis_opentelemetry::DocumentRecording;

    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl("type Query { a(x: String): Int! b: Int! }")
        .query("a", |_| Ok(1_i64))
        .query("b", |_| Ok(2_i64))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .document_recording(DocumentRecording::Sanitized),
        )
        .build()
        .expect("valid server");

    // 1. Unnamed sole operation (hit twice to exercise TL_CACHE hit path).
    for _ in 0..2 {
        let resp = server.execute(Request::new("{ a(x: \"secret\") }")).await;
        assert!(resp.is_ok(), "{:?}", resp.errors);
    }

    // 2. Named sole operation with and without explicit operation_name.
    for op in [None, Some("GetA")] {
        let mut req = Request::new("query GetA { a(x: \"secret\") }");
        if let Some(name) = op {
            req = req.operation_name(name);
        }
        let resp = server.execute(req).await;
        assert!(resp.is_ok(), "{:?}", resp.errors);
    }

    // 3. Multi-operation document (SoleOperation::None) selecting each op.
    let multi = "query First { a(x: \"s\") } query Second { b }";
    for op in ["First", "Second"] {
        let resp = server.execute(Request::new(multi).operation_name(op)).await;
        assert!(resp.is_ok(), "{:?}", resp.errors);
    }

    let spans = exporter.get_finished_spans().unwrap();
    let roots: Vec<&SpanData> = spans.iter().filter(|s| s.name == "query").collect();
    assert_eq!(roots.len(), 6, "expected 6 root spans: {roots:?}");

    let attr_str = |span: &SpanData, key: &str| -> Option<String> {
        span.attributes
            .iter()
            .find_map(|kv| (kv.key.as_str() == key).then(|| kv.value.as_str().into_owned()))
    };

    // Unnamed sole op: no operation name, sanitized literal redacted.
    for root in &roots[0..2] {
        assert_eq!(
            attr_str(root, semconv::GRAPHQL_OPERATION_TYPE).as_deref(),
            Some("query")
        );
        assert_eq!(attr_str(root, semconv::GRAPHQL_OPERATION_NAME), None);
        let doc = attr_str(root, semconv::GRAPHQL_DOCUMENT).expect("sanitized doc");
        assert!(!doc.contains("secret"), "literal not redacted: {doc}");
    }
    // Named sole op: operation name == GetA on both miss and cache hit.
    for root in &roots[2..4] {
        assert_eq!(
            attr_str(root, semconv::GRAPHQL_OPERATION_TYPE).as_deref(),
            Some("query")
        );
        assert_eq!(
            attr_str(root, semconv::GRAPHQL_OPERATION_NAME).as_deref(),
            Some("GetA")
        );
        let doc = attr_str(root, semconv::GRAPHQL_DOCUMENT).expect("sanitized doc");
        assert!(doc.contains("GetA"), "wrong document: {doc}");
        assert!(!doc.contains("secret"), "literal not redacted: {doc}");
    }
    // Multi-op document: each request records its selected operation name.
    assert_eq!(
        attr_str(roots[4], semconv::GRAPHQL_OPERATION_NAME).as_deref(),
        Some("First")
    );
    assert_eq!(
        attr_str(roots[5], semconv::GRAPHQL_OPERATION_NAME).as_deref(),
        Some("Second")
    );
    for root in &roots[4..6] {
        assert_eq!(
            attr_str(root, semconv::GRAPHQL_OPERATION_TYPE).as_deref(),
            Some("query")
        );
        let doc = attr_str(root, semconv::GRAPHQL_DOCUMENT).expect("sanitized doc");
        assert!(
            doc.contains("First") && doc.contains("Second"),
            "wrong document: {doc}"
        );
        assert!(!doc.contains("\"s\""), "literal not redacted: {doc}");
    }
}

/// A span processor whose `on_start` attaches a context, as one that exports
/// or logs under telemetry suppression does.
#[derive(Debug)]
struct AttachingProcessor;

impl SpanProcessor for AttachingProcessor {
    fn on_start(&self, _span: &mut opentelemetry_sdk::trace::Span, _cx: &Context) {
        let _suppressed = Context::enter_telemetry_suppressed_scope();
    }

    fn on_end(&self, _span: SpanData) {}

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: std::time::Duration) -> OTelSdkResult {
        Ok(())
    }
}

/// Field spans were started inside `Context::map_current`, whose borrow made
/// any context attach in a sampler or `on_start` panic with "`RefCell` already
/// borrowed". Covers a custom resolver (`plain`) and a default field (`value`).
#[tokio::test]
async fn field_spans_start_outside_the_current_context_borrow() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(AttachingProcessor)
        .with_simple_exporter(exporter.clone())
        .build();
    let resp = panicking_server(&provider, None)
        .execute(Request::new("{ plain { value } }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let spans = exporter.get_finished_spans().unwrap();
    let execute = find_span(&spans, semconv::SPAN_EXECUTE);
    for name in ["Query.plain", "Plain.value"] {
        assert_eq!(
            find_span(&spans, name).parent_span_id,
            execute.span_context.span_id(),
            "{name}"
        );
    }
}
