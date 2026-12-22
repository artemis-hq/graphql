#![allow(missing_docs)]

//! Deterministic allocation-counting harness for `artemis-opentelemetry`.
//!
//! Covers small queries, 100-item lists, 100-item lists with per-item custom
//! resolvers, 1,000-item lists (6 fields/item = 6,001 fields), and per-request
//! fixed work (header propagation, document recording/sanitization, errors)
//! across uninstrumented, no-op tracer, SDK (no exporter), and SDK in-memory
//! exporter configurations.

mod support;

use std::collections::HashMap;
use std::hint::black_box;

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_opentelemetry::{
    DocumentRecording, FieldSpans, OpenTelemetryInstrumentation, OpenTelemetryOptions,
    ParentTraceContext, W3cTraceContextPropagator, sanitize_document,
};
use artemis_parser::parse;
use artemis_server::{Request, Server};
use opentelemetry::KeyValue;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::noop::NoopTracerProvider;
use opentelemetry::trace::{Tracer, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider};

use support::{
    FAIL_QUERY, LIST_100_QUERY, LIST_100_RESOLVER_QUERY, LIST_1000_QUERY, MEDIUM_DOC, SMALL_QUERY,
    build_list_100_resolver_server, build_list_100_server, build_list_1000_server,
    build_small_server, header_fixtures,
};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

struct Case {
    name: String,
    ops: u64,
    query: &'static str,
    parent: Option<ParentTraceContext>,
    expect_ok: bool,
    server: Server,
    resets_exporter: bool,
}

#[allow(clippy::too_many_arguments)]
fn push_provider_matrix<P>(
    cases: &mut Vec<Case>,
    workload: &str,
    ops: u64,
    query: &'static str,
    build: fn(Option<OpenTelemetryInstrumentation<P::Tracer>>) -> Server,
    provider_label: &str,
    provider: &P,
    resets_exporter: bool,
) where
    P: TracerProvider,
    P::Tracer: Send + Sync + 'static,
    <P::Tracer as Tracer>::Span: Send + Sync + 'static,
{
    for (mode_label, mode) in [
        ("Off", FieldSpans::Off),
        ("Resolvers", FieldSpans::Resolvers),
        ("All", FieldSpans::All),
    ] {
        cases.push(Case {
            name: format!("{workload} {provider_label} ({mode_label})"),
            ops,
            query,
            parent: None,
            expect_ok: true,
            server: build(Some(
                OpenTelemetryInstrumentation::new(provider.tracer("bench")).field_spans(mode),
            )),
            resets_exporter,
        });
    }
}

#[allow(clippy::too_many_lines)]
fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let noop_provider = NoopTracerProvider::new();
    let sdk_provider = SdkTracerProvider::builder().build();
    let unsampled_provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .build();
    let exporter = InMemorySpanExporter::default();
    let exporting_provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let headers = header_fixtures();
    let valid_parent = ParentTraceContext::from_headers(&headers.valid).unwrap();

    let mut cases: Vec<Case> = Vec::new();

    // Small query (5 fields: 1 resolver + 4 default)
    cases.push(Case {
        name: "small uninstrumented".to_owned(),
        ops: 5,
        query: SMALL_QUERY,
        parent: None,
        expect_ok: true,
        server: build_small_server::<opentelemetry::trace::noop::NoopTracer>(None),
        resets_exporter: false,
    });
    push_provider_matrix(
        &mut cases,
        "small",
        5,
        SMALL_QUERY,
        build_small_server,
        "noop",
        &noop_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "small",
        5,
        SMALL_QUERY,
        build_small_server,
        "sdk",
        &sdk_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "small",
        5,
        SMALL_QUERY,
        build_small_server,
        "inmem",
        &exporting_provider,
        true,
    );
    push_provider_matrix(
        &mut cases,
        "small",
        5,
        SMALL_QUERY,
        build_small_server,
        "unsampled",
        &unsampled_provider,
        false,
    );

    // Verify MaxDepth(0) matches Off
    cases.push(Case {
        name: "small sdk (MaxDepth(0))".to_owned(),
        ops: 5,
        query: SMALL_QUERY,
        parent: None,
        expect_ok: true,
        server: build_small_server(Some(
            OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
                .field_spans(FieldSpans::MaxDepth(0)),
        )),
        resets_exporter: false,
    });

    // Document recording & span name options & custom hooks & error events
    cases.push(Case {
        name: "small sdk (Doc::Sanitized)".to_owned(),
        ops: 5,
        query: SMALL_QUERY,
        parent: None,
        expect_ok: true,
        server: build_small_server(Some(
            OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
                .document_recording(DocumentRecording::Sanitized),
        )),
        resets_exporter: false,
    });
    cases.push(Case {
        name: "small sdk (Doc::Raw + OpName)".to_owned(),
        ops: 5,
        query: SMALL_QUERY,
        parent: None,
        expect_ok: true,
        server: build_small_server(Some(
            OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
                .document_recording(DocumentRecording::Raw)
                .include_operation_name_in_span_name(true),
        )),
        resets_exporter: false,
    });
    cases.push(Case {
        name: "small sdk (CustomHooks All)".to_owned(),
        ops: 5,
        query: SMALL_QUERY,
        parent: None,
        expect_ok: true,
        server: build_small_server(Some(OpenTelemetryInstrumentation::with_options(
            sdk_provider.tracer("bench"),
            OpenTelemetryOptions::new()
                .field_spans(FieldSpans::All)
                .request_attributes(|_ctx, attrs| {
                    attrs.push(KeyValue::new("tenant.id", "acme"));
                })
                .response_attributes(|_ctx, _resp, attrs| {
                    attrs.push(KeyValue::new("response.ok", true));
                })
                .field_attributes(|candidate, _data, attrs| {
                    attrs.push(KeyValue::new(
                        "custom.has_resolver",
                        candidate.has_custom_resolver,
                    ));
                }),
        ))),
        resets_exporter: false,
    });
    cases.push(Case {
        name: "error inmem (Resolvers)".to_owned(),
        ops: 1,
        query: FAIL_QUERY,
        parent: None,
        expect_ok: false,
        server: build_small_server(Some(
            OpenTelemetryInstrumentation::new(exporting_provider.tracer("bench"))
                .field_spans(FieldSpans::Resolvers),
        )),
        resets_exporter: true,
    });

    // list_100 (401 fields: 1 resolver + 400 default)
    cases.push(Case {
        name: "list_100 uninstrumented".to_owned(),
        ops: 401,
        query: LIST_100_QUERY,
        parent: None,
        expect_ok: true,
        server: build_list_100_server::<opentelemetry::trace::noop::NoopTracer>(None),
        resets_exporter: false,
    });
    push_provider_matrix(
        &mut cases,
        "list_100",
        401,
        LIST_100_QUERY,
        build_list_100_server,
        "noop",
        &noop_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "list_100",
        401,
        LIST_100_QUERY,
        build_list_100_server,
        "sdk",
        &sdk_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "list_100",
        401,
        LIST_100_QUERY,
        build_list_100_server,
        "inmem",
        &exporting_provider,
        true,
    );
    push_provider_matrix(
        &mut cases,
        "list_100",
        401,
        LIST_100_QUERY,
        build_list_100_server,
        "unsampled",
        &unsampled_provider,
        false,
    );

    // list_100_resolvers (401 fields: 101 resolvers + 300 default)
    cases.push(Case {
        name: "list_100_res uninstrumented".to_owned(),
        ops: 401,
        query: LIST_100_RESOLVER_QUERY,
        parent: None,
        expect_ok: true,
        server: build_list_100_resolver_server::<opentelemetry::trace::noop::NoopTracer>(None),
        resets_exporter: false,
    });
    push_provider_matrix(
        &mut cases,
        "list_100_res",
        401,
        LIST_100_RESOLVER_QUERY,
        build_list_100_resolver_server,
        "inmem",
        &exporting_provider,
        true,
    );
    push_provider_matrix(
        &mut cases,
        "list_100_res",
        401,
        LIST_100_RESOLVER_QUERY,
        build_list_100_resolver_server,
        "unsampled",
        &unsampled_provider,
        false,
    );

    // list_1000 (6,001 fields: 1 resolver + 6,000 default)
    cases.push(Case {
        name: "list_1000 uninstrumented".to_owned(),
        ops: 6001,
        query: LIST_1000_QUERY,
        parent: None,
        expect_ok: true,
        server: build_list_1000_server::<opentelemetry::trace::noop::NoopTracer>(None),
        resets_exporter: false,
    });
    push_provider_matrix(
        &mut cases,
        "list_1000",
        6001,
        LIST_1000_QUERY,
        build_list_1000_server,
        "noop",
        &noop_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "list_1000",
        6001,
        LIST_1000_QUERY,
        build_list_1000_server,
        "sdk",
        &sdk_provider,
        false,
    );
    push_provider_matrix(
        &mut cases,
        "list_1000",
        6001,
        LIST_1000_QUERY,
        build_list_1000_server,
        "inmem",
        &exporting_provider,
        true,
    );
    push_provider_matrix(
        &mut cases,
        "list_1000",
        6001,
        LIST_1000_QUERY,
        build_list_1000_server,
        "unsampled",
        &unsampled_provider,
        false,
    );
    cases.push(Case {
        name: "list_1000 noop+parent (All)".to_owned(),
        ops: 6001,
        query: LIST_1000_QUERY,
        parent: Some(valid_parent),
        expect_ok: true,
        server: build_list_1000_server(Some(
            OpenTelemetryInstrumentation::new(noop_provider.tracer("bench"))
                .field_spans(FieldSpans::All),
        )),
        resets_exporter: false,
    });

    let mut rows = Vec::new();
    for case in &cases {
        let make_req = || {
            let req = Request::new(case.query);
            if let Some(parent) = &case.parent {
                req.data(parent.clone())
            } else {
                req
            }
        };
        for _ in 0..3 {
            let _ = rt.block_on(case.server.execute(make_req()));
            if case.resets_exporter {
                exporter.reset();
            }
        }
        let (resp, report) = measure_allocs(|| {
            rt.block_on(async { black_box(case.server.execute(make_req()).await) })
        });
        assert_eq!(resp.is_ok(), case.expect_ok, "case {}", case.name);
        if case.resets_exporter {
            exporter.reset();
        }
        rows.push((case.name.as_str(), case.ops, report));
    }

    // Micro-benchmarks for per-request fixed work
    let small_doc = parse(SMALL_QUERY).into_result().unwrap();
    let medium_doc = parse(MEDIUM_DOC).into_result().unwrap();

    // Warm up global propagator/TLS
    let _ = ParentTraceContext::from_headers(&headers.valid);
    let parent_cx = ParentTraceContext::from_headers(&headers.valid)
        .unwrap()
        .into_inner();
    let mut inject_carrier = HashMap::<String, String>::with_capacity(2);
    W3cTraceContextPropagator::new().inject_context(&parent_cx, &mut inject_carrier);
    inject_carrier.clear();

    let (_, r_tp_valid) =
        measure_allocs(|| black_box(ParentTraceContext::from_headers(black_box(&headers.valid))));
    let (_, r_tp_state) = measure_allocs(|| {
        black_box(ParentTraceContext::from_headers(black_box(
            &headers.valid_with_state,
        )))
    });
    let (_, r_tp_empty) =
        measure_allocs(|| black_box(ParentTraceContext::from_headers(black_box(&headers.empty))));
    let (_, r_inject) = measure_allocs(|| {
        let mut carrier = HashMap::<String, String>::with_capacity(2);
        W3cTraceContextPropagator::new().inject_context(black_box(&parent_cx), &mut carrier);
        black_box(carrier)
    });
    let (_, r_san_small) = measure_allocs(|| black_box(sanitize_document(black_box(&small_doc))));
    let (_, r_san_medium) = measure_allocs(|| black_box(sanitize_document(black_box(&medium_doc))));

    rows.push(("fixed traceparent valid", 1, r_tp_valid));
    rows.push(("fixed traceparent+tracestate", 1, r_tp_state));
    rows.push(("fixed traceparent missing", 1, r_tp_empty));
    rows.push(("fixed w3c inject_context", 1, r_inject));
    rows.push(("fixed sanitize_document small", 1, r_san_small));
    rows.push(("fixed sanitize_document medium", 1, r_san_medium));

    println!("\n=== artemis-opentelemetry deterministic allocation report ===");
    print_alloc_table(&rows);
}
