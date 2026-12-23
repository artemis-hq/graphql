#![allow(missing_docs)]

//! Criterion latency benchmarks for `artemis-opentelemetry`.
//!
//! Measures end-to-end with-vs-without overhead across:
//! - Small query (1 resolver + 4 default fields)
//! - 100-item list (1 resolver + 400 default fields)
//! - 100-item list with per-item custom resolver (101 resolvers + 300 default fields)
//! - 1,000-item list with 6 fields (1 resolver + 6,000 default fields)
//!
//! For each workload, compares uninstrumented execution against
//! `FieldSpans::Off`, `FieldSpans::Resolvers`, and `FieldSpans::All` with both
//! a no-op tracer (isolating this crate's overhead) and the SDK in-memory
//! exporter (plus the SDK without exporter on `list_100`).
//!
//! Also micro-benchmarks per-request fixed work: `traceparent` header
//! extraction, W3C injection, `sanitize_document`, document recording, and
//! error events.

mod support;

use std::collections::HashMap;
use std::hint::black_box;

use artemis_opentelemetry::{
    DocumentRecording, FieldSpans, OpenTelemetryInstrumentation, ParentTraceContext,
    W3cTraceContextPropagator, sanitize_document,
};
use artemis_parser::parse;
use artemis_server::{Request, Server};
use criterion::{Criterion, criterion_group, criterion_main};
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TracerProvider;
use opentelemetry::trace::noop::NoopTracerProvider;
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider};

use support::{
    FAIL_QUERY, LIST_100_QUERY, LIST_100_RESOLVER_QUERY, LIST_1000_QUERY, MEDIUM_DOC, SMALL_QUERY,
    build_list_100_resolver_server, build_list_100_server, build_list_1000_server,
    build_small_server, header_fixtures,
};

#[allow(clippy::too_many_lines)]
fn bench_workload(
    c: &mut Criterion,
    rt: &tokio::runtime::Runtime,
    group_name: &str,
    query: &'static str,
    build_noop: fn(
        Option<OpenTelemetryInstrumentation<opentelemetry::trace::noop::NoopTracer>>,
    ) -> Server,
    build_sdk: fn(
        Option<OpenTelemetryInstrumentation<opentelemetry_sdk::trace::SdkTracer>>,
    ) -> Server,
) {
    let noop_provider = NoopTracerProvider::new();
    let sdk_provider = SdkTracerProvider::builder().build();
    let unsampled_provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOff)
        .build();
    let exporter = InMemorySpanExporter::default();
    let inmem_provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();

    let plain = build_noop(None);
    let noop_off = build_noop(Some(
        OpenTelemetryInstrumentation::new(noop_provider.tracer("bench"))
            .field_spans(FieldSpans::Off),
    ));
    let noop_all = build_noop(Some(
        OpenTelemetryInstrumentation::new(noop_provider.tracer("bench"))
            .field_spans(FieldSpans::All),
    ));

    let sdk_off = build_sdk(Some(
        OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
            .field_spans(FieldSpans::Off),
    ));
    let sdk_resolvers = build_sdk(Some(
        OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
            .field_spans(FieldSpans::Resolvers),
    ));
    let sdk_all = build_sdk(Some(
        OpenTelemetryInstrumentation::new(sdk_provider.tracer("bench"))
            .field_spans(FieldSpans::All),
    ));

    let inmem_off = build_sdk(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .field_spans(FieldSpans::Off),
    ));
    let inmem_resolvers = build_sdk(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .field_spans(FieldSpans::Resolvers),
    ));
    let inmem_all = build_sdk(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .field_spans(FieldSpans::All),
    ));
    let unsampled_off = build_sdk(Some(
        OpenTelemetryInstrumentation::new(unsampled_provider.tracer("bench"))
            .field_spans(FieldSpans::Off),
    ));
    let unsampled_resolvers = build_sdk(Some(
        OpenTelemetryInstrumentation::new(unsampled_provider.tracer("bench"))
            .field_spans(FieldSpans::Resolvers),
    ));
    let unsampled_all = build_sdk(Some(
        OpenTelemetryInstrumentation::new(unsampled_provider.tracer("bench"))
            .field_spans(FieldSpans::All),
    ));

    let mut group = c.benchmark_group(group_name);
    group.bench_function("uninstrumented", |b| {
        b.iter(|| rt.block_on(async { black_box(plain.execute(Request::new(query)).await) }));
    });
    group.bench_function("noop/off", |b| {
        b.iter(|| rt.block_on(async { black_box(noop_off.execute(Request::new(query)).await) }));
    });
    group.bench_function("noop/all", |b| {
        b.iter(|| rt.block_on(async { black_box(noop_all.execute(Request::new(query)).await) }));
    });
    group.bench_function("sdk/off", |b| {
        b.iter(|| rt.block_on(async { black_box(sdk_off.execute(Request::new(query)).await) }));
    });
    group.bench_function("sdk/resolvers", |b| {
        b.iter(|| {
            rt.block_on(async { black_box(sdk_resolvers.execute(Request::new(query)).await) })
        });
    });
    group.bench_function("sdk/all", |b| {
        b.iter(|| rt.block_on(async { black_box(sdk_all.execute(Request::new(query)).await) }));
    });
    group.bench_function("inmem/off", |b| {
        b.iter(|| {
            let resp = rt.block_on(async { inmem_off.execute(Request::new(query)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.bench_function("inmem/resolvers", |b| {
        b.iter(|| {
            let resp = rt.block_on(async { inmem_resolvers.execute(Request::new(query)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.bench_function("inmem/all", |b| {
        b.iter(|| {
            let resp = rt.block_on(async { inmem_all.execute(Request::new(query)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.bench_function("unsampled/off", |b| {
        b.iter(|| {
            rt.block_on(async { black_box(unsampled_off.execute(Request::new(query)).await) })
        });
    });
    group.bench_function("unsampled/resolvers", |b| {
        b.iter(|| {
            rt.block_on(async { black_box(unsampled_resolvers.execute(Request::new(query)).await) })
        });
    });
    group.bench_function("unsampled/all", |b| {
        b.iter(|| {
            rt.block_on(async { black_box(unsampled_all.execute(Request::new(query)).await) })
        });
    });
    group.finish();
}

fn bench_fixed(c: &mut Criterion, rt: &tokio::runtime::Runtime) {
    let headers = header_fixtures();
    let parent_cx = ParentTraceContext::from_headers(&headers.valid)
        .unwrap()
        .into_inner();
    let small_doc = parse(SMALL_QUERY).into_result().unwrap();
    let medium_doc = parse(MEDIUM_DOC).into_result().unwrap();

    let exporter = InMemorySpanExporter::default();
    let inmem_provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let doc_sanitized = build_small_server(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .document_recording(DocumentRecording::Sanitized),
    ));
    let doc_raw_opname = build_small_server(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .document_recording(DocumentRecording::Raw)
            .include_operation_name_in_span_name(true),
    ));
    let err_resolvers = build_small_server(Some(
        OpenTelemetryInstrumentation::new(inmem_provider.tracer("bench"))
            .field_spans(FieldSpans::Resolvers),
    ));

    let mut group = c.benchmark_group("otel/fixed");
    group.bench_function("traceparent_valid", |b| {
        b.iter(|| black_box(ParentTraceContext::from_headers(black_box(&headers.valid))));
    });
    group.bench_function("traceparent_with_state", |b| {
        b.iter(|| {
            black_box(ParentTraceContext::from_headers(black_box(
                &headers.valid_with_state,
            )))
        });
    });
    group.bench_function("traceparent_missing", |b| {
        b.iter(|| black_box(ParentTraceContext::from_headers(black_box(&headers.empty))));
    });
    group.bench_function("traceparent_invalid", |b| {
        b.iter(|| {
            black_box(ParentTraceContext::from_headers(black_box(
                &headers.invalid,
            )))
        });
    });
    group.bench_function("w3c_inject_context", |b| {
        let mut carrier = HashMap::<String, String>::with_capacity(2);
        b.iter(|| {
            carrier.clear();
            W3cTraceContextPropagator::new().inject_context(black_box(&parent_cx), &mut carrier);
            black_box(&carrier);
        });
    });
    group.bench_function("sanitize_small", |b| {
        b.iter(|| black_box(sanitize_document(black_box(&small_doc))));
    });
    group.bench_function("sanitize_medium", |b| {
        b.iter(|| black_box(sanitize_document(black_box(&medium_doc))));
    });
    group.bench_function("small_inmem_doc_sanitized", |b| {
        b.iter(|| {
            let resp =
                rt.block_on(async { doc_sanitized.execute(Request::new(SMALL_QUERY)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.bench_function("small_inmem_doc_raw_opname", |b| {
        b.iter(|| {
            let resp =
                rt.block_on(async { doc_raw_opname.execute(Request::new(SMALL_QUERY)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.bench_function("error_inmem_resolvers", |b| {
        b.iter(|| {
            let resp = rt.block_on(async { err_resolvers.execute(Request::new(FAIL_QUERY)).await });
            exporter.reset();
            black_box(resp)
        });
    });
    group.finish();
}

fn bench_otel(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    bench_workload(
        c,
        &rt,
        "otel/small",
        SMALL_QUERY,
        build_small_server,
        build_small_server,
    );
    bench_workload(
        c,
        &rt,
        "otel/list_100",
        LIST_100_QUERY,
        build_list_100_server,
        build_list_100_server,
    );
    bench_workload(
        c,
        &rt,
        "otel/list_100_resolvers",
        LIST_100_RESOLVER_QUERY,
        build_list_100_resolver_server,
        build_list_100_resolver_server,
    );
    bench_workload(
        c,
        &rt,
        "otel/list_1000",
        LIST_1000_QUERY,
        build_list_1000_server,
        build_list_1000_server,
    );
    bench_fixed(c, &rt);
}

criterion_group!(benches, bench_otel);
criterion_main!(benches);
