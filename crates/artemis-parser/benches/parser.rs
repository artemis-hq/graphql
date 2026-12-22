#![allow(missing_docs)]

//! Criterion latency & throughput benchmarks for `artemis-parser`.
//!
//! Run with:
//! `cargo bench -p artemis-parser --bench parser`
//!
//! Record a named baseline before optimizing:
//! `cargo bench -p artemis-parser --bench parser -- --save-baseline milestone-2`

mod common;

use std::hint::black_box;

use artemis_bench::corpora::graphql;
use artemis_parser::{
    Lexer, ParseOptions, TokenKind, parse, parse_with_options, print_document,
    print_document_compact,
};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

fn lex_all_count(src: &str) -> usize {
    let mut lexer = Lexer::new(src);
    let mut count = 0usize;
    while let Ok(tok) = lexer.next_token() {
        if tok.kind == TokenKind::Eof {
            break;
        }
        count += 1;
    }
    count
}

fn bench_lex(c: &mut Criterion) {
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let described_sdl = common::described_sdl();
    let comment_heavy_sdl = common::comment_heavy_sdl();

    let workloads: [(&str, &str); 7] = [
        ("small_query", graphql::SMALL_QUERY),
        ("fragment_heavy_query", graphql::FRAGMENT_HEAVY_QUERY),
        ("introspection_query", graphql::INTROSPECTION_QUERY),
        ("medium_sdl", &medium_sdl),
        ("large_sdl", &large_sdl),
        ("described_sdl", &described_sdl),
        ("comment_heavy_sdl", &comment_heavy_sdl),
    ];

    let mut group = c.benchmark_group("lex");
    for (name, src) in workloads {
        group.throughput(Throughput::Bytes(src.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(name), src, |b, input| {
            b.iter(|| black_box(lex_all_count(black_box(input))));
        });
    }
    group.finish();
}

fn bench_parse_executable(c: &mut Criterion) {
    let error_heavy = common::error_heavy_document();

    let workloads: [(&str, &str); 5] = [
        ("small_query", graphql::SMALL_QUERY),
        ("fragment_heavy_query", graphql::FRAGMENT_HEAVY_QUERY),
        ("introspection_query", graphql::INTROSPECTION_QUERY),
        ("error_recovery", graphql::ERROR_RECOVERY_DOCUMENT),
        ("error_heavy", &error_heavy),
    ];

    let mut group = c.benchmark_group("parse_executable");
    for (name, src) in workloads {
        group.throughput(Throughput::Bytes(src.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(name), src, |b, input| {
            b.iter(|| black_box(parse(black_box(input))));
        });
    }
    group.finish();
}

fn bench_parse_sdl(c: &mut Criterion) {
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let described_sdl = common::described_sdl();
    let comment_heavy_sdl = common::comment_heavy_sdl();

    let workloads: [(&str, &str); 5] = [
        ("small_sdl", graphql::SMALL_SDL),
        ("medium_sdl", &medium_sdl),
        ("large_sdl", &large_sdl),
        ("described_sdl", &described_sdl),
        ("comment_heavy_sdl", &comment_heavy_sdl),
    ];

    let mut group = c.benchmark_group("parse_sdl");
    for (name, src) in workloads {
        group.throughput(Throughput::Bytes(src.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(name), src, |b, input| {
            b.iter(|| black_box(parse(black_box(input))));
        });
    }
    let limit_opts = ParseOptions {
        max_tokens: Some(100_000),
        max_comments: Some(10_000),
        max_nesting_depth: 64,
        ..ParseOptions::default()
    };
    group.throughput(Throughput::Bytes(large_sdl.len() as u64));
    group.bench_with_input(
        BenchmarkId::from_parameter("large_sdl_limits"),
        &large_sdl,
        |b, input| {
            b.iter(|| black_box(parse_with_options(black_box(input), limit_opts)));
        },
    );
    group.finish();
}

fn bench_print_and_roundtrip(c: &mut Criterion) {
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let described_sdl = common::described_sdl();

    let intro_doc = parse(graphql::INTROSPECTION_QUERY)
        .into_result()
        .expect("valid introspection query");
    let small_sdl_doc = parse(graphql::SMALL_SDL)
        .into_result()
        .expect("valid small SDL");
    let medium_sdl_doc = parse(&medium_sdl).into_result().expect("valid medium SDL");
    let large_sdl_doc = parse(&large_sdl).into_result().expect("valid large SDL");
    let described_sdl_doc = parse(&described_sdl)
        .into_result()
        .expect("valid described SDL");

    let mut group = c.benchmark_group("print");
    group.throughput(Throughput::Bytes(graphql::INTROSPECTION_QUERY.len() as u64));
    group.bench_function("pretty/introspection_query", |b| {
        b.iter(|| black_box(print_document(black_box(&intro_doc))));
    });
    group.bench_function("compact/introspection_query", |b| {
        b.iter(|| black_box(print_document_compact(black_box(&intro_doc))));
    });

    group.throughput(Throughput::Bytes(graphql::SMALL_SDL.len() as u64));
    group.bench_function("pretty/small_sdl", |b| {
        b.iter(|| black_box(print_document(black_box(&small_sdl_doc))));
    });

    group.throughput(Throughput::Bytes(medium_sdl.len() as u64));
    group.bench_function("pretty/medium_sdl", |b| {
        b.iter(|| black_box(print_document(black_box(&medium_sdl_doc))));
    });

    group.throughput(Throughput::Bytes(large_sdl.len() as u64));
    group.bench_function("pretty/large_sdl", |b| {
        b.iter(|| black_box(print_document(black_box(&large_sdl_doc))));
    });

    group.throughput(Throughput::Bytes(described_sdl.len() as u64));
    group.bench_function("pretty/described_sdl", |b| {
        b.iter(|| black_box(print_document(black_box(&described_sdl_doc))));
    });
    group.finish();

    let mut rt_group = c.benchmark_group("roundtrip");
    rt_group.throughput(Throughput::Bytes(medium_sdl.len() as u64));
    rt_group.bench_function("parse_print_parse/medium_sdl", |b| {
        b.iter(|| {
            let d1 = parse(black_box(&medium_sdl)).into_result().unwrap();
            let s = print_document(&d1);
            let d2 = parse(&s).into_result().unwrap();
            black_box(d2)
        });
    });
    rt_group.finish();
}

criterion_group!(
    benches,
    bench_lex,
    bench_parse_executable,
    bench_parse_sdl,
    bench_print_and_roundtrip,
);
criterion_main!(benches);
