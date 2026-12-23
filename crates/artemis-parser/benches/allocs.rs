//! Deterministic allocation-counting harness for `artemis-parser`.
//!
//! Run with:
//! `cargo bench -p artemis-parser --bench allocs`

mod common;

use std::hint::black_box;

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_bench::corpora::graphql;
use artemis_parser::{
    Lexer, ParseOptions, TokenKind, parse, parse_with_options, print_document,
    print_document_compact,
};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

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

fn main() {
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let described_sdl = common::described_sdl();
    let comment_heavy_sdl = common::comment_heavy_sdl();
    let error_heavy = common::error_heavy_document();

    let intro_doc = parse(graphql::INTROSPECTION_QUERY)
        .into_result()
        .expect("valid introspection query");
    let medium_doc = parse(&medium_sdl).into_result().expect("valid medium SDL");
    let large_doc = parse(&large_sdl).into_result().expect("valid large SDL");
    let described_doc = parse(&described_sdl)
        .into_result()
        .expect("valid described SDL");

    let mut rows = Vec::new();

    let (_, r) = measure_allocs(|| black_box(lex_all_count(black_box(&large_sdl))));
    rows.push(("lex large_sdl (1 doc)", 1, r));

    let (_, r) = measure_allocs(|| black_box(lex_all_count(black_box(&described_sdl))));
    rows.push(("lex described_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(lex_all_count(black_box(&comment_heavy_sdl))));
    rows.push(("lex comment_heavy_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(graphql::SMALL_QUERY))));
    rows.push(("parse small_query", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(graphql::FRAGMENT_HEAVY_QUERY))));
    rows.push(("parse fragment_heavy_query", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(graphql::INTROSPECTION_QUERY))));
    rows.push(("parse introspection_query", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(graphql::ERROR_RECOVERY_DOCUMENT))));
    rows.push(("parse error_recovery", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(&error_heavy))));
    rows.push(("parse error_heavy", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(graphql::SMALL_SDL))));
    rows.push(("parse small_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(&medium_sdl))));
    rows.push(("parse medium_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(&large_sdl))));
    rows.push(("parse large_sdl", 1, r));

    let limit_opts = ParseOptions {
        max_tokens: Some(100_000),
        max_comments: Some(10_000),
        max_nesting_depth: 64,
        ..ParseOptions::default()
    };
    let (_, r) =
        measure_allocs(|| black_box(parse_with_options(black_box(&large_sdl), limit_opts)));
    rows.push(("parse large_sdl (limits)", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(&described_sdl))));
    rows.push(("parse described_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(parse(black_box(&comment_heavy_sdl))));
    rows.push(("parse comment_heavy_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(print_document(black_box(&intro_doc))));
    rows.push(("print pretty introspection", 1, r));

    let (_, r) = measure_allocs(|| black_box(print_document_compact(black_box(&intro_doc))));
    rows.push(("print compact introspection", 1, r));

    let (_, r) = measure_allocs(|| black_box(print_document(black_box(&medium_doc))));
    rows.push(("print pretty medium_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(print_document(black_box(&large_doc))));
    rows.push(("print pretty large_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(print_document(black_box(&described_doc))));
    rows.push(("print pretty described_sdl", 1, r));

    println!("\n=== artemis-parser deterministic allocation report ===");
    println!(
        "Corpus sizes: small_query={}B, fragment_heavy={}B, introspection={}B, small_sdl={}B, medium_sdl={}B, large_sdl={}B",
        graphql::SMALL_QUERY.len(),
        graphql::FRAGMENT_HEAVY_QUERY.len(),
        graphql::INTROSPECTION_QUERY.len(),
        graphql::SMALL_SDL.len(),
        medium_sdl.len(),
        large_sdl.len(),
    );
    print_alloc_table(&rows);
}
