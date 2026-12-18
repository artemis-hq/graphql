//! PR #42 let `OverlappingFieldsCanBeMerged`'s zero-allocation shortcut
//! (`try_fast_distinct_fields`, ≤ 12 distinct response names) flatten
//! untyped inline fragments (`... @defer { … }`, `... @include(if: …) { … }`).
//! A typed inline fragment on the parent type (`... on T`) means the same
//! thing for every rule but always takes the general algorithm, so
//! validating both spellings must give the same errors (messages, in
//! order): overlapping-field conflicts and every other rule, including the
//! directives on the fragment itself (`@skip` / `@include` / `@defer`
//! arguments, unknown directives, duplicate labels).

use std::fmt::Write as _;

use artemis_core::{Schema, SchemaBuilder, validate};
use artemis_parser::parse;

fn schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            "type T { a: String b: String c: Int d: [String] t: T u: T n(x: Int): String }
             type Query { t: T a: String b: String c: Int }",
        )
        .incremental_delivery(true)
        .build()
        .unwrap()
}

fn messages(schema: &Schema, query: &str) -> Vec<String> {
    let doc = parse(query)
        .into_result()
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    validate(schema, &doc)
        .into_iter()
        .map(|e| e.message)
        .collect()
}

/// Rewrite every untyped inline fragment as `... on <parent>`: `parent`
/// tracks the enclosing type (`Query` at the root, `T` below fields).
fn typed(query: &str) -> String {
    let mut out = String::new();
    let mut stack: Vec<&str> = Vec::new();
    let bytes = query.as_bytes();
    let mut i = 0;
    let mut pending_field = false;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if query[i..].starts_with("...") {
            out.push_str("...");
            i += 3;
            let rest = query[i..].trim_start();
            if !rest.starts_with("on ") && !rest.starts_with(|ch: char| ch.is_ascii_alphabetic()) {
                let parent = stack.last().copied().unwrap_or("Query");
                let _ = write!(out, " on {parent}");
            }
            pending_field = false;
            continue;
        }
        match c {
            '{' => {
                let parent = if stack.is_empty() {
                    "Query"
                } else if pending_field {
                    "T"
                } else {
                    stack.last().copied().unwrap_or("Query")
                };
                stack.push(parent);
                pending_field = false;
            }
            '}' => {
                stack.pop();
            }
            c if c.is_ascii_alphabetic() => pending_field = true,
            _ => {}
        }
        out.push(c);
        i += 1;
    }
    out
}

#[test]
fn flattening_agrees_with_the_general_algorithm() {
    let schema = schema();
    let fields = |n: usize, prefix: &str| {
        (0..n)
            .map(|i| format!("{prefix}{i}: a"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut docs: Vec<String> = vec![
        // Conflicts across an untyped fragment boundary.
        "{ t { a ... { a: b } } }".into(),
        "{ t { a: c ... @defer { a } } }".into(),
        "{ t { x: a ... @include(if: true) { x: b } } }".into(),
        "{ t { ... { x: a } ... { x: b } } }".into(),
        "{ t { ... @defer { x: n(x: 1) } x: n(x: 2) } }".into(),
        "{ t { t { a } ... { t { a: b } } } }".into(),
        "{ t { t { a } ... @defer { u: t { a } } } }".into(),
        "{ t { d ... { d: a } } }".into(),
        // Distinct names (the shortcut applies) with directives to validate.
        "{ t { a ... @defer { b } } }".into(),
        "{ t { a ... @defer(label: 1) { b } } }".into(),
        "{ t { a ... @defer(if: \"no\") { b } } }".into(),
        "{ t { a ... @skip { b } } }".into(),
        "{ t { a ... @include(if: $v) { b } } }".into(),
        "query($v: Int) { t { a ... @include(if: $v) { b } } }".into(),
        "{ t { a ... @unknown { b } } }".into(),
        "{ t { a ... @defer(label: \"x\") { b } ... @defer(label: \"x\") { c } } }".into(),
        "{ t { a ... @defer @defer { b } } }".into(),
        "{ t { a ... @stream { b } } }".into(),
        "{ t { a ... { nope } } }".into(),
        "{ t { a ... { t } } }".into(),
        "{ t { a ... { b { c } } } }".into(),
        "{ ... @defer { t { a } } ... { b } }".into(),
        "{ t { ... { ... { ... @defer { a } } } b } }".into(),
        "{ t { ... { t { ... { x: a } x: b } } } }".into(),
    ];
    // Around the 12-name limit of the shortcut, split across fragments.
    for n in [5, 6, 11, 12, 13] {
        docs.push(format!(
            "{{ t {{ {} ... {{ {} }} }} }}",
            fields(n, "p"),
            fields(n, "q")
        ));
        docs.push(format!(
            "{{ t {{ {} ... @defer {{ {} p0: b }} }} }}",
            fields(n, "p"),
            fields(2, "q")
        ));
        docs.push(format!(
            "{{ t {{ {} ... {{ ... {{ {} }} }} }} }}",
            fields(n, "p"),
            fields(1, "z")
        ));
        docs.push(format!(
            "{{ t {{ ... {{ {} }} t {{ ... @defer {{ {} }} }} }} }}",
            fields(n, "p"),
            fields(n, "p")
        ));
    }
    for doc in docs {
        let typed_doc = typed(&doc);
        assert_ne!(doc, typed_doc, "no untyped fragment in {doc}");
        assert_eq!(
            messages(&schema, &doc),
            messages(&schema, &typed_doc),
            "\n{doc}\n{typed_doc}"
        );
    }
}
