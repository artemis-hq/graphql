//! Snapshot tests: the generated code for the edge-case, split-layout,
//! federation, runtime-benchmark and behaviour fixtures, checked in under
//! `tests/snapshots/`.
//!
//! `tests/suite/snapshots_compile.rs` compiles (and, under `cargo clippy
//! --all-targets`, lints) every snapshot. After an intended change to the
//! output, regenerate them with
//!
//! ```text
//! ARTEMIS_UPDATE_SNAPSHOTS=1 cargo test -p artemis-codegenerator --test suite snapshots
//! ```
//!
//! and review the diff.

use std::path::{Path, PathBuf};

use artemis_codegenerator::{Config, Generator, Layout, ScalarType};

fn fixture(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Every snapshot, by file name: the generator that produces it. All are
/// rendered as module files (`#[path] mod x;` in the compile test), and
/// SDL is given as strings so the embedded SDL does not depend on where
/// the repository is checked out.
#[allow(clippy::too_many_lines)] // a table of cases
fn cases() -> Vec<(&'static str, Generator)> {
    vec![
        (
            "edge_cases",
            Generator::new()
                .schema_str("edge_cases.graphql", fixture("edge_cases.graphql"))
                .config(
                    Config::new()
                        .resolver("Person.friends")
                        .resolver_async("Tree.children")
                        .type_attribute("Keywords", "#[non_exhaustive]"),
                ),
        ),
        (
            "split",
            Generator::new()
                .schema_str("split.graphql", fixture("split.graphql"))
                .config(
                    Config::new()
                        .layout(Layout::Split)
                        .scalar("Timestamp", ScalarType::new("String")),
                ),
        ),
        (
            "federation",
            Generator::new()
                .schema_str("federation.graphql", fixture("federation.graphql"))
                .config(Config::new().entity_async("Book")),
        ),
        (
            // The fewest items: imports only what is used.
            "minimal",
            Generator::new().schema_str("minimal.graphql", "type Query { hello: String }\n"),
        ),
        (
            // An entity with a key and nothing else.
            "key_only",
            Generator::new().schema_str(
                "key_only.graphql",
                "type Query { t: T }\ntype T @key(fields: \"id\") { id: ID! }\n",
            ),
        ),
        (
            // The generated side of the runtime benches
            // (`benches/support/mod.rs`).
            "bench_runtime",
            Generator::new()
                .schema_str("bench_runtime.graphql", fixture("bench_runtime.graphql"))
                .config(
                    Config::new()
                        .resolver("Product.label")
                        .resolver_async("Product.author")
                        .resolver("Listing.summary")
                        .resolver("Listing.badge")
                        .resolver_async("Listing.author")
                        .resolver_async("Query.product")
                        .list_stream("Query.productStream")
                        .list_stream_async("Product.related")
                        .entity_async("Product")
                        .extra_field("Product", "authorId", "String")
                        .extra_field("Listing", "authorId", "String"),
                ),
        ),
        (
            // Custom conversions with failing keys and input defaults
            // (`tests/suite/behaviour.rs`).
            "conversion_errors",
            Generator::new()
                .schema_str(
                    "conversion_errors.graphql",
                    fixture("conversion_errors.graphql"),
                )
                .config(Config::new().scalar("Code", ScalarType::new("crate::behaviour::Code"))),
        ),
        (
            "behaviour",
            Generator::new()
                .schema_str("behaviour.graphql", fixture("behaviour.graphql"))
                .config(behaviour_config()),
        ),
    ]
}

/// The configuration `tests/suite/behaviour.rs` runs with (shared through the
/// snapshot it compiles).
fn behaviour_config() -> Config {
    Config::new()
        .scalar(
            "Json",
            ScalarType::new("artemis_server::Value").coercion(
                "artemis_server::FromValue::from_value",
                "artemis_server::FromValue::from_value",
            ),
        )
        .resolver_async("Query.nodes")
        .resolver("Person.friend")
        .property("Person.greeting")
        .rename_type("Echo", "EchoOutput")
        .subscription_event("Subscription.greetings", "Person")
        .subscription_event_async("Subscription.names", "Person")
        .list_stream("Query.numbers")
        .list_stream_async("Query.people")
        .list_stream_async("Person.posts")
        .enum_derives([
            "Debug",
            "Clone",
            "Copy",
            "PartialEq",
            "Eq",
            "Hash",
            "PartialOrd",
            "Ord",
        ])
}

fn snapshot_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/snapshots")
        .join(format!("{name}.rs"))
}

/// Strip the crate version number from the `@generated` header line so
/// bumping the crate version does not break snapshot comparisons while still
/// verifying the header text and every byte of generated code.
fn strip_generated_version(code: &str) -> (&str, &str) {
    const PREFIX: &str = "// @generated by artemis-codegenerator ";
    const SUFFIX: &str = ". Do not edit:";
    if let Some(rest) = code.strip_prefix(PREFIX)
        && let Some(idx) = rest.find(SUFFIX)
    {
        return (PREFIX, &rest[idx..]);
    }
    ("", code)
}

#[test]
fn snapshots_match() {
    let update = std::env::var_os("ARTEMIS_UPDATE_SNAPSHOTS").is_some();
    let mut stale = Vec::new();
    for (name, generator) in cases() {
        let code = generator
            .module_file()
            .render()
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let path = snapshot_path(name);
        let existing = std::fs::read_to_string(&path).ok();
        if existing
            .as_deref()
            .is_some_and(|e| strip_generated_version(e) == strip_generated_version(&code))
        {
            continue;
        }
        if update {
            std::fs::write(&path, &code).unwrap();
        } else {
            stale.push(name);
        }
    }
    assert!(
        stale.is_empty(),
        "snapshots differ from the generated code: {stale:?}\n\
         re-run with ARTEMIS_UPDATE_SNAPSHOTS=1 and review the diff"
    );
}

#[test]
fn output_is_deterministic() {
    for (name, generator) in cases()
        .into_iter()
        .filter(|(name, _)| matches!(*name, "edge_cases" | "split"))
    {
        assert_eq!(
            generator.render().unwrap(),
            generator.render().unwrap(),
            "{name}"
        );
    }
}
