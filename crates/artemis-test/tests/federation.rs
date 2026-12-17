//! Federation helpers: `_entities`, `_service { sdl }` and the subgraph SDL
//! assertion.

use std::panic::{AssertUnwindSafe, catch_unwind};

use artemis_server::{FederatedTracingOptions, FederatedTracingRequest, Server, Value};
use artemis_test::{EntityRepresentation, ExpectedError, Tester, block_on};

const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@shareable"])

# Products sold.
type Query { top: Product }

type Product @key(fields: "sku") @key(fields: "upc") {
  sku: ID!
  upc: String!
  name: String @shareable
}

type Warehouse @key(fields: "code", resolvable: false) { code: ID! }
"#;

fn tester() -> Tester {
    let server = Server::builder()
        .sdl(SDL)
        .query("top", |_| Ok(Value::Null))
        .entity("Product", |_ctx, rep| {
            let sku = rep.get("sku").and_then(Value::as_str).map(str::to_owned);
            let upc = rep.get("upc").and_then(Value::as_str).map(str::to_owned);
            Ok(match (sku, upc) {
                (Some(sku), _) if sku == "missing" => Value::Null,
                (Some(sku), _) => Value::object([
                    ("sku", Value::from(sku)),
                    ("upc", Value::from("0001")),
                    ("name", Value::from("Lunar Module")),
                ]),
                (None, Some(upc)) => Value::object([
                    ("sku", Value::from("apollo-1")),
                    ("upc", Value::from(upc)),
                    ("name", Value::from("Lunar Module")),
                ]),
                (None, None) => Value::Null,
            })
        })
        .build()
        .expect("valid subgraph");
    Tester::new(server)
}

fn panic_message(f: impl FnOnce()) -> String {
    let err = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a panic");
    err.downcast_ref::<String>()
        .cloned()
        .expect("a string panic payload")
}

#[test]
fn entities_by_representation() {
    let t = tester();
    let r = t
        .entities(
            [
                EntityRepresentation::new("Product").field("sku", "apollo-1"),
                EntityRepresentation::new("Product").field("sku", "missing"),
                EntityRepresentation::new("Product").field("upc", "0042"),
            ],
            "... on Product { sku upc name }",
        )
        .execute_blocking();
    r.assert_ok();
    assert_eq!(r.entities().len(), 3);
    assert_eq!(r.get::<String>("_entities.2.upc"), "0042");
    assert_eq!(r.get_value("_entities.1"), &Value::Null);

    // An unknown type is a per-representation error.
    t.entities(
        [EntityRepresentation::new("Nope").field("id", 1)],
        "__typename",
    )
    .execute_blocking()
    .assert_error(ExpectedError::any().path("_entities.0"));
}

#[test]
fn the_served_sdl_is_the_loaded_sdl() {
    let t = tester();
    let sdl = block_on(t.service_sdl());
    assert!(
        sdl.contains("type Product @key(fields: \"sku\") @key(fields: \"upc\")"),
        "{sdl}"
    );
    assert!(!sdl.contains("_entities"), "{sdl}");
    block_on(t.assert_subgraph_sdl(&[SDL]));
}

#[test]
fn a_different_sdl_is_reported_by_line() {
    let t = tester();
    let other = SDL.replace("name: String @shareable", "name: String");
    let message = panic_message(|| block_on(t.assert_subgraph_sdl(&[&other])));
    assert!(
        message.starts_with("`_service { sdl }` differs from the loaded SDL at line "),
        "{message}"
    );
    assert!(
        message.contains(
            "\n  expected: \"  name: String\"\n    served: \"  name: String @shareable\"\n"
        ),
        "{message}"
    );
    assert!(
        message.contains("(at crates/artemis-test/tests/federation.rs:"),
        "{message}"
    );
}

#[test]
fn a_plain_server_has_no_service() {
    let plain = Tester::new(
        Server::builder()
            .sdl("type Query { a: Int }")
            .query("a", |_| Ok(1))
            .build()
            .unwrap(),
    );
    let message = panic_message(|| {
        block_on(plain.service_sdl());
    });
    assert!(
        message
            .starts_with("`_service { sdl }` failed (at crates/artemis-test/tests/federation.rs:"),
        "{message}"
    );
    assert!(
        message.contains("Cannot query field \\\"_service\\\" on type \\\"Query\\\""),
        "{message}"
    );
}

#[test]
fn ftv1_trace_helper_decodes_response_extension() {
    let server = Server::builder()
        .sdl(SDL)
        .federated_tracing(FederatedTracingOptions::new())
        .query("top", |_| {
            Ok(Value::object([
                ("sku", Value::from("apollo-1")),
                ("upc", Value::from("0001")),
                ("name", Value::from("Lunar Module")),
            ]))
        })
        .entity("Product", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("valid subgraph");
    let t = Tester::new(server);

    // Without the tracing marker, `try_ftv1_trace` returns `Ok(None)`.
    let untraced = t.execute_blocking("{ top { sku } }");
    untraced.assert_ok();
    assert_eq!(untraced.try_ftv1_trace().unwrap(), None);

    // With `FederatedTracingRequest::Ftv1`, `ftv1_trace()` decodes the trace.
    let traced = t
        .query("{ featured: top { sku name } }")
        .data(FederatedTracingRequest::Ftv1)
        .execute_blocking();
    traced.assert_ok();
    let trace = traced.ftv1_trace();
    assert!(trace.start_time.is_some());
    assert!(trace.end_time.is_some());
    let featured = trace
        .root
        .as_ref()
        .and_then(|r| r.child_field("featured"))
        .expect("featured node");
    assert_eq!(featured.original_field_name, "top");
    assert_eq!(featured.parent_type, "Query");
    assert_eq!(featured.field_type, "Product");
    assert_eq!(
        featured.child_field("sku").map(|n| n.field_type.as_str()),
        Some("ID!")
    );
}
