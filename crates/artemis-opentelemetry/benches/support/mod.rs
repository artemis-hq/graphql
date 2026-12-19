//! Shared SDL, query, header, and server fixtures for `artemis-opentelemetry`
//! benchmarks (`tracing` and `allocs`).

#![allow(dead_code)]

use std::sync::Arc;

use artemis_opentelemetry::OpenTelemetryInstrumentation;
use artemis_server::{Error, FieldError, Server, Value};
use opentelemetry::trace::Tracer;

pub(crate) const SMALL_SDL: &str = r"
type Query { item(id: Int!): Item! fail: String }
type Item { id: Int! title: String! score: Int! active: Boolean! }
";
pub(crate) const SMALL_QUERY: &str = "query GetItem { item(id: 42) { id title score active } }";
pub(crate) const FAIL_QUERY: &str = "query FailQuery { fail }";

pub(crate) const LIST_100_SDL: &str = r"
type Query { items: [Item!]! }
type Item { id: Int! title: String! score: Int! active: Boolean! }
";
pub(crate) const LIST_100_QUERY: &str = "query ListItems { items { id title score active } }";

pub(crate) const LIST_100_RESOLVER_SDL: &str = r"
type Query { items: [Item!]! }
type Item { id: Int! title: String! score: Int! computed: Int! }
";
pub(crate) const LIST_100_RESOLVER_QUERY: &str =
    "query ListItems { items { id title score computed } }";

pub(crate) const LIST_1000_SDL: &str = r"
type Query { items: [Item!]! }
type Item { id: Int! title: String! score: Int! active: Boolean! category: String! rating: Int! }
";
pub(crate) const LIST_1000_QUERY: &str =
    "query ListItems1000 { items { id title score active category rating } }";

pub(crate) const MEDIUM_DOC: &str = r#"
query GetOrder($id: ID!, $limit: Int = 25, $filter: OrderFilter = { status: "OPEN", minTotal: 100.5 }) {
  order(id: $id, limit: $limit, filter: $filter, tags: ["vip", "rush"]) @include(if: true) {
    id
    total
    ...OrderMeta
    items(first: 10, secret: "tok_live_12345") {
      sku
      qty
      price
      ... on PhysicalItem { weight }
    }
  }
}
fragment OrderMeta on Order {
  createdAt
  customer(email: "user@example.com") { id name }
}
"#;

pub(crate) fn make_items_4(count: i64) -> Arc<Vec<Value>> {
    Arc::new(
        (0..count)
            .map(|i| {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::String(format!("Item {i}"))),
                    ("score", Value::Int(i * 10)),
                    ("active", Value::Boolean(i % 2 == 0)),
                ])
            })
            .collect(),
    )
}

pub(crate) fn make_items_6(count: i64) -> Arc<Vec<Value>> {
    Arc::new(
        (0..count)
            .map(|i| {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::String(format!("Item {i}"))),
                    ("score", Value::Int(i * 10)),
                    ("active", Value::Boolean(i % 2 == 0)),
                    ("category", Value::String(format!("cat-{}", i % 8))),
                    ("rating", Value::Int(i % 5)),
                ])
            })
            .collect(),
    )
}

pub(crate) fn build_small_server<T>(inst: Option<OpenTelemetryInstrumentation<T>>) -> Server
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    let item = Arc::new(Value::object([
        ("id", Value::Int(42)),
        ("title", Value::String("Item 42".to_owned())),
        ("score", Value::Int(420)),
        ("active", Value::Boolean(true)),
    ]));
    let mut b = Server::builder()
        .sdl(SMALL_SDL)
        .query("item", move |_| Ok((*item).clone()))
        .query("fail", |_| {
            Err::<Option<String>, _>(Error::public(
                FieldError::new("boom").with_extension("code", Value::from("EXPLODED")),
            ))
        });
    if let Some(inst) = inst {
        b = b.instrumentation(inst);
    }
    b.build().expect("valid small server")
}

pub(crate) fn build_list_100_server<T>(inst: Option<OpenTelemetryInstrumentation<T>>) -> Server
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    let items = make_items_4(100);
    let mut b = Server::builder()
        .sdl(LIST_100_SDL)
        .query("items", move |_| Ok((*items).clone()));
    if let Some(inst) = inst {
        b = b.instrumentation(inst);
    }
    b.build().expect("valid list_100 server")
}

pub(crate) fn build_list_100_resolver_server<T>(
    inst: Option<OpenTelemetryInstrumentation<T>>,
) -> Server
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    let items = make_items_4(100);
    let mut b = Server::builder()
        .sdl(LIST_100_RESOLVER_SDL)
        .query("items", move |_| Ok((*items).clone()))
        .resolver("Item", "computed", |ctx| {
            let score = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("score"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            Ok(score + 1)
        });
    if let Some(inst) = inst {
        b = b.instrumentation(inst);
    }
    b.build().expect("valid list_100_resolver server")
}

pub(crate) fn build_list_1000_server<T>(inst: Option<OpenTelemetryInstrumentation<T>>) -> Server
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    let items = make_items_6(1000);
    let mut b = Server::builder()
        .sdl(LIST_1000_SDL)
        .query("items", move |_| Ok((*items).clone()));
    if let Some(inst) = inst {
        b = b.instrumentation(inst);
    }
    b.build().expect("valid list_1000 server")
}

pub(crate) struct HeaderFixtures {
    pub(crate) valid: http::HeaderMap,
    pub(crate) valid_with_state: http::HeaderMap,
    pub(crate) invalid: http::HeaderMap,
    pub(crate) empty: http::HeaderMap,
}

pub(crate) fn header_fixtures() -> HeaderFixtures {
    let mut valid = http::HeaderMap::new();
    valid.insert(
        "traceparent",
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            .parse()
            .unwrap(),
    );
    let mut valid_with_state = valid.clone();
    valid_with_state.insert(
        "tracestate",
        "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7".parse().unwrap(),
    );
    let mut invalid = http::HeaderMap::new();
    invalid.insert(
        "traceparent",
        "00-not-a-valid-traceparent-01".parse().unwrap(),
    );
    HeaderFixtures {
        valid,
        valid_with_state,
        invalid,
        empty: http::HeaderMap::new(),
    }
}
