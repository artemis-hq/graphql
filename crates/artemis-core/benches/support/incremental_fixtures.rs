//! Shared schema, value, and query fixtures for `incremental` and
//! `incremental_allocs` benchmarks.

use std::hint::black_box;
use std::sync::Arc;

use artemis_core::incremental::item_stream;
use artemis_core::{
    ExecutionRequest, FieldError, Schema, SchemaBuilder, Value, execute_incremental, subscription,
};
use artemis_dataloader::{DataLoader, LoaderRegistry};

use super::core_fixtures::{FastBatchLoader, RegistryDispatcher};

pub(crate) const SDL: &str = r"
type Item { id: ID! name: String! }
type DlItem { id: Int! label: String! }
type Nested { value: String! next: Nested }
type Bag { f0: String! f1: String! f2: String! f3: String! f4: String! f5: String! f6: String! f7: String! }
type Query {
  hello: String!
  items: [Item!]!
  asyncItems(n: Int!): [Item!]!
  dlItems: [DlItem!]!
  asyncDlItems(n: Int!): [DlItem!]!
  nested: Nested
  bag: Bag!
}
";

pub(crate) const PLAIN_QUERY: &str = "{ hello items { id name } }";
pub(crate) const IF_FALSE_QUERY: &str =
    "{ hello ... @defer(if: false) { items @stream(if: false) { id name } } }";
pub(crate) const DEFERRED_QUERY: &str = "{ hello ... @defer { items { id name } } }";

pub(crate) const SIBLINGS_PLAIN: &str = "{ bag { f0 f1 f2 f3 f4 f5 f6 f7 } }";
pub(crate) const SIBLINGS_DEFER: &str = "{ bag { \
    ... @defer(label: \"d0\") { f0 } \
    ... @defer(label: \"d1\") { f1 } \
    ... @defer(label: \"d2\") { f2 } \
    ... @defer(label: \"d3\") { f3 } \
    ... @defer(label: \"d4\") { f4 } \
    ... @defer(label: \"d5\") { f5 } \
    ... @defer(label: \"d6\") { f6 } \
    ... @defer(label: \"d7\") { f7 } \
} }";
pub(crate) const SHARED_DEDUP: &str = "{ bag { \
    f0 \
    ... @defer(label: \"a\") { f0 f1 f2 f3 } \
    ... @defer(label: \"b\") { f2 f3 f4 f5 } \
    ... @defer(label: \"c\") { f4 f5 f6 f7 } \
} }";

pub(crate) fn item(i: usize) -> Value {
    Value::object([
        ("id", Value::String(i.to_string())),
        ("name", Value::String(format!("item {i}"))),
    ])
}

pub(crate) fn dl_item(i: usize) -> Value {
    Value::object([("id", Value::Int(i64::try_from(i).unwrap_or(0)))])
}

pub(crate) fn bag_value() -> Value {
    Value::object([
        ("f0", Value::from("v0")),
        ("f1", Value::from("v1")),
        ("f2", Value::from("v2")),
        ("f3", Value::from("v3")),
        ("f4", Value::from("v4")),
        ("f5", Value::from("v5")),
        ("f6", Value::from("v6")),
        ("f7", Value::from("v7")),
    ])
}

pub(crate) fn nested(depth: usize) -> Value {
    let mut value = Value::Null;
    for d in (0..depth).rev() {
        value = Value::object([("value", Value::String(format!("v{d}"))), ("next", value)]);
    }
    value
}

pub(crate) fn nested_defer_query(depth: usize) -> String {
    let mut selection = String::from("value");
    for _ in 1..depth {
        selection = format!("value ... @defer {{ next {{ {selection} }} }}");
    }
    format!("{{ hello ... @defer {{ nested {{ {selection} }} }} }}")
}

pub(crate) fn root(items: usize, depth: usize) -> Value {
    Value::object([
        ("hello", Value::from("world")),
        ("items", Value::List((0..items).map(item).collect())),
        ("nested", nested(depth)),
    ])
}

pub(crate) fn dl_root(items: usize) -> Value {
    Value::object([("dlItems", Value::List((0..items).map(dl_item).collect()))])
}

pub(crate) fn bag_root() -> Value {
    Value::object([("bag", bag_value())])
}

pub(crate) fn schema(incremental: bool) -> Schema {
    SchemaBuilder::new()
        .add_sdl(SDL)
        .incremental_delivery(incremental)
        .sync_list_stream("Query", "asyncItems", |ctx| {
            let n = ctx
                .arg_value("n")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            let n = usize::try_from(n).unwrap_or_default();
            Ok(item_stream(subscription::iter((0..n).map(|i| Ok(item(i))))))
        })
        .sync_list_stream("Query", "asyncDlItems", |ctx| {
            let n = ctx
                .arg_value("n")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            let n = usize::try_from(n).unwrap_or_default();
            Ok(item_stream(subscription::iter(
                (0..n).map(|i| Ok(dl_item(i))),
            )))
        })
        .async_resolver("DlItem", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let reg = ctx.data_arc::<LoaderRegistry>().unwrap();
            async move {
                let loader = reg.get::<FastBatchLoader>().unwrap();
                let v = loader
                    .load(id)
                    .await
                    .map_err(FieldError::new)?
                    .unwrap_or_default();
                Ok(Value::String(v))
            }
        })
        .build()
        .expect("schema")
}

pub(crate) fn request(query: &str, root_value: &Value) -> ExecutionRequest {
    let mut request = ExecutionRequest::new(query);
    request.root_value = root_value.clone();
    request
}

pub(crate) fn dl_request(query: &str, root_value: &Value) -> ExecutionRequest {
    let reg =
        Arc::new(LoaderRegistry::new().loader(DataLoader::new(FastBatchLoader::new("label"))));
    let mut req = ExecutionRequest::new(query)
        .data_arc(Arc::clone(&reg))
        .dispatcher(Arc::new(RegistryDispatcher(reg)));
    req.root_value = root_value.clone();
    req
}

pub(crate) async fn drain(schema: &Schema, request: ExecutionRequest) -> usize {
    match execute_incremental(schema, request).await {
        Ok(mut stream) => {
            let mut n = 0;
            while let Some(payload) = stream.next().await {
                black_box(payload);
                n += 1;
            }
            n
        }
        Err(response) => {
            black_box(response);
            0
        }
    }
}
