//! Public-API regression tests for pre-coerced list arguments and keyed-value
//! typed/hybrid lists (moved out of `src/executor/fields.rs`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ExecutionRequest, FieldError, ObjectField, OrderedMap, PathSegment, ScalarCoercer,
    SchemaBuilder, TypedObject, Value, execute,
};

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn precoerced_list_args_cover_variables_errors_nulls_and_bubbling() {
    struct CountingPrefixScalar(Arc<AtomicUsize>);
    impl ScalarCoercer for CountingPrefixScalar {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            Ok(value.clone())
        }
        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let Some(s) = value.as_str() else {
                return Err(FieldError::new("expected string"));
            };
            if s == "BAD" {
                return Err(FieldError::new("rejected BAD prefix"));
            }
            Ok(Value::String(s.to_owned()))
        }
        fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            match &literal.kind {
                artemis_parser::ValueKind::String(s) if s.value.as_str() != "BAD" => {
                    Ok(Value::String(s.value.as_str().to_owned()))
                }
                artemis_parser::ValueKind::String(_) => Err(FieldError::new("rejected BAD prefix")),
                _ => Err(FieldError::new("expected string literal")),
            }
        }
    }

    let coercions = Arc::new(AtomicUsize::new(0));
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            scalar Prefix
            type Query {
                items: [Item]
                strictItems: [Item!]!
            }
            type Item {
                id: Int!
                fmt(prefix: Prefix!): String
                fmtStrict(prefix: Prefix!): String!
            }
            ",
        )
        .scalar_coercer("Prefix", CountingPrefixScalar(Arc::clone(&coercions)))
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(1))]),
                Value::Null,
                Value::object([("id", Value::Int(3))]),
                Value::object([("id", Value::Int(4))]),
            ]))
        })
        .sync_resolver("Query", "strictItems", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(1))]),
                Value::object([("id", Value::Int(2))]),
            ]))
        })
        .sync_resolver("Item", "fmt", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap();
            let prefix = ctx.arg_value("prefix").and_then(Value::as_str).unwrap();
            Ok(Value::String(format!("{prefix}-{id}")))
        })
        .async_resolver("Item", "fmtStrict", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap();
            let prefix = ctx
                .arg_value("prefix")
                .and_then(Value::as_str)
                .unwrap()
                .to_owned();
            async move { Ok(Value::String(format!("{prefix}:{id}"))) }
        })
        .build()
        .unwrap();

    // 1. Literal argument coerced ONCE during execution across 3 non-null items
    // (1 during validation + 1 pre-coercion = 2, vs 1 + 3 = 4 without pre-coercion).
    coercions.store(0, Ordering::SeqCst);
    let resp = execute(
        &schema,
        ExecutionRequest::new(r#"{ items { id fmt(prefix: "ok") } }"#),
    )
    .await;
    assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
    assert_eq!(
        resp.to_json_string(),
        r#"{"data":{"items":[{"id":1,"fmt":"ok-1"},null,{"id":3,"fmt":"ok-3"},{"id":4,"fmt":"ok-4"}]}}"#
    );
    assert_eq!(
        coercions.load(Ordering::SeqCst),
        2,
        "validation (1) + compiled list pre-coercion (1), not once per item"
    );

    // 1b. With validation skipped, execution coerces the literal exactly once for all 3 items.
    coercions.store(0, Ordering::SeqCst);
    let resp = execute(
        &schema,
        ExecutionRequest::new(r#"{ items { id fmt(prefix: "ok") } }"#).validate(false),
    )
    .await;
    assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
    assert_eq!(coercions.load(Ordering::SeqCst), 1);

    // 1c. Variable argument coerced once across all items.
    coercions.store(0, Ordering::SeqCst);
    let mut vars = OrderedMap::new();
    vars.insert("p".to_owned(), Value::from("var"));
    let resp = execute(
        &schema,
        ExecutionRequest::new("query($p: Prefix!) { items { id fmt(prefix: $p) } }")
            .variables(vars),
    )
    .await;
    assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
    assert_eq!(
        resp.to_json_string(),
        r#"{"data":{"items":[{"id":1,"fmt":"var-1"},null,{"id":3,"fmt":"var-3"},{"id":4,"fmt":"var-4"}]}}"#
    );
    assert_eq!(coercions.load(Ordering::SeqCst), 1);

    // 2. Coercion error on nullable field stamps exact per-item paths and skips null items.
    coercions.store(0, Ordering::SeqCst);
    let resp = execute(
        &schema,
        ExecutionRequest::new(r#"{ items { id fmt(prefix: "BAD") } }"#).validate(false),
    )
    .await;
    assert_eq!(
        resp.to_json_string(),
        r#"{"errors":[{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",0,"fmt"]},{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",2,"fmt"]},{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",3,"fmt"]}],"data":{"items":[{"id":1,"fmt":null},null,{"id":3,"fmt":null},{"id":4,"fmt":null}]}}"#
    );
    assert_eq!(coercions.load(Ordering::SeqCst), 1);

    // 3. Coercion error on non-null field bubbles out of `[Item!]!` and stamps both item paths.
    coercions.store(0, Ordering::SeqCst);
    let resp = execute(
        &schema,
        ExecutionRequest::new(r#"{ strictItems { id fmtStrict(prefix: "BAD") } }"#).validate(false),
    )
    .await;
    assert_eq!(
        resp.data,
        Some(Value::Null),
        "non-null root list must bubble to data: null"
    );
    assert_eq!(resp.errors.len(), 2);
    assert_eq!(
        resp.errors[0].path,
        vec![
            PathSegment::Field("strictItems".into()),
            PathSegment::Index(0),
            PathSegment::Field("fmtStrict".into()),
        ]
    );
    assert_eq!(
        resp.errors[1].path,
        vec![
            PathSegment::Field("strictItems".into()),
            PathSegment::Index(1),
            PathSegment::Field("fmtStrict".into()),
        ]
    );
    assert_eq!(coercions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn keyed_values_typed_and_hybrid_lists_handle_bubbling_and_json() {
    struct Row {
        id: i64,
        name: Option<String>,
    }
    impl TypedObject for Row {
        fn type_name(&self) -> &'static str {
            "Row"
        }
        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Int(self.id)),
                "name" => Some(match &self.name {
                    Some(s) => ObjectField::Str(s),
                    None => ObjectField::Null,
                }),
                _ => None,
            }
        }
        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut m = OrderedMap::with_capacity(2);
            m.insert("id".into(), Value::Int(self.id));
            m.insert(
                "name".into(),
                self.name
                    .as_ref()
                    .map_or(Value::Null, |s| Value::String(s.clone())),
            );
            m
        }
        fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
            self
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                rows: [Row]
                hybridRows: [Row]
            }
            type Row {
                id: Int!
                name: String!
                tag: String!
            }
            ",
        )
        .sync_resolver("Query", "rows", |_| {
            Ok(Value::List(vec![
                Value::Typed(Arc::new(Row {
                    id: 1,
                    name: Some("alpha".into()),
                })),
                Value::Typed(Arc::new(Row { id: 2, name: None })),
                Value::Typed(Arc::new(Row {
                    id: 3,
                    name: Some("gamma".into()),
                })),
            ]))
        })
        .sync_resolver("Query", "hybridRows", |_| {
            Ok(Value::List(vec![
                Value::Typed(Arc::new(Row {
                    id: 10,
                    name: Some("ten".into()),
                })),
                Value::Typed(Arc::new(Row { id: 20, name: None })),
            ]))
        })
        .async_resolver("Row", "tag", |ctx| {
            let id = ctx.parent_downcast::<Row>().map_or(0, |r| r.id);
            async move { Ok(Value::String(format!("t{id}"))) }
        })
        .build()
        .unwrap();

    // Pure-leaf typed list with non-null bubbling on item 1.
    let resp = execute(&schema, ExecutionRequest::new("{ rows { id name } }")).await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(
        resp.data.as_ref().unwrap().to_json_string(),
        r#"{"rows":[{"id":1,"name":"alpha"},null,{"id":3,"name":"gamma"}]}"#
    );

    // Hybrid async typed list with non-null bubbling on item 1.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ hybridRows { id name tag } }"),
    )
    .await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(
        resp.data.as_ref().unwrap().to_json_string(),
        r#"{"hybridRows":[{"id":10,"name":"ten","tag":"t10"},null]}"#
    );
}
