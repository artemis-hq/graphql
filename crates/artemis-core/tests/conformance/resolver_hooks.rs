//! Tests for the resolver-facing hooks added for schema transformers such as
//! `artemis-federation`: per-item error reporting through
//! [`ResolveContext::add_error_at`] and owned-AST schema building through
//! [`SchemaBuilder::add_ast`].

use artemis_core::{
    ErrorSink, ExecutionRequest, FieldError, FieldResolver, GraphQLError, PathSegment,
    ResolveContext, ResolveFuture, SchemaBuilder, SourceLocation, Value, execute,
};

use crate::common::block_on;

/// Resolver returning `[1, null, 3]` and reporting an error for item 1.
struct PartialList;

impl FieldResolver for PartialList {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending_value(async move {
            ctx.report_error_at(
                &[PathSegment::Index(1)],
                FieldError::new("item 1 failed").with_extension("code", Value::from("BOOM")),
            );
            Ok(Value::List(vec![Value::Int(1), Value::Null, Value::Int(3)]))
        })
    }
}

#[test]
fn add_error_at_reports_item_errors_with_path_and_location() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [Int]! }")
        .resolver_impl("Query", "items", PartialList)
        .build()
        .expect("schema");
    let response = block_on(execute(&schema, ExecutionRequest::new("{\n  items\n}")));
    assert_eq!(
        response.data.as_ref().expect("data").to_json_string(),
        r#"{"items":[1,null,3]}"#
    );
    assert_eq!(response.errors.len(), 1);
    let err = &response.errors[0];
    assert_eq!(err.message, "item 1 failed");
    assert_eq!(
        err.path,
        vec![
            PathSegment::Field("items".to_owned()),
            PathSegment::Index(1)
        ]
    );
    assert_eq!(err.locations, vec![SourceLocation { line: 2, column: 3 }]);
    assert_eq!(err.extensions.get("code"), Some(&Value::from("BOOM")));
}

#[test]
fn sync_resolver_can_report_side_errors() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int }")
        .sync_resolver("Query", "a", |ctx| {
            ctx.report_error_at(&[], FieldError::new("warning-ish"));
            Ok(Value::Int(7))
        })
        .build()
        .expect("schema");
    let response = block_on(execute(&schema, ExecutionRequest::new("{ a }")));
    assert_eq!(
        response.data.as_ref().expect("data").to_json_string(),
        r#"{"a":7}"#
    );
    assert_eq!(response.errors.len(), 1);
    assert_eq!(
        response.errors[0].path,
        vec![PathSegment::Field("a".to_owned())]
    );
}

#[test]
fn error_sink_collects_in_order() {
    let sink = ErrorSink::new(Some("{ a }"));
    assert!(sink.is_empty());
    sink.push(GraphQLError::new("first"));
    sink.push_field_error(
        FieldError::new("second"),
        artemis_parser::Span::new(2, 3),
        vec![PathSegment::Field("a".to_owned())],
    );
    assert_eq!(sink.len(), 2);
    let errors = sink.into_errors();
    assert_eq!(errors[0].message, "first");
    assert_eq!(errors[1].message, "second");
    assert_eq!(
        errors[1].locations,
        vec![SourceLocation { line: 1, column: 3 }]
    );
}

#[test]
fn add_ast_owned_builds_without_cloning() {
    let doc = artemis_parser::parse_type_system("type Query { a: Int }")
        .into_result()
        .expect("sdl");
    let schema = SchemaBuilder::new().add_ast(doc).build().expect("schema");
    assert!(schema.query_type().fields.contains_key("a"));
}

struct DynObject {
    type_name: String,
    fields: artemis_core::OrderedMap<String, Value>,
    live: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for DynObject {
    fn drop(&mut self) {
        self.live.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl artemis_core::TypedObject for DynObject {
    fn type_name(&self) -> &str {
        &self.type_name
    }

    fn field(&self, name: &str) -> Option<artemis_core::ObjectField<'_>> {
        self.fields.get(name).map(artemis_core::ObjectField::Value)
    }

    fn to_value_object(&self) -> artemis_core::OrderedMap<String, Value> {
        self.fields.clone()
    }

    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

fn make_dyn_object(
    live: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    kind: &str,
    id: &str,
    extra_k: &str,
    extra_v: &str,
) -> Value {
    live.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let obj = std::sync::Arc::new(DynObject {
        // Constructed dynamically at runtime (not a &'static str literal).
        type_name: kind.to_owned(),
        fields: artemis_core::OrderedMap::from_iter([
            ("id".to_owned(), Value::from(id)),
            (extra_k.to_owned(), Value::from(extra_v)),
        ]),
        live: std::sync::Arc::clone(live),
    });
    let dbg = format!("{:?}", obj.as_ref() as &dyn artemis_core::TypedObject);
    assert!(dbg.starts_with(&format!("{kind}(")), "debug was {dbg}");
    let val = Value::Typed(obj);
    assert_eq!(artemis_core::default_type_resolver(&val), Some(kind));
    val
}

#[test]
fn dynamic_typed_object_owned_typename_resolves_abstract_types_and_fields() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let live = Arc::new(AtomicUsize::new(0));
    let live_node = Arc::clone(&live);
    let live_search = Arc::clone(&live);
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node { id: ID! }
            type User implements Node { id: ID! name: String! }
            type Bot implements Node { id: ID! handle: String! }
            union SearchResult = User | Bot
            type Query {
                node(kind: String!): Node!
                search(kind: String!): SearchResult!
            }
            ",
        )
        .sync_resolver("Query", "node", move |ctx| {
            let kind = ctx
                .arg_value("kind")
                .and_then(Value::as_str)
                .unwrap_or("User");
            Ok(if kind == "User" {
                make_dyn_object(&live_node, kind, "u1", "name", "Ada")
            } else {
                make_dyn_object(&live_node, kind, "b1", "handle", "@bot")
            })
        })
        .sync_resolver("Query", "search", move |ctx| {
            let kind = ctx
                .arg_value("kind")
                .and_then(Value::as_str)
                .unwrap_or("Bot");
            let (id, k, v) = if kind == "User" {
                ("u2", "name", "Grace")
            } else {
                ("b2", "handle", "@helper")
            };
            Ok(make_dyn_object(&live_search, kind, id, k, v))
        })
        .build()
        .expect("schema");

    // Direct standalone serialization / Debug / default_type_resolver check.
    let direct = make_dyn_object(&live, "User", "u0", "name", "Linus");
    assert_eq!(direct.to_json_string(), r#"{"id":"u0","name":"Linus"}"#);
    drop(direct);
    assert_eq!(live.load(Ordering::SeqCst), 0);

    let query = r#"
        {
            uNode: node(kind: "User") { __typename id ... on User { name } }
            bNode: node(kind: "Bot") { __typename id ... on Bot { handle } }
            uSearch: search(kind: "User") { __typename ... on User { id name } }
            bSearch: search(kind: "Bot") { __typename ... on Bot { id handle } }
        }
    "#;
    let response = block_on(execute(&schema, ExecutionRequest::new(query)));
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.as_ref().expect("data").to_json_string(),
        concat!(
            r#"{"uNode":{"__typename":"User","id":"u1","name":"Ada"},"#,
            r#""bNode":{"__typename":"Bot","id":"b1","handle":"@bot"},"#,
            r#""uSearch":{"__typename":"User","id":"u2","name":"Grace"},"#,
            r#""bSearch":{"__typename":"Bot","id":"b2","handle":"@helper"}}"#,
        )
    );
    drop(response);
    assert_eq!(live.load(Ordering::SeqCst), 0, "dynamic TypedObject leaked");
}
