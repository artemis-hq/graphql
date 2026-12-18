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
