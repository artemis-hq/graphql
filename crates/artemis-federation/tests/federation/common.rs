//! Shared helpers for `artemis-federation` integration tests.

#![allow(dead_code, unreachable_pub)]

use artemis_core::{ExecutionRequest, ExecutionResponse, Schema, Value, execute};

/// Build a runtime [`Value`] from a GraphQL constant literal
/// (`{ a: 1, b: ["x"] }`); JSON objects without quoted keys.
pub fn v(src: &str) -> Value {
    let ast = artemis_parser::parse_const_value(src).expect("valid constant value");
    Value::from_const_ast(&ast).expect("constant value")
}

/// Execute `query` with `variables` (a GraphQL object literal) on `schema`.
pub fn run(schema: &Schema, query: &str, variables: Option<&str>) -> ExecutionResponse {
    let mut req = ExecutionRequest::new(query);
    if let Some(vars) = variables {
        let Value::Object(map) = v(vars) else {
            panic!("variables must be an object");
        };
        req = req.variables(map);
    }
    artemis_test::block_on(execute(schema, req))
}

/// Execute and return `data` as JSON, asserting there are no errors.
pub fn run_ok(schema: &Schema, query: &str, variables: Option<&str>) -> String {
    let response = run(schema, query, variables);
    assert!(
        response.errors.is_empty(),
        "unexpected errors: {:#?}",
        response.errors
    );
    response.data.expect("data").to_json_string()
}

/// Wrap representations (a GraphQL list literal) as `_entities` variables.
pub fn reps(list: &str) -> String {
    format!("{{ representations: {list} }}")
}

/// Field of an object value.
pub fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value.as_object().and_then(|o| o.get(name))
}
