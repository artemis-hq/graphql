//! GraphQL execution, coercion, directives, abstract types, null propagation,
//! mutations, and introspection tests ported from `graphql-js`
//! (`src/execution/__tests__/*-test.ts`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use artemis_bench::corpora::graphql::INTROSPECTION_QUERY;
use artemis_core::{
    ExecutionRequest, FieldError, FieldInstrumentationContext, FnTypeResolver, Instrumentation,
    PathSegment, Schema, SchemaBuilder, Value, execute,
};

#[tokio::test]
async fn executes_basic_query_aliases_fragments_and_arguments() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r#"
            type Query {
                user(id: ID!, uppercase: Boolean = false): User
            }
            type User {
                id: ID!
                name: String!
                greeting(prefix: String = "Hi"): String!
            }
            "#,
        )
        .sync_resolver("Query", "user", |ctx| {
            let id = ctx
                .arg_value("id")
                .and_then(Value::as_str)
                .unwrap()
                .to_owned();
            let upper = ctx
                .arg_value("uppercase")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let name = if upper { "ADA" } else { "Ada" };
            Ok(Value::object([
                ("id", Value::String(id)),
                ("name", Value::String(name.to_owned())),
            ]))
        })
        .sync_resolver("User", "greeting", |ctx| {
            let prefix = ctx
                .arg_value("prefix")
                .and_then(Value::as_str)
                .unwrap_or("Hi");
            let name = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            Ok(Value::String(format!("{prefix}, {name}!")))
        })
        .build()
        .expect("valid schema");

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r#"
            query GetUser($id: ID!) {
                ada: user(id: $id) {
                    ...UserFields
                    hi: greeting
                    hey: greeting(prefix: "Hey")
                }
                loud: user(id: $id, uppercase: true) {
                    name
                }
            }
            fragment UserFields on User {
                id
                name
                __typename
            }
            "#,
        )
        .variable("id", Value::Int(42)),
    )
    .await;

    assert!(resp.is_ok(), "unexpected errors: {:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"ada":{"id":"42","name":"Ada","__typename":"User","hi":"Hi, Ada!","hey":"Hey, Ada!"},"loud":{"name":"ADA"}}"#
    );
}

#[tokio::test]
async fn evaluates_skip_and_include_directives() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String c: String d: String }")
        .build()
        .unwrap();

    let root = Value::object([
        ("a", Value::from("A")),
        ("b", Value::from("B")),
        ("c", Value::from("C")),
        ("d", Value::from("D")),
    ]);

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r"
            query ($skipB: Boolean!, $incC: Boolean!) {
                a
                b @skip(if: $skipB)
                c @include(if: $incC)
                ... @skip(if: false) {
                    d @include(if: true)
                }
            }
            ",
        )
        .root_value(root)
        .variable("skipB", Value::Boolean(true))
        .variable("incC", Value::Boolean(false)),
    )
    .await;

    assert!(resp.is_ok());
    assert_eq!(resp.data.unwrap().to_json_string(), r#"{"a":"A","d":"D"}"#);
}

#[tokio::test]
async fn null_propagation_and_error_paths() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                nullable: Inner
                nonNull: Inner!
                listOfNonNull: [String!]
                nonNullListOfNonNull: [String!]!
            }
            type Inner {
                ok: String
                boomNonNull: String!
                nullNonNull: String!
            }
            ",
        )
        .sync_resolver("Query", "nullable", |_| Ok(Value::empty_object()))
        .sync_resolver("Query", "nonNull", |_| Ok(Value::empty_object()))
        .sync_resolver("Query", "listOfNonNull", |_| {
            Ok(Value::List(vec![
                Value::from("a"),
                Value::Null,
                Value::from("c"),
            ]))
        })
        .sync_resolver("Query", "nonNullListOfNonNull", |_| {
            Ok(Value::List(vec![Value::from("a"), Value::Null]))
        })
        .sync_resolver("Inner", "ok", |_| Ok(Value::from("fine")))
        .sync_resolver("Inner", "boomNonNull", |_| {
            Err(FieldError::new("kaboom").with_extension("code", Value::from("BOOM")))
        })
        .sync_resolver("Inner", "nullNonNull", |_| Ok(Value::Null))
        .build()
        .unwrap();

    // Non-null error inside nullable parent nulls the parent field, leaving siblings intact.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ nullable { ok boomNonNull } listOfNonNull }"),
    )
    .await;
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"nullable":null,"listOfNonNull":null}"#
    );
    assert_eq!(resp.errors.len(), 2);
    assert_eq!(
        resp.errors[0].path,
        vec![
            PathSegment::Field("nullable".to_owned()),
            PathSegment::Field("boomNonNull".to_owned()),
        ]
    );
    assert_eq!(
        resp.errors[0].extensions.get("code"),
        Some(&Value::from("BOOM"))
    );
    assert_eq!(
        resp.errors[1].path,
        vec![
            PathSegment::Field("listOfNonNull".to_owned()),
            PathSegment::Index(1),
        ]
    );

    // Non-null error bubbling all the way to root produces data: null.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ nonNull { nullNonNull } }"),
    )
    .await;
    assert_eq!(resp.data, Some(Value::Null));
    assert_eq!(resp.errors.len(), 1);
    assert!(
        resp.errors[0]
            .message
            .contains("Cannot return null for non-nullable field")
    );
    assert_eq!(
        resp.errors[0].path,
        vec![
            PathSegment::Field("nonNull".to_owned()),
            PathSegment::Field("nullNonNull".to_owned()),
        ]
    );
}

#[tokio::test]
async fn executes_abstract_types_interfaces_and_unions() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node { id: ID! }
            type Dog implements Node { id: ID! bark: Boolean! }
            type Cat implements Node { id: ID! meow: Boolean! }
            union Pet = Dog | Cat
            type Query {
                pets: [Pet!]!
                node: Node
            }
            ",
        )
        .sync_resolver("Query", "pets", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("__typename", Value::from("Dog")),
                    ("id", Value::from("1")),
                    ("bark", Value::Boolean(true)),
                ]),
                Value::object([
                    ("__typename", Value::from("Cat")),
                    ("id", Value::from("2")),
                    ("meow", Value::Boolean(true)),
                ]),
            ]))
        })
        .sync_resolver("Query", "node", |_| {
            // Resolved without __typename, relying on custom TypeResolver
            Ok(Value::object([
                ("kind", Value::from("dog")),
                ("id", Value::from("99")),
                ("bark", Value::Boolean(false)),
            ]))
        })
        .type_resolver_impl(
            "Node",
            FnTypeResolver(|val: &Value, _: &str, _: &artemis_core::RequestData| {
                val.as_object()
                    .and_then(|o| o.get("kind"))
                    .and_then(Value::as_str)
                    .map(|k| {
                        if k == "dog" {
                            "Dog".to_owned()
                        } else {
                            "Cat".to_owned()
                        }
                    })
            }),
        )
        .build()
        .unwrap();

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r"
            {
                pets {
                    __typename
                    ... on Dog { id bark }
                    ... on Cat { id meow }
                }
                node {
                    __typename
                    id
                    ... on Dog { bark }
                }
            }
            ",
        ),
    )
    .await;

    assert!(resp.is_ok(), "unexpected errors: {:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"pets":[{"__typename":"Dog","id":"1","bark":true},{"__typename":"Cat","id":"2","meow":true}],"node":{"__typename":"Dog","id":"99","bark":false}}"#
    );
}

#[tokio::test(start_paused = true)]
async fn executes_mutations_serially_and_queries_in_parallel() {
    let counter = Arc::new(AtomicUsize::new(0));
    let c1 = Arc::clone(&counter);
    let c2 = Arc::clone(&counter);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { dummy: Int }
            type Mutation {
                slowFirst: Int!
                fastSecond: Int!
            }
            ",
        )
        .async_resolver("Mutation", "slowFirst", move |_| {
            let c = Arc::clone(&c1);
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let v = c.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(Value::Int(i64::try_from(v).unwrap()))
            }
        })
        .async_resolver("Mutation", "fastSecond", move |_| {
            let c = Arc::clone(&c2);
            async move {
                let v = c.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(Value::Int(i64::try_from(v).unwrap()))
            }
        })
        .build()
        .unwrap();

    // Even though slowFirst sleeps 20ms, mutations MUST execute serially,
    // so slowFirst gets 1 and fastSecond gets 2.
    let resp = execute(
        &schema,
        ExecutionRequest::new("mutation { slowFirst fastSecond }"),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"slowFirst":1,"fastSecond":2}"#
    );
}

#[tokio::test]
async fn coerces_variables_defaults_lists_and_one_of_inputs() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r#"
            input Filter {
                tags: [String!] = ["default"]
                limit: Int = 5
            }
            input Lookup @oneOf {
                id: ID
                email: String
            }
            type Query {
                search(filter: Filter!, lookup: Lookup): String!
            }
            "#,
        )
        .sync_resolver("Query", "search", |ctx| {
            Ok(Value::String(format!(
                "{}|{}",
                ctx.arg_value("filter").unwrap().to_json_string(),
                ctx.arg_value("lookup")
                    .map_or("none".to_owned(), Value::to_json_string)
            )))
        })
        .build()
        .unwrap();

    // Single string coerces to 1-element list; omitted limit uses default 5; @oneOf accepts 1 key.
    let resp = execute(
        &schema,
        ExecutionRequest::new("query ($f: Filter!, $l: Lookup) { search(filter: $f, lookup: $l) }")
            .variable("f", Value::object([("tags", Value::from("rust"))]))
            .variable("l", Value::object([("email", Value::from("a@b.com"))])),
    )
    .await;
    assert!(resp.is_ok(), "errors: {:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"search":"{\"tags\":[\"rust\"],\"limit\":5}|{\"email\":\"a@b.com\"}"}"#
    );

    // Invalid @oneOf variable (2 keys) fails variable coercion with data: None.
    let bad = execute(
        &schema,
        ExecutionRequest::new("query ($f: Filter!, $l: Lookup) { search(filter: $f, lookup: $l) }")
            .variable("f", Value::empty_object())
            .variable(
                "l",
                Value::object([("id", Value::from("1")), ("email", Value::from("a@b.com"))]),
            ),
    )
    .await;
    assert!(bad.data.is_none());
    assert_ne!(bad.errors, []);
    assert!(bad.errors[0].message.contains("OneOf"));
}

#[tokio::test]
async fn coerces_integral_json_floats_as_int_and_id_variables_per_spec_3_5() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                intVal(v: Int): Int
                idVal(v: ID): ID
            }
            ",
        )
        .sync_resolver("Query", "intVal", |ctx| {
            Ok(ctx.arg_value("v").cloned().unwrap_or(Value::Null))
        })
        .sync_resolver("Query", "idVal", |ctx| {
            Ok(ctx.arg_value("v").cloned().unwrap_or(Value::Null))
        })
        .build()
        .unwrap();

    // JSON `1.0` and `-0.0` have empty fractional parts and coerce to `Int`.
    for (json_vars, expected) in [
        (r#"{"x": 1.0}"#, r#"{"intVal":1}"#),
        (r#"{"x": -0.0}"#, r#"{"intVal":0}"#),
        (r#"{"x": -2147483648.0}"#, r#"{"intVal":-2147483648}"#),
        (r#"{"x": 2147483647.0}"#, r#"{"intVal":2147483647}"#),
    ] {
        let Value::Object(vars) = Value::from_json(json_vars).unwrap() else {
            unreachable!();
        };
        let resp = execute(
            &schema,
            ExecutionRequest::new("query ($x: Int) { intVal(v: $x) }").variables(vars),
        )
        .await;
        assert!(resp.is_ok(), "vars={json_vars}, errors={:?}", resp.errors);
        assert_eq!(resp.data.unwrap().to_json_string(), expected);
    }

    // Fractional floats and out-of-range integral floats are rejected for `Int`.
    for json_vars in [r#"{"x": 1.5}"#, r#"{"x": 2147483648.0}"#, r#"{"x": 1e21}"#] {
        let Value::Object(vars) = Value::from_json(json_vars).unwrap() else {
            unreachable!();
        };
        let resp = execute(
            &schema,
            ExecutionRequest::new("query ($x: Int) { intVal(v: $x) }").variables(vars),
        )
        .await;
        assert!(resp.data.is_none(), "expected error for vars={json_vars}");
        assert_ne!(resp.errors, []);
    }

    // JSON integral floats (including `1.0`, `-0.0`, `1e21`) coerce to `ID`.
    for (json_vars, expected) in [
        (r#"{"x": 1.0}"#, r#"{"idVal":"1"}"#),
        (r#"{"x": -0.0}"#, r#"{"idVal":"0"}"#),
        (r#"{"x": 1e21}"#, r#"{"idVal":"1000000000000000000000"}"#),
    ] {
        let Value::Object(vars) = Value::from_json(json_vars).unwrap() else {
            unreachable!();
        };
        let resp = execute(
            &schema,
            ExecutionRequest::new("query ($x: ID) { idVal(v: $x) }").variables(vars),
        )
        .await;
        assert!(resp.is_ok(), "vars={json_vars}, errors={:?}", resp.errors);
        assert_eq!(resp.data.unwrap().to_json_string(), expected);
    }

    // Fractional JSON float variable is rejected for `ID`.
    let Value::Object(vars) = Value::from_json(r#"{"x": 1.5}"#).unwrap() else {
        unreachable!();
    };
    let bad_id = execute(
        &schema,
        ExecutionRequest::new("query ($x: ID) { idVal(v: $x) }").variables(vars),
    )
    .await;
    assert!(bad_id.data.is_none());
    assert_ne!(bad_id.errors, []);

    // GraphQL `FloatValue` literals (`1.0`, `4.0`) remain distinct from
    // `IntValue` literals and are still rejected for `Int` and `ID`.
    let bad_int_lit = execute(&schema, ExecutionRequest::new("{ intVal(v: 1.0) }")).await;
    assert!(bad_int_lit.data.is_none());
    assert_ne!(bad_int_lit.errors, []);

    let bad_id_lit = execute(&schema, ExecutionRequest::new("{ idVal(v: 4.0) }")).await;
    assert!(bad_id_lit.data.is_none());
    assert_ne!(bad_id_lit.errors, []);
}

#[tokio::test]
async fn selects_named_operation_from_multi_operation_document() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int b: Int }")
        .sync_resolver("Query", "a", |_| Ok(Value::Int(1)))
        .sync_resolver("Query", "b", |_| Ok(Value::Int(2)))
        .build()
        .unwrap();

    let doc = "query First { a } query Second { b }";
    let r1 = execute(&schema, ExecutionRequest::new(doc).operation_name("Second")).await;
    assert!(r1.is_ok());
    assert_eq!(r1.data.unwrap().to_json_string(), r#"{"b":2}"#);

    let missing_name = execute(&schema, ExecutionRequest::new(doc)).await;
    assert!(missing_name.data.is_none());
    assert!(
        missing_name.errors[0]
            .message
            .contains("Must provide operation name")
    );
}

#[tokio::test]
async fn executes_full_standard_introspection_query() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r#"
            "Main API schema"
            schema {
                query: Query
            }

            "A custom scalar"
            scalar DateTime @specifiedBy(url: "https://scalars.graphql.org/andimarek/date-time")

            input UserBy @oneOf {
                id: ID
                email: String
            }

            enum Status {
                ACTIVE
                LEGACY @deprecated(reason: "Use ACTIVE")
            }

            interface Node {
                id: ID!
            }

            type User implements Node {
                id: ID!
                name: String!
                oldField: String @deprecated(reason: "Removed soon")
                status(defaultStatus: Status = ACTIVE): Status!
            }

            type Query {
                user(by: UserBy!): User
            }
            "#,
        )
        .build()
        .expect("valid schema");

    let resp = execute(&schema, ExecutionRequest::new(INTROSPECTION_QUERY)).await;
    assert!(resp.is_ok(), "introspection errors: {:?}", resp.errors);

    let data = resp.data.expect("introspection data");
    let schema_obj = data
        .as_object()
        .unwrap()
        .get("__schema")
        .unwrap()
        .as_object()
        .unwrap();
    assert_eq!(
        schema_obj.get("description"),
        Some(&Value::from("Main API schema"))
    );
    assert_eq!(
        schema_obj
            .get("queryType")
            .unwrap()
            .as_object()
            .unwrap()
            .get("name"),
        Some(&Value::from("Query"))
    );
    assert_eq!(schema_obj.get("mutationType"), Some(&Value::Null));

    // Verify __type introspection on User, DateTime, and UserBy (@oneOf).
    let type_resp = execute(
        &schema,
        ExecutionRequest::new(
            r#"
            {
                user: __type(name: "User") {
                    kind
                    name
                    fields(includeDeprecated: true) {
                        name
                        isDeprecated
                        deprecationReason
                    }
                }
                dt: __type(name: "DateTime") {
                    kind
                    specifiedByURL
                }
                oneOf: __type(name: "UserBy") {
                    kind
                    isOneOf
                }
                missing: __type(name: "DoesNotExist") {
                    name
                }
            }
            "#,
        ),
    )
    .await;
    assert!(type_resp.is_ok(), "type errors: {:?}", type_resp.errors);
    let json = type_resp.data.unwrap().to_json_string();
    assert!(json.contains(r#""specifiedByURL":"https://scalars.graphql.org/andimarek/date-time""#));
    assert!(json.contains(r#""isOneOf":true"#));
    assert!(json.contains(r#""deprecationReason":"Removed soon""#));
    assert!(json.contains(r#""missing":null"#));
}

/// No-op field-callback instrumentation used to force execution through the
/// `resolve_introspection_field` path so tests verify parity with the fast path.
struct IntrospectionFallbackHook;

impl Instrumentation for IntrospectionFallbackHook {
    fn has_field_callbacks(&self) -> bool {
        true
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        None
    }
}

async fn introspect_type_names(schema: &Schema, instrumented: bool) -> Vec<String> {
    let mut req = ExecutionRequest::new("{ __schema { types { name } } }");
    if instrumented {
        req = req.instrumentation(Arc::new(IntrospectionFallbackHook));
    }
    let resp = execute(schema, req).await;
    assert!(resp.is_ok(), "introspection errors: {:?}", resp.errors);
    resp.data
        .unwrap()
        .as_object()
        .unwrap()
        .get("__schema")
        .unwrap()
        .as_object()
        .unwrap()
        .get("types")
        .unwrap()
        .as_list()
        .unwrap()
        .iter()
        .map(|t| {
            t.as_object()
                .unwrap()
                .get("name")
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

async fn introspect_type_lookup(
    schema: &Schema,
    type_name: &str,
    instrumented: bool,
) -> Option<String> {
    let query = format!(r#"{{ __type(name: "{type_name}") {{ name }} }}"#);
    let mut req = ExecutionRequest::new(query);
    if instrumented {
        req = req.instrumentation(Arc::new(IntrospectionFallbackHook));
    }
    let resp = execute(schema, req).await;
    assert!(resp.is_ok(), "introspection errors: {:?}", resp.errors);
    resp.data
        .unwrap()
        .as_object()
        .unwrap()
        .get("__type")
        .unwrap()
        .as_object()
        .and_then(|o| o.get("name"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn introspection_omits_unreferenced_builtin_scalars() {
    // 1. Minimal schema referencing only String (Boolean is referenced by introspection & built-in directives).
    let minimal_sdl = "type Query { a: String }";
    for schema in [
        Schema::from_sdl(minimal_sdl).unwrap(),
        SchemaBuilder::new().add_sdl(minimal_sdl).build().unwrap(),
    ] {
        for instrumented in [false, true] {
            let names = introspect_type_names(&schema, instrumented).await;
            assert!(names.iter().any(|n| n == "String"));
            assert!(names.iter().any(|n| n == "Boolean"));
            assert!(!names.iter().any(|n| n == "Int"), "unexpected Int");
            assert!(!names.iter().any(|n| n == "Float"), "unexpected Float");
            assert!(!names.iter().any(|n| n == "ID"), "unexpected ID");

            assert_eq!(
                introspect_type_lookup(&schema, "String", instrumented)
                    .await
                    .as_deref(),
                Some("String")
            );
            assert_eq!(
                introspect_type_lookup(&schema, "Boolean", instrumented)
                    .await
                    .as_deref(),
                Some("Boolean")
            );
            assert_eq!(
                introspect_type_lookup(&schema, "Int", instrumented).await,
                None
            );
            assert_eq!(
                introspect_type_lookup(&schema, "Float", instrumented).await,
                None
            );
            assert_eq!(
                introspect_type_lookup(&schema, "ID", instrumented).await,
                None
            );
        }
    }

    // 2. Near-miss: Int referenced ONLY in a directive argument.
    let dir_arg_schema =
        Schema::from_sdl("directive @d(n: Int) on FIELD type Query { a: String }").unwrap();
    let names = introspect_type_names(&dir_arg_schema, false).await;
    assert!(names.iter().any(|n| n == "Int"));
    assert!(!names.iter().any(|n| n == "Float"));
    assert!(!names.iter().any(|n| n == "ID"));
    assert_eq!(
        introspect_type_lookup(&dir_arg_schema, "Int", false)
            .await
            .as_deref(),
        Some("Int")
    );

    // 3. Near-miss: Float referenced ONLY in an input object field.
    let input_field_schema =
        Schema::from_sdl("input In { x: Float } type Query { a(i: In): String }").unwrap();
    let names = introspect_type_names(&input_field_schema, false).await;
    assert!(names.iter().any(|n| n == "Float"));
    assert!(!names.iter().any(|n| n == "Int"));
    assert!(!names.iter().any(|n| n == "ID"));

    // 4. Near-miss: ID referenced ONLY in a wrapped field argument.
    let field_arg_schema = Schema::from_sdl("type Query { a(ids: [ID!]!): String }").unwrap();
    let names = introspect_type_names(&field_arg_schema, false).await;
    assert!(names.iter().any(|n| n == "ID"));
    assert!(!names.iter().any(|n| n == "Int"));
    assert!(!names.iter().any(|n| n == "Float"));

    // 5. Near-miss: Int referenced ONLY in an unimplemented interface field.
    let iface_schema = Schema::from_sdl("interface I { n: Int } type Query { a: String }").unwrap();
    let names = introspect_type_names(&iface_schema, false).await;
    assert!(names.iter().any(|n| n == "Int"));
    assert!(!names.iter().any(|n| n == "Float"));
    assert!(!names.iter().any(|n| n == "ID"));

    // 6. Near-miss: Float referenced ONLY in a deprecated directive argument and ID ONLY in a deprecated field.
    let deprecated_refs = Schema::from_sdl(
        "directive @old(f: Float) @deprecated on FIELD type Query { a: String old: ID @deprecated }",
    )
    .unwrap();
    let names = introspect_type_names(&deprecated_refs, false).await;
    assert!(names.iter().any(|n| n == "Float"));
    assert!(names.iter().any(|n| n == "ID"));
    assert!(!names.iter().any(|n| n == "Int"));

    // 7. Near-miss: incremental delivery enables `@stream(initialCount: Int! = 0)` which references Int.
    let inc_schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String }")
        .incremental_delivery(true)
        .build()
        .unwrap();
    let names = introspect_type_names(&inc_schema, false).await;
    assert!(names.iter().any(|n| n == "Int"));
    assert!(!names.iter().any(|n| n == "Float"));
    assert!(!names.iter().any(|n| n == "ID"));

    // 8. Custom scalar literal using a built-in scalar variable still works even when
    //    introspection omits that unreferenced built-in scalar.
    let json_schema = SchemaBuilder::new()
        .add_sdl("scalar JSON type Query { echo(j: JSON): JSON }")
        .sync_resolver("Query", "echo", |ctx| {
            Ok(ctx.arg_value("j").cloned().unwrap_or(Value::Null))
        })
        .build()
        .unwrap();
    assert_eq!(
        introspect_type_lookup(&json_schema, "Int", false).await,
        None
    );
    let exec_resp = execute(
        &json_schema,
        ExecutionRequest::new("query($x: Int) { echo(j: {k: $x}) }").variable("x", Value::Int(42)),
    )
    .await;
    assert!(exec_resp.is_ok(), "{:?}", exec_resp.errors);
    assert_eq!(
        exec_resp.data,
        Some(Value::object([(
            "echo",
            Value::object([("k", Value::Int(42))])
        )]))
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn introspection_directive_deprecation_and_include_deprecated() {
    let sdl = r#"
        directive @active(x: Int) on FIELD
        directive @oldDefault @deprecated on FIELD
        directive @oldReason @deprecated(reason: "Use @active") on FIELD
        directive @oldExt on FIELD
        extend directive @oldExt @deprecated(reason: "Deprecated in extension")
        type Query { a: String }
    "#;

    let default_query = "{ __schema { directives { name isDeprecated deprecationReason } } }";
    let include_query = "{ __schema { directives(includeDeprecated: true) { name isDeprecated deprecationReason } } }";

    for schema in [
        Schema::from_sdl(sdl).unwrap(),
        SchemaBuilder::new().add_sdl(sdl).build().unwrap(),
    ] {
        for instrumented in [false, true] {
            let mut default_req = ExecutionRequest::new(default_query);
            let mut include_req = ExecutionRequest::new(include_query);
            if instrumented {
                default_req = default_req.instrumentation(Arc::new(IntrospectionFallbackHook));
                include_req = include_req.instrumentation(Arc::new(IntrospectionFallbackHook));
            }

            let default_resp = execute(&schema, default_req).await;
            assert!(default_resp.is_ok(), "{:?}", default_resp.errors);
            let default_data = default_resp.data.unwrap();
            let default_dirs = default_data
                .as_object()
                .unwrap()
                .get("__schema")
                .unwrap()
                .as_object()
                .unwrap()
                .get("directives")
                .unwrap()
                .as_list()
                .unwrap();
            let default_names: Vec<&str> = default_dirs
                .iter()
                .map(|d| {
                    d.as_object()
                        .unwrap()
                        .get("name")
                        .unwrap()
                        .as_str()
                        .unwrap()
                })
                .collect();
            assert!(default_names.contains(&"active"));
            assert!(!default_names.contains(&"oldDefault"));
            assert!(!default_names.contains(&"oldReason"));
            assert!(!default_names.contains(&"oldExt"));
            for d in default_dirs {
                let obj = d.as_object().unwrap();
                assert_eq!(obj.get("isDeprecated"), Some(&Value::Boolean(false)));
                assert_eq!(obj.get("deprecationReason"), Some(&Value::Null));
            }

            let include_resp = execute(&schema, include_req).await;
            assert!(include_resp.is_ok(), "{:?}", include_resp.errors);
            let include_data = include_resp.data.unwrap();
            let include_dirs = include_data
                .as_object()
                .unwrap()
                .get("__schema")
                .unwrap()
                .as_object()
                .unwrap()
                .get("directives")
                .unwrap()
                .as_list()
                .unwrap();
            let find_dir = |name: &str| {
                include_dirs
                    .iter()
                    .find(|d| d.as_object().unwrap().get("name").unwrap().as_str() == Some(name))
                    .unwrap()
                    .as_object()
                    .unwrap()
            };
            assert_eq!(
                find_dir("oldDefault").get("isDeprecated"),
                Some(&Value::Boolean(true))
            );
            assert_eq!(
                find_dir("oldDefault").get("deprecationReason"),
                Some(&Value::from("No longer supported"))
            );
            assert_eq!(
                find_dir("oldReason").get("isDeprecated"),
                Some(&Value::Boolean(true))
            );
            assert_eq!(
                find_dir("oldReason").get("deprecationReason"),
                Some(&Value::from("Use @active"))
            );
            assert_eq!(
                find_dir("oldExt").get("isDeprecated"),
                Some(&Value::Boolean(true))
            );
            assert_eq!(
                find_dir("oldExt").get("deprecationReason"),
                Some(&Value::from("Deprecated in extension"))
            );
        }
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn introspection_include_deprecated_arguments_are_non_null() {
    let schema = Schema::from_sdl(
        r#"
        directive @old @deprecated(reason: "gone") on FIELD
        type Query { a: String }
        "#,
    )
    .unwrap();

    // Verify every `includeDeprecated` argument has type `Boolean! = false`.
    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r#"
            {
                s: __type(name: "__Schema") { fields { name args { name defaultValue type { kind ofType { kind name } } } } }
                t: __type(name: "__Type") { fields { name args { name defaultValue type { kind ofType { kind name } } } } }
                f: __type(name: "__Field") { fields { name args { name defaultValue type { kind ofType { kind name } } } } }
                d: __type(name: "__Directive") { fields { name args { name defaultValue type { kind ofType { kind name } } } } }
                loc: __type(name: "__DirectiveLocation") { enumValues { name } }
            }
            "#,
        ),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let data = resp.data.unwrap();
    let root = data.as_object().unwrap();

    let assert_non_null_include_deprecated = |alias: &str, field_name: &str| {
        let field = root
            .get(alias)
            .unwrap()
            .as_object()
            .unwrap()
            .get("fields")
            .unwrap()
            .as_list()
            .unwrap()
            .iter()
            .find(|f| f.as_object().unwrap().get("name").unwrap().as_str() == Some(field_name))
            .unwrap()
            .as_object()
            .unwrap();
        let arg = field
            .get("args")
            .unwrap()
            .as_list()
            .unwrap()
            .iter()
            .find(|a| {
                a.as_object().unwrap().get("name").unwrap().as_str() == Some("includeDeprecated")
            })
            .unwrap()
            .as_object()
            .unwrap();
        assert_eq!(arg.get("defaultValue"), Some(&Value::from("false")));
        let ty = arg.get("type").unwrap().as_object().unwrap();
        assert_eq!(ty.get("kind"), Some(&Value::Enum("NON_NULL".to_owned())));
        let of_type = ty.get("ofType").unwrap().as_object().unwrap();
        assert_eq!(of_type.get("kind"), Some(&Value::Enum("SCALAR".to_owned())));
        assert_eq!(of_type.get("name"), Some(&Value::from("Boolean")));
    };

    assert_non_null_include_deprecated("s", "directives");
    assert_non_null_include_deprecated("t", "fields");
    assert_non_null_include_deprecated("t", "enumValues");
    assert_non_null_include_deprecated("t", "inputFields");
    assert_non_null_include_deprecated("f", "args");
    assert_non_null_include_deprecated("d", "args");

    let loc_values: Vec<&str> = root
        .get("loc")
        .unwrap()
        .as_object()
        .unwrap()
        .get("enumValues")
        .unwrap()
        .as_list()
        .unwrap()
        .iter()
        .map(|v| {
            v.as_object()
                .unwrap()
                .get("name")
                .unwrap()
                .as_str()
                .unwrap()
        })
        .collect();
    assert!(loc_values.contains(&"DIRECTIVE_DEFINITION"));

    // Literal `null` for `Boolean! = false` must fail validation.
    let null_lit = execute(
        &schema,
        ExecutionRequest::new("{ __schema { directives(includeDeprecated: null) { name } } }"),
    )
    .await;
    assert!(!null_lit.is_ok(), "literal null must fail validation");

    // Nullable variable `$inc: Boolean` passed to `includeDeprecated: Boolean! = false`:
    // omitted variable uses default `false`; explicit `null` fails coercion on both paths.
    let var_query =
        "query($inc: Boolean) { __schema { directives(includeDeprecated: $inc) { name } } }";
    for instrumented in [false, true] {
        let mut omitted_req = ExecutionRequest::new(var_query);
        let mut null_req = ExecutionRequest::new(var_query).variable("inc", Value::Null);
        if instrumented {
            omitted_req = omitted_req.instrumentation(Arc::new(IntrospectionFallbackHook));
            null_req = null_req.instrumentation(Arc::new(IntrospectionFallbackHook));
        }

        let omitted_resp = execute(&schema, omitted_req).await;
        assert!(omitted_resp.is_ok(), "{:?}", omitted_resp.errors);
        let omitted_json = omitted_resp.data.unwrap().to_json_string();
        assert!(!omitted_json.contains(r#""name":"old""#));

        let null_resp = execute(&schema, null_req).await;
        assert!(
            !null_resp.is_ok(),
            "explicit null variable for includeDeprecated: Boolean! must error (instrumented={instrumented})"
        );
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn nested_lists_subset_reordered_aliased_heterogeneous_and_error_paths() {
    let sdl = r"
        enum Genre { FICTION MYSTERY SCIENCE }
        type Query {
            authors: [Author!]!
            mixed: [Book]!
        }
        type Author {
            id: ID!
            name: String!
            books: [Book]!
        }
        type Book {
            id: ID!
            title: String!
            year: Int!
            pages: Int
            rating: Float!
            genre: Genre!
        }
    ";

    let schema = SchemaBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "authors", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("id", Value::from("1")),
                    ("name", Value::from("Ada")),
                    ("n", Value::Int(1)),
                ]),
                Value::object([
                    ("id", Value::from("2")),
                    ("name", Value::from("Grace")),
                    ("n", Value::Int(2)),
                ]),
            ]))
        })
        .sync_resolver("Author", "books", |ctx| {
            let n = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("n"))
                .and_then(Value::as_i64)
                .unwrap();
            if n == 1 {
                // Homogeneous layout, then reordered/missing nullable field, then invalid non-null error.
                Ok(Value::List(vec![
                    Value::object([
                        ("id", Value::from("10")),
                        ("title", Value::from("B10")),
                        ("year", Value::Int(1990)),
                        ("pages", Value::Int(200)),
                        ("rating", Value::Float(4.5)),
                        ("genre", Value::Enum("SCIENCE".to_owned())),
                        ("extra", Value::Int(99)),
                    ]),
                    Value::object([
                        ("genre", Value::String("MYSTERY".to_owned())),
                        ("year", Value::Int(1995)),
                        ("id", Value::Int(11)),
                        ("title", Value::from("B11")),
                        ("rating", Value::Float(0.25)),
                    ]),
                ]))
            } else {
                // Triggers multiple sibling non-null errors inside the nested list after path downgrade.
                Ok(Value::List(vec![Value::object([
                    ("id", Value::from("20")),
                    ("genre", Value::Enum("INVALID".to_owned())),
                ])]))
            }
        })
        .sync_resolver("Query", "mixed", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("id", Value::from("1")),
                    ("title", Value::from("First")),
                    ("year", Value::Int(2000)),
                    ("rating", Value::Float(1.0)),
                    ("genre", Value::Enum("FICTION".to_owned())),
                ]),
                Value::Null,
                Value::object([
                    ("genre", Value::Enum("SCIENCE".to_owned())),
                    ("rating", Value::Float(2.5)),
                    ("year", Value::Int(2005)),
                    ("title", Value::from("Third")),
                    ("id", Value::from("3")),
                ]),
            ]))
        })
        .build()
        .expect("valid schema");

    // 1. Subset + reordered + aliased + custom-before-default ordering on Author.
    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r"{
                authors {
                    written: books {
                        g: genre
                        y: year
                        pages
                        id
                        t: title
                    }
                    authorName: name
                    id
                }
            }",
        ),
    )
    .await;
    // Author[1].books[0] misses non-null `title`, `year`, and has invalid enum `genre`:
    // all three errors must be reported with exact full paths despite lazy path downgrade.
    assert_eq!(resp.errors.len(), 3, "errors: {:?}", resp.errors);
    let paths: Vec<Vec<PathSegment>> = resp.errors.iter().map(|e| e.path.clone()).collect();
    assert!(
        paths.contains(&vec![
            PathSegment::Field("authors".to_owned()),
            PathSegment::Index(1),
            PathSegment::Field("written".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("g".to_owned()),
        ]),
        "paths: {paths:?}"
    );
    assert!(
        paths.contains(&vec![
            PathSegment::Field("authors".to_owned()),
            PathSegment::Index(1),
            PathSegment::Field("written".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("y".to_owned()),
        ]),
        "paths: {paths:?}"
    );
    assert!(
        paths.contains(&vec![
            PathSegment::Field("authors".to_owned()),
            PathSegment::Index(1),
            PathSegment::Field("written".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("t".to_owned()),
        ]),
        "paths: {paths:?}"
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"authors":[{"written":[{"g":"SCIENCE","y":1990,"pages":200,"id":"10","t":"B10"},{"g":"MYSTERY","y":1995,"pages":null,"id":"11","t":"B11"}],"authorName":"Ada","id":"1"},{"written":[null],"authorName":"Grace","id":"2"}]}"#
    );

    // 2. Heterogeneous nullable list with reverse field selection.
    let mixed_resp = execute(
        &schema,
        ExecutionRequest::new("{ mixed { genre rating id } }"),
    )
    .await;
    assert!(mixed_resp.is_ok(), "{:?}", mixed_resp.errors);
    assert_eq!(
        mixed_resp.data.unwrap().to_json_string(),
        r#"{"mixed":[{"genre":"FICTION","rating":1,"id":"1"},null,{"genre":"SCIENCE","rating":2.5,"id":"3"}]}"#
    );
}

#[tokio::test]
async fn large_object_in_place_compaction_preserves_hashed_ordered_map_invariant() {
    use std::fmt::Write as _;

    // > 12 fields exercises OrderedMap's boxed HashIndex mode in execute_all_leaf_entries_in_place.
    let mut fields = String::new();
    for i in 0..16 {
        let _ = write!(fields, "f{i}: Int! ");
    }
    let sdl = format!("type Query {{ items: [Wide!]! }} type Wide {{ {fields} }}");
    let schema = SchemaBuilder::new()
        .add_sdl(&sdl)
        .sync_resolver("Query", "items", |_| {
            let make = |offset: i64| {
                Value::object((0..16).map(|i| (format!("f{i}"), Value::Int(offset + i))))
            };
            Ok(Value::List(vec![make(0), make(100)]))
        })
        .build()
        .expect("valid wide schema");

    // Select 14 fields in reversed order so both input (>12) and output (>12) stay in Hashed mode.
    let mut sel = String::new();
    for i in (0..14).rev() {
        let _ = write!(sel, "f{i} ");
    }
    let resp = execute(
        &schema,
        ExecutionRequest::new(format!("{{ items {{ {sel} }} }}")),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let data = resp.data.unwrap();
    let items = data
        .as_object()
        .unwrap()
        .get("items")
        .unwrap()
        .as_list()
        .unwrap();
    for (idx, offset) in [0_i64, 100].into_iter().enumerate() {
        let map = items[idx].as_object().unwrap();
        assert_eq!(map.len(), 14);
        for i in 0..14_i64 {
            assert_eq!(map.get(&format!("f{i}")), Some(&Value::Int(offset + i)));
        }
    }
}
