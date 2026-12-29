//! Schema building and validation tests ported from `graphql-js`
//! (`buildASTSchema-test.ts` and `validateSchema-test.ts`).

use artemis_core::{
    FieldDef, FieldError, ObjectType, ScalarCoercer, Schema, SchemaBuilder, TypeDef, TypeRef, Value,
};

#[test]
fn builds_simple_schema_from_sdl() {
    let schema = Schema::from_sdl(
        r#"
        "Root query type"
        type Query {
            hello: String
            answer: Int!
            tags: [String!]!
        }
        "#,
    )
    .expect("valid schema");

    assert_eq!(schema.query_type_name(), "Query");
    assert_eq!(schema.mutation_type_name(), None);
    assert_eq!(schema.subscription_type_name(), None);
    let q = schema.query_type();
    assert_eq!(q.description.as_deref(), Some("Root query type"));
    assert_eq!(q.fields.len(), 3);
    assert_eq!(
        q.fields.get("tags").unwrap().ty,
        TypeRef::non_null(TypeRef::list(TypeRef::non_null(TypeRef::named("String"))))
    );
}

#[test]
fn builds_explicit_schema_definition_with_custom_roots() {
    let schema = Schema::from_sdl(
        r#"
        "Schema description"
        schema {
            query: MyQuery
            mutation: MyMutation
            subscription: MySub
        }

        type MyQuery { a: String }
        type MyMutation { b: Int }
        type MySub { c: Boolean }
        "#,
    )
    .expect("valid schema");

    assert_eq!(schema.description(), Some("Schema description"));
    assert_eq!(schema.query_type_name(), "MyQuery");
    assert_eq!(schema.mutation_type_name(), Some("MyMutation"));
    assert_eq!(schema.subscription_type_name(), Some("MySub"));
}

#[test]
fn builds_schema_with_extensions() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node { id: ID! }
            type Query { node(id: ID!): Node }
            type User implements Node { id: ID! name: String! }
            enum Role { ADMIN }
            union SearchResult = User
            input Filter { q: String }
            scalar DateTime
            ",
        )
        .add_sdl(
            r#"
            extend type User { email: String }
            extend type Query { users: [User!]! }
            extend enum Role { MEMBER }
            extend input Filter { limit: Int = 10 }
            extend scalar DateTime @specifiedBy(url: "https://scalars.graphql.org/andimarek/date-time")
            extend type Mutation { noop: Boolean }
            type Mutation { ping: String }
            "#,
        )
        .build()
        .expect("valid extended schema");

    let user = schema.type_def("User").unwrap().as_object().unwrap();
    assert!(user.fields.contains_key("email"));
    let role = schema.type_def("Role").unwrap().as_enum().unwrap();
    assert!(role.values.contains_key("MEMBER"));
    let dt = schema.type_def("DateTime").unwrap().as_scalar().unwrap();
    assert_eq!(
        dt.specified_by_url.as_deref(),
        Some("https://scalars.graphql.org/andimarek/date-time")
    );
    assert_eq!(schema.mutation_type_name(), Some("Mutation"));
}

#[test]
fn builds_schema_programmatically() {
    let mut fields = artemis_core::OrderedMap::new();
    fields.insert(
        "ping".to_owned(),
        FieldDef {
            name: "ping".to_owned(),
            description: Some("Health check".to_owned()),
            arguments: artemis_core::OrderedMap::new(),
            ty: TypeRef::non_null(TypeRef::named("String")),
            deprecation: None,
            directives: Vec::new(),
        },
    );

    let schema = Schema::builder()
        .description("Programmatic schema")
        .query_type("Query")
        .add_type(TypeDef::Object(ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .build()
        .expect("valid programmatic schema");

    assert_eq!(schema.description(), Some("Programmatic schema"));
    assert!(schema.query_type().fields.contains_key("ping"));
}

#[test]
fn rejects_missing_query_root_type() {
    let err = Schema::from_sdl("type Foo { bar: String }").unwrap_err();
    assert!(err.to_string().contains("Query root type must be provided"));
}

#[test]
fn rejects_non_object_root_types() {
    let err = Schema::from_sdl(
        r"
        schema {
            query: SomeInterface
            mutation: SomeUnion
            subscription: SomeEnum
        }
        interface SomeInterface { id: ID }
        type A { id: ID }
        union SomeUnion = A
        enum SomeEnum { X }
        ",
    )
    .unwrap_err();

    let msg = err.to_string();
    assert!(msg.contains("Query root type must be Object type"));
    assert!(msg.contains("Mutation root type must be Object type"));
    assert!(msg.contains("Subscription root type must be Object type"));
}

#[test]
fn rejects_duplicate_types_and_reserved_dunder_names() {
    let err = Schema::from_sdl(
        r"
        type Query { __bad: String }
        type Foo { a: String }
        type Foo { b: Int }
        type __Custom { x: Int }
        ",
    )
    .unwrap_err();

    let msg = err.to_string();
    assert!(msg.contains("There can be only one type named \"Foo\""));
    assert!(msg.contains("__bad"));
    assert!(msg.contains("__Custom"));
}

#[test]
fn validates_interface_implementation_and_covariance() {
    // Valid covariant return type (Object subtype of Interface, NonNull subtype of Nullable)
    let valid = Schema::from_sdl(
        r"
        interface Node { id: ID! }
        interface NamedNode implements Node { id: ID! name: String }
        type User implements Node & NamedNode {
            id: ID!
            name: String!
            extra(opt: Int): String
        }
        type Query { user: User }
        ",
    );
    assert!(valid.is_ok(), "unexpected error: {:?}", valid.err());

    // Missing transitive interface
    let err = Schema::from_sdl(
        r"
        interface A { a: String }
        interface B implements A { a: String b: String }
        type Obj implements B { a: String b: String }
        type Query { obj: Obj }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("must implement \"A\""));

    // Incompatible field return type
    let err = Schema::from_sdl(
        r"
        interface I { x: String! }
        type O implements I { x: String }
        type Query { o: O }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("expects type \"String!\""));

    // Missing interface argument or added required argument
    let err = Schema::from_sdl(
        r"
        interface I { f(a: Int): String }
        type O implements I { f(a: Int, b: String!): String }
        type Query { o: O }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("required type \"String!\""));
}

#[test]
fn validates_unions_enums_and_input_output_positions() {
    // Union member must be Object
    let err = Schema::from_sdl(
        r"
        interface I { a: String }
        union U = I
        type Query { u: U }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("can only include Object types"));

    // Input type used as field output type
    let err = Schema::from_sdl(
        r"
        input In { x: Int }
        type Query { bad: In }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("must be Output Type"));

    // Output type used as argument input type
    let err = Schema::from_sdl(
        r"
        type Out { x: Int }
        type Query { bad(arg: Out): String }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("must be Input Type"));
}

#[test]
fn detects_non_null_input_object_cycles_and_allows_nullable_or_list_cycles() {
    let ok = Schema::from_sdl(
        r"
        input TreeNode {
            value: String!
            parent: TreeNode
            children: [TreeNode!]!
        }
        type Query { ok(n: TreeNode): Boolean }
        ",
    );
    assert!(ok.is_ok(), "unexpected error: {:?}", ok.err());

    let err = Schema::from_sdl(
        r"
        input A { b: B! }
        input B { a: A! }
        type Query { ok(a: A): Boolean }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("series of non-null fields"));
}

#[test]
fn validates_one_of_input_object_rules() {
    let ok = Schema::from_sdl(
        r"
        input UserBy @oneOf {
            id: ID
            email: String
        }
        type Query { user(by: UserBy!): String }
        ",
    );
    assert!(ok.is_ok());

    let err = Schema::from_sdl(
        r#"
        input BadOneOf @oneOf {
            id: ID!
            email: String = "a@b.com"
        }
        type Query { user(by: BadOneOf!): String }
        "#,
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("must be nullable"));
    assert!(msg.contains("cannot have a default value"));
}

#[test]
fn rejects_deprecated_required_argument_without_default() {
    let err = Schema::from_sdl(
        r"
        type Query {
            f(a: String! @deprecated): String
        }
        ",
    )
    .unwrap_err();
    assert!(err.to_string().contains("cannot be deprecated"));
}

#[test]
fn attaches_custom_scalar_coercer() {
    struct EvenInt;
    impl ScalarCoercer for EvenInt {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            self.parse_value(value)
        }
        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            match value.as_i64() {
                Some(n) if n % 2 == 0 => Ok(Value::Int(n)),
                _ => Err(FieldError::new("EvenInt must be an even integer")),
            }
        }
    }

    let ok = SchemaBuilder::new()
        .add_sdl("scalar EvenInt type Query { n(x: EvenInt = 4): EvenInt }")
        .scalar_coercer("EvenInt", EvenInt)
        .build();
    assert!(ok.is_ok());

    let bad = SchemaBuilder::new()
        .add_sdl("scalar EvenInt type Query { n(x: EvenInt = 3): EvenInt }")
        .scalar_coercer("EvenInt", EvenInt)
        .build();
    assert!(bad.is_err());
}

fn assert_valid_both(sdl: &str) {
    let via_sdl = Schema::from_sdl(sdl);
    assert!(
        via_sdl.is_ok(),
        "Schema::from_sdl unexpectedly rejected valid SDL:\n{sdl}\nerror: {:?}",
        via_sdl.err()
    );
    let doc = artemis_parser::parse_type_system(sdl)
        .into_result()
        .expect("parse_type_system");
    let via_ast = Schema::from_ast(&doc);
    assert!(
        via_ast.is_ok(),
        "Schema::from_ast unexpectedly rejected valid SDL:\n{sdl}\nerror: {:?}",
        via_ast.err()
    );
}

fn assert_invalid_both(sdl: &str, expected_substr: &str) {
    let err_sdl = Schema::from_sdl(sdl).unwrap_err_or_panic(sdl, "Schema::from_sdl");
    assert!(
        err_sdl.to_string().contains(expected_substr),
        "Schema::from_sdl error did not contain {expected_substr:?}:\nactual: {err_sdl}\nsdl: {sdl}"
    );
    let doc = artemis_parser::parse_type_system(sdl)
        .into_result()
        .expect("parse_type_system");
    let err_ast = Schema::from_ast(&doc).unwrap_err_or_panic(sdl, "Schema::from_ast");
    assert!(
        err_ast.to_string().contains(expected_substr),
        "Schema::from_ast error did not contain {expected_substr:?}:\nactual: {err_ast}\nsdl: {sdl}"
    );
}

trait ExpectErrExt<E> {
    fn unwrap_err_or_panic(self, sdl: &str, path: &str) -> E;
}

impl<T, E> ExpectErrExt<E> for Result<T, E> {
    fn unwrap_err_or_panic(self, sdl: &str, path: &str) -> E {
        match self {
            Ok(_) => panic!("{path} unexpectedly accepted invalid SDL:\n{sdl}"),
            Err(e) => e,
        }
    }
}

#[test]
fn rejects_builtin_type_redefinitions() {
    assert_invalid_both(
        "enum Boolean { YES NO } type Query { a: Int }",
        "cannot redefine built-in scalar",
    );
    assert_invalid_both(
        "type Int { a: String } type Query { a: String }",
        "cannot redefine built-in scalar",
    );
    assert_invalid_both(
        "scalar String type Query { a: Int }",
        "cannot redefine built-in scalar",
    );
    assert_invalid_both(
        "input ID { a: Int } type Query { f(i: ID): Int }",
        "cannot redefine built-in scalar",
    );

    assert_valid_both("enum Bool { YES NO } type Query { a: Int }");
    assert_valid_both("scalar Str type Query { a: Int }");
}

#[test]
fn rejects_duplicate_root_operation_types() {
    assert_invalid_both(
        "schema { query: Q mutation: Q } type Q { a: Int }",
        "root types must be unique",
    );
    assert_invalid_both(
        "schema { query: Q subscription: Q } type Q { a: Int }",
        "root types must be unique",
    );
    assert_invalid_both(
        "schema { query: Q mutation: M subscription: M } type Q { a: Int } type M { a: Int }",
        "root types must be unique",
    );
    assert_invalid_both(
        "schema { query: Query } type Query { a: Int } extend schema { mutation: Query }",
        "root types must be unique",
    );

    assert_valid_both(
        "schema { query: Q mutation: M subscription: S } type Q { a: Int } type M { a: Int } type S { a: Int }",
    );
    assert_valid_both(
        "schema { query: Query } type Query { a: Int } type M { a: Int } extend schema { mutation: M }",
    );
}

#[test]
fn rejects_deprecated_implementation_field_when_interface_field_is_not_deprecated() {
    assert_invalid_both(
        "interface I { f: Int } type Query implements I { f: Int @deprecated }",
        "cannot be deprecated because interface field",
    );
    assert_invalid_both(
        "interface J { f: Int } interface I implements J { f: Int @deprecated } type Query implements I & J { f: Int }",
        "cannot be deprecated because interface field",
    );

    assert_valid_both(
        "interface I { f: Int @deprecated } type Query implements I { f: Int @deprecated }",
    );
    assert_valid_both("interface I { f: Int @deprecated } type Query implements I { f: Int }");
}

#[test]
fn allows_implementer_deprecation_when_opted_in_and_preserves_other_checks() {
    use artemis_core::SchemaValidationOptions;

    let opts = SchemaValidationOptions::new().allow_implementer_deprecation(true);
    assert!(opts.allows_implementer_deprecation());
    assert!(!SchemaValidationOptions::default().allows_implementer_deprecation());

    // Object -> interface implementer-only @deprecated is rejected by default and accepted with opt-in.
    let obj_sdl = "interface I { f: Int } type Query implements I { f: Int @deprecated }";
    assert!(
        SchemaBuilder::new()
            .add_sdl(obj_sdl)
            .validation_options(SchemaValidationOptions::default())
            .build()
            .is_err()
    );
    SchemaBuilder::new()
        .add_sdl(obj_sdl)
        .validation_options(opts)
        .build()
        .expect("object implementer @deprecated should be allowed when opted in");

    // Interface -> interface implementer-only @deprecated is accepted with opt-in.
    let iface_sdl = "interface J { f: Int } interface I implements J { f: Int @deprecated } type Query implements I & J { f: Int @deprecated }";
    assert!(Schema::from_sdl(iface_sdl).is_err());
    SchemaBuilder::new()
        .add_sdl(iface_sdl)
        .validation_options(opts)
        .build()
        .expect("interface implementer @deprecated should be allowed when opted in");

    // Genuine interface contract violations are still rejected.
    let missing_field = SchemaBuilder::new()
        .add_sdl("interface I { f: Int g: String } type Query implements I { f: Int @deprecated }")
        .validation_options(opts)
        .build()
        .unwrap_err();
    assert!(
        missing_field
            .to_string()
            .contains("Interface field \"I.g\" expected"),
        "{missing_field}"
    );

    let wrong_type = SchemaBuilder::new()
        .add_sdl("interface I { f: Int } type Query implements I { f: String @deprecated }")
        .validation_options(opts)
        .build()
        .unwrap_err();
    assert!(
        wrong_type
            .to_string()
            .contains("expects type \"Int\" but \"Query.f\" is type \"String\""),
        "{wrong_type}"
    );

    let missing_arg = SchemaBuilder::new()
        .add_sdl("interface I { f(x: Int): Int } type Query implements I { f: Int @deprecated }")
        .validation_options(opts)
        .build()
        .unwrap_err();
    assert!(
        missing_arg
            .to_string()
            .contains("Interface field argument \"I.f(x:)\" expected"),
        "{missing_arg}"
    );
}

#[test]
fn implementer_deprecation_opt_in_keeps_every_other_interface_check() {
    use artemis_core::SchemaValidationOptions;

    // Usable in const context; the setter can also restore the strict default.
    const OPTS: SchemaValidationOptions =
        SchemaValidationOptions::new().allow_implementer_deprecation(true);
    assert_eq!(
        OPTS.allow_implementer_deprecation(false),
        SchemaValidationOptions::default()
    );

    // (field of `J`, field of its implementer `T`, the only expected error)
    let cases = [
        (
            "f: Int g: Int",
            "f: Int @deprecated",
            "Interface field \"J.g\" expected but \"T\" does not provide it.",
        ),
        (
            "f: Int",
            "f: String @deprecated",
            "Interface field \"J.f\" expects type \"Int\" but \"T.f\" is type \"String\".",
        ),
        (
            "f: Int!",
            "f: Int @deprecated",
            "Interface field \"J.f\" expects type \"Int!\" but \"T.f\" is type \"Int\".",
        ),
        (
            "f(x: Int): Int",
            "f: Int @deprecated",
            "Interface field argument \"J.f(x:)\" expected but \"T.f\" does not provide it.",
        ),
        (
            "f(x: Int): Int",
            "f(x: String): Int @deprecated",
            "Interface field argument \"J.f(x:)\" expects type \"Int\" but \"T.f(x:)\" is type \"String\".",
        ),
        (
            "f: Int",
            "f(y: Int!): Int @deprecated",
            "Object field argument \"T.f(y:)\" is of required type \"Int!\" but is not also provided by the Interface field \"J.f\".",
        ),
    ];
    for kind in ["type", "interface"] {
        for (iface_fields, impl_fields, expected) in cases {
            let sdl = format!(
                "type Query {{ a: Int }} interface J {{ {iface_fields} }} {kind} T implements J {{ {impl_fields} }}"
            );
            let err = SchemaBuilder::new()
                .add_sdl(&sdl)
                .validation_options(OPTS)
                .build()
                .unwrap_err();
            let messages: Vec<&str> = err.errors.iter().map(|e| e.message.as_str()).collect();
            assert_eq!(messages, [expected], "{sdl}");
        }
    }
}

#[test]
fn implementer_deprecation_opt_in_covers_extensions_and_multiple_interfaces() {
    use artemis_core::SchemaValidationOptions;

    let sdl = "
        type Query { a: Int }
        interface A { f: Int }
        interface B { f: Int g: Int }
        interface I { a: Int }
        extend interface I implements A { f: Int @deprecated }
        type T { a: Int }
        extend type T implements A & B { f: Int @deprecated g: Int @deprecated }
    ";
    let err = Schema::from_sdl(sdl).unwrap_err();
    let mut messages: Vec<&str> = err.errors.iter().map(|e| e.message.as_str()).collect();
    messages.sort_unstable();
    assert_eq!(
        messages,
        [
            "Interface field \"I.f\" cannot be deprecated because interface field \"A.f\" is not deprecated.",
            "Object field \"T.f\" cannot be deprecated because interface field \"A.f\" is not deprecated.",
            "Object field \"T.f\" cannot be deprecated because interface field \"B.f\" is not deprecated.",
            "Object field \"T.g\" cannot be deprecated because interface field \"B.g\" is not deprecated.",
        ]
    );

    let schema = SchemaBuilder::new()
        .add_sdl(sdl)
        .validation_options(SchemaValidationOptions::new().allow_implementer_deprecation(true))
        .build()
        .expect("extension fields should be allowed when opted in");
    let t = schema.type_def("T").and_then(TypeDef::as_object).unwrap();
    assert!(t.fields.get("f").unwrap().deprecation.is_some());
}

#[test]
fn rejects_one_of_on_input_object_extension() {
    assert_invalid_both(
        "input In { a: Int } type Query { f(i: In): Int } extend input In @oneOf",
        "cannot apply the \"@oneOf\" directive",
    );
    assert_invalid_both(
        "input In { a: Int b: String } type Query { f(i: In): Int } extend input In @oneOf { c: Int }",
        "cannot apply the \"@oneOf\" directive",
    );

    assert_valid_both(
        "input In @oneOf { a: Int } type Query { f(i: In): Int } extend input In { b: String }",
    );
}

#[test]
fn rejects_specified_by_on_builtin_scalars() {
    assert_invalid_both(
        r#"type Query { a: Int } extend scalar Int @specifiedBy(url: "https://example.com/int")"#,
        "Built-in scalar \"Int\" cannot have a \"@specifiedBy\" directive",
    );
    assert_invalid_both(
        r#"type Query { a: String } extend scalar String @specifiedBy(url: "https://example.com/string")"#,
        "Built-in scalar \"String\" cannot have a \"@specifiedBy\" directive",
    );

    assert_valid_both(
        r#"scalar Custom type Query { a: Custom } extend scalar Custom @specifiedBy(url: "https://example.com/custom")"#,
    );
}

#[test]
fn rejects_unbreakable_one_of_input_object_cycles() {
    assert_invalid_both(
        "input A @oneOf { b: B } input B @oneOf { a: A } type Query { f(a: A): Int }",
        "unbreakable cycle",
    );
    assert_invalid_both(
        "input First @oneOf { second: Second } input Second { first: First! } type Query { f(e: First): Int }",
        "unbreakable cycle",
    );
    assert_invalid_both(
        "input A @oneOf { b: B } input B { c: Int } type Query { f(a: A): Int } extend input B { a: A! }",
        "unbreakable cycle",
    );

    assert_valid_both(
        "input A @oneOf { b: B } input B @oneOf { a: [A] } type Query { f(a: A): Int }",
    );
    assert_valid_both(
        "input First @oneOf { second: Second value: String } input Second { first: First! } type Query { f(e: First): Int }",
    );
    assert_valid_both(
        "input A @oneOf { b: B } input B { c: Int } type Query { f(a: A): Int } extend input B { a: A }",
    );
}

#[test]
fn rejects_undefined_directives_in_sdl() {
    assert_invalid_both(
        "type Query @undefinedInThisSchema { a: Int }",
        "Unknown directive \"@undefinedInThisSchema\"",
    );
    assert_invalid_both(
        "type Query { a: Int } extend type Query @undefinedInThisSchema",
        "Unknown directive \"@undefinedInThisSchema\"",
    );

    assert_valid_both(
        "directive @definedInThisSchema on OBJECT type Query @definedInThisSchema { a: Int }",
    );
    assert_valid_both("type Query { a: Int @deprecated }");
}

#[test]
fn rejects_directives_applied_in_invalid_locations() {
    assert_invalid_both(
        "directive @d on FIELD type Query { a: Int @d }",
        "may not be used on FIELD_DEFINITION",
    );
    assert_invalid_both("type Query @oneOf { a: Int }", "may not be used on OBJECT");
    assert_invalid_both(
        "directive @d on FIELD directive @e @d on FIELD type Query { a: Int }",
        "may not be used on DIRECTIVE_DEFINITION",
    );
    assert_invalid_both(
        "directive @d on FIELD directive @e on FIELD type Query { a: Int } extend directive @d @e",
        "may not be used on DIRECTIVE_DEFINITION",
    );

    assert_valid_both("directive @d on FIELD_DEFINITION type Query { a: Int @d }");
    assert_valid_both("directive @d @deprecated on FIELD type Query { a: Int }");
    assert_valid_both(
        "directive @d on FIELD directive @e on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @e",
    );
}

#[test]
fn rejects_repeated_and_reapplied_non_repeatable_directives() {
    // Same definition / same extension (DIRECTIVE_NOT_REPEATED)
    assert_invalid_both(
        "type Query { a: Int @deprecated @deprecated }",
        "can only be used once at this location",
    );
    assert_invalid_both(
        "directive @d on OBJECT type Query @d @d { a: Int }",
        "can only be used once at this location",
    );
    assert_invalid_both(
        "directive @d on OBJECT type Query { a: Int } extend type Query @d @d",
        "can only be used once at this location",
    );

    // Reapplied across definition and extension (EXTENSION_DIRECTIVES_NOT_REAPPLIED)
    assert_invalid_both(
        "directive @d on OBJECT type Query @d { a: Int } extend type Query @d",
        "can only be used once at this location",
    );
    assert_invalid_both(
        "directive @d on SCHEMA schema @d { query: Query } type Query { a: Int } extend schema @d",
        "can only be used once at this location",
    );
    assert_invalid_both(
        "directive @d on OBJECT type Query { a: Int } extend type Query @d extend type Query @d",
        "can only be used once at this location",
    );

    // Reapplied on directive extension (DIRECTIVE_EXTENSION_NOT_REAPPLIED)
    assert_invalid_both(
        r#"directive @d @deprecated on FIELD type Query { a: Int } extend directive @d @deprecated(reason: "x")"#,
        "can only be used once at this location",
    );
    assert_invalid_both(
        "directive @e on DIRECTIVE_DEFINITION directive @d on FIELD type Query { a: Int } extend directive @d @e extend directive @d @e",
        "can only be used once at this location",
    );

    // Near-misses with repeatable directives
    assert_valid_both("directive @d repeatable on OBJECT type Query @d @d { a: Int }");
    assert_valid_both(
        "directive @d repeatable on OBJECT type Query @d { a: Int } extend type Query @d",
    );
    assert_valid_both(
        "directive @e repeatable on DIRECTIVE_DEFINITION directive @d @e on FIELD type Query { a: Int } extend directive @d @e",
    );
}

#[test]
fn validates_applied_directive_arguments() {
    assert_invalid_both(
        "scalar S @specifiedBy type Query { a: S }",
        "is required, but it was not provided",
    );
    assert_invalid_both(
        "type Query { a: Int @deprecated(reason: null) }",
        "Invalid argument \"reason\" on directive \"@deprecated\"",
    );
    assert_invalid_both(
        "type Query { a: Int @deprecated(reason: 1) }",
        "Invalid argument \"reason\" on directive \"@deprecated\"",
    );
    assert_invalid_both(
        r#"type Query { a: Int @deprecated(why: "x") }"#,
        "Unknown argument \"why\" on directive \"@deprecated\"",
    );
    assert_invalid_both(
        r#"type Query { a: Int @deprecated(reason: "x", reason: "y") }"#,
        "There can be only one argument named \"reason\" on directive \"@deprecated\"",
    );
    assert_invalid_both(
        "input In { a: Int! } directive @d(x: In) on OBJECT type Query @d(x: {}) { a: Int }",
        "Invalid argument \"x\" on directive \"@d\"",
    );
    assert_invalid_both(
        r#"enum E { A } directive @d(e: E) on OBJECT type Query @d(e: "A") { a: Int }"#,
        "Invalid argument \"e\" on directive \"@d\"",
    );

    assert_valid_both(r#"scalar S @specifiedBy(url: "https://example.com") type Query { a: S }"#);
    assert_valid_both("type Query { a: Int @deprecated }");
    assert_valid_both(
        "input In { a: Int! } directive @d(x: In) on OBJECT type Query @d(x: { a: 1 }) { a: Int }",
    );
    assert_valid_both("enum E { A } directive @d(e: E) on OBJECT type Query @d(e: A) { a: Int }");
}

#[test]
fn rejects_direct_and_indirect_directive_self_references() {
    // DIRECTIVE_USES_ITSELF
    assert_invalid_both(
        "directive @d @d on DIRECTIVE_DEFINITION type Query { a: Int }",
        "cannot reference itself directly",
    );
    assert_invalid_both(
        "directive @d(arg: String @d) on ARGUMENT_DEFINITION type Query { a: Int }",
        "cannot reference itself directly",
    );

    // DIRECTIVE_REFERENCES_ITSELF_INDIRECTLY
    assert_invalid_both(
        "directive @a @b on DIRECTIVE_DEFINITION directive @b @a on DIRECTIVE_DEFINITION type Query { a: Int }",
        "cannot reference itself indirectly",
    );
    assert_invalid_both(
        "directive @d(a: Int @e) on ARGUMENT_DEFINITION directive @e(b: Int @d) on ARGUMENT_DEFINITION type Query { a: Int }",
        "cannot reference itself indirectly",
    );
    assert_invalid_both(
        "directive @d(a: In) on INPUT_FIELD_DEFINITION input In { f: Int @d } type Query { a(x: In): Int }",
        "cannot reference itself indirectly",
    );
    assert_invalid_both(
        "directive @d(arg: Int @e) on ARGUMENT_DEFINITION | INPUT_FIELD_DEFINITION directive @e(arg: X) on ARGUMENT_DEFINITION directive @Y on INPUT_FIELD_DEFINITION input X { a: Y @Y } input Y { b: Int @d } type Query { a: Int }",
        "cannot reference itself indirectly",
    );

    // Near-misses
    assert_valid_both(
        "directive @a @b on DIRECTIVE_DEFINITION directive @b on DIRECTIVE_DEFINITION type Query { a: Int }",
    );
    assert_valid_both(
        "directive @d(a: In) on INPUT_FIELD_DEFINITION input In { f: Int } type Query { a(x: In): Int }",
    );
    assert_valid_both(
        "directive @d(arg: Int @e) on ARGUMENT_DEFINITION | INPUT_FIELD_DEFINITION directive @e(arg: X) on ARGUMENT_DEFINITION directive @Y on INPUT_FIELD_DEFINITION input X { a: Y @Y } input Y { b: Int } type Query { a: Int }",
    );
}

#[test]
fn validates_directive_extensions() {
    // DIRECTIVE_EXTENSION_DEFINED
    assert_invalid_both(
        "directive @e on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @e",
        "Cannot extend directive \"@d\" because it is not defined",
    );

    // DIRECTIVE_EXTENSION_USES_PREVIOUS
    assert_invalid_both(
        "directive @d on FIELD | DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @d",
        "cannot reference itself directly",
    );

    // DIRECTIVE_EXTENSION_REFERENCES_PREVIOUS
    assert_invalid_both(
        "directive @d on FIELD | DIRECTIVE_DEFINITION directive @e @d on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @e",
        "cannot reference itself indirectly",
    );
    assert_invalid_both(
        "directive @d on FIELD | DIRECTIVE_DEFINITION directive @e on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @e extend directive @e @d",
        "cannot reference itself indirectly",
    );
    assert_invalid_both(
        "directive @d on FIELD | INPUT_FIELD_DEFINITION directive @e(x: In) on DIRECTIVE_DEFINITION input In { f: Int @d } type Query { a(i: In): Int } extend directive @d @e",
        "cannot reference itself indirectly",
    );

    // Near-misses
    assert_valid_both(
        "directive @d on FIELD | DIRECTIVE_DEFINITION directive @e on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @d @e",
    );
    assert_valid_both(
        "directive @e on DIRECTIVE_DEFINITION type Query { a: Int } extend directive @deprecated @e",
    );
    assert_valid_both(
        "directive @d on FIELD | INPUT_FIELD_DEFINITION directive @e(x: In) on DIRECTIVE_DEFINITION input In { f: Int } type Query { a(i: In): Int } extend directive @d @e",
    );
}

fn directive_names(dirs: &[artemis_core::AppliedDirective]) -> Vec<&str> {
    dirs.iter().map(|d| d.name.as_str()).collect()
}

fn tag_arg_names(dirs: &[artemis_core::AppliedDirective]) -> Vec<&str> {
    dirs.iter().filter_map(|d| d.arg_str("name")).collect()
}

#[test]
fn tracks_base_vs_extension_directive_provenance() {
    use artemis_core::DirectiveScope;

    let sdl = r#"
        directive @tag(name: String!) repeatable on OBJECT | INTERFACE | FIELD_DEFINITION
        directive @baseMark on OBJECT | INTERFACE
        directive @typeMark on OBJECT | INTERFACE

        type Query @baseMark { publicHomepage: String }
        extend type Query { publicSearch(q: String!): String }
        extend type Query @tag(name: "internal") {
            adminDiagnostics: String
            adminAudit: String
        }
        extend type Query @typeMark
        extend type Query @tag(name: "beta") { betaFeature: String }

        interface Node @baseMark { id: ID! }
        extend interface Node @tag(name: "internal") { internalCode: String }
    "#;

    let parsed = artemis_parser::parse_type_system(sdl)
        .into_result()
        .expect("valid SDL");

    for schema in [
        Schema::from_sdl(sdl).expect("from_sdl"),
        Schema::from_ast(&parsed).expect("from_ast"),
    ] {
        assert_eq!(
            directive_names(&schema.query_type().directives),
            ["baseMark", "tag", "typeMark", "tag"]
        );
        assert_eq!(
            schema
                .type_wide_directives("Query")
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>(),
            ["baseMark", "typeMark"]
        );
        assert_eq!(
            schema.field_extension_directives("Query", "publicHomepage"),
            []
        );
        assert_eq!(
            schema.field_extension_directives("Query", "publicSearch"),
            []
        );
        assert_eq!(
            tag_arg_names(schema.field_extension_directives("Query", "adminDiagnostics")),
            ["internal"]
        );
        assert_eq!(
            tag_arg_names(schema.field_extension_directives("Query", "adminAudit")),
            ["internal"]
        );
        assert_eq!(
            tag_arg_names(schema.field_extension_directives("Query", "betaFeature")),
            ["beta"]
        );

        let blocks: Vec<(DirectiveScope, Vec<&str>)> = schema
            .type_directive_blocks("Query")
            .map(|(scope, dirs)| (scope, directive_names(dirs)))
            .collect();
        assert_eq!(
            blocks,
            vec![
                (DirectiveScope::Base, vec!["baseMark"]),
                (DirectiveScope::FieldExtension, vec!["tag"]),
                (DirectiveScope::TypeExtension, vec!["typeMark"]),
                (DirectiveScope::FieldExtension, vec!["tag"]),
            ]
        );

        assert_eq!(
            schema
                .type_wide_directives("Node")
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>(),
            ["baseMark"]
        );
        assert_eq!(schema.field_extension_directives("Node", "id"), []);
        assert_eq!(
            tag_arg_names(schema.field_extension_directives("Node", "internalCode")),
            ["internal"]
        );

        let printed = schema.to_sdl();
        assert!(
            !printed.contains("adminDiagnostics: String @tag"),
            "{printed}"
        );
        assert!(!printed.contains("betaFeature: String @tag"), "{printed}");
    }
}

#[test]
fn tracks_extension_directive_provenance_on_programmatic_base_type() {
    let mut fields = artemis_core::OrderedMap::new();
    fields.insert(
        "baseField".to_owned(),
        FieldDef {
            name: "baseField".to_owned(),
            description: None,
            arguments: artemis_core::OrderedMap::new(),
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let schema = Schema::builder()
        .add_sdl(
            r#"
            directive @tag(name: String!) repeatable on OBJECT | FIELD_DEFINITION
            extend type Query @tag(name: "internal") {
                extField: String
            }
            "#,
        )
        .add_type(TypeDef::Object(ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .build()
        .expect("programmatic + SDL extension builds");
    assert_eq!(schema.type_wide_directives("Query").count(), 0);
    assert_eq!(schema.field_extension_directives("Query", "baseField"), []);
    assert_eq!(
        tag_arg_names(schema.field_extension_directives("Query", "extField")),
        ["internal"]
    );
}

#[test]
fn directive_provenance_edge_cases() {
    use artemis_core::DirectiveScope;

    // Extension declared before base definition, base-only type, undirected
    // type, and extended scalar.
    let sdl = r#"
        directive @tag(name: String!) repeatable on OBJECT | SCALAR | FIELD_DEFINITION
        directive @baseMark on OBJECT | SCALAR

        extend type Query @tag(name: "internal") { admin: String }
        type Query @baseMark { public: String }

        type BaseOnly @baseMark { x: String }
        type Plain { x: String }

        scalar CustomScalar @baseMark
        extend scalar CustomScalar @tag(name: "internal")
    "#;
    let parsed = artemis_parser::parse_type_system(sdl)
        .into_result()
        .expect("valid SDL");

    for schema in [
        Schema::from_sdl(sdl).expect("from_sdl"),
        Schema::from_ast(&parsed).expect("from_ast"),
    ] {
        // Extension appearing before base definition still keeps Base(0..1)
        // separate from FieldExtension(1..2).
        let query_blocks: Vec<(DirectiveScope, Vec<&str>)> = schema
            .type_directive_blocks("Query")
            .map(|(scope, dirs)| (scope, directive_names(dirs)))
            .collect();
        assert_eq!(
            query_blocks,
            vec![
                (DirectiveScope::Base, vec!["baseMark"]),
                (DirectiveScope::FieldExtension, vec!["tag"]),
            ]
        );
        assert_eq!(
            schema
                .type_wide_directives("Query")
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>(),
            ["baseMark"]
        );
        assert_eq!(schema.field_extension_directives("Query", "public"), []);
        assert_eq!(
            tag_arg_names(schema.field_extension_directives("Query", "admin")),
            ["internal"]
        );
        assert_eq!(schema.field_extension_directives("Query", "missing"), []);

        // Base-only type yields one Base block; Plain and unknown types yield none.
        let base_only_blocks: Vec<(DirectiveScope, Vec<&str>)> = schema
            .type_directive_blocks("BaseOnly")
            .map(|(scope, dirs)| (scope, directive_names(dirs)))
            .collect();
        assert_eq!(
            base_only_blocks,
            vec![(DirectiveScope::Base, vec!["baseMark"])]
        );
        assert_eq!(schema.field_extension_directives("BaseOnly", "x"), []);
        assert_eq!(schema.type_directive_blocks("Plain").count(), 0);
        assert_eq!(schema.type_directive_blocks("NoSuchType").count(), 0);
        assert_eq!(schema.type_wide_directives("NoSuchType").count(), 0);
        assert_eq!(schema.field_extension_directives("NoSuchType", "x"), []);

        // Non-object/non-interface types expose all directives in one Base block.
        let scalar_blocks: Vec<(DirectiveScope, Vec<&str>)> = schema
            .type_directive_blocks("CustomScalar")
            .map(|(scope, dirs)| (scope, directive_names(dirs)))
            .collect();
        assert_eq!(
            scalar_blocks,
            vec![(DirectiveScope::Base, vec!["baseMark", "tag"])]
        );
        assert_eq!(
            schema
                .type_wide_directives("CustomScalar")
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>(),
            ["baseMark", "tag"]
        );
        assert_eq!(schema.field_extension_directives("CustomScalar", "x"), []);
    }
}

#[test]
fn tracks_extension_directive_provenance_on_programmatic_base_with_directives() {
    // Programmatic base type carrying its own base directives extended via SDL.
    let mut fields = artemis_core::OrderedMap::new();
    fields.insert(
        "baseField".to_owned(),
        FieldDef {
            name: "baseField".to_owned(),
            description: None,
            arguments: artemis_core::OrderedMap::new(),
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let schema = Schema::builder()
        .add_sdl(
            r#"
            directive @baseMark on OBJECT
            directive @tag(name: String!) repeatable on OBJECT | FIELD_DEFINITION
            extend type Query @tag(name: "internal") { extField: String }
            "#,
        )
        .add_type(TypeDef::Object(ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: vec![artemis_core::AppliedDirective {
                name: "baseMark".to_owned(),
                arguments: artemis_core::OrderedMap::new(),
            }],
        }))
        .build()
        .expect("programmatic base with directives + SDL extension builds");
    assert_eq!(
        schema
            .type_wide_directives("Query")
            .map(|d| d.name.as_str())
            .collect::<Vec<_>>(),
        ["baseMark"]
    );
    assert_eq!(schema.field_extension_directives("Query", "baseField"), []);
    assert_eq!(
        tag_arg_names(schema.field_extension_directives("Query", "extField")),
        ["internal"]
    );
}
