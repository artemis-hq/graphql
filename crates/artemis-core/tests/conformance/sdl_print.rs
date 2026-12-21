//! Tests for canonical `Schema::to_sdl()` printing.

use artemis_core::{
    AppliedDirective, Deprecation, DirectiveDef, EnumType, EnumValueDef, FieldDef, InputObjectType,
    InputValueDef, OrderedMap, ScalarType, Schema, SchemaBuilder, TypeDef, TypeRef, Value,
};
use artemis_parser as ast;

#[test]
#[allow(clippy::too_many_lines)]
fn to_sdl_omits_builtins_and_introspection_and_roundtrips() {
    let input = r#"
        "Custom auth directive"
        directive @auth(role: Role = USER, tags: [String!] = ["default"]) repeatable on FIELD_DEFINITION | OBJECT

        "ISO-8601 timestamp"
        scalar DateTime @specifiedBy(url: "https://scalars.graphql.org/andimarek/date-time")

        "User access roles"
        enum Role {
            "Administrator role"
            ADMIN
            "Standard user"
            USER
            LEGACY @deprecated(reason: "Use USER instead")
        }

        interface Node {
            id: ID!
        }

        interface Timestamped implements Node {
            id: ID!
            createdAt: DateTime!
        }

        "A user account"
        type User implements Node & Timestamped @auth(role: ADMIN, tags: ["core"]) {
            id: ID!
            createdAt: DateTime!
            "Display name"
            name(uppercase: Boolean = false, limit: Int = 10, ratio: Float = 1.5): String!
            oldField: String @deprecated
        }

        type Bot implements Node {
            id: ID!
            handle: String!
        }

        union Actor = User | Bot

        input FilterInput {
            role: Role = USER
            active: Boolean = true
        }

        input LookupInput @oneOf {
            id: ID
            handle: String
        }

        type Query {
            actor(lookup: LookupInput!, filter: FilterInput = { role: ADMIN, active: true }): Actor
            users(limit: Int = 20): [User!]!
        }
    "#;

    let schema = Schema::from_sdl(input).expect("valid schema");
    let sdl = schema.to_sdl();

    // Built-in scalars, built-in directives, and introspection types must be omitted.
    for forbidden in [
        "scalar String",
        "scalar Int",
        "scalar Float",
        "scalar Boolean",
        "scalar ID",
        "directive @include",
        "directive @skip",
        "directive @deprecated",
        "directive @specifiedBy",
        "directive @oneOf",
        "__Schema",
        "__Type",
        "__Field",
        "__InputValue",
        "__EnumValue",
        "__Directive",
        "__TypeKind",
        "__DirectiveLocation",
    ] {
        assert!(
            !sdl.contains(forbidden),
            "printed SDL must omit `{forbidden}`:\n{sdl}"
        );
    }

    // Default root names without schema description/directives omit `schema { ... }`.
    assert!(
        !sdl.contains("schema {"),
        "default Query root should omit redundant schema block:\n{sdl}"
    );

    // Must preserve user types, directives, descriptions, defaults, and applied directives.
    assert!(sdl.contains("directive @auth("), "{sdl}");
    assert!(
        sdl.contains("repeatable on FIELD_DEFINITION | OBJECT"),
        "{sdl}"
    );
    assert!(
        sdl.contains(
            "scalar DateTime @specifiedBy(url: \"https://scalars.graphql.org/andimarek/date-time\")"
        ),
        "{sdl}"
    );
    assert!(
        sdl.contains(
            "type User implements Node & Timestamped @auth(role: ADMIN, tags: [\"core\"])"
        ),
        "{sdl}"
    );
    assert!(sdl.contains("input LookupInput @oneOf"), "{sdl}");
    assert!(sdl.contains("union Actor = User | Bot"), "{sdl}");
    assert!(
        sdl.contains("LEGACY @deprecated(reason: \"Use USER instead\")"),
        "{sdl}"
    );
    assert!(
        sdl.contains("oldField: String @deprecated\n")
            || sdl.contains("oldField: String @deprecated "),
        "{sdl}"
    );
    assert!(sdl.contains("User access roles"), "{sdl}");

    // Must parse cleanly and round-trip idempotently.
    ast::parse_type_system(&sdl)
        .into_result()
        .expect("printed SDL must parse");
    let reparsed = Schema::from_sdl(&sdl).expect("printed SDL must build valid Schema");
    assert_eq!(reparsed.to_sdl(), sdl, "Schema::to_sdl must be idempotent");
}

#[test]
fn to_sdl_is_deterministic_across_source_orderings() {
    let order_a = "
        directive @zeta on OBJECT
        directive @alpha on FIELD_DEFINITION
        scalar URL
        enum Status { ACTIVE INACTIVE }
        type Zeta { id: ID! }
        type Alpha { id: ID! status: Status url: URL }
        type Query { a: Alpha z: Zeta }
    ";
    let order_b = "
        type Query { a: Alpha z: Zeta }
        type Alpha { id: ID! status: Status url: URL }
        type Zeta { id: ID! }
        enum Status { ACTIVE INACTIVE }
        scalar URL
        directive @alpha on FIELD_DEFINITION
        directive @zeta on OBJECT
    ";

    let sdl_a = Schema::from_sdl(order_a).unwrap().to_sdl();
    let sdl_b = Schema::from_sdl(order_b).unwrap().to_sdl();
    assert_eq!(sdl_a, sdl_b);

    // Directives appear sorted before types, and types appear sorted lexicographically.
    let alpha_dir = sdl_a.find("directive @alpha").unwrap();
    let zeta_dir = sdl_a.find("directive @zeta").unwrap();
    let alpha_type = sdl_a.find("type Alpha").unwrap();
    let query_type = sdl_a.find("type Query").unwrap();
    let status_type = sdl_a.find("enum Status").unwrap();
    let url_type = sdl_a.find("scalar URL").unwrap();
    let zeta_type = sdl_a.find("type Zeta").unwrap();
    assert!(alpha_dir < zeta_dir);
    assert!(zeta_dir < alpha_type);
    assert!(alpha_type < query_type);
    assert!(query_type < status_type);
    assert!(status_type < url_type);
    assert!(url_type < zeta_type);
}

#[test]
fn to_sdl_emits_schema_block_for_custom_roots_description_directives_or_shadowed_roots() {
    // 1. Custom root operation type names + schema description + schema directive.
    let custom = r#"
        "Top-level API schema"
        schema @meta(version: 2) {
            query: RootQuery
            mutation: RootMutation
            subscription: RootSub
        }
        directive @meta(version: Int!) on SCHEMA
        type RootQuery { ok: Boolean! }
        type RootMutation { set: Boolean! }
        type RootSub { ticks: Int! }
    "#;
    let sdl = Schema::from_sdl(custom).unwrap().to_sdl();
    assert!(sdl.contains("Top-level API schema"), "{sdl}");
    assert!(sdl.contains("schema @meta(version: 2) {"), "{sdl}");
    assert!(sdl.contains("query: RootQuery"), "{sdl}");
    assert!(sdl.contains("mutation: RootMutation"), "{sdl}");
    assert!(sdl.contains("subscription: RootSub"), "{sdl}");
    let reparsed = Schema::from_sdl(&sdl).unwrap();
    assert_eq!(reparsed.query_type_name(), "RootQuery");
    assert_eq!(reparsed.mutation_type_name(), Some("RootMutation"));
    assert_eq!(reparsed.subscription_type_name(), Some("RootSub"));
    assert_eq!(reparsed.to_sdl(), sdl);

    // 2. Non-root type named `Mutation` while `schema { query: Query }` has no mutation root.
    let shadowed = "
        schema {
            query: Query
        }
        type Query { info: Mutation }
        type Mutation { note: String }
    ";
    let shadowed_sdl = Schema::from_sdl(shadowed).unwrap().to_sdl();
    assert!(shadowed_sdl.contains("schema {"), "{shadowed_sdl}");
    assert!(
        !shadowed_sdl.contains("mutation: Mutation"),
        "{shadowed_sdl}"
    );
    let reparsed_shadowed = Schema::from_sdl(&shadowed_sdl).unwrap();
    assert_eq!(reparsed_shadowed.mutation_type_name(), None);
}

#[test]
#[allow(clippy::too_many_lines)]
fn to_sdl_handles_programmatic_schema_and_incremental_delivery() {
    let mut fields = OrderedMap::new();
    let mut args = OrderedMap::new();
    args.insert(
        "scale".to_owned(),
        InputValueDef {
            name: "scale".to_owned(),
            description: Some("Scaling factor".to_owned()),
            ty: TypeRef::named("Float"),
            default_value: Some(Value::Float(2.0)),
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );
    fields.insert(
        "measure".to_owned(),
        FieldDef {
            name: "measure".to_owned(),
            description: None,
            arguments: args,
            ty: TypeRef::named("CustomScalar"),
            deprecation: Some(Deprecation {
                reason: Some("old metric".to_owned()),
            }),
            directives: Vec::new(),
        },
    );

    let mut io_fields = OrderedMap::new();
    io_fields.insert(
        "a".to_owned(),
        InputValueDef {
            name: "a".to_owned(),
            description: None,
            ty: TypeRef::named("String"),
            default_value: None,
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );

    let mut enum_values = OrderedMap::new();
    enum_values.insert(
        "OLD".to_owned(),
        EnumValueDef {
            name: "OLD".to_owned(),
            description: None,
            deprecation: Some(Deprecation { reason: None }),
            directives: Vec::new(),
        },
    );

    let schema = SchemaBuilder::new()
        .incremental_delivery(true)
        .add_type(TypeDef::Scalar(ScalarType {
            name: "CustomScalar".to_owned(),
            description: None,
            specified_by_url: Some("https://example.com/spec".to_owned()),
            directives: Vec::new(),
            coercer: None,
        }))
        .add_type(TypeDef::InputObject(InputObjectType {
            name: "Choice".to_owned(),
            description: None,
            is_one_of: true,
            fields: io_fields,
            directives: Vec::new(),
        }))
        .add_type(TypeDef::Enum(EnumType {
            name: "Legacy".to_owned(),
            description: None,
            values: enum_values,
            directives: Vec::new(),
        }))
        .add_type(TypeDef::Object(artemis_core::ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .add_directive(DirectiveDef {
            name: "note".to_owned(),
            description: None,
            arguments: OrderedMap::new(),
            is_repeatable: false,
            locations: vec![ast::DirectiveLocationKind::Object],
            deprecation: None,
            directives: vec![AppliedDirective {
                name: "deprecated".to_owned(),
                arguments: OrderedMap::new(),
            }],
        })
        .build()
        .expect("valid programmatic schema");

    let sdl = schema.to_sdl();
    // Built-in incremental directives must be omitted so re-building with incremental_delivery(true) works.
    assert!(!sdl.contains("directive @defer"), "{sdl}");
    assert!(!sdl.contains("directive @stream"), "{sdl}");
    // Synthesized directives from programmatic fields must appear.
    assert!(
        sdl.contains("@specifiedBy(url: \"https://example.com/spec\")"),
        "{sdl}"
    );
    assert!(sdl.contains("input Choice @oneOf"), "{sdl}");
    assert!(sdl.contains("scale: Float = 2.0"), "{sdl}");
    assert!(sdl.contains("@deprecated(reason: \"old metric\")"), "{sdl}");
    assert!(sdl.contains("OLD @deprecated"), "{sdl}");

    let rebuilt = SchemaBuilder::new()
        .add_sdl(&sdl)
        .incremental_delivery(true)
        .build()
        .expect("rebuilt incremental schema must succeed");
    assert_eq!(rebuilt.to_sdl(), sdl);
}

#[test]
fn to_sdl_preserves_extensions_on_builtin_scalars_and_directives() {
    let input = "
        directive @custom on SCALAR | DIRECTIVE_DEFINITION
        extend scalar String @custom
        extend directive @deprecated @custom
        type Query { hello: String }
    ";
    let schema = Schema::from_sdl(input).unwrap();
    let sdl = schema.to_sdl();
    assert!(sdl.contains("extend scalar String @custom"), "{sdl}");
    assert!(
        sdl.contains("extend directive @deprecated @custom"),
        "{sdl}"
    );
    let reparsed = Schema::from_sdl(&sdl).unwrap();
    assert_eq!(reparsed.to_sdl(), sdl);
}

#[test]
fn to_sdl_escapes_strings_and_roundtrips_literal_edge_cases_to_a_fixed_point() {
    let input = r#"
        """
        Contains a \""" triple quote and a \ backslash
        """
        type Query {
          a(
            s: String = "quote \" newline \n tab \t accent \u00e9"
            f: Float = -1.5
            i: Int = -3
            l: [Int] = []
            o: Filter = {}
          ): String @deprecated
          b: String @deprecated(reason: "custom \"reason\"")
        }
        input Filter { x: Int = 1, kinds: [Kind!] = [A, B] }
        enum Kind { A B @deprecated }
    "#;
    let schema = Schema::from_sdl(input).expect("valid input SDL");
    let sdl = schema.to_sdl();
    assert!(sdl.contains(r#"Contains a \""" triple quote"#), "{sdl}");
    assert!(
        sdl.contains(r#"s: String = "quote \" newline \n tab \t accent é""#),
        "{sdl}"
    );
    assert!(sdl.contains("f: Float = -1.5"), "{sdl}");
    assert!(sdl.contains("i: Int = -3"), "{sdl}");
    assert!(sdl.contains("l: [Int] = []"), "{sdl}");
    assert!(sdl.contains("o: Filter = {}"), "{sdl}");
    assert!(
        sdl.contains(r#"@deprecated(reason: "custom \"reason\"")"#),
        "{sdl}"
    );

    let reprinted = Schema::from_sdl(&sdl)
        .expect("printed SDL rebuilds")
        .to_sdl();
    assert_eq!(sdl, reprinted, "to_sdl must reach a fixed point");
}

#[test]
fn to_sdl_prints_runtime_default_values_without_ast() {
    fn arg(name: &str, ty: TypeRef, default: Value) -> (String, InputValueDef) {
        (
            name.to_owned(),
            InputValueDef {
                name: name.to_owned(),
                description: None,
                ty,
                default_value: Some(default),
                default_value_ast: None,
                deprecation: None,
                directives: Vec::new(),
            },
        )
    }
    let mut args = OrderedMap::new();
    for (k, v) in [
        arg(
            "s",
            TypeRef::named("String"),
            Value::String("a \"b\"\nc".into()),
        ),
        arg("i", TypeRef::named("Int"), Value::Int(-7)),
        arg("f", TypeRef::named("Float"), Value::Float(-2.0)),
        arg("big", TypeRef::named("Float"), Value::Float(1e21)),
        arg(
            "l",
            TypeRef::List(Box::new(TypeRef::named("Int"))),
            Value::List(Vec::new()),
        ),
        arg("n", TypeRef::named("Int"), Value::Null),
    ] {
        args.insert(k, v);
    }
    let mut fields = OrderedMap::new();
    fields.insert(
        "q".to_owned(),
        FieldDef {
            name: "q".to_owned(),
            description: None,
            arguments: args,
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let schema = SchemaBuilder::new()
        .add_type(TypeDef::Object(artemis_core::ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .build()
        .expect("valid programmatic schema");
    let sdl = schema.to_sdl();
    assert!(sdl.contains(r#"s: String = "a \"b\"\nc""#), "{sdl}");
    assert!(sdl.contains("i: Int = -7"), "{sdl}");
    assert!(sdl.contains("f: Float = -2.0"), "{sdl}");
    assert!(sdl.contains("l: [Int] = []"), "{sdl}");
    assert!(sdl.contains("n: Int = null"), "{sdl}");
    let reparsed = Schema::from_sdl(&sdl).expect("printed SDL rebuilds");
    assert_eq!(sdl, reparsed.to_sdl());
}
