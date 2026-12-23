//! Tests for schema directive inspection, `TypeRef` helpers, and `Schema` type-graph iterators.

use artemis_core::{Schema, TypeDef, TypeRef, Value};
use artemis_parser::parse_type;

#[test]
fn applied_directive_arg_helpers() {
    let sdl = r#"
        enum Mode { FAST SAFE }

        directive @meta(
            s: String
            bTrue: Boolean
            bFalse: Boolean
            i: Int
            f: Float
            e: Mode
            list: [String!]
        ) on OBJECT

        type Query @meta(
            s: "value"
            bTrue: true
            bFalse: false
            i: 42
            f: 2.5
            e: FAST
            list: ["a", "b"]
        ) {
            id: ID
        }
    "#;
    let schema = Schema::from_sdl(sdl).expect("valid schema");
    let query = schema.object_type("Query").expect("Query object");
    let meta = query.directive("meta").expect("@meta directive");

    assert!(meta.arg("s").is_some());
    assert!(meta.arg("missing").is_none());

    assert_eq!(meta.arg_str("s"), Some("value"));
    assert_eq!(meta.arg_str("e"), None);
    assert_eq!(meta.arg_str("i"), None);
    assert_eq!(meta.arg_str("missing"), None);

    assert_eq!(meta.arg_bool("bTrue"), Some(true));
    assert_eq!(meta.arg_bool("bFalse"), Some(false));
    assert_eq!(meta.arg_bool("s"), None);
    assert_eq!(meta.arg_bool("missing"), None);

    assert_eq!(meta.arg_int("i"), Some(42));
    assert_eq!(meta.arg_int("f"), None);
    assert_eq!(meta.arg_int("s"), None);
    assert_eq!(meta.arg_int("missing"), None);

    assert_eq!(
        meta.arg_float("f").map(f64::to_bits),
        Some(2.5_f64.to_bits())
    );
    assert_eq!(
        meta.arg_float("i").map(f64::to_bits),
        Some(42.0_f64.to_bits())
    );
    assert_eq!(meta.arg_float("s"), None);
    assert_eq!(meta.arg_float("missing"), None);

    assert_eq!(meta.arg_enum("e"), Some("FAST"));
    assert_eq!(meta.arg_enum("s"), None);
    assert_eq!(meta.arg_enum("bTrue"), None);
    assert_eq!(meta.arg_enum("missing"), None);

    assert_eq!(
        meta.arg_list("list"),
        Some([Value::String("a".to_owned()), Value::String("b".to_owned())].as_slice())
    );
    assert_eq!(meta.arg_list("s"), None);
    assert_eq!(meta.arg_list("missing"), None);
}

fn tagged_schema() -> Schema {
    let sdl = r#"
        directive @tag(name: String!) repeatable on
            SCHEMA
            | SCALAR
            | OBJECT
            | FIELD_DEFINITION
            | ARGUMENT_DEFINITION
            | INTERFACE
            | UNION
            | ENUM
            | ENUM_VALUE
            | INPUT_OBJECT
            | INPUT_FIELD_DEFINITION
            | DIRECTIVE_DEFINITION

        directive @badTag(name: Int!) on OBJECT

        directive @custom(note: String!) repeatable on
            SCHEMA
            | OBJECT
            | DIRECTIVE_DEFINITION

        schema @tag(name: "root") @custom(note: "first") {
            query: Query
        }

        extend schema @tag(name: "ext-root") @custom(note: "second")

        scalar DateTime @tag(name: "scalar-base")
        extend scalar DateTime @tag(name: "scalar-ext")

        interface Node @tag(name: "iface-base") {
            id: ID! @tag(name: "iface-field")
        }
        extend interface Node @tag(name: "iface-ext")

        type User implements Node @tag(name: "obj-base") @badTag(name: 123) {
            id: ID! @tag(name: "field-a") @tag(name: "field-b")
            posts(limit: Int @tag(name: "arg-tag")): [String!]!
        }
        extend type User @tag(name: "obj-ext")

        union SearchResult @tag(name: "union-base") = User
        extend union SearchResult @tag(name: "union-ext")

        enum Status @tag(name: "enum-base") {
            ACTIVE @tag(name: "enum-val")
            ARCHIVED
        }
        extend enum Status @tag(name: "enum-ext")

        input UserFilter @tag(name: "input-base") {
            name: String @tag(name: "input-field")
        }
        extend input UserFilter @tag(name: "input-ext")

        directive @annotated @tag(name: "dir-base") on FIELD_DEFINITION
        extend directive @annotated @tag(name: "dir-ext")

        type Query {
            user: User
        }
    "#;
    Schema::from_sdl(sdl).expect("valid schema")
}

#[test]
fn directive_and_tag_helpers_on_schema_scalar_interface_and_object() {
    let schema = tagged_schema();

    // Schema applied directives vs Schema::directive (definition lookup)
    assert!(schema.directive("tag").is_some());
    assert!(schema.directive("custom").is_some());
    assert!(schema.has_applied_directive("tag"));
    assert!(schema.has_applied_directive("custom"));
    assert!(!schema.has_applied_directive("missing"));
    assert_eq!(
        schema
            .applied_directive("custom")
            .and_then(|d| d.arg_str("note")),
        Some("first")
    );
    let schema_notes: Vec<_> = schema
        .applied_directives_named("custom")
        .filter_map(|d| d.arg_str("note"))
        .collect();
    assert_eq!(schema_notes, vec!["first", "second"]);
    let schema_tags: Vec<_> = schema
        .applied_directives_named("tag")
        .filter_map(|d| d.arg_str("name"))
        .collect();
    assert_eq!(schema_tags, vec!["root", "ext-root"]);

    // ScalarType + TypeDef::Scalar
    let scalar = schema
        .type_def("DateTime")
        .and_then(TypeDef::as_scalar)
        .expect("DateTime scalar");
    assert!(scalar.has_tag("scalar-base"));
    assert!(scalar.has_tag("scalar-ext"));
    assert!(!scalar.has_tag("other"));
    assert_eq!(scalar.directives_named("tag").count(), 2);
    assert!(schema.type_def("DateTime").unwrap().has_tag("scalar-ext"));

    // InterfaceType + FieldDef + TypeDef::Interface
    let iface = schema.interface_type("Node").expect("Node interface");
    assert!(iface.has_tag("iface-base"));
    assert!(iface.has_tag("iface-ext"));
    assert!(iface.fields.get("id").unwrap().has_tag("iface-field"));
    assert!(schema.type_def("Node").unwrap().has_directive("tag"));

    // ObjectType + FieldDef + InputValueDef (arg) + TypeDef::Object
    let user = schema.object_type("User").expect("User object");
    assert!(user.has_tag("obj-base"));
    assert!(user.has_tag("obj-ext"));
    assert!(user.has_directive("badTag"));
    assert!(!user.has_tag("123"));
    let user_td = schema.type_def("User").unwrap();
    assert_eq!(user_td.directives().len(), 3);
    assert!(user_td.has_tag("obj-base"));
    assert!(user_td.has_tag("obj-ext"));

    let id_field = user.fields.get("id").unwrap();
    assert!(id_field.has_tag("field-a"));
    assert!(id_field.has_tag("field-b"));
    assert!(!id_field.has_tag("field-c"));
    assert_eq!(id_field.directives_named("tag").count(), 2);

    let limit_arg = user
        .fields
        .get("posts")
        .unwrap()
        .arguments
        .get("limit")
        .unwrap();
    assert!(limit_arg.has_tag("arg-tag"));
    assert_eq!(
        limit_arg.directive("tag").and_then(|d| d.arg_str("name")),
        Some("arg-tag")
    );
}

#[test]
fn directive_and_tag_helpers_on_union_enum_input_and_directive_def() {
    let schema = tagged_schema();

    // UnionType + TypeDef::Union
    let union = schema
        .union_type("SearchResult")
        .expect("SearchResult union");
    assert!(union.has_tag("union-base"));
    assert!(union.has_tag("union-ext"));
    assert!(
        schema
            .type_def("SearchResult")
            .unwrap()
            .has_tag("union-ext")
    );

    // EnumType + EnumValueDef + TypeDef::Enum
    let enum_ty = schema
        .type_def("Status")
        .and_then(TypeDef::as_enum)
        .expect("Status enum");
    assert!(enum_ty.has_tag("enum-base"));
    assert!(enum_ty.has_tag("enum-ext"));
    assert!(enum_ty.values.get("ACTIVE").unwrap().has_tag("enum-val"));
    assert!(!enum_ty.values.get("ARCHIVED").unwrap().has_directive("tag"));
    assert!(schema.type_def("Status").unwrap().has_tag("enum-base"));

    // InputObjectType + InputValueDef (input field) + TypeDef::InputObject
    let input = schema
        .type_def("UserFilter")
        .and_then(TypeDef::as_input_object)
        .expect("UserFilter input");
    assert!(input.has_tag("input-base"));
    assert!(input.has_tag("input-ext"));
    assert!(input.fields.get("name").unwrap().has_tag("input-field"));
    assert!(schema.type_def("UserFilter").unwrap().has_tag("input-ext"));

    // DirectiveDef
    let annotated = schema.directive("annotated").expect("@annotated directive");
    assert!(annotated.has_tag("dir-base"));
    assert!(annotated.has_tag("dir-ext"));
    assert_eq!(annotated.directives_named("tag").count(), 2);
}

#[test]
fn type_ref_inspection_helpers() {
    let cases = [
        ("String", "String", false, false, None, false),
        ("String!", "String", true, false, None, false),
        ("[String]", "String", false, true, Some("String"), false),
        ("[String!]", "String", false, true, Some("String!"), true),
        ("[String]!", "String", true, true, Some("String"), false),
        ("[String!]!", "String", true, true, Some("String!"), true),
        ("[[Int!]!]!", "Int", true, true, Some("[Int!]!"), true),
        ("[[Int!]]!", "Int", true, true, Some("[Int!]"), false),
    ];

    for (src, named, non_null, is_list, item, item_non_null) in cases {
        let ty = TypeRef::from_ast(&parse_type(src).expect("valid type"));
        assert_eq!(ty.named_type(), named, "named_type for {src}");
        assert_eq!(ty.type_name(), named, "type_name for {src}");
        assert_eq!(ty.is_non_null(), non_null, "is_non_null for {src}");
        assert_eq!(ty.is_list(), is_list, "is_list for {src}");
        assert_eq!(
            ty.list_item_type().map(ToString::to_string).as_deref(),
            item,
            "list_item_type for {src}"
        );
        assert_eq!(
            ty.is_list_item_non_null(),
            item_non_null,
            "is_list_item_non_null for {src}"
        );
    }

    let manual = TypeRef::non_null(TypeRef::list(TypeRef::non_null(TypeRef::named("ID"))));
    assert_eq!(manual.named_type(), "ID");
    assert!(manual.is_non_null());
    assert!(manual.is_list());
    assert_eq!(manual.list_item_type().unwrap().to_string(), "ID!");
    assert!(manual.is_list_item_non_null());
}

#[test]
fn schema_type_graph_lookups_and_iterators() {
    let sdl = r"
        scalar DateTime

        interface Node {
            id: ID!
        }

        interface Unused {
            flag: Boolean
        }

        type User implements Node {
            id: ID!
        }

        type Post implements Node {
            id: ID!
        }

        union SearchResult = User | Post

        enum Role {
            ADMIN
            MEMBER
        }

        input UserInput {
            name: String
        }

        type Query {
            node: Node
            search: SearchResult
            role: Role
            createdAt: DateTime
            user(input: UserInput): User
        }
    ";
    let schema = Schema::from_sdl(sdl).expect("valid schema");

    assert_eq!(
        schema.object_type("User").map(|t| t.name.as_str()),
        Some("User")
    );
    assert!(schema.object_type("Node").is_none());
    assert!(schema.object_type("Missing").is_none());

    assert_eq!(
        schema.interface_type("Node").map(|t| t.name.as_str()),
        Some("Node")
    );
    assert!(schema.interface_type("User").is_none());
    assert!(schema.interface_type("SearchResult").is_none());

    assert_eq!(
        schema.union_type("SearchResult").map(|t| t.name.as_str()),
        Some("SearchResult")
    );
    assert!(schema.union_type("Node").is_none());
    assert!(schema.union_type("User").is_none());

    // Temporary &str proves `+ use<'a>` lifetime independence.
    let node_impls: Vec<_> = {
        let name = String::from("Node");
        schema.implementors_of(&name)
    }
    .map(|o| o.name.as_str())
    .collect();
    assert_eq!(node_impls, vec!["User", "Post"]);
    assert_eq!(schema.implementors_of("Unused").count(), 0);
    assert_eq!(schema.implementors_of("SearchResult").count(), 0);
    assert_eq!(schema.implementors_of("User").count(), 0);
    assert_eq!(schema.implementors_of("Unknown").count(), 0);

    let union_possible: Vec<_> = {
        let name = String::from("SearchResult");
        schema.possible_object_types(&name)
    }
    .map(|o| o.name.as_str())
    .collect();
    assert_eq!(union_possible, vec!["User", "Post"]);
    assert_eq!(
        schema
            .possible_object_types("Node")
            .map(|o| o.name.as_str())
            .collect::<Vec<_>>(),
        vec!["User", "Post"]
    );
    assert_eq!(schema.possible_object_types("Unused").count(), 0);
    assert_eq!(schema.possible_object_types("User").count(), 0);
    assert_eq!(schema.possible_object_types("Unknown").count(), 0);
    assert_eq!(schema.possible_types("SearchResult"), &["User", "Post"]);

    // Introspection types remain in schema.types(), excluded from object_types()/enum_types().
    assert!(schema.types().contains_key("__Schema"));
    assert!(schema.types().contains_key("__TypeKind"));

    let objects: Vec<_> = schema.object_types().map(|t| t.name.as_str()).collect();
    assert_eq!(objects, vec!["User", "Post", "Query"]);
    assert!(objects.iter().all(|name| !name.starts_with("__")));

    let interfaces: Vec<_> = schema.interface_types().map(|t| t.name.as_str()).collect();
    assert_eq!(interfaces, vec!["Node", "Unused"]);

    let unions: Vec<_> = schema.union_types().map(|t| t.name.as_str()).collect();
    assert_eq!(unions, vec!["SearchResult"]);

    let enums: Vec<_> = schema.enum_types().map(|t| t.name.as_str()).collect();
    assert_eq!(enums, vec!["Role"]);
    assert!(enums.iter().all(|name| !name.starts_with("__")));

    let inputs: Vec<_> = schema
        .input_object_types()
        .map(|t| t.name.as_str())
        .collect();
    assert_eq!(inputs, vec!["UserInput"]);

    let scalars: Vec<_> = schema.scalar_types().map(|t| t.name.as_str()).collect();
    assert!(scalars.contains(&"DateTime"));
    assert!(scalars.contains(&"String"));
    assert!(scalars.contains(&"ID"));
}

#[test]
fn directive_lookups_do_not_borrow_the_name() {
    let schema = tagged_schema();
    let user = schema.object_type("User").expect("User object");

    // The directives outlive the temporary name they were looked up by.
    let (on_type, on_schema) = {
        let name = String::from("tag");
        (
            user.directives_named(&name).last(),
            schema.applied_directives_named(&name).last(),
        )
    };
    assert_eq!(on_type.and_then(|d| d.arg_str("name")), Some("obj-ext"));
    assert_eq!(on_schema.and_then(|d| d.arg_str("name")), Some("ext-root"));
}

#[test]
fn applied_directive_args_exclude_definition_defaults() {
    let schema = Schema::from_sdl(
        r"
        directive @cache(ttl: Int = 60, scope: String) on OBJECT
        type Query @cache(scope: null) { id: ID }
        ",
    )
    .expect("valid schema");
    let cache = schema.query_type().directive("cache").expect("@cache");

    assert_eq!(cache.arg("ttl"), None);
    assert_eq!(cache.arg_int("ttl"), None);
    assert_eq!(cache.arg("scope"), Some(&Value::Null));
    assert_eq!(cache.arg_str("scope"), None);
}

#[test]
fn implementors_include_extensions_and_exclude_sub_interfaces() {
    let schema = Schema::from_sdl(
        r"
        interface Node { id: ID! }
        interface Entity implements Node { id: ID! }
        type User { id: ID! }
        extend type User implements Node
        type Post implements Entity & Node { id: ID! }
        type Query { node: Node }
        ",
    )
    .expect("valid schema");
    let names = |interface: &str| -> Vec<&str> {
        schema
            .implementors_of(interface)
            .map(|o| o.name.as_str())
            .collect()
    };

    assert_eq!(names("Node"), ["User", "Post"]);
    assert_eq!(names("Entity"), ["Post"]);
}

#[test]
fn type_ref_list_check_is_const() {
    const fn is_list(ty: &TypeRef) -> bool {
        ty.is_list()
    }
    assert!(is_list(&TypeRef::non_null(TypeRef::list(TypeRef::named(
        "ID"
    )))));
    assert!(!is_list(&TypeRef::non_null(TypeRef::named("ID"))));
}
