//! `SubgraphBuilder::add_transformed`: building from an already transformed
//! subgraph is equivalent to building from its SDL.

use artemis_federation::{DiagnosticCode, SubgraphBuilder, TransformedSubgraph};

const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@requires"])
type Query { me: User }
type User @key(fields: "id") { id: ID! name: String @external total: Int @requires(fields: "name") }
extend type Review @key(fields: "id") { id: ID! }
"#;

#[test]
fn building_from_a_transformed_subgraph_matches_building_from_sdl() {
    let from_sdl = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("builds from SDL");
    let from_transformed = SubgraphBuilder::new()
        .add_transformed(TransformedSubgraph::from_sdl(SDL).expect("transforms"))
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("builds from the transform");
    assert_eq!(from_sdl.sdl(), from_transformed.sdl());
    assert_eq!(
        format!("{:?}", from_sdl.metadata()),
        format!("{:?}", from_transformed.metadata())
    );
    let type_names = |s: &artemis_federation::Subgraph| {
        let mut names: Vec<String> = s.schema().types().iter().map(|(n, _)| n.clone()).collect();
        names.sort();
        names
    };
    assert_eq!(type_names(&from_sdl), type_names(&from_transformed));
}

#[test]
fn sdl_added_next_to_a_transformed_subgraph_fails_the_build() {
    let err = SubgraphBuilder::new()
        .add_transformed(TransformedSubgraph::from_sdl(SDL).expect("transforms"))
        .add_sdl("type Extra { id: ID }")
        .build()
        .expect_err("mixed sources are rejected");
    assert!(err.has(DiagnosticCode::ConflictingSchemaSource));
    assert!(!err.has(DiagnosticCode::InvalidGraphQL));
    assert_eq!(
        err.diagnostics[0].code.as_str(),
        "CONFLICTING_SCHEMA_SOURCE"
    );
    assert!(
        err.diagnostics[0].message.contains("add_transformed"),
        "{}",
        err.diagnostics[0].message
    );

    let extra_ast = artemis_parser::parse_type_system("type Extra { id: ID }")
        .into_result()
        .expect("parses");
    let ast_err = SubgraphBuilder::new()
        .add_transformed(TransformedSubgraph::from_sdl(SDL).expect("transforms"))
        .add_ast(extra_ast)
        .build()
        .expect_err("mixed ast and transformed sources are rejected");
    assert!(ast_err.has(DiagnosticCode::ConflictingSchemaSource));
    assert!(!ast_err.has(DiagnosticCode::InvalidGraphQL));
}

#[test]
fn orphan_object_and_interface_extensions_preserve_directive_provenance() {
    use artemis_core::DirectiveScope;

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@tag"])

        extend type Query @tag(name: "internal") {
            admin: String
        }
        extend type Query {
            public: String
        }

        extend interface Node @key(fields: "id") @tag(name: "internal") {
            id: ID!
        }
        extend interface Node {
            label: String
        }
    "#;

    let transformed = TransformedSubgraph::from_sdl(sdl).expect("transforms");
    // `_service { sdl }` keeps the original extensions untouched without
    // duplicating `@tag` onto fields or emitting empty base shells.
    assert!(
        transformed
            .sdl
            .contains("extend type Query @tag(name: \"internal\")")
    );
    assert!(!transformed.sdl.contains("admin: String @tag"));
    assert!(!transformed.sdl.contains("id: ID! @tag"));

    let subgraph = SubgraphBuilder::new()
        .add_transformed(transformed)
        .build()
        .expect("builds");
    let schema = subgraph.schema();

    assert_eq!(schema.type_wide_directives("Query").count(), 0);
    assert_eq!(
        schema
            .field_extension_directives("Query", "admin")
            .iter()
            .filter_map(|d| d.arg_str("name"))
            .collect::<Vec<_>>(),
        ["internal"]
    );
    assert_eq!(schema.field_extension_directives("Query", "public"), []);

    let node_blocks: Vec<(DirectiveScope, Vec<&str>)> = schema
        .type_directive_blocks("Node")
        .map(|(scope, dirs)| (scope, dirs.iter().map(|d| d.name.as_str()).collect()))
        .collect();
    assert_eq!(
        node_blocks,
        vec![(DirectiveScope::FieldExtension, vec!["key", "tag"])]
    );
    assert_eq!(schema.type_wide_directives("Node").count(), 0);
    assert_eq!(
        schema
            .field_extension_directives("Node", "id")
            .iter()
            .filter_map(|d| d.arg_str("name"))
            .collect::<Vec<_>>(),
        ["internal"]
    );
    assert_eq!(schema.field_extension_directives("Node", "label"), []);
}
