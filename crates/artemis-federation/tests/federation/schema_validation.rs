//! Subgraph build-time validation: `@link`, field sets, unknown directives,
//! `@composeDirective`, entity resolver registration, and federation v1.

use crate::common;

use artemis_core::Value;
use artemis_federation::{
    DiagnosticCode, FederationError, Link, LinkPurpose, LinkUrl, RepresentationEntityResolver,
    Subgraph, SubgraphBuilder, Version, merge_federation_links,
    merge_federation_links_in_documents,
};
use common::{reps, run_ok};

const FED: &str = r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@requires", "@provides", "@shareable", "@composeDirective"])"#;

fn build(sdl: &str) -> Result<Subgraph, FederationError> {
    SubgraphBuilder::new().add_sdl(sdl).build()
}

fn codes(sdl: &str) -> Vec<DiagnosticCode> {
    match build(sdl) {
        Ok(_) => Vec::new(),
        Err(e) => e.diagnostics.into_iter().map(|d| d.code).collect(),
    }
}

#[test]
fn key_field_sets_are_validated() {
    assert_eq!(
        codes(&format!(
            "{FED} type Query {{ a: Int }} type T @key(fields: \"upc\") {{ id: ID! }}"
        )),
        [DiagnosticCode::KeyInvalidFields]
    );
    assert_eq!(
        codes(&format!(
            "{FED} type Query {{ a: Int }} type T @key(fields: \"f\") {{ f(x: Int): ID }}"
        )),
        [DiagnosticCode::KeyFieldsHasArgs]
    );
    assert_eq!(
        codes(&format!(
            "{FED} type Query {{ a: Int }} type T @key(fields: \"u {{ __typename }}\") {{ u: U }} union U = Query"
        )),
        [DiagnosticCode::KeyFieldsSelectInvalidType]
    );
    // Keys on extensions and nested keys work.
    {
        let found = codes(&format!(
            "{FED} type Query {{ a: Int }} type T {{ id: ID! v: V }} type V {{ id: ID! }} extend type T @key(fields: \"v {{ id }}\")"
        ));
        assert!(found.is_empty(), "{found:?}");
    }
}

#[test]
fn requires_and_provides_are_validated() {
    let ok = format!(
        "{FED}
        type Query {{ t: T }}
        type T @key(fields: \"id\") {{
          id: ID!
          price: Int @external
          tax: Int @requires(fields: \"price\")
          owner: U @provides(fields: \"name\")
        }}
        type U @key(fields: \"id\") {{ id: ID! name: String @external }}"
    );
    assert!(codes(&ok).is_empty(), "{:?}", build(&ok).err());

    assert_eq!(
        codes(&ok.replace("price: Int @external", "price: Int")),
        [DiagnosticCode::RequiresFieldsMissingExternal]
    );
    assert_eq!(
        codes(&ok.replace(
            "@requires(fields: \"price\")",
            "@requires(fields: \"cost\")"
        )),
        [DiagnosticCode::RequiresInvalidFields]
    );
    assert_eq!(
        codes(&ok.replace("name: String @external", "name: String")),
        [DiagnosticCode::ProvidesFieldsMissingExternal]
    );
    assert_eq!(
        codes(&ok.replace("@provides(fields: \"name\")", "@provides(fields: \"nope\")")),
        [DiagnosticCode::ProvidesInvalidFields]
    );
    assert_eq!(
        codes(&ok.replace(
            "id: ID!\n          price",
            "id: ID! @provides(fields: \"x\")\n          price"
        )),
        [DiagnosticCode::ProvidesOnNonObjectField]
    );
    assert_eq!(
        codes(&ok.replace(
            "@requires(fields: \"price\")",
            "@requires(fields: \"price {\")"
        )),
        [DiagnosticCode::RequiresInvalidFields]
    );
    assert_eq!(
        codes(&ok.replace("@requires(fields: \"price\")", "@requires(fields: 1)")),
        [DiagnosticCode::InvalidDirectiveArgument]
    );
    // A type-level @external makes its fields external.
    {
        let found = codes(&ok.replace(
            "name: String @external }",
            "name: String }\nextend type U @external",
        ));
        assert!(found.is_empty(), "{found:?}");
    }
}

#[test]
fn unknown_directives_are_reported_with_import_hints() {
    let err = build(&format!(
        "{FED} type Query {{ a: Int @tag(name: \"x\") }} type T @key(fields: \"id\") @bogus {{ id: ID! }}"
    ))
    .unwrap_err();
    assert_eq!(err.diagnostics.len(), 2, "{err}");
    assert!(
        err.diagnostics
            .iter()
            .all(|d| d.code == DiagnosticCode::UnknownDirective)
    );
    let msg = &err.diagnostics[0].message;
    assert!(
        msg.contains("@tag") && msg.contains("@federation__tag"),
        "{msg}"
    );
    assert!(err.diagnostics[1].message.contains("@bogus"));

    // Namespaced federation directives are defined without import.
    {
        let found = codes(&format!(
            "{FED} type Query {{ a: Int @federation__tag(name: \"x\") @federation__inaccessible }}"
        ));
        assert!(found.is_empty(), "{found:?}");
    }
    // Federation v1 still rejects undeclared non-federation directives via core schema validation,
    // without federation v2 `@link(import:)` hints.
    {
        let found = codes("type Query { a: Int @whatever }");
        assert_eq!(found, [DiagnosticCode::InvalidSchema]);
    }
}

#[test]
fn compose_directive_rules() {
    let base = r#"extend schema
        @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@composeDirective", "@key"])
        @link(url: "https://myspecs.dev/custom/v1.0", import: ["@custom"])
        @composeDirective(name: "NAME")
      directive @custom on OBJECT
      directive @local on OBJECT
      type Query { a: Int }"#;
    {
        let found = codes(&base.replace("NAME", "@custom"));
        assert!(found.is_empty(), "{found:?}");
    }
    for bad in ["custom", "@missing", "@local", "@key", "@deprecated"] {
        assert_eq!(
            codes(&base.replace("NAME", bad)),
            [DiagnosticCode::DirectiveCompositionError],
            "{bad}"
        );
    }
}

#[test]
fn link_errors() {
    assert_eq!(
        codes(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@interfaceObject"]) type Query { a: Int }"#
        ),
        [DiagnosticCode::UnknownFederationImport]
    );
    assert_eq!(
        codes(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v3.0") type Query { a: Int }"#
        ),
        [DiagnosticCode::UnknownFederationLinkVersion]
    );
    assert_eq!(
        codes(r#"extend schema @link(url: "not a url") type Query { a: Int }"#),
        [DiagnosticCode::InvalidLinkIdentifier]
    );
    assert_eq!(
        codes(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: [{ name: "@key", as: "primaryKey" }]) type Query { a: Int }"#
        ),
        [DiagnosticCode::InvalidLinkDirectiveUsage]
    );
    assert_eq!(codes("type Query {"), [DiagnosticCode::InvalidGraphQL]);
}

#[test]
fn entity_resolver_registration_is_checked() {
    let sdl = format!(
        "{FED} type Query {{ a: Int }} type T @key(fields: \"id\") {{ id: ID! }} type S @key(fields: \"id\", resolvable: false) {{ id: ID! }} type X {{ id: ID }}"
    );
    let err = SubgraphBuilder::new()
        .add_sdl(&sdl)
        .entity_resolver_impl("X", RepresentationEntityResolver)
        .entity_resolver_impl("S", RepresentationEntityResolver)
        .entity_resolver_impl("Missing", RepresentationEntityResolver)
        .build()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 3);
    assert!(err.has(DiagnosticCode::UnknownEntityType));

    let err = SubgraphBuilder::new()
        .add_sdl(&sdl)
        .require_entity_resolvers(true)
        .build()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1);
    assert_eq!(
        err.diagnostics[0].code,
        DiagnosticCode::MissingEntityResolver
    );
    assert!(err.diagnostics[0].message.contains("\"T\""));

    // Lenient by default.
    assert!(SubgraphBuilder::new().add_sdl(&sdl).build().is_ok());
}

#[test]
fn core_schema_errors_are_reported() {
    let err = build(&format!("{FED} type Query {{ a: Missing }}")).unwrap_err();
    assert!(err.has(DiagnosticCode::InvalidSchema));
}

#[test]
fn reserved_names() {
    assert_eq!(
        codes("type Query { _entities: Int }"),
        [DiagnosticCode::ReservedName]
    );
    assert_eq!(
        codes("type Query { a: Int } scalar _Any"),
        [DiagnosticCode::ReservedName]
    );
}

#[test]
fn federation_v1_subgraph() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend type Query { topProducts: [Product] }
            type Product @key(fields: "upc") { upc: String! name: String }
            extend type User @key(fields: "id") {
              id: ID! @external
              username: String @external
              reviews: [String] @requires(fields: "username")
            }
            "#,
        )
        .entity_resolver_impl("Product", RepresentationEntityResolver)
        .entity_resolver_impl("User", RepresentationEntityResolver)
        .sync_resolver("User", "reviews", |ctx| {
            let name = common::field(ctx.parent, "username")
                .and_then(Value::as_str)
                .unwrap_or_default();
            Ok(Value::List(vec![Value::String(format!("by {name}"))]))
        })
        .build()
        .unwrap();
    let meta = subgraph.metadata();
    assert!(!meta.spec.is_v2());
    assert!(subgraph.schema().type_def("_FieldSet").is_some());
    assert!(
        subgraph
            .sdl()
            .contains("extend type User @key(fields: \"id\")")
    );
    assert_eq!(
        run_ok(
            subgraph.schema(),
            "query($representations: [_Any!]!) { _entities(representations: $representations) { ... on User { reviews } } }",
            Some(&reps(
                r#"[{ __typename: "User", id: "1", username: "ada" }]"#
            )),
        ),
        r#"{"_entities":[{"reviews":["by ada"]}]}"#
    );
}

#[test]
fn namespaced_and_renamed_imports_end_to_end() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", as: "fed",
                                import: [{ name: "@key", as: "@id" }, "@requiresScopes", "Scope"])
            type Query { a: Int }
            type T @id(fields: "id") @requiresScopes(scopes: [["read"]]) {
              id: ID!
              v: Int @fed__external
              w: Int @fed__requires(fields: "v") @fed__shareable
            }
            "#,
        )
        .entity_resolver_impl("T", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    let schema = subgraph.schema();
    assert!(schema.directive("id").is_some());
    assert!(schema.directive("fed__external").is_some());
    assert!(schema.directive("key").is_none());
    assert!(schema.type_def("Scope").is_some());
    assert!(schema.type_def("fed__FieldSet").is_some());
    assert!(schema.type_def("fed__Policy").is_none());
    assert!(subgraph.metadata().has_entity_union());
}

#[test]
fn multiple_sdl_documents() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(FED)
        .add_sdl("type Query { a: Int }")
        .add_sdl("type T @key(fields: \"id\") { id: ID! }")
        .entity_resolver_impl("T", RepresentationEntityResolver)
        .build()
        .unwrap();
    assert!(subgraph.metadata().has_entity_union());
    assert!(subgraph.sdl().contains("type T @key"));
    assert!(subgraph.sdl().contains("extend schema @link"));
}

#[test]
fn query_root_created_when_absent() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(&format!("{FED} type T @key(fields: \"id\") {{ id: ID! }}"))
        .entity_resolver_impl("T", RepresentationEntityResolver)
        .build()
        .unwrap();
    assert_eq!(subgraph.schema().query_type_name(), "Query");
    let fields: Vec<&String> = subgraph.schema().query_type().fields.keys().collect();
    assert_eq!(fields, ["_entities", "_service"]);
}

#[test]
fn merges_multiple_federation_links_across_sdl_documents() {
    let platform_globals = r#"
        extend schema
          @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@shareable"])
          @link(url: "https://specs.company.com/platform/v1.0", import: ["@auth"])
        directive @auth on FIELD_DEFINITION
        scalar DateTime
    "#;
    let service_sdl = r#"
        extend schema @link(
          url: "https://specs.apollo.dev/federation/v2.7",
          import: ["@key", "@external", "@requires", "@override"]
        )
        type Query { user: User }
        type User @key(fields: "id") {
          id: ID!
          createdAt: DateTime @shareable
          legacyName: String @external
          displayName: String @requires(fields: "legacyName") @override(from: "legacy") @auth
        }
    "#;
    let extra_sdl = r#"
        extend schema @link(
          url: "https://specs.apollo.dev/federation/v2.5",
          import: ["@authenticated", "@shareable"]
        )
        extend type User {
          secret: String @authenticated
        }
    "#;

    let subgraph = SubgraphBuilder::new()
        .add_sdl(platform_globals)
        .add_sdl(service_sdl)
        .add_sdl(extra_sdl)
        .entity_resolver_impl("User", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("expected multi-SDL federation merge to succeed:\n{e}"));

    let meta = subgraph.metadata();
    assert_eq!(meta.spec.version(), Some(Version::new(2, 7)));
    assert_eq!(
        meta.links
            .links_for("https://specs.apollo.dev/federation")
            .count(),
        1
    );

    let sdl = subgraph.sdl();
    // Single merged federation @link line with highest version and deduplicated unioned imports.
    assert_eq!(
        sdl.matches("https://specs.apollo.dev/federation/").count(),
        1,
        "duplicate federation @link in _service SDL:\n{sdl}"
    );
    assert!(
        sdl.contains(
            r#"@link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key", "@shareable", "@external", "@requires", "@override", "@authenticated"])"#
        ),
        "unexpected merged @link in _service SDL:\n{sdl}"
    );
    // Custom non-federation @link preserved.
    assert!(
        sdl.contains(r#"@link(url: "https://specs.company.com/platform/v1.0", import: ["@auth"])"#),
        "{sdl}"
    );
    // No empty `extend schema` stubs left behind.
    assert_eq!(
        sdl.matches("extend schema").count(),
        1,
        "unexpected empty extend schema stub in _service SDL:\n{sdl}"
    );

    // `_service { sdl }` itself must be valid, Rover-composable single-document SDL.
    let reparsed = SubgraphBuilder::new()
        .add_sdl(sdl)
        .entity_resolver_impl("User", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("_service SDL failed to re-build:\n{e}\nSDL:\n{sdl}"));
    assert_eq!(reparsed.sdl(), sdl);
}

#[test]
fn merges_federation_links_preserving_aliases_as_and_for() {
    let doc1 = r#"
        extend schema @link(
          url: "https://specs.apollo.dev/federation/v2.3",
          as: "fed",
          for: EXECUTION,
          import: [{ name: "@key", as: "@primaryKey" }, "@shareable"]
        )
        type Query { item: Item }
    "#;
    let doc2 = r#"
        extend schema @link(
          url: "https://specs.apollo.dev/federation/v2.5",
          as: "fed",
          import: [{ name: "@key", as: "@primaryKey" }, "@external", "FieldSet"]
        )
        type Item @primaryKey(fields: "id") {
          id: ID!
          tag: String @external
          label: String @fed__requires(fields: "tag") @shareable
        }
    "#;

    let subgraph = SubgraphBuilder::new()
        .add_sdl(doc1)
        .add_sdl(doc2)
        .entity_resolver_impl("Item", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("{e}"));

    let link = subgraph.metadata().spec.link().expect("v2 link");
    assert_eq!(link.url.version, Some(Version::new(2, 5)));
    assert_eq!(link.alias.as_deref(), Some("fed"));
    assert_eq!(link.purpose, Some(LinkPurpose::Execution));
    assert!(subgraph.schema().directive("primaryKey").is_some());
    assert!(subgraph.schema().directive("fed__requires").is_some());
    assert!(subgraph.schema().type_def("FieldSet").is_some());

    let sdl = subgraph.sdl();
    assert_eq!(
        sdl.matches("https://specs.apollo.dev/federation/").count(),
        1,
        "{sdl}"
    );
    assert!(sdl.contains(r#"as: "fed""#), "{sdl}");
    assert!(sdl.contains("for: EXECUTION"), "{sdl}");
    assert!(
        sdl.contains(r#"{ name: "@key", as: "@primaryKey" }"#),
        "{sdl}"
    );
    assert_eq!(sdl.matches("extend schema").count(), 1, "{sdl}");

    // Round-trip the emitted `_service { sdl }` through a fresh builder.
    SubgraphBuilder::new()
        .add_sdl(sdl)
        .entity_resolver_impl("Item", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("_service SDL round-trip failed: {e}\n{sdl}"));
}

#[test]
fn merges_federation_links_while_keeping_non_empty_schema_blocks_and_renamed_link_directive() {
    // Non-empty `extend schema` (has `@composeDirective` and root operation type) must stay.
    let doc1 = r#"
        schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) {
          query: RootQuery
        }
        type RootQuery { a: Int }
    "#;
    let doc2 = r#"
        extend schema
          @link(url: "https://specs.apollo.dev/federation/v2.5", import: ["@composeDirective", "@shareable"])
          @link(url: "https://specs.company.com/custom/v1.0", import: ["@custom"])
          @composeDirective(name: "@custom")
        {
          mutation: RootMutation
        }
        directive @custom on OBJECT
        type RootMutation { ok: Boolean }
    "#;
    let sg = SubgraphBuilder::new()
        .add_sdl(doc1)
        .add_sdl(doc2)
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    let sdl = sg.sdl();
    assert_eq!(
        sdl.matches("https://specs.apollo.dev/federation/").count(),
        1,
        "{sdl}"
    );
    assert!(sdl.contains("mutation: RootMutation"), "{sdl}");
    assert!(
        sdl.contains(r#"@composeDirective(name: "@custom")"#),
        "{sdl}"
    );

    // Renamed `@link` directive (`@lk`) across two documents.
    let lk1 = r#"
        extend schema
          @lk(url: "https://specs.apollo.dev/link/v1.0", as: "lk")
          @lk(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { a: Int }
    "#;
    let lk2 = r#"
        extend schema @lk(url: "https://specs.apollo.dev/federation/v2.6", import: ["@policy"])
        type Item @key(fields: "id") { id: ID! name: String @policy(policies: [["read"]]) }
    "#;
    let sg_lk = SubgraphBuilder::new()
        .add_sdl(lk1)
        .add_sdl(lk2)
        .entity_resolver_impl("Item", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(sg_lk.metadata().spec.version(), Some(Version::new(2, 6)));
    assert_eq!(sg_lk.metadata().spec.link_directive_name(), "lk");
    assert_eq!(
        sg_lk
            .sdl()
            .matches("https://specs.apollo.dev/federation/")
            .count(),
        1,
        "{}",
        sg_lk.sdl()
    );
    assert_eq!(sg_lk.sdl().matches("extend schema").count(), 1);
}

#[test]
fn merging_federation_links_rejects_conflicts_and_incompatible_versions() {
    let build_pair = |a: &str, b: &str| {
        SubgraphBuilder::new()
            .add_sdl(a)
            .add_sdl(b)
            .build()
            .expect_err("expected merge error")
    };

    // 1. Conflicting `as:` namespace aliases (`fed1` vs `fed2`, and default vs `fed`).
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", as: "fed1", import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", as: "fed2", import: ["@shareable"])"#,
    );
    assert!(err.has(DiagnosticCode::InvalidLinkDirectiveUsage), "{err}");
    assert!(
        err.to_string().contains("fed1") && err.to_string().contains("fed2"),
        "{err}"
    );

    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", as: "fed", import: ["@shareable"])"#,
    );
    assert!(err.has(DiagnosticCode::InvalidLinkDirectiveUsage), "{err}");

    // 2. Conflicting import aliases for the same directive (`@key` vs `@primaryKey`).
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", import: [{ name: "@key", as: "@primaryKey" }])"#,
    );
    assert!(err.has(DiagnosticCode::InvalidLinkDirectiveUsage), "{err}");
    assert!(err.to_string().contains("@primaryKey"), "{err}");

    // 3. Two different spec directives aliased to the same local name.
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: [{ name: "@key", as: "@k" }]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", import: [{ name: "@tag", as: "@k" }])"#,
    );
    assert!(err.has(DiagnosticCode::InvalidLinkDirectiveUsage), "{err}");

    // 4. Conflicting `for:` purposes (`SECURITY` vs `EXECUTION`).
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", for: SECURITY, import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", for: EXECUTION, import: ["@shareable"])"#,
    );
    assert!(err.has(DiagnosticCode::InvalidLinkDirectiveUsage), "{err}");

    // 5. Incompatible major versions (v1.0 vs v2.3, and v2.3 vs v3.0).
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v1.0", import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@shareable"])"#,
    );
    assert!(
        err.has(DiagnosticCode::UnknownFederationLinkVersion),
        "{err}"
    );
    assert!(err.to_string().contains("major"), "{err}");

    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v3.0", import: ["@shareable"])"#,
    );
    assert!(
        err.has(DiagnosticCode::UnknownFederationLinkVersion),
        "{err}"
    );

    // 6. Unknown import against the highest merged version still fails.
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@interfaceObject"]) type Query { a: Int }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.1", import: ["@key"])"#,
    );
    assert!(err.has(DiagnosticCode::UnknownFederationImport), "{err}");

    // 7. Unknown applied directive still fails with `@link(import:)` hint.
    let err = build_pair(
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) type Query { a: Int @tag(name: "x") }"#,
        r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.5", import: ["@shareable"])"#,
    );
    assert!(err.has(DiagnosticCode::UnknownDirective), "{err}");
    assert!(err.to_string().contains("@federation__tag"), "{err}");

    // 8. Public helper functions work standalone.
    assert_eq!(merge_federation_links(&[]).unwrap(), None);
    let mut docs = vec![
        artemis_parser::parse_type_system(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])"#,
        )
        .into_result()
        .unwrap(),
        artemis_parser::parse_type_system(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.6", import: ["@key", "@policy"]) type Query { ok: Boolean }"#,
        )
        .into_result()
        .unwrap(),
    ];
    let merged = merge_federation_links_in_documents(&mut docs)
        .unwrap()
        .expect("merged link");
    assert_eq!(merged.url.version, Some(Version::new(2, 6)));
    assert_eq!(merged.imports.len(), 2);
    // Second document's empty `extend schema` was dropped, leaving only `type Query`.
    assert_eq!(docs[1].definitions.len(), 1);
}

/// With mixed majors, an unsupported v2.x is reported as unsupported, while
/// only the other major is reported as a cross-major conflict.
#[test]
fn merging_mixed_majors_reports_unsupported_v2_separately() {
    let link = |url: &str| Link {
        url: LinkUrl::parse(url).unwrap(),
        alias: None,
        imports: Vec::new(),
        purpose: None,
    };
    let errs = merge_federation_links(&[
        link("https://specs.apollo.dev/federation/v2.99"),
        link("https://specs.apollo.dev/federation/v3.0"),
    ])
    .unwrap_err();
    let messages: Vec<String> = errs.iter().map(ToString::to_string).collect();
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(
        messages[0].contains("Unsupported federation version v2.99"),
        "{messages:?}"
    );
    assert!(
        messages[1].contains("cannot merge across major versions"),
        "{messages:?}"
    );
}

#[test]
fn subgraph_validation_options_allow_implementer_deprecation() {
    use artemis_federation::SchemaValidationOptions;

    let sdl = format!(
        "{FED}
        interface Node {{ id: ID! title: String }}
        interface NamedNode implements Node {{ id: ID! title: String @deprecated }}
        type Item implements Node & NamedNode @key(fields: \"id\") {{
          id: ID!
          title: String @deprecated
        }}
        type Query {{ item: Item }}"
    );

    let err = SubgraphBuilder::new().add_sdl(&sdl).build().unwrap_err();
    assert!(err.has(DiagnosticCode::InvalidSchema), "{err}");
    assert!(
        err.to_string()
            .contains("cannot be deprecated because interface field"),
        "{err}"
    );

    let opts = SchemaValidationOptions::new().allow_implementer_deprecation(true);
    SubgraphBuilder::new()
        .add_sdl(&sdl)
        .validation_options(opts)
        .build()
        .expect("federated subgraph should allow implementer deprecation when opted in");

    let bad_sdl = sdl.replace(
        "title: String @deprecated\n        }",
        "title: Int @deprecated\n        }",
    );
    let err = SubgraphBuilder::new()
        .add_sdl(&bad_sdl)
        .validation_options(opts)
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::InvalidSchema), "{err}");
    assert!(
        err.to_string()
            .contains("expects type \"String\" but \"Item.title\" is type \"Int\""),
        "{err}"
    );

    // Interface -> interface violations also remain rejected.
    let missing_sdl = sdl.replace(
        "implements Node { id: ID! title: String @deprecated }",
        "implements Node { title: String @deprecated }",
    );
    let err = SubgraphBuilder::new()
        .add_sdl(&missing_sdl)
        .validation_options(opts)
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::InvalidSchema), "{err}");
    assert!(
        err.to_string()
            .contains("Interface field \"Node.id\" expected but \"NamedNode\""),
        "{err}"
    );
}

fn product_module_sdl() -> String {
    format!(
        "{FED}
        type Query {{ module: ProductModule }}
        type PrimaryClass @key(fields: \"classId\", resolvable: false) {{
          classId: Int! @external
        }}
        type Listing @key(fields: \"sku\", resolvable: false) {{
          sku: String!
          primaryClass: PrimaryClass @external
        }}
        type MarketplaceListingVariant @key(fields: \"listing {{ sku }}\", resolvable: false) {{
          listing: Listing!
        }}
        type ProductModule @key(fields: \"blockId listingVariant {{ listing {{ sku }} }}\") {{
          blockId: Int!
          listingVariant: MarketplaceListingVariant!
          recommendedTitle: String
            @requires(fields: \"listingVariant {{ listing {{ primaryClass {{ classId }} }} }}\")
        }}"
    )
}

#[test]
fn nested_requires_traverses_composite_keys_to_external_fields() {
    let real_world = product_module_sdl();
    assert!(
        codes(&real_world).is_empty(),
        "{:?}",
        build(&real_world).err()
    );

    // Multi-level traversal through value objects that have no @key of their own;
    // only the root entity declares @key(fields: "a { b { id } }").
    let value_objects = format!(
        "{FED}
        type Query {{ root: Root }}
        type Leaf {{
          id: ID!
          secret: String @external
        }}
        type Mid {{
          b: Leaf!
        }}
        type Root @key(fields: \"a {{ b {{ id }} }}\") {{
          a: Mid!
          computed: String @requires(fields: \"a {{ b {{ secret }} }}\")
        }}"
    );
    assert!(
        codes(&value_objects).is_empty(),
        "{:?}",
        build(&value_objects).err()
    );

    // Selecting an @external composite object at depth 0 allows non-@external subfields.
    let external_composite = format!(
        "{FED}
        type Query {{ item: Item }}
        type Details {{
          label: String
          count: Int
        }}
        type Item @key(fields: \"id\") {{
          id: ID!
          details: Details @external
          summary: String @requires(fields: \"details {{ label count }}\")
        }}"
    );
    assert!(
        codes(&external_composite).is_empty(),
        "{:?}",
        build(&external_composite).err()
    );
}

#[test]
fn nested_requires_rejects_local_and_key_only_fields() {
    let real_world = product_module_sdl();

    // Non-@key, non-@external composite field fails once with no cascading duplicate errors.
    let local_composite = format!(
        "{FED}
        type Query {{ item: Item }}
        type LocalInfo {{
          a: String
          b: Int
        }}
        type Item @key(fields: \"id\") {{
          id: ID!
          localObj: LocalInfo
          summary: String @requires(fields: \"localObj {{ a b }}\")
        }}"
    );
    let err = build(&local_composite).unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    assert!(
        err.diagnostics[0].message.contains("Item.localObj"),
        "{}",
        err.diagnostics[0].message
    );

    // Still checks field existence inside a non-@external composite without double-reporting
    // RequiresFieldsMissingExternal.
    let local_composite_bad_child =
        local_composite.replace("localObj { a b }", "localObj { nonexistent }");
    assert_eq!(
        codes(&local_composite_bad_child),
        [
            DiagnosticCode::RequiresFieldsMissingExternal,
            DiagnosticCode::RequiresInvalidFields,
        ]
    );

    // Non-@key, non-@external composite field nested under a valid @key field fails.
    let nested_non_key = format!(
        "{FED}
        type Query {{ item: Item }}
        type Extra {{
          note: String
        }}
        type Inner @key(fields: \"id\") {{
          id: ID!
          extra: Extra
        }}
        type Item @key(fields: \"inner {{ id }}\") {{
          inner: Inner!
          summary: String @requires(fields: \"inner {{ extra {{ note }} }}\")
        }}"
    );
    let err = build(&nested_non_key).unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    assert!(
        err.diagnostics[0].message.contains("Inner.extra"),
        "{}",
        err.diagnostics[0].message
    );

    // Selecting only @key leaves with no @external field anywhere fails.
    let only_nested_key_leaf = real_world.replace(
        "listingVariant { listing { primaryClass { classId } } }",
        "listingVariant { listing { sku } }",
    );
    assert_eq!(
        codes(&only_nested_key_leaf),
        [DiagnosticCode::RequiresFieldsMissingExternal]
    );

    let only_root_key_leaf = real_world.replace(
        "listingVariant { listing { primaryClass { classId } } }",
        "blockId",
    );
    assert_eq!(
        codes(&only_root_key_leaf),
        [DiagnosticCode::RequiresFieldsMissingExternal]
    );

    let both_key_leaves = real_world.replace(
        "listingVariant { listing { primaryClass { classId } } }",
        "blockId listingVariant { listing { sku } }",
    );
    assert_eq!(
        codes(&both_key_leaves),
        [
            DiagnosticCode::RequiresFieldsMissingExternal,
            DiagnosticCode::RequiresFieldsMissingExternal,
        ]
    );
}

#[test]
fn nested_requires_mixed_branches_inline_fragments_and_provides() {
    let real_world = product_module_sdl();

    // Mixing a valid @key -> @external branch with an invalid local branch reports only
    // the invalid branch (root-level sibling).
    let mixed_root = real_world.replace(
        "listingVariant { listing { primaryClass { classId } } }",
        "blockId listingVariant { listing { primaryClass { classId } } }",
    );
    let err = build(&mixed_root).unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    let msg = &err.diagnostics[0].message;
    let (_, detail) = msg.split_once("): ").expect("diagnostic detail");
    assert!(detail.contains("ProductModule.blockId"), "{msg}");
    assert!(!detail.contains("primaryClass"), "{msg}");
    assert!(!detail.contains("classId"), "{msg}");

    // Mixing a valid @key -> @external branch with an invalid nested sibling under @key.
    let mixed_nested = real_world.replace(
        "listingVariant { listing { primaryClass { classId } } }",
        "listingVariant { listing { sku primaryClass { classId } } }",
    );
    let err = build(&mixed_nested).unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    let msg = &err.diagnostics[0].message;
    let (_, detail) = msg.split_once("): ").expect("diagnostic detail");
    assert!(detail.contains("Listing.sku"), "{msg}");
    assert!(!detail.contains("primaryClass"), "{msg}");
    assert!(!detail.contains("classId"), "{msg}");

    // Inline fragments inside @key and @requires preserve traversal through @key to @external.
    let inline_fragments = format!(
        "{FED}
        type Query {{ module: ProductModule }}
        type PrimaryClass @key(fields: \"classId\", resolvable: false) {{
          classId: Int! @external
        }}
        type Listing @key(fields: \"sku\", resolvable: false) {{
          sku: String!
          primaryClass: PrimaryClass @external
        }}
        type MarketplaceListingVariant @key(fields: \"... on MarketplaceListingVariant {{ listing {{ sku }} }}\", resolvable: false) {{
          listing: Listing!
        }}
        type ProductModule @key(fields: \"... on ProductModule {{ listingVariant {{ listing {{ sku }} }} }}\") {{
          listingVariant: MarketplaceListingVariant!
          recommendedTitle: String
            @requires(fields: \"... on ProductModule {{ listingVariant {{ ... on MarketplaceListingVariant {{ listing {{ primaryClass {{ classId }} }} }} }} }}\")
        }}"
    );
    assert!(
        codes(&inline_fragments).is_empty(),
        "{:?}",
        build(&inline_fragments).err()
    );

    // @provides keeps depth-0-only semantics unchanged.
    let provides_nested_ok = format!(
        "{FED}
        type Query {{ t: T }}
        type Sub {{ leaf: String }}
        type U @key(fields: \"id\") {{ id: ID! sub: Sub @external }}
        type T @key(fields: \"id\") {{
          id: ID!
          owner: U @provides(fields: \"sub {{ leaf }}\")
        }}"
    );
    assert!(
        codes(&provides_nested_ok).is_empty(),
        "{:?}",
        build(&provides_nested_ok).err()
    );

    let provides_nested_missing = provides_nested_ok.replace("sub: Sub @external", "sub: Sub");
    assert_eq!(
        codes(&provides_nested_missing),
        [DiagnosticCode::ProvidesFieldsMissingExternal]
    );
    let provides_fragment = |sdl: &str| sdl.replace("sub { leaf }", "... on U { sub { leaf } }");
    let provides_fragment_ok = provides_fragment(&provides_nested_ok);
    assert!(
        codes(&provides_fragment_ok).is_empty(),
        "{:?}",
        build(&provides_fragment_ok).err()
    );
    assert_eq!(
        codes(&provides_fragment(&provides_nested_missing)),
        [DiagnosticCode::ProvidesFieldsMissingExternal]
    );
}

#[test]
fn nested_requires_rejects_typename_only_key_branches() {
    let sdl = |requires: &str| {
        product_module_sdl().replace(
            "listingVariant { listing { primaryClass { classId } } }",
            requires,
        )
    };

    // `__typename` is never @external, so a key branch selecting nothing else requires
    // nothing external and is reported on its innermost composite field.
    for (requires, field) in [
        (
            "listingVariant { __typename }",
            "ProductModule.listingVariant",
        ),
        (
            "listingVariant { ... on MarketplaceListingVariant { __typename } }",
            "ProductModule.listingVariant",
        ),
        (
            "listingVariant { listing { __typename } }",
            "MarketplaceListingVariant.listing",
        ),
    ] {
        let err = build(&sdl(requires)).unwrap_err();
        let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
        assert_eq!(
            found,
            [DiagnosticCode::RequiresFieldsMissingExternal],
            "{requires}"
        );
        let msg = &err.diagnostics[0].message;
        assert!(msg.contains(&format!("field \"{field}\"")), "{msg}");
    }

    // Next to a selection that reaches an @external field, `__typename` is harmless.
    let beside_external =
        sdl("listingVariant { __typename listing { __typename primaryClass { classId } } }");
    assert!(
        codes(&beside_external).is_empty(),
        "{:?}",
        build(&beside_external).err()
    );
}

#[test]
fn nested_requires_traverses_interface_fragments() {
    let sdl = |requires: &str| {
        format!(
            "{FED}
            type Query {{ item: Item }}
            interface HasInner {{ inner: Inner! }}
            interface HasDetails {{ details: Details local: Details note: String }}
            type Details {{ label: String }}
            type Inner implements HasDetails {{
              id: ID!
              details: Details @external
              local: Details
              note: String @external
            }}
            type Item implements HasInner @key(fields: \"inner {{ id }}\") {{
              inner: Inner!
              summary: String @requires(fields: \"{requires}\")
            }}"
        )
    };

    for requires in [
        // The enclosing entity's @key still applies inside a fragment on its interface.
        "... on HasInner { inner { note } }",
        "... on HasInner { ... on Item { inner { note } } }",
        // An interface field cannot be @external itself; an @external implementation of a
        // composite one satisfies the path.
        "inner { ... on HasDetails { details { label } } }",
        "... on HasInner { inner { ... on HasDetails { details { label } } } }",
    ] {
        let sdl = sdl(requires);
        assert!(
            codes(&sdl).is_empty(),
            "{requires}: {:?}",
            build(&sdl).err()
        );
    }

    for (requires, field) in [
        ("... on HasInner { inner { id } }", "Inner.id"),
        (
            "inner { ... on HasDetails { local { label } } }",
            "HasDetails.local",
        ),
        // Apollo does not extend the implementation rule to leaves.
        ("inner { ... on HasDetails { note } }", "HasDetails.note"),
    ] {
        let err = build(&sdl(requires)).unwrap_err();
        let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
        assert_eq!(
            found,
            [DiagnosticCode::RequiresFieldsMissingExternal],
            "{requires}"
        );
        let msg = &err.diagnostics[0].message;
        assert!(msg.contains(&format!("field \"{field}\"")), "{msg}");
    }
}

#[test]
fn nested_requires_combines_multiple_keys_and_recursive_types() {
    // `pair` is part of both keys of `Node`, and `Node` nests within itself through `child`.
    let sdl = |requires: &str| {
        format!(
            "{FED}
            type Query {{ node: Node }}
            type Tag {{ id: ID! ext: String @external }}
            type Pair {{ left: Tag right: Tag }}
            type Node @key(fields: \"pair {{ left {{ id }} }}\") @key(fields: \"pair {{ right {{ id }} }} child {{ id }}\") {{
              id: ID!
              pair: Pair
              child: Node
              summary: String @requires(fields: \"{requires}\")
            }}"
        )
    };
    let ok = sdl("child { child { pair { left { ext } right { ext } } } }");
    assert!(codes(&ok).is_empty(), "{:?}", build(&ok).err());
    assert_eq!(
        codes(&sdl(
            "child { child { pair { left { ext id } right { id ext } } } }"
        )),
        [
            DiagnosticCode::RequiresFieldsMissingExternal,
            DiagnosticCode::RequiresFieldsMissingExternal,
        ]
    );
}

fn protection_non_key_requires_sdl() -> String {
    format!(
        "{FED}
        type Query {{ protection: Protection }}
        type Pricing {{ amount: Int! }}
        type Protection @key(fields: \"serviceId\") {{
          serviceId: ID!
          listingVariant: ListingVariant
          pricing: Pricing @requires(fields: \"listingVariant {{ listing {{ primaryClass {{ classId }} }} }}\")
        }}
        type ListingVariant @key(fields: \"id\", resolvable: false) {{
          id: ID!
          listing: Listing @external
        }}
        type Listing {{
          primaryClass: ProductClass @external
        }}
        type ProductClass {{
          classId: Int! @external
        }}"
    )
}

#[test]
fn nested_external_requires_strict_default_and_opt_in() {
    use artemis_federation::FederationValidationOptions;

    let sdl = protection_non_key_requires_sdl();

    // Default (strict) mode rejects non-@key, non-@external root field in @requires.
    let err = SubgraphBuilder::new().add_sdl(&sdl).build().unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    assert!(
        err.diagnostics[0]
            .message
            .contains("Protection.listingVariant"),
        "{}",
        err.diagnostics[0].message
    );

    // Explicit default options remain strict.
    let err = SubgraphBuilder::new()
        .add_sdl(&sdl)
        .federation_validation_options(FederationValidationOptions::default())
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::RequiresFieldsMissingExternal));

    // Opt-in via convenience setter accepts traversal through non-@key composite.
    SubgraphBuilder::new()
        .add_sdl(&sdl)
        .allow_nested_external_requires(true)
        .build()
        .expect("opt-in should accept non-key composite traversing to @external");

    // Opt-in via options struct also succeeds.
    SubgraphBuilder::new()
        .add_sdl(&sdl)
        .federation_validation_options(
            FederationValidationOptions::new().allow_nested_external_requires(true),
        )
        .build()
        .expect("options struct should accept non-key composite traversing to @external");

    // Works when only the deepest leaf carries @external (intermediate composites are local).
    let leaf_only_external = sdl
        .replace("listing: Listing @external", "listing: Listing")
        .replace(
            "primaryClass: ProductClass @external",
            "primaryClass: ProductClass",
        );
    assert_eq!(
        codes(&leaf_only_external),
        [DiagnosticCode::RequiresFieldsMissingExternal]
    );
    SubgraphBuilder::new()
        .add_sdl(&leaf_only_external)
        .allow_nested_external_requires(true)
        .build()
        .expect("deepest @external leaf should satisfy nested traversal");

    // Works when an enclosing composite object type itself is marked @external.
    let external_type = format!(
        "{FED}
        type Query {{ protection: Protection }}
        type Pricing {{ amount: Int! }}
        type Protection @key(fields: \"serviceId\") {{
          serviceId: ID!
          listingVariant: ListingVariant
          pricing: Pricing @requires(fields: \"listingVariant {{ listing {{ primaryClass {{ classId }} }} }}\")
        }}
        type ListingVariant @key(fields: \"id\", resolvable: false) {{
          id: ID!
          listing: Listing
        }}
        type Listing {{
          primaryClass: ProductClass
        }}
        type ProductClass @external {{
          classId: Int!
        }}"
    );
    assert_eq!(
        codes(&external_type),
        [DiagnosticCode::RequiresFieldsMissingExternal]
    );
    SubgraphBuilder::new()
        .add_sdl(&external_type)
        .allow_nested_external_requires(true)
        .build()
        .expect("enclosing @external object type should satisfy nested traversal");
}

#[test]
fn nested_external_requires_multi_branch_and_typename_only() {
    let make_sdl = |requires: &str| {
        format!(
            "{FED}
            type Query {{ protection: Protection }}
            type Pricing {{ amount: Int! }}
            type Protection @key(fields: \"serviceId\") {{
              serviceId: ID!
              listingVariant: ListingVariant
              pricing: Pricing @requires(fields: \"{requires}\")
            }}
            type ListingVariant @key(fields: \"id\", resolvable: false) {{
              id: ID!
              listing: Listing
            }}
            type Listing {{
              sku: String!
              primaryClass: ProductClass
              secondaryClass: SecondaryClass
            }}
            type ProductClass {{
              classId: Int! @external
              localTag: String
            }}
            type SecondaryClass {{
              code: String! @external
              localNote: String
            }}"
        )
    };

    // Multi-branch selection where every branch reaches an @external field succeeds.
    SubgraphBuilder::new()
        .add_sdl(&make_sdl(
            "listingVariant { __typename listing { primaryClass { classId } secondaryClass { code } } }",
        ))
        .allow_nested_external_requires(true)
        .build()
        .expect("multi-branch selection with all @external leaves should succeed");

    // One branch reaching a non-@external leaf fails on the offending leaf.
    let err = SubgraphBuilder::new()
        .add_sdl(&make_sdl(
            "listingVariant { listing { primaryClass { classId } secondaryClass { localNote } } }",
        ))
        .allow_nested_external_requires(true)
        .build()
        .unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    let (_, detail) = err.diagnostics[0]
        .message
        .split_once("): ")
        .expect("diagnostic detail");
    assert!(detail.contains("SecondaryClass.localNote"), "{detail}");
    assert!(!detail.contains("classId"), "{detail}");

    // Intermediate sibling non-@external leaf fails on that leaf while valid branch passes.
    let err = SubgraphBuilder::new()
        .add_sdl(&make_sdl(
            "listingVariant { id listing { primaryClass { classId } } }",
        ))
        .allow_nested_external_requires(true)
        .build()
        .unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::RequiresFieldsMissingExternal]);
    assert!(
        err.diagnostics[0].message.contains("ListingVariant.id"),
        "{}",
        err.diagnostics[0].message
    );

    // Selecting only `{ __typename }` on a non-@external composite is still rejected.
    for (requires, expected_field) in [
        ("listingVariant { __typename }", "Protection.listingVariant"),
        (
            "listingVariant { ... on ListingVariant { __typename } }",
            "Protection.listingVariant",
        ),
        (
            "listingVariant { listing { __typename } }",
            "ListingVariant.listing",
        ),
    ] {
        let err = SubgraphBuilder::new()
            .add_sdl(&make_sdl(requires))
            .allow_nested_external_requires(true)
            .build()
            .unwrap_err();
        let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
        assert_eq!(
            found,
            [DiagnosticCode::RequiresFieldsMissingExternal],
            "{requires}"
        );
        assert!(
            err.diagnostics[0]
                .message
                .contains(&format!("field \"{expected_field}\"")),
            "{}",
            err.diagnostics[0].message
        );
    }
}

#[test]
fn nested_external_requires_inline_fragments_and_provides_unchanged() {
    let make_sdl = |requires: &str| {
        format!(
            "{FED}
            type Query {{ protection: Protection }}
            interface Variant {{ id: ID! }}
            type Details {{
              extCode: String! @external
              localCode: String!
            }}
            type SubVariant implements Variant {{
              id: ID!
              externalField: String! @external
              localLeaf: String!
              details: Details
            }}
            type OtherVariant implements Variant {{
              id: ID!
              otherExternal: Int! @external
            }}
            union VariantUnion = SubVariant | OtherVariant
            type Protection @key(fields: \"serviceId\") {{
              serviceId: ID!
              variant: Variant
              variantUnion: VariantUnion
              pricing: String @requires(fields: \"{requires}\")
            }}"
        )
    };

    // Valid inline fragments through interface and union non-@key composites.
    for requires in [
        "variant { ... on SubVariant { externalField } }",
        "variant { ... on SubVariant { externalField } ... on OtherVariant { otherExternal } }",
        "variant { ... on SubVariant { details { extCode } } }",
        "variantUnion { ... on SubVariant { externalField } ... on OtherVariant { otherExternal } }",
        "variantUnion { ... on SubVariant { details { extCode } } }",
    ] {
        SubgraphBuilder::new()
            .add_sdl(&make_sdl(requires))
            .allow_nested_external_requires(true)
            .build()
            .unwrap_or_else(|e| panic!("{requires} should succeed: {e}"));
    }

    // Inline fragments reaching non-@external leaves still fail on the offending leaf.
    for (requires, expected_field) in [
        (
            "variant { ... on SubVariant { localLeaf } }",
            "SubVariant.localLeaf",
        ),
        (
            "variant { ... on SubVariant { externalField localLeaf } }",
            "SubVariant.localLeaf",
        ),
        (
            "variant { ... on SubVariant { details { localCode } } }",
            "Details.localCode",
        ),
        (
            "variantUnion { ... on SubVariant { localLeaf } }",
            "SubVariant.localLeaf",
        ),
    ] {
        let err = SubgraphBuilder::new()
            .add_sdl(&make_sdl(requires))
            .allow_nested_external_requires(true)
            .build()
            .unwrap_err();
        let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
        assert_eq!(
            found,
            [DiagnosticCode::RequiresFieldsMissingExternal],
            "{requires}"
        );
        assert!(
            err.diagnostics[0]
                .message
                .contains(&format!("field \"{expected_field}\"")),
            "{}",
            err.diagnostics[0].message
        );
    }

    // `@provides` depth-0 `@external` validation is NOT relaxed.
    let provides_sdl = format!(
        "{FED}
        type Query {{ t: T }}
        type Sub {{ extLeaf: String @external }}
        type U @key(fields: \"id\") {{ id: ID! sub: Sub }}
        type T @key(fields: \"id\") {{
          id: ID!
          owner: U @provides(fields: \"sub {{ extLeaf }}\")
        }}"
    );
    let err = SubgraphBuilder::new()
        .add_sdl(&provides_sdl)
        .allow_nested_external_requires(true)
        .build()
        .unwrap_err();
    let found: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    assert_eq!(found, [DiagnosticCode::ProvidesFieldsMissingExternal]);
}

#[test]
fn nested_external_requires_mixes_with_composite_key_paths() {
    let make_sdl = |requires: &str| {
        format!(
            "{FED}
            type Query {{ protection: Protection }}
            type Protection @key(fields: \"variant {{ id }}\") {{
              variant: Variant
              pricing: String @requires(fields: \"{requires}\")
            }}
            type Variant {{ id: ID! listing: Listing }}
            type Listing @key(fields: \"meta {{ id }}\") {{
              meta: Meta
              code: String @external
            }}
            type Meta {{ id: ID! ext: String @external local: String }}"
        )
    };
    let relaxed = |requires: &str| {
        SubgraphBuilder::new()
            .add_sdl(&make_sdl(requires))
            .allow_nested_external_requires(true)
            .build()
    };

    // `variant` follows a composite `@key`, `listing` does not, and `meta`
    // follows the `@key` of the entity reached through `listing`.
    for requires in [
        "variant { listing { code } }",
        "variant { listing { meta { ext } } }",
    ] {
        assert_eq!(
            codes(&make_sdl(requires)),
            [DiagnosticCode::RequiresFieldsMissingExternal],
            "{requires}"
        );
        relaxed(requires).unwrap_or_else(|e| panic!("{requires} should succeed: {e}"));
    }

    // Local leaves and unknown fields below the relaxed path are still reported.
    for (requires, code, detail) in [
        (
            "variant { listing { meta { local } } }",
            DiagnosticCode::RequiresFieldsMissingExternal,
            "field \"Meta.local\"",
        ),
        (
            "variant { listing { nope } }",
            DiagnosticCode::RequiresInvalidFields,
            "Cannot query field \"nope\" on type \"Listing\"",
        ),
    ] {
        let err = relaxed(requires).unwrap_err();
        assert_eq!(err.diagnostics.len(), 1, "{requires}: {err}");
        assert_eq!(err.diagnostics[0].code, code, "{requires}");
        assert!(err.diagnostics[0].message.contains(detail), "{err}");
    }
}
