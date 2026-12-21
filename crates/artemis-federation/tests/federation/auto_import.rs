//! Tests for federation directive usage scanning and automatic `@link(import: [...])`.

use std::collections::BTreeSet;

use artemis_federation::{
    Link, LinkImport, LinkUrl, SubgraphBuilder, TransformedSubgraph, Version,
    auto_import_federation_directives, collect_applied_directives,
};
use artemis_parser as ast;

fn parse(sdl: &str) -> ast::Document {
    ast::parse_type_system(sdl)
        .into_result()
        .expect("valid SDL")
}

#[test]
fn collect_applied_directives_walks_all_sdl_locations() {
    let doc = parse(
        "
        schema @onSchema { query: Query }
        extend schema @onSchemaExt
        scalar S @onScalar
        extend scalar S @onScalarExt
        type Query @onObject {
            field(arg: Int @onArg): String @onField
        }
        extend type Query @onObjectExt {
            extField(extArg: Int @onExtArg): String @onExtField
        }
        interface Node @onInterface {
            id(fmt: String @onIfaceArg): ID! @onIfaceField
        }
        extend interface Node @onInterfaceExt {
            extra(x: Int @onIfaceExtArg): String @onIfaceExtField
        }
        union Any @onUnion = Query
        extend union Any @onUnionExt
        enum E @onEnum {
            VAL @onEnumVal
        }
        extend enum E @onEnumExt {
            EXT_VAL @onExtEnumVal
        }
        input Inp @onInput {
            x: Int @onInputField
        }
        extend input Inp @onInputExt {
            y: Int @onExtInputField
        }
        directive @custom(a: Int @onDirArg) @onDirDef on OBJECT
        extend directive @custom @onDirExt
        ",
    );

    let found = collect_applied_directives(&[doc]);
    let expected: BTreeSet<String> = [
        "onSchema",
        "onSchemaExt",
        "onScalar",
        "onScalarExt",
        "onObject",
        "onArg",
        "onField",
        "onObjectExt",
        "onExtArg",
        "onExtField",
        "onInterface",
        "onIfaceArg",
        "onIfaceField",
        "onInterfaceExt",
        "onIfaceExtArg",
        "onIfaceExtField",
        "onUnion",
        "onUnionExt",
        "onEnum",
        "onEnumVal",
        "onEnumExt",
        "onExtEnumVal",
        "onInput",
        "onInputField",
        "onInputExt",
        "onExtInputField",
        "onDirArg",
        "onDirDef",
        "onDirExt",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();

    assert_eq!(found, expected);
}

#[test]
#[allow(clippy::too_many_lines)]
fn auto_import_detects_tag_on_every_location_without_duplicating() {
    let cases = [
        (
            "object",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6", import: ["@key"])
            type Query { user: User }
            type User @key(fields: "id") @tag(name: "public") { id: ID! }
            "#,
        ),
        (
            "field",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6", import: ["@key"])
            type Query { user: User }
            type User @key(fields: "id") { id: ID! name: String @tag(name: "pii") }
            "#,
        ),
        (
            "argument",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            type Query { search(q: String @tag(name: "query")): String }
            "#,
        ),
        (
            "input field",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            input Filter { q: String @tag(name: "f") }
            type Query { search(f: Filter): String }
            "#,
        ),
        (
            "input object",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            input Filter @tag(name: "f") { q: String }
            type Query { search(f: Filter): String }
            "#,
        ),
        (
            "enum value",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            enum Role { ADMIN @tag(name: "privileged") }
            type Query { role: Role }
            "#,
        ),
        (
            "interface",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            interface Node @tag(name: "core") { id: ID! }
            type Item implements Node { id: ID! }
            type Query { node: Node }
            "#,
        ),
        (
            "union",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            type A { id: ID! }
            union SearchResult @tag(name: "search") = A
            type Query { find: SearchResult }
            "#,
        ),
        (
            "scalar",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            scalar DateTime @tag(name: "time")
            type Query { now: DateTime }
            "#,
        ),
        (
            "extension",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6")
            type Query { ok: Boolean }
            extend type Query @tag(name: "ext")
            "#,
        ),
    ];

    for (label, sdl) in cases {
        let mut docs = vec![parse(sdl)];
        let link = auto_import_federation_directives(&mut docs)
            .unwrap_or_else(|e| panic!("{label}: unexpected error {e:?}"))
            .unwrap_or_else(|| panic!("{label}: expected Some(Link)"));
        assert!(
            link.imports.iter().any(|i| i.name == "@tag"),
            "{label}: expected @tag in imports: {:?}",
            link.imports
        );
        // Running a second time must be idempotent and never duplicate `@tag`.
        let link2 = auto_import_federation_directives(&mut docs)
            .expect("second pass succeeds")
            .expect("federation link");
        let tag_count = link2.imports.iter().filter(|i| i.name == "@tag").count();
        assert_eq!(
            tag_count, 1,
            "{label}: duplicate @tag in {:?}",
            link2.imports
        );

        // Resulting documents must transform cleanly into a valid federation subgraph.
        let transformed = TransformedSubgraph::from_documents(docs)
            .unwrap_or_else(|e| panic!("{label}: transform failed: {e}"));
        assert!(
            transformed.sdl.contains("\"@tag\""),
            "{label}: expected @tag in service SDL:\n{}",
            transformed.sdl
        );
    }
}

#[test]
fn auto_import_does_not_hijack_user_declared_directive() {
    let mut docs = vec![parse(
        r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.6", import: ["@key"])
        directive @tag(customArg: Int!) on OBJECT
        type Query { user: User }
        type User @key(fields: "id") @tag(customArg: 42) @shareable { id: ID! }
        "#,
    )];

    let link = auto_import_federation_directives(&mut docs)
        .expect("auto import succeeds")
        .expect("federation link");

    let import_names: Vec<&str> = link.imports.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(import_names, vec!["@key", "@shareable"]);
    assert!(
        !import_names.contains(&"@tag"),
        "user-declared @tag must not be hijacked"
    );

    // Subgraph builds cleanly using user's `@tag(customArg: 42)` and federation's `@shareable`.
    let transformed = TransformedSubgraph::from_documents(docs).expect("valid transform");
    let _subgraph = SubgraphBuilder::new()
        .add_transformed(transformed)
        .build()
        .expect("valid subgraph");
}

#[test]
fn auto_import_respects_existing_aliases_and_version_catalog_including_v2_11() {
    // 1. Existing alias `{ name: "@tag", as: "@myTag" }` and `{ name: "@key", as: "@shareable" }`
    //    must neither duplicate `@tag` nor collide with local `@shareable`.
    let mut link = Link {
        url: LinkUrl::parse("https://specs.apollo.dev/federation/v2.11").unwrap(),
        alias: None,
        imports: vec![
            LinkImport {
                name: "@tag".to_owned(),
                alias: Some("@myTag".to_owned()),
            },
            LinkImport {
                name: "@key".to_owned(),
                alias: Some("@shareable".to_owned()),
            },
        ],
        purpose: None,
    };
    let docs = vec![parse(
        r#"
        type Query {
            items: [String!]! @listSize(assumedSize: 10) @cost(weight: 2) @inaccessible @tag(name: "x") @shareable
        }
        "#,
    )];
    let added = link.import_used_federation_directives(&docs, Version::new(2, 11));
    assert_eq!(added, vec!["@cost", "@inaccessible", "@listSize"]);

    // 2. Version gating: v2.3 must NOT import v2.5+ (@authenticated) or v2.9+ (@cost).
    let mut v23_docs = vec![parse(
        r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3")
        type Query {
            secret: String @authenticated @cost(weight: 3) @shareable @interfaceObject
        }
        "#,
    )];
    let v23_link = auto_import_federation_directives(&mut v23_docs)
        .expect("auto import succeeds")
        .expect("federation link");
    let v23_imports: Vec<&str> = v23_link.imports.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(v23_imports, vec!["@interfaceObject", "@shareable"]);
}

#[test]
fn auto_import_merges_multiple_links_and_handles_no_link_gracefully() {
    // No federation @link -> Ok(None), documents untouched.
    let mut plain = vec![parse("type Query { ok: Boolean @tag(name: \"x\") }")];
    let before = ast::print_document(&plain[0]);
    assert!(
        auto_import_federation_directives(&mut plain)
            .expect("ok")
            .is_none()
    );
    assert_eq!(ast::print_document(&plain[0]), before);

    // Multiple federation @link docs -> merges to highest version and auto-imports in sorted order.
    let mut docs = vec![
        parse(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { user: User }
            "#,
        ),
        parse(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.11", import: ["@shareable"])
            type User @key(fields: "id") @shareable @tag(name: "core") {
                id: ID!
                email: String @inaccessible @cost(weight: 2)
            }
            "#,
        ),
    ];
    let merged = auto_import_federation_directives(&mut docs)
        .expect("merged and auto-imported")
        .expect("federation link");
    assert_eq!(merged.url.version, Some(Version::new(2, 11)));
    let import_names: Vec<&str> = merged.imports.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(
        import_names,
        vec!["@key", "@shareable", "@cost", "@inaccessible", "@tag"]
    );

    let transformed = TransformedSubgraph::from_documents(docs).expect("valid subgraph transform");
    assert_eq!(
        transformed.sdl.matches("@link(").count(),
        1,
        "merged docs must contain exactly one federation @link:\n{}",
        transformed.sdl
    );
}

#[test]
fn auto_import_skips_directives_owned_by_other_links_and_namespaced_usages() {
    // `@tag` is imported from a non-federation spec and `@myspec` is that spec's
    // eponymous directive: neither may be hijacked by a federation import.
    // `@federation__shareable` resolves through the namespace, so a bare
    // `@shareable` import must not be added for it.
    let mut docs = vec![parse(
        r#"
        extend schema
            @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            @link(url: "https://example.com/tag/v1.0", import: ["@tag"])
            @link(url: "https://example.com/inaccessible/v1.0")
        type Query {
            user: User @tag(name: "x") @inaccessible @federation__shareable
        }
        type User @key(fields: "id") @external {
            id: ID!
        }
        "#,
    )];
    let link = auto_import_federation_directives(&mut docs)
        .expect("auto import succeeds")
        .expect("federation link");
    let imports: Vec<&str> = link.imports.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(imports, vec!["@key", "@external"]);

    let printed = ast::print_document(&docs[0]);
    assert!(
        printed.contains(r#"import: ["@key", "@external"]"#),
        "{printed}"
    );
    assert!(
        printed.contains(r#"@link(url: "https://example.com/tag/v1.0", import: ["@tag"])"#),
        "other links must be preserved:\n{printed}"
    );
}

#[test]
fn auto_import_reports_incompatible_links_without_panicking() {
    let mut docs = vec![parse(
        r#"
        extend schema
            @link(url: "https://specs.apollo.dev/federation/v2.3")
            @link(url: "https://specs.apollo.dev/federation/v3.0")
        type Query { ok: Boolean @shareable }
        "#,
    )];
    let before = ast::print_document(&docs[0]);
    let errs = auto_import_federation_directives(&mut docs).expect_err("mixed majors");
    assert!(
        errs.iter()
            .any(|d| d.code == artemis_federation::DiagnosticCode::UnknownFederationLinkVersion),
        "{errs:?}"
    );
    assert_eq!(
        ast::print_document(&docs[0]),
        before,
        "docs untouched on error"
    );
}
