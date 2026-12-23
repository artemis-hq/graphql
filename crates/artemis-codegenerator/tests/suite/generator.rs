//! The build-script API: reading files and directories, what is tracked
//! for `cargo:rerun-if-changed`, writing (and not rewriting) a checked-in
//! module, how SDL is embedded, configuration, and diagnostics with
//! locations and help.

use std::error::Error as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use artemis_codegenerator::{CodegenError, Config, Generator, Layout, Location, ScalarType};

/// A fresh directory for one test under Cargo's test scratch directory.
fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("codegen")
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn messages(err: &CodegenError) -> Vec<String> {
    err.diagnostics.iter().map(ToString::to_string).collect()
}

#[test]
fn directories_are_read_recursively_in_path_order_and_tracked() {
    let dir = scratch("directories");
    let schema = dir.join("schema");
    write(&schema.join("b.graphql"), "type Query { a: A }\n");
    write(&schema.join("a/types.graphqls"), "type A { id: ID! }\n");
    write(&schema.join("c/more.gql"), "extend type Query { b: Int }\n");
    write(&schema.join("notes.txt"), "not SDL");
    let out = dir.join("src/schema.rs");
    let generated = Generator::new()
        .schema(&schema)
        .write_to(&out)
        .generate()
        .unwrap();
    assert_eq!(
        generated.tracked,
        [
            schema.clone(),
            schema.join("a"),
            schema.join("a/types.graphqls"),
            schema.join("b.graphql"),
            schema.join("c"),
            schema.join("c/more.gql"),
        ]
    );
    // Every file is embedded relative to the module, in the same order.
    let code = &generated.code;
    let a = code
        .find(r#"include_str!("../schema/a/types.graphqls")"#)
        .unwrap();
    let b = code.find(r#"include_str!("../schema/b.graphql")"#).unwrap();
    let c = code
        .find(r#"include_str!("../schema/c/more.gql")"#)
        .unwrap();
    assert!(a < b && b < c, "{code}");
    assert!(code.contains("fn b(&self, ctx: &Ctx<'_>) -> Result<Option<i32>, Error>;"));
    assert!(!code.contains("notes"));
}

#[test]
fn checked_in_output_is_rewritten_only_when_it_changes() {
    let dir = scratch("write_to");
    let sdl = dir.join("schema.graphql");
    write(&sdl, "type Query { a: Int }\n");
    let out = dir.join("src/generated/schema.rs");
    let generator = Generator::new().schema(&sdl).write_to(&out);
    let first = generator.generate().unwrap();
    assert!(first.written);
    assert_eq!(first.path, out);
    assert_eq!(std::fs::read_to_string(&out).unwrap(), first.code);
    // A module file: inner attributes, no wrapping module.
    assert!(first.code.contains("\n#![allow("));
    assert!(!first.code.contains("pub mod schema"));
    assert!(
        first
            .code
            .contains(r#"include_str!("../../schema.graphql")"#)
    );

    let second = generator.generate().unwrap();
    assert!(!second.written);
    assert_eq!(second.code, first.code);

    write(&sdl, "type Query { a: Int b: Int }\n");
    assert!(generator.generate().unwrap().written);
}

#[test]
fn out_dir_output_is_a_module_for_include() {
    let code = Generator::new()
        .schema_str("inline.graphql", "type Query { a: Int }\n")
        .render()
        .unwrap();
    assert!(code.contains("pub mod schema {\n    #![allow("), "{code}");
    // Strings are embedded as literals.
    assert!(code.contains(r#".sdl_named("inline.graphql", r"type Query { a: Int }"#));
    let named = Generator::new()
        .schema_str("inline.graphql", "type Query { a: Int }\n")
        .module("api")
        .render()
        .unwrap();
    assert!(named.contains("pub mod api {"));
}

#[test]
fn generate_needs_out_dir_or_a_path() {
    if std::env::var_os("OUT_DIR").is_some() {
        return;
    }
    let err = Generator::new()
        .schema_str("a.graphql", "type Query { a: Int }")
        .generate()
        .unwrap_err();
    assert_eq!(err.diagnostics[0].location, Location::Config);
    assert!(
        err.diagnostics[0]
            .help
            .as_deref()
            .unwrap()
            .contains("write_to")
    );
}

#[test]
fn out_file_and_write_to_cannot_both_be_set() {
    let dir = scratch("out_file_and_write_to");
    let out = dir.join("schema.rs");
    let cases = [
        Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .out_file("custom.rs")
            .write_to(&out),
        Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .write_to(&out)
            .out_file("custom.rs"),
    ];
    for generator in cases {
        let render_err = generator.render().unwrap_err();
        assert_eq!(render_err.diagnostics[0].location, Location::Config);
        assert!(
            render_err.diagnostics[0].message.contains("out_file")
                && render_err.diagnostics[0].message.contains("write_to"),
            "{render_err}"
        );

        let gen_err = generator.generate().unwrap_err();
        assert_eq!(gen_err.diagnostics[0].location, Location::Config);
        assert!(!out.exists(), "conflicting options must not write {out:?}");
    }
}

#[test]
fn out_file_writes_inside_out_dir() {
    const CHILD_ENV: &str = "ARTEMIS_TEST_OUT_FILE_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
        let sdl = out_dir.join("schema.graphql");
        let generator = Generator::new().schema(&sdl).out_file("inventory.rs");
        let first = generator.generate().unwrap();
        assert!(first.written);
        assert_eq!(first.path, out_dir.join("inventory.rs"));
        assert!(first.code.contains("pub mod schema {"));
        assert_eq!(std::fs::read_to_string(&first.path).unwrap(), first.code);

        let second = generator.generate().unwrap();
        assert!(!second.written);
        assert_eq!(second.path, first.path);
        return;
    }

    let dir = scratch("out_file_writes_inside_out_dir");
    let sdl = dir.join("schema.graphql");
    write(&sdl, "type Query { a: Int }\n");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "generator::out_file_writes_inside_out_dir",
            "--nocapture",
        ])
        .env("OUT_DIR", &dir)
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!("cargo:rerun-if-changed={}", sdl.display())),
        "{stdout}"
    );
    assert!(dir.join("inventory.rs").is_file());
}

#[test]
fn module_rejects_invalid_identifiers_and_keywords() {
    for invalid in ["", "my-mod", "1mod", "_", "a::b", "r#type", "foo bar"] {
        let err = Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .module(invalid)
            .render()
            .unwrap_err();
        assert_eq!(err.diagnostics[0].location, Location::Config, "{invalid:?}");
        assert!(
            err.diagnostics[0]
                .message
                .contains("is not a Rust identifier"),
            "{invalid:?}: {err}"
        );
    }
    for keyword in [
        "type", "mod", "async", "self", "Self", "super", "crate", "gen",
    ] {
        let err = Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .module(keyword)
            .render()
            .unwrap_err();
        assert_eq!(err.diagnostics[0].location, Location::Config, "{keyword:?}");
        assert!(
            err.diagnostics[0].message.contains("is a Rust keyword"),
            "{keyword:?}: {err}"
        );
    }
    for valid in ["api", "my_mod", "_internal", "schema2"] {
        let code = Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .module(valid)
            .render()
            .unwrap();
        assert!(code.contains(&format!("pub mod {valid} {{")), "{valid}");
    }
    // Later module choice replaces an earlier invalid one.
    assert!(
        Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .module("my-mod")
            .module_file()
            .render()
            .is_ok()
    );
    assert!(
        Generator::new()
            .schema_str("a.graphql", "type Query { a: Int }")
            .module("type")
            .module("ok")
            .render()
            .is_ok()
    );
}

#[test]
fn io_errors_preserve_io_error_as_source() {
    // Missing schema file: source is an `io::Error` with `NotFound`.
    let err = Generator::new()
        .schema("does/not/exist.graphql")
        .render()
        .unwrap_err();
    let io_err = err
        .source()
        .and_then(|s| s.downcast_ref::<std::io::Error>())
        .expect("missing schema file should expose io::Error as source()");
    assert_eq!(io_err.kind(), std::io::ErrorKind::NotFound);

    // Unwritable output path (parent is a regular file): source is an `io::Error`.
    let dir = scratch("io_error_write");
    let blocker = dir.join("not_a_dir");
    write(&blocker, "blocker");
    let out = blocker.join("schema.rs");
    let err = Generator::new()
        .schema_str("a.graphql", "type Query { a: Int }")
        .write_to(&out)
        .generate()
        .unwrap_err();
    assert_eq!(
        err.diagnostics[0].location,
        Location::Output(out.display().to_string())
    );
    assert!(
        err.source()
            .and_then(|s| s.downcast_ref::<std::io::Error>())
            .is_some(),
        "write error should expose io::Error as source()"
    );

    // Non-I/O errors have no source.
    let err = Generator::new().render().unwrap_err();
    assert!(err.source().is_none());
}

#[test]
fn configuration_maps_types_scalars_and_fields() {
    let sdl = "
        scalar Url
        type Query { page(url: Url!): Page user: User }
        type Page { url: Url! title: String! links(first: Int): [Page!]! }
        type User { id: ID! }
    ";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .scalar(
                    "Url",
                    ScalarType::new("url::Url").coercion("crate::url_out", "crate::url_in"),
                )
                .map_type("User", "crate::model::User")
                .rename_type("Page", "WebPage")
                .resolver("Page.title")
                .property("Page.links")
                .derives(["Debug", "Clone"])
                .type_attribute("*", "#[non_exhaustive]")
                .layout(Layout::Split),
        )
        .render()
        .unwrap();
    // A scalar is an alias with its coercion registered.
    assert!(code.contains("pub type Url = url::Url;"), "{code}");
    assert!(
        code.contains(r#".scalar("Url", crate::url_out, crate::url_in)"#),
        "{code}"
    );
    // A mapped type is not generated: the Rust type is used.
    assert!(!code.contains("pub struct User"));
    assert!(code.contains("pub type User = crate::model::User;"));
    // Renamed, with configured derives and attributes.
    assert!(
        code.contains(
            "#[derive(Debug, Clone)]\n        #[non_exhaustive]\n        pub struct WebPage {"
        ),
        "{code}"
    );
    // `resolver` moves a field to the trait; `property` keeps one with
    // arguments on the struct, served by the default resolver.
    assert!(
        code.contains("fn title(&self, ctx: &Ctx<'_>, parent: &WebPage) -> Result<String, Error>;")
    );
    assert!(code.contains("pub links: Vec<WebPage>,"));
    assert!(
        code.contains(r#".property_field("Page", "links")"#),
        "{code}"
    );
    // The split layout: one submodule per section.
    for section in ["mod scalars", "mod objects", "mod resolvers"] {
        assert!(code.contains(section), "{section}");
    }
}

#[test]
fn diagnostics_have_locations_and_help() {
    let err = Generator::new()
        .schema_str("a.graphql", "type Query {\n  product: Prodcut\n  b: \n}\n")
        .render()
        .unwrap_err();
    assert_eq!(messages(&err), ["a.graphql:4:1: expected Name, found '}'"]);

    let err = Generator::new()
        .schema_str(
            "a.graphql",
            "type Query {\n  product: Prodcut\n}\ntype Product { id: ID }\n",
        )
        .schema_str(
            "b.graphql",
            "type Product { id: ID }\ninput I { o: Query }\n",
        )
        .render()
        .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "a.graphql:2:12: `Query.product` refers to unknown type `Prodcut`\n  help: did you mean `Product`?",
            "b.graphql:1:6: type `Product` is defined more than once\n  help: add fields with an extension instead (`extend type Product`)",
            "b.graphql:2:14: `I.o` must have an input type, but `Query` is an object type",
        ]
    );

    let err = Generator::new()
        .schema("does/not/exist.graphql")
        .render()
        .unwrap_err();
    assert!(messages(&err)[0].starts_with("does/not/exist.graphql: cannot read schema file"));

    let err = Generator::new().render().unwrap_err();
    assert_eq!(err.diagnostics[0].location, Location::Config);
}

#[test]
fn async_list_options_are_validated() {
    let err = Generator::new()
        .schema_str(
            "a.graphql",
            "type Query {\n  count: Int!\n  items: [Int!]!\n}\ntype Subscription {\n  ticks: [Int!]!\n}\n",
        )
        .config(
            Config::new()
                .list_stream("Query.count")
                .list_stream_async("Query.itmes")
                .list_stream("Qery.items")
                .list_stream("Query.*")
                .list_stream_async("Subscription.ticks"),
        )
        .render()
        .unwrap_err();
    // Errors located in the SDL first, in source order.
    assert_eq!(
        messages(&err),
        [
            "a.graphql:2:10: list_stream(\"Query.count\"): `Query.count` is `Int!`, not a list; a list-stream resolver streams the items of a list field\n  help: make the field a list in the SDL, or resolve it with `Config::resolver(\"Query.count\")`",
            "a.graphql:6:3: list_stream_async(\"Subscription.ticks\"): `Subscription.ticks` is a subscription root field, whose values come from its subscribe method's event stream; a list-stream resolver streams the items of a list field of a query, mutation or object type\n  help: remove the option (each subscription field is a stream already; `Config::subscription_event` maps its events)",
            "codegen config: list_stream(\"Qery.items\"): the schema has no type `Qery`\n  help: did you mean `Query`?",
            "codegen config: list_stream(\"Query.*\"): expected a field coordinate `Type.field`\n  help: name each list field: a list-stream resolver streams one list field's items",
            "codegen config: list_stream_async(\"Query.itmes\"): type `Query` has no field `itmes`\n  help: did you mean `items`?",
        ]
    );
}

#[test]
fn configuration_errors_name_the_option_and_suggest() {
    let err = Generator::new()
        .schema_str(
            "a.graphql",
            "scalar Json\ntype Query { product: Product }\ntype Product { id: ID name(x: Int): String }\n",
        )
        .config(
            Config::new()
                .resolver("Product.nmae")
                .resolver("Prodct.id")
                .map_type("Produc", "x::Y")
                .rename_type("Query", "Product")
                .extra_field("Product", "id", "String")
                .property("Query.product"),
        )
        .render()
        .unwrap_err();
    let found = messages(&err);
    for expected in [
        "codegen config: resolver(\"Product.nmae\"): type `Product` has no field `nmae`\n  help: did you mean `name`?",
        "codegen config: resolver(\"Prodct.id\"): the schema has no type `Prodct`\n  help: did you mean `Product`?",
        "codegen config: map_type(\"Produc\"): the schema has no type `Produc`\n  help: did you mean `Product`?",
        "codegen config: extra_field(\"Product\", \"id\"): `Product` already has a field `id` in the schema",
        "codegen config: property(\"Query.product\"): root fields have no parent value for the property resolver to read",
    ] {
        assert!(
            found.contains(&expected.to_owned()),
            "missing {expected:?} in {found:#?}"
        );
    }
    // An unmapped custom scalar: its definition, and the option to set.
    let err = Generator::new()
        .schema_str("a.graphql", "type Query { j: Json }\n\nscalar Json\n")
        .render()
        .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "a.graphql:3:8: custom scalar `Json` has no Rust type\n  help: configure one: `Config::scalar(\"Json\", ScalarType::new(\"path::to::Type\"))` (`artemis_server::Value` passes any value through)"
        ]
    );
}

#[test]
fn id_scalar_and_field_arg_type_overrides() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            product(sku: ID!): Product
            products(first: Int = 10, filter: Filter): [Product!]!
            numbers: [Int!]!
        }
        input Filter {
            id: ID
            limit: Int = 5
        }
        type Product @key(fields: "sku") {
            sku: ID!
            stock: Int!
            label: String!
            warehouse: String!
        }
    "#;
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .scalar("ID", ScalarType::new("artemis_server::Id"))
                .field_type("Product.stock", "i64")
                .field_type("Filter.limit", "usize")
                .field_type("Query.numbers", "u64")
                .arg_type("Query.products", "first", "usize")
                .list_stream("Query.numbers")
                .resolver("Product.label")
                .resolver_async("Product.warehouse"),
        )
        .render()
        .unwrap();
    // `ID` mapped to `artemis_server::Id` in args, output struct, input struct, and hashable entity key.
    assert!(code.contains("pub sku: artemis_server::Id,"), "{code}");
    assert!(
        code.contains("pub id: Option<artemis_server::Id>,"),
        "{code}"
    );
    assert!(
        code.contains("#[derive(Debug, Clone, PartialEq, Eq, Hash)]\n    pub struct ProductKey {"),
        "{code}"
    );
    // Per-field and per-arg integer overrides preserve SDL nullability/lists.
    assert!(code.contains("pub stock: i64,"), "{code}");
    assert!(code.contains("pub limit: Option<usize>,"), "{code}");
    assert!(code.contains("pub first: Option<usize>,"), "{code}");
    assert!(
        code.contains("-> Result<impl Stream<Item: StreamItem<u64>> + Send + use<Self>, Error>;"),
        "{code}"
    );
    // Input default on overridden field falls back to `input_field_or_default`.
    assert!(
        code.contains(r#"input_field_or_default(object, "Filter", "limit", || Value::Int(5))"#),
        "{code}"
    );
}

#[test]
fn map_type_uses_typed_parent_fast_path() {
    let sdl = "
        type Query { product: Product }
        type Product {
            sku: ID!
            label: String!
            warehouse: String!
            tags: [String!]!
        }
    ";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .map_type("Product", "crate::Product")
                .resolver("Product.label")
                .resolver_async("Product.warehouse")
                .list_stream_async("Product.tags"),
        )
        .render()
        .unwrap();
    assert!(
        code.contains("pub type Product = crate::Product;"),
        "{code}"
    );
    assert!(!code.contains("pub struct ProductRef"), "{code}");
    assert!(
        code.contains("fn label(&self, ctx: &Ctx<'_>, parent: &Product) -> Result<String, Error>;"),
        "{code}"
    );
    assert!(
        code.contains("-> impl Future<Output = Result<String, Error>> + Send;"),
        "{code}"
    );
    assert!(!code.contains("DetachedFieldResolver"), "{code}");
    assert!(!code.contains("use<'a"), "{code}");
    assert!(
        code.contains(
            "-> impl Future<Output = Result<impl Stream<Item: StreamItem<String>> + Send + use<Self>, Error>> + Send;"
        ),
        "{code}"
    );
    assert!(code.contains("ctx.parent::<Product>()?"), "{code}");
    assert!(!code.contains("Product::from_value"), "{code}");
}

#[test]
fn field_type_and_arg_type_errors_are_reported() {
    let sdl = "
        type Query {
            products(first: Int): [Product!]!
        }
        input Filter { limit: Int }
        type Product {
            sku: ID!
            avatar(size: Int): String
        }
    ";
    let err = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .map_type("Filter", "crate::Filter")
                .property("Product.avatar")
                .field_type("Filter.limit", "usize")
                .field_type("Query.*", "usize")
                .field_type("Query.prodcuts", "usize")
                .arg_type("Query.products", "frist", "usize")
                .arg_type("Product.avatar", "size", "usize"),
        )
        .render()
        .unwrap_err();
    let found = messages(&err);
    for expected in [
        "codegen config: field_type(\"Query.*\"): expected a field coordinate `Type.field`\n  help: name each field individually, or use `Config::scalar` to remap a scalar schema-wide",
        "codegen config: field_type(\"Query.prodcuts\"): type `Query` has no field `prodcuts`\n  help: did you mean `products`?",
        "codegen config: field_type(\"Filter.limit\"): `Filter` is mapped to `crate::Filter` so it has no generated fields",
        "codegen config: arg_type(\"Query.products\", \"frist\"): field `Query.products` has no argument `frist`\n  help: did you mean `first`?",
        "codegen config: arg_type(\"Product.avatar\", \"size\"): `Product.avatar` is served by the default property resolver and has no argument struct",
    ] {
        assert!(
            found.contains(&expected.to_owned()),
            "missing {expected:?} in {found:#?}"
        );
    }
    // `field_type` on a mapped object's non-resolver, non-key field is rejected post-build.
    let err = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .map_type("Product", "crate::Product")
                .field_type("Product.sku", "artemis_server::Id"),
        )
        .render()
        .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "codegen config: field_type(\"Product.sku\"): `Product` is mapped to `crate::Product` and `Product.sku` is neither a resolver method nor an entity key field"
        ]
    );
}

#[test]
fn cyclic_input_default_self_cycle_is_rejected() {
    let sdl = "type Query { f(i: In): Int }\ninput In {\n  x: In = {}\n}\n";
    let err = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].location,
        Location::Sdl {
            source: "s.graphql".into(),
            line: 3,
            column: 11,
        }
    );
    assert_eq!(
        err.diagnostics[0].message,
        "default value of input field `In.x` contains a cycle: `In.x -> In.x`"
    );
    assert!(err.diagnostics[0].help.is_some());
}

#[test]
fn cyclic_input_default_mutual_cycle_is_rejected() {
    let sdl =
        "type Query { f(i: In): Int }\ninput In {\n  x: B = {}\n}\ninput B {\n  y: In = {}\n}\n";
    let err = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].location,
        Location::Sdl {
            source: "s.graphql".into(),
            line: 3,
            column: 10,
        }
    );
    assert_eq!(
        err.diagnostics[0].message,
        "default value of input field `In.x` contains a cycle: `In.x -> B.y -> In.x`"
    );
}

#[test]
fn cyclic_input_default_through_lists_is_rejected() {
    for (sdl, expected_col) in [
        (
            "type Query { f(i: In): Int }\ninput In {\n  x: [In!] = [{}]\n}\n",
            14,
        ),
        (
            "type Query { f(i: In): Int }\ninput In {\n  x: [[In!]] = [[{}]]\n}\n",
            16,
        ),
        (
            "type Query { f(i: In): Int }\ninput In {\n  x: [In!] = {}\n}\n",
            14,
        ),
        (
            "type Query { f(i: In): Int }\ninput In {\n  x: [In] = [null, {}, {}]\n}\n",
            13,
        ),
    ] {
        let err = Generator::new()
            .schema_str("s.graphql", sdl)
            .render()
            .unwrap_err();
        assert_eq!(err.diagnostics.len(), 1, "{sdl}\n{err}");
        assert_eq!(
            err.diagnostics[0].location,
            Location::Sdl {
                source: "s.graphql".into(),
                line: 3,
                column: expected_col,
            },
            "{sdl}"
        );
        assert_eq!(
            err.diagnostics[0].message,
            "default value of input field `In.x` contains a cycle: `In.x -> In.x`",
            "{sdl}"
        );
    }
}

#[test]
fn cyclic_input_default_through_explicit_field_is_rejected() {
    // Explicit nested field on another type whose value omits `A.b`.
    let sdl =
        "type Query { f(i: A): Int }\ninput A {\n  b: B = { c: {} }\n}\ninput B {\n  c: A\n}\n";
    let err = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].location,
        Location::Sdl {
            source: "s.graphql".into(),
            line: 3,
            column: 10,
        }
    );
    assert_eq!(
        err.diagnostics[0].message,
        "default value of input field `A.b` contains a cycle: `A.b -> B.c -> A.b`"
    );

    // Explicit self-field whose value omits `In.x`.
    let sdl_self = "type Query { f(i: In): Int }\ninput In {\n  x: In = { x: {} }\n}\n";
    let err_self = Generator::new()
        .schema_str("s.graphql", sdl_self)
        .render()
        .unwrap_err();
    assert_eq!(err_self.diagnostics.len(), 1, "{err_self}");
    assert_eq!(
        err_self.diagnostics[0].location,
        Location::Sdl {
            source: "s.graphql".into(),
            line: 3,
            column: 11,
        }
    );
    assert_eq!(
        err_self.diagnostics[0].message,
        "default value of input field `In.x` contains a cycle: `In.x -> In.x -> In.x`"
    );

    // Cycle reached from a non-cyclic wrapper still locates the cycle itself.
    let sdl_lasso = "type Query { f(w: Wrap): Int }\ninput Wrap {\n  inner: In = {}\n}\ninput In {\n  x: In = {}\n}\n";
    let err_lasso = Generator::new()
        .schema_str("s.graphql", sdl_lasso)
        .render()
        .unwrap_err();
    assert_eq!(err_lasso.diagnostics.len(), 1, "{err_lasso}");
    assert_eq!(
        err_lasso.diagnostics[0].location,
        Location::Sdl {
            source: "s.graphql".into(),
            line: 6,
            column: 11,
        }
    );
    assert_eq!(
        err_lasso.diagnostics[0].message,
        "default value of input field `In.x` contains a cycle: `In.x -> In.x`"
    );
}

#[test]
fn non_cyclic_recursive_input_defaults_remain_valid() {
    for sdl in [
        "type Query { f(i: In): Int }\ninput In { x: In = { x: null } }\n",
        "type Query { f(i: In): Int }\ninput In { x: In = null }\n",
        "type Query { f(i: In): Int }\ninput In { x: [In!] = [] }\n",
        "type Query { f(i: In): Int }\ninput In { x: In = { x: { x: null } } }\n",
        "type Query { f(a: A): Int }\ninput A { b: B = { a: { b: null } } }\ninput B { a: A = {} }\n",
        "type Query { f(a: A): Int }\ninput A { b1: B = {}, b2: B = {} }\ninput B { c: C = {} }\ninput C { v: Int = 1 }\n",
    ] {
        let code = Generator::new()
            .schema_str("s.graphql", sdl)
            .render()
            .unwrap_or_else(|e| panic!("expected valid schema:\n{sdl}\ngot:\n{e}"));
        assert!(code.contains("pub mod schema"), "{sdl}");
    }
}
