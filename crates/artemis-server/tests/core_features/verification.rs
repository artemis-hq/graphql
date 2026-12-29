//! Startup verification: every failure mode of `ServerBuilder::build`, and
//! that one build reports every problem at once.

use std::collections::HashMap;
use std::future::Future;

use crate::common::{build_err, data, message, problems};
use artemis_core::FieldError;
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::{
    DiagnosticCode as C, FederationMode, FilteredRequirements, Request, RequirementContext,
    Requirements, Server, ServerBuilder, Value,
};

const LIBRARY: &str = r"
    type Query { book(id: ID!): Book books: [Book!]! }
    type Mutation { addBook(title: String!): Book! }
    interface Node { id: ID! }
    type Book implements Node { id: ID! title: String! cover(size: Int): String }
    union SearchResult = Book
    enum Genre { FICTION }
    input BookInput { title: String! }
    scalar Date
";

fn library() -> ServerBuilder {
    Server::builder()
        .sdl(LIBRARY)
        .query("book", |_| Ok(Value::Null))
        .query("books", |_| Ok(Vec::<Value>::new()))
        .mutation("addBook", |_| Ok(Value::Null))
        .resolver("Book", "cover", |_| Ok(Value::Null))
}

#[test]
fn a_complete_registration_builds() {
    let server = library().build().expect("builds");
    assert!(!server.is_federated());
    assert_eq!(
        data(&server, Request::new("{ books { id } }")),
        r#"{"books":[]}"#
    );
}

#[test]
fn no_sdl() {
    let err = build_err(Server::builder());
    assert_eq!(problems(&err), [(C::NoSchema, None)]);
}

#[test]
fn unreadable_sdl_file() {
    let err = build_err(Server::builder().sdl_path("tests/fixtures/does-not-exist.graphql"));
    assert_eq!(
        problems(&err),
        [(
            C::SdlRead,
            Some("tests/fixtures/does-not-exist.graphql".to_owned())
        )]
    );
}

#[test]
fn sdl_files_and_directories_are_merged() {
    // A directory: schema.graphql, types.graphqls, extensions.gql (README.txt skipped).
    let server = Server::builder()
        .sdl_path("tests/fixtures/library")
        .query("book", |ctx| {
            let id: String = ctx.arg("id")?;
            Ok(Value::object([
                ("id", Value::from(id)),
                ("title", Value::from("Dune")),
                ("pages", Value::Int(412)),
            ]))
        })
        .query("books", |_| Ok(Vec::<Value>::new()))
        .mutation("addBook", |_| Ok(Value::Null))
        .build()
        .expect("builds from a directory");
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ book(id: "1") { title pages } }"#)
        ),
        r#"{"book":{"title":"Dune","pages":412}}"#
    );

    // The same files listed one by one.
    Server::builder()
        .sdl_paths([
            "tests/fixtures/library/schema.graphql",
            "tests/fixtures/library/types.graphqls",
        ])
        .query("book", |_| Ok(Value::Null))
        .query("books", |_| Ok(Value::Null))
        .mutation("addBook", |_| Ok(Value::Null))
        .build()
        .expect("builds from files");
}

#[test]
fn syntax_errors_name_their_source_and_suppress_registration_noise() {
    let err = build_err(
        Server::builder()
            .sdl_named("a.graphql", "type Query { a: Int }")
            .sdl_named("b.graphql", "type Broken {")
            .resolver("Nope", "x", |_| Ok(Value::Null)),
    );
    // Only the syntax error: checking registrations against a partial
    // schema would report spurious unknown types.
    assert!(
        err.diagnostics.iter().all(|d| d.code == C::SdlSyntax),
        "{err}"
    );
    assert_eq!(err.diagnostics[0].coordinate.as_deref(), Some("b.graphql"));
}

#[test]
fn unknown_type_and_field_with_suggestions() {
    let err = build_err(
        library()
            .resolver("Bok", "title", |_| Ok(Value::Null))
            .resolver("Book", "titel", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::UnknownType, Some("Bok.title".to_owned())),
            (C::UnknownField, Some("Book.titel".to_owned())),
        ]
    );
    assert!(message(&err, C::UnknownType).contains("Did you mean \"Book\"?"));
    assert!(message(&err, C::UnknownField).contains("Did you mean \"title\"?"));
}

#[test]
fn resolvers_belong_on_object_types() {
    let err = build_err(
        library()
            .resolver("Node", "id", |_| Ok(Value::Null))
            .resolver("Genre", "x", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::NotAnObjectType, Some("Node.id".to_owned())),
            (C::NotAnObjectType, Some("Genre.x".to_owned())),
        ]
    );
    assert!(
        err.diagnostics[0]
            .message
            .contains("register it on the implementing types: Book"),
        "{err}"
    );
}

#[test]
fn duplicate_resolvers() {
    let err = build_err(
        library()
            .resolver("Book", "title", |_| Ok("a"))
            .resolver("Book", "title", |_| Ok("b"))
            .resolver("Book", "title", |_| Ok("c"))
            .property_field("Book", "cover"),
    );
    // Reported once per field, however many times it is registered.
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateResolver, Some("Book.title".to_owned())),
            (C::DuplicateResolver, Some("Book.cover".to_owned())),
        ]
    );
}

#[test]
fn root_fields_and_fields_with_arguments_require_resolvers() {
    let err = build_err(Server::builder().sdl(LIBRARY));
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.book".to_owned())),
            (C::MissingResolver, Some("Query.books".to_owned())),
            (C::MissingResolver, Some("Mutation.addBook".to_owned())),
            (C::MissingResolver, Some("Book.cover".to_owned())),
        ]
    );
    assert!(err.diagnostics[0].message.contains("root fields"));
    assert!(err.diagnostics[3].message.contains("declares arguments"));
}

#[test]
fn requirements_can_be_relaxed_or_satisfied_by_default_resolvers() {
    Server::builder()
        .sdl(LIBRARY)
        .requirements(Requirements::none())
        .build()
        .expect("no requirements");
    Server::builder()
        .sdl(LIBRARY)
        .property_field("Query", "book")
        .property_field("Query", "books")
        .property_field("Mutation", "addBook")
        .property_field("Book", "cover")
        .build()
        .expect("all declared as property-served");
    let err = build_err(library().property_field("Book", "nope"));
    assert_eq!(
        problems(&err),
        [(C::UnknownField, Some("Book.nope".to_owned()))]
    );
}

#[test]
fn explicit_root_type_names_are_followed() {
    let server = Server::builder()
        .sdl("schema { query: Root } type Root { ping: String! }")
        .query("ping", |_| Ok("pong"))
        .build()
        .expect("query() targets the declared query root");
    assert_eq!(
        data(&server, Request::new("{ ping }")),
        r#"{"ping":"pong"}"#
    );

    let err = build_err(
        Server::builder()
            .sdl("type Query { ping: String! }")
            .query("ping", |_| Ok("pong"))
            .mutation("reset", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [(C::UnknownType, Some("<mutation root>.reset".to_owned()))]
    );
}

#[test]
fn type_resolvers() {
    let err = build_err(
        library()
            .type_resolver("Book", |_, _, _| None)
            .type_resolver("Nodes", |_, _, _| None)
            .type_resolver("SearchResult", |_, _, _| Some("Book".to_owned()))
            .type_resolver("SearchResult", |_, _, _| Some("Book".to_owned())),
    );
    assert_eq!(
        problems(&err),
        [
            (C::NotAnAbstractType, Some("Book".to_owned())),
            (C::UnknownType, Some("Nodes".to_owned())),
            (C::DuplicateTypeResolver, Some("SearchResult".to_owned())),
        ]
    );
}

#[allow(clippy::unnecessary_wraps)] // must match the scalar signature
fn identity(v: &Value) -> Result<Value, artemis_server::Error> {
    Ok(v.clone())
}

#[test]
fn scalars() {
    let err = build_err(
        library()
            .scalar("Date", identity, identity)
            .scalar("Date", identity, identity)
            .scalar("String", identity, identity)
            .scalar("Genre", identity, identity)
            .scalar("Dat", identity, identity),
    );
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateScalar, Some("Date".to_owned())),
            (C::NotACustomScalar, Some("String".to_owned())),
            (C::NotACustomScalar, Some("Genre".to_owned())),
            (C::NotACustomScalar, Some("Dat".to_owned())),
        ]
    );
    assert!(err.diagnostics[1].message.contains("built-in"));
    assert!(
        err.diagnostics[3]
            .message
            .contains("Did you mean \"Date\"?")
    );

    let strict = Requirements {
        scalars: true,
        ..Requirements::default()
    };
    let err = build_err(library().requirements(strict));
    assert_eq!(
        problems(&err),
        [(C::MissingScalar, Some("Date".to_owned()))]
    );
    library()
        .requirements(strict)
        .scalar("Date", identity, identity)
        .build()
        .expect("implemented");
}

#[test]
fn directive_wirings() {
    let sdl = "directive @upper on FIELD_DEFINITION type Query { a: String @upper }";
    let ok = |_: &artemis_server::DirectiveSite<'_>, r| Ok(r);
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .query("a", |_| Ok("x"))
            .directive("upper", ok)
            .directive("upper", ok)
            .directive("uper", ok),
    );
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateDirectiveWiring, Some("@upper".to_owned())),
            (C::UnknownDirective, Some("@uper".to_owned())),
        ]
    );
    assert!(
        err.diagnostics[1]
            .message
            .contains("Did you mean \"upper\"?")
    );

    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .query("a", |_| Ok("x"))
            .directive("upper", |site: &artemis_server::DirectiveSite<'_>, _| {
                Err(format!("@upper cannot wrap {}", site.coordinate()))
            }),
    );
    assert_eq!(
        problems(&err),
        [(
            C::DirectiveWiringFailed,
            Some("@upper on Query.a".to_owned())
        )]
    );

    let arg_sdl =
        "directive @upper on ARGUMENT_DEFINITION type Query { b(x: String @upper): String }";
    let err = build_err(
        Server::builder()
            .sdl(arg_sdl)
            .query("b", |_| Ok("x"))
            .directive("upper", |site: &artemis_server::DirectiveSite<'_>, _| {
                Err(format!("@upper cannot wrap {}", site.coordinate()))
            }),
    );
    assert_eq!(
        problems(&err),
        [(
            C::DirectiveWiringFailed,
            Some("@upper on Query.b(x:)".to_owned())
        )]
    );
}

const SUBGRAPH: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external"])
    type Query { me: User }
    type User @key(fields: "id") { id: ID! name: String friends(first: Int): [User!]! }
    type Review @key(fields: "id", resolvable: false) { id: ID! }
    type Product @key(fields: "upc") { upc: String! price: Int @external }
"#;

#[derive(Clone)]
struct UserLoader;

impl BatchLoader for UserLoader {
    type Key = String;
    type Value = Value;
    type Error = FieldError;
    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, FieldError>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|k| (k.clone(), Value::object([("id", Value::from(k.as_str()))])))
            .collect()))
    }
}

fn subgraph() -> ServerBuilder {
    Server::builder()
        .sdl(SUBGRAPH)
        .query("me", |_| Ok(Value::Null))
        .resolver("User", "friends", |_| Ok(Vec::<Value>::new()))
}

#[test]
fn entity_resolvers() {
    let err = build_err(
        subgraph()
            .entity("User", |_, rep| Ok(rep.into_value()))
            .entity("User", |_, rep| Ok(rep.into_value()))
            .entity("Review", |_, rep| Ok(rep.into_value()))
            .entity("Query", |_, rep| Ok(rep.into_value()))
            .entity_loader::<UserLoader>("Usr", "id"),
    );
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateEntityResolver, Some("User".to_owned())),
            (C::NotAnEntityType, Some("Review".to_owned())),
            (C::NotAnEntityType, Some("Query".to_owned())),
            (C::MissingLoader, Some("Usr".to_owned())),
            (C::NotAnEntityType, Some("Usr".to_owned())),
            (C::MissingEntityResolver, Some("Product".to_owned())),
        ]
    );
    assert!(err.diagnostics[1].message.contains("resolvable: false"));
    assert!(err.diagnostics[2].message.contains("no @key"));
    assert!(
        err.diagnostics[4]
            .message
            .contains("Did you mean \"User\"?")
    );

    let server = subgraph()
        .loader_factory(|| DataLoader::new(UserLoader))
        .entity_loader::<UserLoader>("User", "id")
        .entity_from_representation("Product")
        .build()
        .expect("every resolvable entity has a resolver");
    assert!(server.is_federated());
}

#[test]
fn entity_loader_rejects_non_key_field() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean }
        type Product @key(fields: "sku") @key(fields: "id legacy") @key(fields: "externalId", resolvable: false) {
            sku: ID!
            id: ID!
            legacy: String!
            externalId: ID!
            name: String!
        }
        type User @key(fields: "id") { id: ID! email: String! }
    "#;

    // Non-key field that exists on the type, plus a typo of a key field.
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .query("ok", |_| Ok(true))
            .loader(UserLoader)
            .loader_factory_named("users", || DataLoader::new(UserLoader))
            .entity_loader::<UserLoader>("Product", "name")
            .entity_loader_named::<UserLoader>("User", "users", "di"),
    );
    assert_eq!(
        problems(&err),
        [
            (C::NotAnEntityKey, Some("Product.name".to_owned())),
            (C::NotAnEntityKey, Some("User.di".to_owned())),
        ]
    );
    let product_msg = &err.diagnostics[0].message;
    assert!(
        product_msg.contains("\"Product\"")
            && product_msg.contains("\"name\"")
            && product_msg.contains(r#"@key(fields: "sku")"#)
            && product_msg.contains(r#"@key(fields: "id legacy")"#),
        "{product_msg}"
    );
    let user_msg = &err.diagnostics[1].message;
    assert!(
        user_msg.contains("\"User\"")
            && user_msg.contains("\"di\"")
            && user_msg.contains(r#"@key(fields: "id")"#)
            && user_msg.contains(r#"Did you mean "id"?"#),
        "{user_msg}"
    );

    // A field that only appears in a `resolvable: false` @key is rejected too.
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .query("ok", |_| Ok(true))
            .loader(UserLoader)
            .entity_loader::<UserLoader>("Product", "externalId")
            .entity_from_representation("User"),
    );
    assert_eq!(
        problems(&err),
        [(C::NotAnEntityKey, Some("Product.externalId".to_owned()))]
    );
    let msg = &err.diagnostics[0].message;
    assert!(
        msg.contains("resolvable @key")
            && msg.contains("\"externalId\"")
            && msg.contains(r#"@key(fields: "sku")"#),
        "{msg}"
    );

    // Any top-level field of a resolvable @key is accepted.
    Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .loader(UserLoader)
        .entity_loader::<UserLoader>("Product", "sku")
        .entity_loader::<UserLoader>("User", "id")
        .build()
        .expect("valid key fields build");
}

#[test]
fn external_fields_never_need_resolvers_and_reserved_fields_are_rejected() {
    // `Product.price` is @external; it is not reported even with arguments rules on.
    let err = build_err(
        subgraph()
            .entity_from_representation("User")
            .entity_from_representation("Product")
            .query("_entities", |_| Ok(Value::Null))
            .query("_service", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::ReservedField, Some("Query._entities".to_owned())),
            (C::ReservedField, Some("Query._service".to_owned())),
        ]
    );
}

#[test]
fn entity_resolvers_need_federation() {
    let err = build_err(library().entity_from_representation("Book"));
    assert_eq!(problems(&err), [(C::FederationDisabled, None)]);

    // Forcing federation on a schema without @link makes it a fed v1 subgraph.
    let server = Server::builder()
        .sdl("type Query { a: Int }")
        .federation(FederationMode::Enabled)
        .query("a", |_| Ok(1))
        .build()
        .expect("fed v1 subgraph");
    assert!(server.is_federated());
    assert_eq!(
        crate::common::json(&server, "{ _service { sdl } }"),
        r#"{"data":{"_service":{"sdl":"type Query {\n  a: Int\n}\n"}}}"#
    );

    // ... and disabling it builds a plain schema: no `_service`, no `_entities`.
    let plain = subgraph()
        .sdl(
            "
            scalar _Import
            directive @link(url: String!, import: [_Import]) repeatable on SCHEMA
            directive @key(fields: String!, resolvable: Boolean = true) repeatable on OBJECT
            directive @external on FIELD_DEFINITION
            ",
        )
        .federation(FederationMode::Off)
        .build()
        .expect("plain schema");
    assert!(!plain.is_federated());
    assert!(
        plain
            .schema()
            .query_type()
            .fields
            .get("_entities")
            .is_none()
    );
}

#[test]
fn duplicate_loaders_app_data_and_error_mappers() {
    #[derive(Debug)]
    struct MyError;
    impl std::fmt::Display for MyError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("my error")
        }
    }
    impl std::error::Error for MyError {}

    let err = build_err(
        library()
            .loader_factory(|| DataLoader::new(UserLoader))
            .loader(UserLoader)
            .loader_factory_named("a", || DataLoader::new(UserLoader))
            .loader_factory_named("a", || DataLoader::new(UserLoader))
            .app_data(1_u8)
            .app_data(2_u8)
            .map_error(|_: &MyError| FieldError::new("x"))
            .map_error(|_: &MyError| FieldError::new("y")),
    );
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateLoader, None),
            (C::DuplicateLoader, None),
            (C::DuplicateAppData, None),
            (C::DuplicateErrorMapper, None),
        ]
    );
    assert!(err.diagnostics[0].message.contains("UserLoader"));
    assert!(err.diagnostics[1].message.contains("\"a\""));
}

#[test]
fn every_problem_is_reported_in_one_build() {
    let err = build_err(
        Server::builder()
            // An SDL validation error (unknown return type) ...
            .sdl("type Query { a: Missing b(x: Int): Int c: Int }")
            .sdl("directive @d on FIELD_DEFINITION")
            // ... alongside registration errors of every kind.
            .resolver("Query", "zzz", |_| Ok(1))
            .resolver("Query", "c", |_| Ok(1))
            .resolver("Query", "c", |_| Ok(2))
            .scalar("Int", identity, identity)
            .directive("nope", |_: &artemis_server::DirectiveSite<'_>, r| Ok(r))
            .app_data(1_u8)
            .app_data(1_u8),
    );
    let codes: Vec<_> = err.diagnostics.iter().map(|d| d.code).collect();
    for code in [
        C::UnknownField,
        C::DuplicateResolver,
        C::MissingResolver,
        C::NotACustomScalar,
        C::DuplicateAppData,
        C::InvalidSchema,
        C::UnknownDirective,
    ] {
        assert!(codes.contains(&code), "missing {code} in:\n{err}");
    }
    // `Query.a` and `Query.b` both lack resolvers.
    assert_eq!(
        err.diagnostics_with_code(C::MissingResolver).count(),
        2,
        "{err}"
    );
    let text = err.to_string();
    assert!(
        text.starts_with(&format!(
            "server build failed with {} problems:",
            codes.len()
        )),
        "{text}"
    );
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "artemis-server-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn sdl_path_reads_nested_directories_in_deterministic_order() {
    let dir = TempDir::new("sdl-nested");
    let nested = dir.path().join("domain").join("catalog");
    std::fs::create_dir_all(&nested).expect("create nested dirs");
    std::fs::write(dir.path().join("root.graphql"), "type Query { book: Book }")
        .expect("write root.graphql");
    std::fs::write(
        nested.join("book.graphqls"),
        "type Book { id: ID! title: String! }",
    )
    .expect("write book.graphqls");
    std::fs::write(nested.join("ext.gql"), "extend type Book { pages: Int! }")
        .expect("write ext.gql");
    std::fs::write(nested.join("README.md"), "not graphql").expect("write non-sdl");

    let server = Server::builder()
        .sdl_path(dir.path())
        .query("book", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("title", Value::from("Dune")),
                ("pages", Value::Int(412)),
            ]))
        })
        .build()
        .expect("builds from nested directories");

    assert_eq!(
        data(&server, Request::new("{ book { id title pages } }")),
        r#"{"book":{"id":"1","title":"Dune","pages":412}}"#
    );
}

#[cfg(unix)]
#[test]
fn sdl_path_follows_symlinked_files_and_guards_directory_cycles() {
    use std::os::unix::fs::symlink;

    let external = TempDir::new("sdl-symlink-target");
    let target_file = external.path().join("shared_types.txt");
    std::fs::write(&target_file, "type Author { name: String! }").expect("write target");

    let root = TempDir::new("sdl-symlink-root");
    let sub_a = root.path().join("a");
    let sub_b = root.path().join("b");
    std::fs::create_dir_all(&sub_a).expect("create sub_a");
    std::fs::create_dir_all(&sub_b).expect("create sub_b");

    std::fs::write(
        root.path().join("query.graphql"),
        "type Query { author: Author! }",
    )
    .expect("write query.graphql");
    // Symlinked `.graphql` file inside a nested directory pointing outside `root`.
    symlink(&target_file, sub_a.join("author.graphql")).expect("symlink graphql file");
    // Self-referential and mutual directory symlink cycles must not loop or duplicate SDL.
    symlink(root.path(), root.path().join("loop_to_root")).expect("symlink self cycle");
    symlink(&sub_b, sub_a.join("to_b")).expect("symlink a->b");
    symlink(&sub_a, sub_b.join("to_a")).expect("symlink b->a");

    let server = Server::builder()
        .sdl_path(root.path())
        .query("author", |_| {
            Ok(Value::object([("name", Value::from("Ursula"))]))
        })
        .build()
        .expect("builds cleanly across symlinked file and directory cycles");

    assert_eq!(
        data(&server, Request::new("{ author { name } }")),
        r#"{"author":{"name":"Ursula"}}"#
    );

    // A broken `.graphql` symlink inside a directory reports `DiagnosticCode::SdlRead`.
    let broken_dir = TempDir::new("sdl-broken-symlink");
    std::fs::write(
        broken_dir.path().join("ok.graphql"),
        "type Query { ok: Boolean! }",
    )
    .expect("write ok.graphql");
    let broken_link = broken_dir.path().join("broken.graphql");
    symlink(
        broken_dir.path().join("does-not-exist.graphql"),
        &broken_link,
    )
    .expect("create broken symlink");

    let err = build_err(
        Server::builder()
            .sdl_path(broken_dir.path())
            .query("ok", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [(C::SdlRead, Some(broken_link.display().to_string()))]
    );
}

#[cfg(unix)]
#[test]
fn sdl_path_reads_shared_symlink_targets_once_and_ignores_non_sdl_links() {
    use std::os::unix::fs::symlink;

    let shared = TempDir::new("sdl-shared-target");
    std::fs::write(
        shared.path().join("author.graphql"),
        "type Author { name: String! }",
    )
    .expect("write shared author.graphql");

    let root = TempDir::new("sdl-shared-root");
    std::fs::write(
        root.path().join("query.graphql"),
        "type Query { author: Author! }",
    )
    .expect("write query.graphql");
    let notes = root.path().join("notes.txt");
    std::fs::write(&notes, "type Junk { not: Sdl }").expect("write notes.txt");

    // One non-cyclic directory reachable through two sibling links: reading it
    // twice would define `Author` twice.
    symlink(shared.path(), root.path().join("a_shared")).expect("symlink a_shared");
    symlink(shared.path(), root.path().join("b_shared")).expect("symlink b_shared");
    // A file linked next to its own target: `query.graphql` must load once.
    symlink(
        root.path().join("query.graphql"),
        root.path().join("z_query_alias.graphql"),
    )
    .expect("symlink query alias");
    // Non-SDL links are ignored, live or broken; so is a broken directory link.
    symlink(&notes, root.path().join("notes_link.txt")).expect("symlink notes");
    symlink(
        root.path().join("missing.txt"),
        root.path().join("broken_notes.txt"),
    )
    .expect("symlink broken notes");
    symlink(
        root.path().join("missing_dir"),
        root.path().join("broken_dir"),
    )
    .expect("symlink broken dir");

    let server = Server::builder()
        .sdl_path(root.path())
        .query("author", |_| {
            Ok(Value::object([("name", Value::from("Octavia"))]))
        })
        .build()
        .expect("shared symlink targets load once and non-SDL links are ignored");

    assert_eq!(
        data(&server, Request::new("{ author { name } }")),
        r#"{"author":{"name":"Octavia"}}"#
    );
}

#[cfg(unix)]
#[test]
fn sdl_path_root_symlink_to_directory_and_missing_root() {
    use std::os::unix::fs::symlink;

    let target = TempDir::new("sdl-root-link-target");
    std::fs::write(
        target.path().join("q.graphql"),
        "type Query { ok: Boolean! }",
    )
    .expect("write q.graphql");
    let holder = TempDir::new("sdl-root-link-holder");
    let link = holder.path().join("schema");
    symlink(target.path(), &link).expect("symlink root dir");

    let server = Server::builder()
        .sdl_path(&link)
        .query("ok", |_| Ok(true))
        .build()
        .expect("a symlinked root directory is walked");
    assert_eq!(data(&server, Request::new("{ ok }")), r#"{"ok":true}"#);

    let missing = holder.path().join("does-not-exist");
    let err = build_err(
        Server::builder()
            .sdl_path(&missing)
            .sdl("type Query { ok: Boolean! }")
            .query("ok", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [(C::SdlRead, Some(missing.display().to_string()))]
    );
}

#[test]
fn server_schema_validation_options_allow_implementer_deprecation() {
    use artemis_server::SchemaValidationOptions;

    let opts = SchemaValidationOptions::new().allow_implementer_deprecation(true);

    // Plain server: rejected by default, accepted when opted in.
    let plain_sdl = "interface I { f: Int } type Query implements I { f: Int @deprecated }";
    let err = build_err(Server::builder().sdl(plain_sdl).query("f", |_| Ok(1)));
    assert_eq!(problems(&err), [(C::InvalidSchema, None)]);
    assert!(
        message(&err, C::InvalidSchema).contains("cannot be deprecated because interface field"),
        "{err}"
    );

    let plain = Server::builder()
        .sdl(plain_sdl)
        .schema_validation_options(opts)
        .query("f", |_| Ok(7))
        .build()
        .expect("plain server should allow implementer deprecation when opted in");
    assert_eq!(data(&plain, Request::new("{ f }")), r#"{"f":7}"#);

    // Federated server: rejected by default, accepted when opted in.
    let fed_sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        interface Node { id: ID! label: String }
        interface LabeledNode implements Node { id: ID! label: String @deprecated }
        type Widget implements Node & LabeledNode @key(fields: "id") {
            id: ID!
            label: String @deprecated
        }
        type Query { widget: Widget }
    "#;
    let err = build_err(
        Server::builder()
            .sdl(fed_sdl)
            .query("widget", |_| Ok(Value::Null))
            .entity_from_representation("Widget"),
    );
    assert_eq!(problems(&err)[0].0, C::InvalidSchema);
    assert!(
        err.to_string()
            .contains("cannot be deprecated because interface field"),
        "{err}"
    );

    let fed = Server::builder()
        .sdl(fed_sdl)
        .schema_validation_options(opts)
        .query("widget", |_| Ok(Value::Null))
        .entity_from_representation("Widget")
        .build()
        .expect("federated server should allow implementer deprecation when opted in");
    assert!(fed.is_federated());

    // Incompatible return types remain rejected.
    let bad_err = build_err(
        Server::builder()
            .sdl("interface I { f: Int } type Query implements I { f: String @deprecated }")
            .schema_validation_options(opts)
            .query("f", |_| Ok("x")),
    );
    assert_eq!(problems(&bad_err), [(C::InvalidSchema, None)]);
    assert!(
        message(&bad_err, C::InvalidSchema)
            .contains("expects type \"Int\" but \"Query.f\" is type \"String\""),
        "{bad_err}"
    );

    let bad_fed_sdl = fed_sdl.replace(
        "implements Node { id: ID! label: String @deprecated }",
        "implements Node { id: ID! label: Int @deprecated }",
    );
    let bad_fed_err = build_err(
        Server::builder()
            .sdl(bad_fed_sdl)
            .schema_validation_options(opts)
            .query("widget", |_| Ok(Value::Null))
            .entity_from_representation("Widget"),
    );
    assert!(
        bad_fed_err
            .to_string()
            .contains("expects type \"String\" but \"LabeledNode.label\" is type \"Int\""),
        "{bad_fed_err}"
    );
}

#[test]
fn filtered_requirements_ignore_tags_types_and_predicates() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", { name: "@tag", as: "@myTag" }])
        directive @internal on FIELD_DEFINITION | OBJECT
        type Query {
            publicField: String!
            adminField: String! @myTag(name: "internal")
            customIgnored: String! @internal
            unownedWithArg(x: Int!): String!
        }
        type Mutation {
            updateThing(id: ID!): Boolean!
        }
        type StorefrontItem @key(fields: "id") {
            id: ID!
            title: String!
        }
        type AdminItem @key(fields: "id") @myTag(name: "internal") {
            id: ID!
        }
        type PredicateItem @key(fields: "id") @internal {
            id: ID!
        }
    "#;

    let req = Requirements::default()
        .ignore_tag("internal")
        .ignore_type("Mutation")
        .ignore_field_when(|_obj, field| field.has_directive("internal"))
        .ignore_entity_when(|obj| obj.has_directive("internal"));

    // All unowned fields and entities are skipped while owned storefront ones are wired.
    let server = Server::builder()
        .sdl(sdl)
        .requirements(req.clone())
        .query("publicField", |_| Ok("ok"))
        .query("unownedWithArg", |_| Ok("wired"))
        .entity_from_representation("StorefrontItem")
        .build()
        .expect("filtered requirements should accept unwired ignored items");
    assert_eq!(
        data(&server, Request::new("{ publicField }")),
        r#"{"publicField":"ok"}"#
    );

    // Missing owned Query field or owned entity is still rejected.
    let err = build_err(Server::builder().sdl(sdl).requirements(req));
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.publicField".to_owned())),
            (C::MissingResolver, Some("Query.unownedWithArg".to_owned())),
            (C::MissingEntityResolver, Some("StorefrontItem".to_owned()),),
        ]
    );
}

#[test]
fn filtered_requirements_supports_copy_base_and_scalar_filters() {
    let base: Requirements = Requirements {
        scalars: true,
        ..Requirements::default()
    };
    // `Requirements` stays `Copy` and reusable.
    let copied = base;
    assert_eq!(base, copied);

    let sdl = r#"
        directive @tag(name: String!) repeatable on FIELD_DEFINITION | SCALAR | OBJECT
        scalar InternalJson @tag(name: "internal")
        scalar IgnoredScalar
        scalar OwnedScalar
        type Query {
            a: InternalJson
            b: IgnoredScalar
            c: OwnedScalar
        }
    "#;
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(base.ignore_tag("internal").ignore_type("IgnoredScalar"))
            .query("a", |_| Ok(Value::Null))
            .query("b", |_| Ok(Value::Null))
            .query("c", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [(C::MissingScalar, Some("OwnedScalar".to_owned()))]
    );
}

const MULTI_ENTITY_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { ping: Boolean }
    type BlockA @key(fields: "id") { id: ID! source: String! }
    type BlockB @key(fields: "id") { id: ID! source: String! }
    type OverrideBlock @key(fields: "id") { id: ID! source: String! }
"#;

#[test]
fn server_default_entity_resolver_and_override() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);
    let shared_multi = artemis_federation::AsyncBatchEntityResolver(
        move |ctx: artemis_federation::EntityContext<'_>,
              reps: Vec<artemis_server::Representation>| {
            calls_ref.fetch_add(1, Ordering::Relaxed);
            let source = format!("default:{}", ctx.type_name);
            let out = reps
                .into_iter()
                .map(|rep| {
                    let mut fields = rep.into_fields();
                    fields.insert("source".to_owned(), Value::from(source.as_str()));
                    Ok(artemis_core::ResolvedValue::new(Value::Object(fields)))
                })
                .collect();
            std::future::ready(Ok(out))
        },
    );

    let server = Server::builder()
        .sdl(MULTI_ENTITY_SDL)
        .query("ping", |_| Ok(true))
        .default_entity_resolver(shared_multi)
        .entity("OverrideBlock", |_ctx, rep| {
            let mut fields = rep.into_fields();
            fields.insert("source".to_owned(), Value::from("explicit"));
            Ok(Value::Object(fields))
        })
        .build()
        .expect("default entity resolver satisfies Requirements");

    let query = r#"{
        _entities(representations: [
            { __typename: "BlockA", id: "1" },
            { __typename: "OverrideBlock", id: "2" },
            { __typename: "BlockB", id: "3" }
        ]) {
            __typename
            ... on BlockA { id source }
            ... on BlockB { id source }
            ... on OverrideBlock { id source }
        }
    }"#;
    assert_eq!(
        data(&server, Request::new(query)),
        r#"{"_entities":[{"__typename":"BlockA","id":"1","source":"default:BlockA"},{"__typename":"OverrideBlock","id":"2","source":"explicit"},{"__typename":"BlockB","id":"3","source":"default:BlockB"}]}"#
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn server_entity_resolver_for_types_and_diagnostics() {
    use std::sync::Arc;

    let shared = Arc::new(artemis_federation::SyncEntityResolver(
        |ctx: artemis_federation::EntityContext<'_>, rep: artemis_server::Representation| {
            let mut fields = rep.into_fields();
            fields.insert(
                "source".to_owned(),
                Value::from(format!("multi:{}", ctx.type_name)),
            );
            Ok(Value::Object(fields))
        },
    ));
    let err = build_err(
        Server::builder()
            .sdl(MULTI_ENTITY_SDL)
            .query("ping", |_| Ok(true))
            .entity_resolver_for_types(["BlockA", "BlockB"], Arc::clone(&shared)),
    );
    assert_eq!(
        problems(&err),
        [(C::MissingEntityResolver, Some("OverrideBlock".to_owned()))]
    );

    let multi_server = Server::builder()
        .sdl(MULTI_ENTITY_SDL)
        .query("ping", |_| Ok(true))
        .entity_resolver_for_types(["BlockA", "BlockB"], shared)
        .entity_from_representation("OverrideBlock")
        .build()
        .expect("multi-type registration builds cleanly");
    assert_eq!(
        data(
            &multi_server,
            Request::new(
                r#"{ _entities(representations: [{ __typename: "BlockA", id: "1" }, { __typename: "BlockB", id: "2" }]) { ... on BlockA { source } ... on BlockB { source } } }"#
            )
        ),
        r#"{"_entities":[{"source":"multi:BlockA"},{"source":"multi:BlockB"}]}"#
    );

    let dup_err = build_err(
        Server::builder()
            .sdl(MULTI_ENTITY_SDL)
            .query("ping", |_| Ok(true))
            .entity_from_representation("BlockA")
            .entity_resolver_for_types(
                ["BlockA", "BlockB"],
                artemis_federation::RepresentationEntityResolver,
            )
            .default_entity_resolver(artemis_federation::RepresentationEntityResolver)
            .default_entity_resolver(artemis_federation::RepresentationEntityResolver),
    );
    assert_eq!(
        problems(&dup_err),
        [
            (C::DuplicateEntityResolver, Some("BlockA".to_owned())),
            (C::DuplicateEntityResolver, None),
        ]
    );

    let off_err = build_err(
        Server::builder()
            .sdl("type Query { ping: Boolean }")
            .query("ping", |_| Ok(true))
            .default_entity_resolver(artemis_federation::RepresentationEntityResolver),
    );
    assert_eq!(problems(&off_err), [(C::FederationDisabled, None)]);
}

/// The problems reported for `sdl` when a filter that matches nothing is
/// configured, asserted equal to the ones reported without any filter.
fn assert_noop_filter_parity(sdl: &str, req: Requirements) -> Vec<(C, Option<String>)> {
    let unfiltered = problems(&build_err(Server::builder().sdl(sdl).requirements(req)));
    for (what, filtered) in [
        ("type", req.ignore_type("NoSuchType")),
        ("tag", req.ignore_tag("no-such-tag")),
        ("field predicate", req.ignore_field_when(|_, _| false)),
        ("entity predicate", req.ignore_entity_when(|_| false)),
        (
            "schema field predicate",
            req.ignore_field_with_schema(|_, _, _| false),
        ),
        (
            "schema entity predicate",
            req.ignore_entity_with_schema(|_, _| false),
        ),
    ] {
        let got = problems(&build_err(
            Server::builder().sdl(sdl).requirements(filtered),
        ));
        assert_eq!(got, unfiltered, "{what} filter");
    }
    unfiltered
}

#[test]
fn filtered_requirements_that_match_nothing_report_what_unfiltered_ones_do() {
    let strict = Requirements {
        scalars: true,
        ..Requirements::default()
    };

    // Renamed federation and link namespaces: the scalars the federation
    // transform adds (`fed__FieldSet`, ...) are not the user's to implement.
    let problems = assert_noop_filter_parity(
        r#"
        extend schema
          @link(url: "https://specs.apollo.dev/link/v1.0")
          @link(url: "https://specs.apollo.dev/federation/v2.7", as: "fed",
                import: ["@key", { name: "FieldSet", as: "Keys" }])
        scalar Date
        type Query { today: Date }
        type Subscription { ticks: Int }
        type A @key(fields: "id") { id: ID! n(x: Int): Int ext(x: Int): Int @fed__external }
        "#,
        strict,
    );
    assert_eq!(
        problems,
        [
            (C::MissingResolver, Some("Query.today".to_owned())),
            (
                C::MissingSubscribeResolver,
                Some("Subscription.ticks".to_owned())
            ),
            (C::MissingResolver, Some("A.n".to_owned())),
            (C::MissingScalar, Some("Date".to_owned())),
            (C::MissingEntityResolver, Some("A".to_owned())),
        ]
    );

    // `@external` on an object type.
    assert_noop_filter_parity(
        r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external"])
        type Query { a: A }
        type A @key(fields: "id") { id: ID! }
        type P @external { n(x: Int): Int }
        "#,
        strict,
    );

    // Not a subgraph.
    assert_noop_filter_parity(
        "scalar Date scalar Unused type Query { a(d: Date): Int } type Mutation { m: Int }",
        strict,
    );
}

#[test]
fn ignore_type_still_reports_missing_resolvers_when_the_schema_is_invalid() {
    let sdl = "type Query { a: Nope b: Int } type Mutation { m: Int }";
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(Requirements::default().ignore_type("Mutation"))
            .query("a", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.b".to_owned())),
            (C::InvalidSchema, None),
        ]
    );
}

#[test]
fn entity_resolver_for_no_types_registers_nothing() {
    let none: [&str; 0] = [];
    Server::builder()
        .sdl("type Query { ping: Boolean }")
        .query("ping", |_| Ok(true))
        .entity_resolver_for_types(none, artemis_federation::RepresentationEntityResolver)
        .build()
        .expect("no entity type was registered");
}

#[test]
fn ignore_tag_covers_types_fields_and_the_namespaced_directive() {
    // `@tag` is not imported, so it is spelled `@federation__tag`. A tag on an
    // object covers its fields, one added by an extension counts, and another
    // tag name does not.
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            hidden: Int @federation__tag(name: "internal")
            shown: Int @federation__tag(name: "public")
        }
        type Subscription {
            hidden: Int @federation__tag(name: "internal")
            shown: Int
        }
        type Admin { n(x: Int): Int }
        extend type Admin @federation__tag(name: "internal")
        interface Node @key(fields: "id") @federation__tag(name: "internal") { id: ID! }
        type Item implements Node @key(fields: "id") { id: ID! }
    "#;
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(Requirements::default().ignore_tag("internal")),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.shown".to_owned())),
            (
                C::MissingSubscribeResolver,
                Some("Subscription.shown".to_owned())
            ),
            (C::MissingEntityResolver, Some("Item".to_owned())),
        ]
    );
}

#[test]
fn entity_resolver_for_types_rejects_unknown_and_repeated_types() {
    let err = build_err(
        Server::builder()
            .sdl(MULTI_ENTITY_SDL)
            .query("ping", |_| Ok(true))
            .entity_resolver_for_types(
                ["BlockA", "BlockA", "Nope", "Query"],
                artemis_federation::RepresentationEntityResolver,
            )
            // A default does not excuse a registration that matches nothing.
            .default_entity_resolver(artemis_federation::RepresentationEntityResolver),
    );
    assert_eq!(
        problems(&err),
        [
            (C::DuplicateEntityResolver, Some("BlockA".to_owned())),
            (C::NotAnEntityType, Some("Nope".to_owned())),
            (C::NotAnEntityType, Some("Query".to_owned())),
        ]
    );
}

const DEFAULT_TYPE_RESOLVER_SDL: &str = r"
    type Query {
        node: Node
        overridden: OverriddenNode
        results: [SearchResult!]!
    }
    interface Node { id: ID! }
    interface OverriddenNode { id: ID! }
    union SearchResult = Book | Author
    type Book implements Node & OverriddenNode { id: ID! title: String! }
    type Author implements Node & OverriddenNode { id: ID! name: String! }
";

const DEFAULT_TYPE_RESOLVER_QUERY: &str = r"{
    node { __typename id ... on Book { title } }
    overridden { __typename id ... on Author { name } }
    results {
        __typename
        ... on Book { title }
        ... on Author { name }
    }
}";

#[test]
fn server_default_type_resolver_closure_and_override() {
    let server = Server::builder()
        .sdl(DEFAULT_TYPE_RESOLVER_SDL)
        .query("node", |_| {
            Ok(Value::object([
                ("kind", Value::from("Book")),
                ("id", Value::from("b1")),
                ("title", Value::from("Dune")),
            ]))
        })
        .query("overridden", |_| {
            Ok(Value::object([
                ("kind", Value::from("Book")),
                ("override_kind", Value::from("Author")),
                ("id", Value::from("a1")),
                ("name", Value::from("Frank")),
            ]))
        })
        .query("results", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("kind", Value::from("Book")),
                    ("id", Value::from("b2")),
                    ("title", Value::from("Foundation")),
                ]),
                // No `kind` -> default returns None -> built-in `__typename` fallback
                Value::object([
                    ("__typename", Value::from("Author")),
                    ("id", Value::from("a2")),
                    ("name", Value::from("Isaac")),
                ]),
            ]))
        })
        .type_resolver("OverriddenNode", |val, _, _| {
            val.as_object()
                .and_then(|o| o.get("override_kind"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .default_type_resolver(|val, _, _| {
            val.as_object()
                .and_then(|o| o.get("kind"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .build()
        .expect("default_type_resolver builds cleanly");

    assert_eq!(
        data(&server, Request::new(DEFAULT_TYPE_RESOLVER_QUERY)),
        r#"{"node":{"__typename":"Book","id":"b1","title":"Dune"},"overridden":{"__typename":"Author","id":"a1","name":"Frank"},"results":[{"__typename":"Book","title":"Foundation"},{"__typename":"Author","name":"Isaac"}]}"#
    );
}

#[test]
fn server_default_type_resolver_impl_and_duplicates() {
    use std::borrow::Cow;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BorrowingDefaultTypeResolver {
        cow_calls: AtomicUsize,
    }

    impl artemis_server::TypeResolver for BorrowingDefaultTypeResolver {
        fn resolve_type(
            &self,
            _value: &Value,
            _abstract_type: &str,
            _data: &artemis_server::RequestData,
        ) -> Option<String> {
            panic!("expected resolve_type_cow fast path");
        }

        fn resolve_type_cow<'v>(
            &self,
            value: &'v Value,
            _abstract_type: &str,
            _data: &artemis_server::RequestData,
        ) -> Option<Cow<'v, str>> {
            self.cow_calls.fetch_add(1, Ordering::SeqCst);
            value
                .as_object()
                .and_then(|o| o.get("kind"))
                .and_then(Value::as_str)
                .map(Cow::Borrowed)
        }
    }

    let resolver = Arc::new(BorrowingDefaultTypeResolver {
        cow_calls: AtomicUsize::new(0),
    });
    let server = Server::builder()
        .sdl(DEFAULT_TYPE_RESOLVER_SDL)
        .query("node", |_| {
            Ok(Value::object([
                ("kind", Value::from("Book")),
                ("id", Value::from("b1")),
                ("title", Value::from("Dune")),
            ]))
        })
        .query("overridden", |_| {
            Ok(Value::object([
                ("kind", Value::from("Author")),
                ("id", Value::from("a1")),
                ("name", Value::from("Frank")),
            ]))
        })
        .query("results", |_| {
            Ok(Value::List(vec![Value::object([
                ("kind", Value::from("Book")),
                ("id", Value::from("b2")),
                ("title", Value::from("Foundation")),
            ])]))
        })
        .default_type_resolver_impl(Arc::clone(&resolver))
        .build()
        .expect("default_type_resolver_impl builds cleanly");

    assert_eq!(
        data(&server, Request::new(DEFAULT_TYPE_RESOLVER_QUERY)),
        r#"{"node":{"__typename":"Book","id":"b1","title":"Dune"},"overridden":{"__typename":"Author","id":"a1","name":"Frank"},"results":[{"__typename":"Book","title":"Foundation"}]}"#
    );
    assert_eq!(resolver.cow_calls.load(Ordering::SeqCst), 3);

    // Duplicate default type resolver emits `DuplicateTypeResolver` with `coordinate: None`,
    // matching `default_entity_resolver` policy.
    let dup_err = build_err(
        library()
            .type_resolver("SearchResult", |_, _, _| Some("Book".to_owned()))
            .type_resolver("SearchResult", |_, _, _| Some("Book".to_owned()))
            .default_type_resolver(|_, _, _| Some("Book".to_owned()))
            .default_type_resolver_impl(artemis_server::FnTypeResolver(
                |_: &Value, _: &str, _: &artemis_server::RequestData| Some("Author".to_owned()),
            )),
    );
    assert_eq!(
        problems(&dup_err),
        [
            (C::DuplicateTypeResolver, Some("SearchResult".to_owned())),
            (C::DuplicateTypeResolver, None),
        ]
    );
}

#[test]
fn ignore_tag_scopes_extend_type_directives_to_extension_fields() {
    // Concrete reproduction: `extend type Query @tag(name: "internal") { ... }`
    // must only ignore fields in that extension, not base `Query` fields or
    // fields from sibling untagged `extend type Query` blocks.
    let sdl = r#"
        directive @tag(name: String!) repeatable on OBJECT | FIELD_DEFINITION

        type Query {
            publicField: String
        }

        extend type Query {
            publicSearch(q: String!): [String!]!
        }

        extend type Query @tag(name: "internal") {
            adminField: String
        }
    "#;

    let req = Requirements::default().ignore_tag("internal");

    // Unwired: public fields still fail build; adminField is ignored.
    let err = build_err(Server::builder().sdl(sdl).requirements(req.clone()));
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.publicField".to_owned())),
            (C::MissingResolver, Some("Query.publicSearch".to_owned())),
        ]
    );

    // Wiring only the public fields passes build while adminField stays ignored.
    let server = Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("publicField", |_| Ok("home"))
        .query("publicSearch", |_| Ok(vec!["hit"]))
        .build()
        .expect("wiring public fields satisfies ignore_tag(\"internal\")");
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ publicField publicSearch(q: "x") }"#)
        ),
        r#"{"publicField":"home","publicSearch":["hit"]}"#
    );

    // SDL printing must not duplicate `@tag` onto `adminField`.
    let printed = server.schema().to_sdl();
    assert!(
        !printed.contains("adminField: String @tag"),
        "sdl_print must not duplicate extension @tag onto fields:\n{printed}"
    );
}

#[test]
fn ignore_tag_scopes_orphan_federation_extend_type_query_in_either_order() {
    // Federation v2 SDL with ONLY `extend type Query` blocks (no base `type Query`).
    // Both orderings (untagged first, and tagged first) must ignore only `adminB`
    // and still require `publicA`, while leaving `_service { sdl }` untouched.
    let untagged_first = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@tag"])

        extend type Query {
            publicA: String
        }

        extend type Query @tag(name: "internal") {
            adminB: String
        }
    "#;
    let tagged_first = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@tag"])

        extend type Query @tag(name: "internal") {
            adminB: String
        }

        extend type Query {
            publicA: String
        }
    "#;

    let req = Requirements::default().ignore_tag("internal");
    for (label, sdl) in [
        ("untagged_first", untagged_first),
        ("tagged_first", tagged_first),
    ] {
        let err = build_err(Server::builder().sdl(sdl).requirements(req.clone()));
        assert_eq!(
            problems(&err),
            [(C::MissingResolver, Some("Query.publicA".to_owned()))],
            "{label}: Query.publicA must still require a resolver"
        );

        let server = Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .query("publicA", |_| Ok("ok"))
            .build()
            .unwrap_or_else(|e| panic!("{label}: build failed: {e}"));

        // `_service { sdl }` must preserve the original user SDL without
        // duplicating `@tag` onto individual fields.
        let service_sdl = data(&server, Request::new("{ _service { sdl } }"));
        assert!(
            !service_sdl.contains("adminB: String @tag"),
            "{label}: _service sdl must not duplicate @tag on field: {service_sdl}"
        );
        assert!(
            service_sdl.contains(r#"extend type Query @tag(name: \"internal\")"#),
            "{label}: _service sdl should keep original extension: {service_sdl}"
        );
        let printed = server.schema().to_sdl();
        assert!(
            !printed.contains("adminB: String @tag"),
            "{label}: to_sdl must not duplicate @tag on field:\n{printed}"
        );
    }
}

#[test]
fn ignore_tag_on_base_type_covers_extensions_and_shared_objects_stay_scoped() {
    let sdl = r#"
        directive @tag(name: String!) repeatable on OBJECT | FIELD_DEFINITION

        type Query {
            internalObj: InternalObj
            product: Product
        }

        type Subscription {
            publicEvents: String
        }
        extend type Subscription @tag(name: "internal") {
            adminEvents: String
        }

        type InternalObj @tag(name: "internal") {
            a(x: Int): String
        }
        extend type InternalObj {
            b(x: Int): String
        }

        type Product {
            publicArg(x: Int): String
        }
        extend type Product @tag(name: "internal") {
            adminArg(x: Int): String
        }
    "#;

    let req = Requirements::default().ignore_tag("internal");
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .query("internalObj", |_| Ok(Value::Null))
            .query("product", |_| Ok(Value::Null)),
    );
    assert_eq!(
        problems(&err),
        [
            (
                C::MissingSubscribeResolver,
                Some("Subscription.publicEvents".to_owned()),
            ),
            (C::MissingResolver, Some("Product.publicArg".to_owned())),
        ]
    );

    // Wiring only the non-ignored fields succeeds.
    Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("internalObj", |_| Ok(Value::Null))
        .query("product", |_| Ok(Value::Null))
        .subscription("publicEvents", |_| {
            Ok(artemis_server::stream::iter(std::iter::empty::<String>()))
        })
        .resolver("Product", "publicArg", |_| Ok("ok"))
        .build()
        .expect("InternalObj.a, InternalObj.b, Product.adminArg, and Subscription.adminEvents are ignored");
}

#[test]
fn ignore_tag_recognizes_aliased_federation_tag_on_extend_type() {
    let sdl = r#"
        extend schema @link(
            url: "https://specs.apollo.dev/federation/v2.8",
            import: [{ name: "@tag", as: "@fedTag" }]
        )

        extend type Query @fedTag(name: "internal") {
            adminField: String
        }

        extend type Query {
            publicField: String
        }
    "#;

    let req = Requirements::default().ignore_tag("internal");
    let err = build_err(Server::builder().sdl(sdl).requirements(req.clone()));
    assert_eq!(
        problems(&err),
        [(C::MissingResolver, Some("Query.publicField".to_owned()))]
    );

    let server = Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("publicField", |_| Ok("public"))
        .build()
        .expect("aliased @fedTag on extend type Query ignores only adminField");
    assert_eq!(
        data(&server, Request::new("{ publicField }")),
        r#"{"publicField":"public"}"#
    );
}

#[test]
fn ignore_tag_entity_scoping_with_extensions_and_keys() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@tag"])

        type Query {
            ping: Boolean
        }

        # Base entity extended by an internal field-bearing extension: entity
        # still requires a resolver while the extension's field is ignored.
        type Product @key(fields: "id") {
            id: ID!
            publicArg(x: Int): String
        }
        extend type Product @tag(name: "internal") {
            adminArg(x: Int): String
        }

        # Orphan entity whose only resolvable @key is on a tagged extension:
        # both the entity resolver and its extension field are ignored.
        extend type SecretEntity @key(fields: "id") @tag(name: "internal") {
            id: ID!
            secretArg(x: Int): String
        }

        # Orphan entity with a public @key extension and a sibling tagged
        # extension: entity still requires a resolver; tagged field is ignored.
        extend type SharedEntity @key(fields: "id") {
            id: ID!
        }
        extend type SharedEntity @tag(name: "internal") {
            internalArg(x: Int): String
        }

        # Dual-key entity with one untagged resolvable @key and one tagged @key:
        # still requires an entity resolver because an untagged resolvable @key remains.
        type DualKey @key(fields: "id") {
            id: ID!
        }
        extend type DualKey @key(fields: "sku") @tag(name: "internal") {
            sku: ID!
        }

        # Entity whose base @key is resolvable: false and whose only resolvable
        # @key lives on a tagged extension: ignored as an entity.
        type OnlyTaggedResolvable @key(fields: "id", resolvable: false) {
            id: ID!
        }
        extend type OnlyTaggedResolvable @key(fields: "sku") @tag(name: "internal") {
            sku: ID!
        }
    "#;

    let req = Requirements::default().ignore_tag("internal");
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .query("ping", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Product.publicArg".to_owned())),
            (C::MissingEntityResolver, Some("Product".to_owned())),
            (C::MissingEntityResolver, Some("SharedEntity".to_owned())),
            (C::MissingEntityResolver, Some("DualKey".to_owned())),
        ]
    );

    Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("ping", |_| Ok(true))
        .resolver("Product", "publicArg", |_| Ok("ok"))
        .entity_from_representation("Product")
        .entity_from_representation("SharedEntity")
        .entity_from_representation("DualKey")
        .build()
        .expect("wiring non-ignored entities and fields builds cleanly");
}

#[test]
fn ignore_tag_handles_fieldless_extensions_namespaced_tags_and_distinct_tags() {
    // Fieldless `extend type ... @tag(...)` applies to the whole type (both
    // fields and base-keyed entities), while field-bearing extensions stay
    // scoped to their own fields/keys even with `@federation__tag`, reversed
    // definition order, `Mutation`, distinct tags, or `transformed_subgraph`.
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        extend type Query @federation__tag(name: "internal") {
            adminQuery: String
        }
        extend type Query @federation__tag(name: "beta") {
            betaQuery: String
        }
        type Query {
            publicQuery: String
        }

        type Mutation {
            publicMut: Boolean
        }
        extend type Mutation @federation__tag(name: "internal") {
            adminMut: Boolean
        }

        # Fieldless extension tags the whole type (base fields + base @key).
        type WholeTagged @key(fields: "id") {
            id: ID!
            baseArg(x: Int): String
        }
        extend type WholeTagged @federation__tag(name: "internal")

        # Dual-key orphan entity split across two differently tagged extensions.
        extend type SplitTaggedEntity @key(fields: "id") @federation__tag(name: "internal") {
            id: ID!
        }
        extend type SplitTaggedEntity @key(fields: "sku") @federation__tag(name: "beta") {
            sku: ID!
        }
    "#;

    // Ignoring only "internal": betaQuery, publicQuery, publicMut, and
    // SplitTaggedEntity (still has untagged-by-internal @key "sku") are missing.
    // WholeTagged (fieldless extension) and internal fields are ignored.
    let only_internal = Requirements::default().ignore_tag("internal");
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(only_internal.clone()),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.betaQuery".to_owned())),
            (C::MissingResolver, Some("Query.publicQuery".to_owned())),
            (C::MissingResolver, Some("Mutation.publicMut".to_owned())),
            (
                C::MissingEntityResolver,
                Some("SplitTaggedEntity".to_owned()),
            ),
        ]
    );

    // Ignoring both "internal" and "beta" ignores betaQuery and SplitTaggedEntity too.
    let both_tags = only_internal.ignore_tag("beta");
    let err_both = build_err(Server::builder().sdl(sdl).requirements(both_tags.clone()));
    assert_eq!(
        problems(&err_both),
        [
            (C::MissingResolver, Some("Query.publicQuery".to_owned())),
            (C::MissingResolver, Some("Mutation.publicMut".to_owned())),
        ]
    );

    // Pre-transformed subgraph path (`transformed_subgraph`) preserves the same
    // scoping for orphan `extend type Query`.
    let orphan_sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@tag"])

        extend type Query @tag(name: "internal") {
            adminOnly: String
        }
        extend type Query {
            publicOnly: String
        }
    "#;
    let transformed =
        artemis_server::TransformedSubgraph::from_sdl(orphan_sdl).expect("transforms");
    let err_pre = build_err(
        Server::builder()
            .transformed_subgraph(transformed)
            .requirements(Requirements::default().ignore_tag("internal")),
    );
    assert_eq!(
        problems(&err_pre),
        [(C::MissingResolver, Some("Query.publicOnly".to_owned()))]
    );
}

#[test]
fn ignore_field_with_schema_inspects_schema_return_type_and_plain_schema_metadata() {
    // 1. Federated subgraph: inspect `ctx.schema()` to ignore fields whose
    //    return type carries `@key(resolvable: false)` (foreign entity stubs),
    //    while still requiring resolvers on owned return types.
    let fed_sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        type Query {
            owned: OwnedItem
            foreign(id: ID!): ForeignRef
            foreignList(limit: Int): [ForeignRef!]!
        }

        type OwnedItem @key(fields: "id") {
            id: ID!
            relatedForeign(limit: Int): [ForeignRef!]!
            relatedOwned(limit: Int): [OwnedItem!]!
        }

        type ForeignRef @key(fields: "id", resolvable: false) {
            id: ID!
        }
    "#;

    let is_foreign_return = |ctx: &RequirementContext<'_>,
                             _obj: &artemis_server::ObjectType,
                             field: &artemis_server::FieldDef| {
        ctx.schema()
            .object_type(field.ty.named_type())
            .is_some_and(|ret| {
                let mut keys = ret.directives.iter().filter(|d| d.name == "key").peekable();
                keys.peek().is_some() && keys.all(|d| d.arg_bool("resolvable") == Some(false))
            })
    };

    let err = build_err(
        Server::builder()
            .sdl(fed_sdl)
            .requirements(Requirements::default().ignore_field_with_schema(is_foreign_return))
            .entity_from_representation("OwnedItem"),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.owned".to_owned())),
            (
                C::MissingResolver,
                Some("OwnedItem.relatedOwned".to_owned()),
            ),
        ]
    );

    let server = Server::builder()
        .sdl(fed_sdl)
        .requirements(Requirements::default().ignore_field_with_schema(is_foreign_return))
        .query("owned", |_| Ok(Value::Null))
        .resolver("OwnedItem", "relatedOwned", |_| Ok(Vec::<Value>::new()))
        .entity_from_representation("OwnedItem")
        .build()
        .expect("owned fields wired; foreign-return fields ignored");
    assert_eq!(
        data(&server, Request::new("{ owned { id } }")),
        r#"{"owned":null}"#
    );

    // 2. Plain schema: `ctx.federation_metadata()` is `None`, while
    //    `ctx.schema()` still exposes interface implementations / directives.
    let plain_sdl = r"
        interface ExternalRef { id: ID! }
        type RemoteStub implements ExternalRef { id: ID! }
        type LocalItem { id: ID! }
        type Query {
            remote: RemoteStub
            local: LocalItem
        }
    ";
    let err = build_err(Server::builder().sdl(plain_sdl).requirements(
        FilteredRequirements::default().ignore_field_with_schema(|ctx, _, field| {
            assert!(ctx.federation_metadata().is_none());
            ctx.schema()
                .object_type(field.ty.named_type())
                .is_some_and(|ret| ret.interfaces.iter().any(|iface| iface == "ExternalRef"))
        }),
    ));
    assert_eq!(
        problems(&err),
        [(C::MissingResolver, Some("Query.local".to_owned()))]
    );
}

#[test]
fn ignore_field_with_schema_inspects_federation_metadata() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        type Query {
            foreign: ForeignEntity
            owned: OwnedEntity
            plain: PlainObj
        }

        type ForeignEntity @key(fields: "id", resolvable: false) { id: ID! }
        type OwnedEntity @key(fields: "id") { id: ID! }
        type PlainObj { title: String }
    "#;

    let req = Requirements::default().ignore_field_with_schema(|ctx, _obj, field| {
        ctx.federation_metadata()
            .and_then(|meta| meta.entity(field.ty.named_type()))
            .is_some_and(|entity| !entity.is_resolvable())
    });

    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .entity_from_representation("OwnedEntity"),
    );
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.owned".to_owned())),
            (C::MissingResolver, Some("Query.plain".to_owned())),
        ]
    );

    Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("owned", |_| Ok(Value::Null))
        .query("plain", |_| Ok(Value::Null))
        .entity_from_representation("OwnedEntity")
        .build()
        .expect("builds once owned and plain fields are wired");
}

#[test]
fn ignore_entity_with_schema_inspects_schema_and_federation_metadata() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        directive @legacy on OBJECT

        type Query { ping: Boolean }

        type LegacyEntity @key(fields: "id") @legacy { id: ID! }
        type MultiKeyEntity @key(fields: "id") @key(fields: "slug") { id: ID! slug: String! }
        type OwnedEntity @key(fields: "id") { id: ID! }
    "#;

    let req = Requirements::default()
        .ignore_entity_with_schema(|ctx, obj| {
            // Inspect `ctx.schema()` (e.g. directive on the entity object).
            ctx.schema()
                .object_type(&obj.name)
                .is_some_and(|o| o.directive("legacy").is_some())
        })
        .ignore_entity_with_schema(|ctx, obj| {
            // Inspect `ctx.federation_metadata()` (e.g. multiple `@key`s).
            ctx.federation_metadata()
                .and_then(|meta| meta.entity(&obj.name))
                .is_some_and(|e| e.keys.len() > 1)
        });

    let debug_text = format!("{req:?}");
    assert!(
        debug_text.contains("schema_entity_predicate_count: 2")
            && debug_text.contains("schema_field_predicate_count: 0"),
        "{debug_text}"
    );

    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .query("ping", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [(C::MissingEntityResolver, Some("OwnedEntity".to_owned()))]
    );

    Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("ping", |_| Ok(true))
        .entity_from_representation("OwnedEntity")
        .build()
        .expect("schema-aware entity predicates ignore LegacyEntity and MultiKeyEntity");
}

#[test]
fn schema_aware_predicates_compose_with_existing_filters_and_extension_tags() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@tag"])

        type Query {
            publicField: String
            legacyField: String
            foreignField: ForeignStub
        }

        extend type Query @tag(name: "internal") {
            adminField: String
        }

        type ForeignStub @key(fields: "id", resolvable: false) { id: ID! }
        type SkippedByName @key(fields: "id") { id: ID! }
        type SkippedBySchema @key(fields: "id") { id: ID! flag: Boolean }
        type RequiredEntity @key(fields: "id") { id: ID! }
    "#;

    let req = Requirements::default()
        .ignore_tag("internal")
        .ignore_field_when(|_obj, field| field.name.starts_with("legacy"))
        .ignore_field_with_schema(|ctx, _obj, field| {
            ctx.federation_metadata()
                .and_then(|m| m.entity(field.ty.named_type()))
                .is_some_and(|e| !e.is_resolvable())
        })
        .ignore_entity_when(|obj| obj.name == "SkippedByName")
        .ignore_entity_with_schema(|ctx, obj| {
            ctx.schema()
                .object_type(&obj.name)
                .is_some_and(|o| o.fields.contains_key("flag"))
        });

    let err = build_err(Server::builder().sdl(sdl).requirements(req.clone()));
    assert_eq!(
        problems(&err),
        [
            (C::MissingResolver, Some("Query.publicField".to_owned())),
            (C::MissingEntityResolver, Some("RequiredEntity".to_owned())),
        ]
    );

    Server::builder()
        .sdl(sdl)
        .requirements(req)
        .query("publicField", |_| Ok("ok"))
        .entity_from_representation("RequiredEntity")
        .build()
        .expect("composed filters build cleanly");
}

#[test]
fn invalid_sdl_reports_schema_errors_without_held_schema_predicate_diagnostics() {
    let invalid_sdl = "type Query { broken: MissingType missingResolver: Int }";

    for (label, req) in [
        (
            "ignore_field_with_schema",
            Requirements::default().ignore_field_with_schema(|_, _, _| false),
        ),
        (
            "ignore_entity_with_schema",
            Requirements::default().ignore_entity_with_schema(|_, _| false),
        ),
    ] {
        let err = build_err(Server::builder().sdl(invalid_sdl).requirements(req));
        assert_eq!(
            problems(&err),
            [(C::InvalidSchema, None)],
            "{label}: invalid SDL should report InvalidSchema without held MissingResolver noise"
        );
    }
}

#[test]
fn ignore_field_with_schema_handles_subscription_fields_without_hiding_orphaned_events() {
    let sdl = r"
        type Query { ok: Boolean! }
        type Subscription {
            localTicks: Int!
            foreignTicks: ForeignEvent!
        }
        type ForeignEvent { id: ID! }
    ";

    let req = Requirements::default().ignore_field_with_schema(|ctx, _obj, field| {
        ctx.schema()
            .object_type(field.ty.named_type())
            .is_some_and(|ret| ret.name == "ForeignEvent")
    });

    // `Subscription.foreignTicks` is ignored while `Subscription.localTicks` is still required.
    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req.clone())
            .query("ok", |_| Ok(true)),
    );
    assert_eq!(
        problems(&err),
        [(
            C::MissingSubscribeResolver,
            Some("Subscription.localTicks".to_owned()),
        )]
    );

    // An orphaned `subscription_event` on an ignored subscription field must still fail build.
    let orphan_err = build_err(
        Server::builder()
            .sdl(sdl)
            .requirements(req)
            .query("ok", |_| Ok(true))
            .subscription("localTicks", |_| Ok(artemis_server::stream::iter([1_i32])))
            .subscription_event("foreignTicks", |ctx| Ok(ctx.parent_value().clone())),
    );
    assert_eq!(
        problems(&orphan_err),
        [(
            C::MissingSubscribeResolver,
            Some("Subscription.foreignTicks".to_owned()),
        )]
    );
}
