//! Integration tests for `Server::sdl()` and `ServerBuilder::default_sdl()` /
//! `ServerBuilder::default_sdl_named()`.

use std::sync::Arc;

use artemis_core::{FieldResolver, Schema};
use artemis_parser as ast;
use artemis_server::{
    DiagnosticCode, DirectiveSite, DirectiveWiring, MapResult, Request, Requirements, Server, Value,
};
use artemis_test::Tester;

#[test]
fn server_sdl_non_federated_is_cached_canonical_and_parseable() {
    let server = Server::builder()
        .sdl(
            r#"
            "Schema doc"
            schema {
                query: RootQuery
            }
            directive @audit(level: String = "INFO") on FIELD_DEFINITION
            scalar DateTime
            type RootQuery {
                "Return current greeting"
                hello(name: String = "world"): String! @audit
                now: DateTime
            }
            "#,
        )
        .query("hello", |ctx| {
            let name: String = ctx.arg("name")?;
            Ok(format!("Hi, {name}!"))
        })
        .query("now", |_| Ok("2026-01-01T00:00:00Z"))
        .build()
        .expect("valid server");

    assert!(!server.is_federated());
    assert!(server.service_sdl().is_none());

    let sdl1 = server.sdl();
    let sdl2 = server.sdl();
    // Cached in place on `Server`.
    assert!(std::ptr::eq(sdl1, sdl2));
    assert_eq!(sdl1, server.schema().to_sdl());

    assert!(sdl1.contains("Schema doc"), "{sdl1}");
    assert!(sdl1.contains("query: RootQuery"), "{sdl1}");
    assert!(sdl1.contains("directive @audit("), "{sdl1}");
    assert!(sdl1.contains("scalar DateTime"), "{sdl1}");
    assert!(!sdl1.contains("__Schema"), "{sdl1}");
    assert!(!sdl1.contains("__Type"), "{sdl1}");
    assert!(!sdl1.contains("scalar String"), "{sdl1}");
    assert!(!sdl1.contains("directive @skip"), "{sdl1}");

    ast::parse_type_system(sdl1)
        .into_result()
        .expect("Server::sdl must parse");
    let reparsed = Schema::from_sdl(sdl1).expect("Server::sdl must build valid Schema");
    assert_eq!(reparsed.to_sdl(), sdl1);
}

#[test]
fn server_sdl_vs_service_sdl_on_federated_server() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { user: User }
            type User @key(fields: "id") { id: ID! name: String! }
            "#,
        )
        .query("user", |_| Ok(Value::Null))
        .entity("User", |_, rep| {
            let id = rep.get("id").cloned().unwrap_or(Value::Null);
            Ok(Value::object([("id", id), ("name", Value::from("Ada"))]))
        })
        .build()
        .expect("valid federated server");

    assert!(server.is_federated());
    let service_sdl = server.service_sdl().expect("federated service_sdl");
    let full_sdl = server.sdl();

    // `service_sdl()` is the subgraph composition SDL (omits `_Service` / `_Entity` / `_Any`).
    assert!(!service_sdl.contains("type _Service"), "{service_sdl}");
    assert!(!service_sdl.contains("union _Entity"), "{service_sdl}");
    assert!(!service_sdl.contains("scalar _Any"), "{service_sdl}");

    // `sdl()` is the full executable schema SDL (includes `_Service`, `_Entity`, `_Any`, omits built-ins & `__*`).
    assert!(full_sdl.contains("type _Service"), "{full_sdl}");
    assert!(full_sdl.contains("union _Entity"), "{full_sdl}");
    assert!(full_sdl.contains("scalar _Any"), "{full_sdl}");
    assert!(
        full_sdl.contains("type User @key(fields: \"id\")"),
        "{full_sdl}"
    );
    assert!(!full_sdl.contains("__Schema"), "{full_sdl}");
    assert!(!full_sdl.contains("scalar String"), "{full_sdl}");
    assert!(!full_sdl.contains("directive @include"), "{full_sdl}");

    // Both are valid, parseable SDL; `sdl()` round-trips cleanly through `Schema::from_sdl`.
    ast::parse_type_system(service_sdl)
        .into_result()
        .expect("service_sdl parses");
    let reparsed = Schema::from_sdl(full_sdl).expect("Server::sdl builds valid Schema");
    assert_eq!(reparsed.to_sdl(), full_sdl);
}

#[test]
fn default_sdl_injects_missing_scalars_and_directives() {
    struct UpperDirective;
    impl DirectiveWiring for UpperDirective {
        fn wire_field(
            &self,
            _site: &DirectiveSite<'_>,
            next: Arc<dyn FieldResolver>,
        ) -> Result<Arc<dyn FieldResolver>, String> {
            Ok(Arc::new(MapResult::new(next, |res| {
                res.map(|val| match val {
                    Value::String(s) => Value::String(s.to_uppercase()),
                    other => other,
                })
            })))
        }
    }

    let server = Server::builder()
        .default_sdl(
            "
            scalar DateTime
            directive @upper on FIELD_DEFINITION
            ",
        )
        .sdl(
            "
            type Query {
                greeting: String! @upper
                now: DateTime!
            }
            ",
        )
        .requirements(Requirements {
            scalars: true,
            ..Requirements::default()
        })
        .scalar("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .directive("upper", UpperDirective)
        .query("greeting", |_| Ok("hello"))
        .query("now", |_| Ok("2026-12-21T00:00:00Z"))
        .build()
        .expect("default_sdl injects missing scalar and directive");

    let tester = Tester::new(server);
    tester
        .execute_blocking("{ greeting now }")
        .assert_ok()
        .assert_data(r#"{"greeting":"HELLO","now":"2026-12-21T00:00:00Z"}"#);
}

#[test]
fn default_sdl_yields_silently_to_user_declarations_in_either_order() {
    let base = "
        scalar DateTime
        scalar JSON
        directive @route(path: String!) on FIELD_DEFINITION
    ";
    let user = r#"
        scalar DateTime @specifiedBy(url: "https://example.com/datetime")
        directive @route(path: String!, method: String = "GET") on FIELD_DEFINITION
        type Query {
            now: DateTime @route(path: "/now", method: "POST")
            payload: JSON
        }
    "#;

    // Order 1: default_sdl before sdl.
    let s1 = Server::builder()
        .default_sdl(base)
        .sdl(user)
        .query("now", |_| Ok("2026-12-21"))
        .query("payload", |_| Ok(Value::Null))
        .build()
        .expect("default_sdl before sdl should yield to user declarations");

    // Order 2: sdl before default_sdl.
    let s2 = Server::builder()
        .sdl(user)
        .default_sdl(base)
        .query("now", |_| Ok("2026-12-21"))
        .query("payload", |_| Ok(Value::Null))
        .build()
        .expect("sdl before default_sdl should yield to user declarations");

    assert_eq!(s1.sdl(), s2.sdl());
    // User's `@specifiedBy` and `method: String = "GET"` won over default_sdl.
    assert!(
        s1.sdl()
            .contains("scalar DateTime @specifiedBy(url: \"https://example.com/datetime\")"),
        "{}",
        s1.sdl()
    );
    assert!(
        s1.sdl()
            .contains("directive @route(path: String!, method: String = \"GET\")"),
        "{}",
        s1.sdl()
    );
    // `scalar JSON` was absent from user SDL and injected from default_sdl.
    assert!(s1.sdl().contains("scalar JSON"), "{}", s1.sdl());
}

#[test]
fn default_sdl_still_rejects_duplicates_between_two_user_sdl_sources() {
    let err = Server::builder()
        .default_sdl("scalar DateTime directive @auth on FIELD_DEFINITION")
        .sdl("scalar DateTime directive @auth on FIELD_DEFINITION type Query { now: DateTime }")
        .sdl("scalar DateTime directive @auth on FIELD_DEFINITION")
        .query("now", |_| Ok("2026-12-21"))
        .build()
        .expect_err("duplicate definitions between two user .sdl() calls must still fail");

    let has_dup_scalar = err
        .diagnostics
        .iter()
        .any(|d| d.code == DiagnosticCode::InvalidSchema && d.message.contains("DateTime"));
    let has_dup_dir = err
        .diagnostics
        .iter()
        .any(|d| d.code == DiagnosticCode::InvalidSchema && d.message.contains("@auth"));
    assert!(has_dup_scalar, "expected duplicate DateTime error: {err:?}");
    assert!(has_dup_dir, "expected duplicate @auth error: {err:?}");
}

#[test]
fn default_sdl_merges_federation_link_and_deduplicates_multiple_defaults() {
    let server = Server::builder()
        .default_sdl_named(
            "platform-base.graphql",
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@tag"])
            scalar DateTime
            directive @internal on FIELD_DEFINITION
            "#,
        )
        .default_sdl_named(
            "platform-extra.graphql",
            "
            scalar DateTime
            directive @internal on FIELD_DEFINITION
            scalar UUID
            ",
        )
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.6", import: ["@key"])
            type Query {
                user: User @internal
                now: DateTime
                requestId: UUID
            }
            type User @key(fields: "id") @tag(name: "public") {
                id: ID!
            }
            "#,
        )
        .query("user", |_| Ok(Value::Null))
        .query("now", |_| Ok("2026-12-21"))
        .query("requestId", |_| Ok("0000-0000"))
        .entity_from_representation("User")
        .build()
        .expect("federated server with merged default_sdl @link");

    assert!(server.is_federated());
    let service_sdl = server.service_sdl().expect("service_sdl");
    assert_eq!(
        service_sdl.matches("@link(").count(),
        1,
        "federation @links should merge into one:\n{service_sdl}"
    );
    assert!(service_sdl.contains("v2.6"), "{service_sdl}");
    assert!(service_sdl.contains("\"@key\""), "{service_sdl}");
    assert!(service_sdl.contains("\"@tag\""), "{service_sdl}");

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let resp = rt.block_on(server.execute(Request::new("{ now requestId }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"now":"2026-12-21","requestId":"0000-0000"}"#
    );
}

#[test]
fn default_sdl_named_reports_syntax_errors_with_name() {
    let err = Server::builder()
        .default_sdl_named("base-scalars.graphql", "scalar ???")
        .sdl("type Query { ok: Boolean }")
        .query("ok", |_| Ok(true))
        .build()
        .expect_err("syntax error in default_sdl_named must fail build");

    assert!(
        err.diagnostics.iter().any(|d| {
            d.code == DiagnosticCode::SdlSyntax
                && d.coordinate.as_deref() == Some("base-scalars.graphql")
        }),
        "expected SdlSyntax at base-scalars.graphql, got: {err:?}"
    );
}

#[test]
fn default_sdl_non_scalar_definitions_are_not_deduplicated() {
    // Only `scalar` / `directive` definitions yield; other default definitions
    // clash like any other duplicate, with the user or with another default.
    let err = Server::builder()
        .sdl("type Query { a: Kind } enum Kind { A }")
        .default_sdl("enum Kind { A }")
        .query("a", |_| Ok("A"))
        .build()
        .expect_err("duplicate enum between sdl and default_sdl");
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::InvalidSchema && d.message.contains("\"Kind\"")),
        "{err:?}"
    );

    let err = Server::builder()
        .sdl("type Query { a: Int }")
        .default_sdl("input Page { size: Int }")
        .default_sdl("input Page { size: Int }")
        .query("a", |_| Ok(1))
        .build()
        .expect_err("duplicate input between two default_sdl documents");
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::InvalidSchema && d.message.contains("\"Page\"")),
        "{err:?}"
    );
}

#[test]
fn default_sdl_scalar_yields_to_user_type_of_same_name() {
    let server = Server::builder()
        .default_sdl("scalar Money")
        .sdl("type Query { price: Money } type Money { cents: Int }")
        .query("price", |_| Ok(Value::Null))
        .build()
        .expect("user object type wins over default scalar");
    assert!(server.sdl().contains("type Money {"), "{}", server.sdl());
    assert!(!server.sdl().contains("scalar Money"), "{}", server.sdl());
}

#[test]
fn default_sdl_incompatible_federation_link_is_reported() {
    let err = Server::builder()
        .default_sdl(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v3.0", import: ["@tag"])"#,
        )
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ok: Boolean }
            "#,
        )
        .query("ok", |_| Ok(true))
        .build()
        .expect_err("v2.3 and v3.0 federation links cannot merge");
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::Federation
                && d.message.contains("UNKNOWN_FEDERATION_LINK_VERSION")),
        "{err:?}"
    );
}
