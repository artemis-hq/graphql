//! Runtime-only tests for `artemis-code-first` (compiled even with
//! `--no-default-features`, without proc macros).

use artemis_code_first::{
    DirectiveMeta, EnumMeta, EnumValueMeta, FederationVersion, FieldMeta, InputObjectMeta,
    InputValueMeta, ObjectExtensionMeta, ObjectMeta, ScalarMeta, Schema, TypeRef, TypeRegistry,
    parse_const_value,
};
use artemis_server::{Server, Value};
use artemis_test::Tester;

#[test]
fn runtime_only_code_first_schema() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_enum(
                EnumMeta::new("Role")
                    .value(EnumValueMeta::new("ADMIN"))
                    .value(EnumValueMeta::new("MEMBER")),
            );
            reg.register_input_object(
                InputObjectMeta::new("PingInput").field(
                    InputValueMeta::new("prefix", TypeRef::named("String"))
                        .default_value(parse_const_value("\"ok\"")),
                ),
            );
            reg.register_scalar(
                ScalarMeta::new("Raw")
                    .directive(DirectiveMeta::specified_by("https://example.com")),
            );
            reg.register_object(
                ObjectMeta::new("Query").description("Root query").field(
                    FieldMeta::new("ping", TypeRef::non_null(TypeRef::named("String")))
                        .description("Health check")
                        .arg(InputValueMeta::new("input", TypeRef::named("PingInput"))),
                ),
            );
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.scalar("Raw", |v| Ok(v.clone()), |v| Ok(v.clone()))
                    .query("ping", |ctx| {
                        let input: Option<Value> = ctx.arg("input")?;
                        let prefix = input
                            .as_ref()
                            .and_then(|v| v.as_object())
                            .and_then(|m| m.get("prefix"))
                            .and_then(Value::as_str)
                            .unwrap_or("ok");
                        Ok(format!("{prefix}:pong"))
                    })
            });
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(sdl.contains("type Query"), "{sdl}");
    assert!(sdl.contains("ping(input: PingInput): String!"), "{sdl}");
    assert!(sdl.contains("enum Role"), "{sdl}");

    let server = schema.into_server_builder().build().expect("valid server");
    let exported = server.sdl();
    assert!(exported.contains("type Query"), "{exported}");
    assert!(exported.contains("enum Role"), "{exported}");
    assert!(!exported.contains("__Schema"), "{exported}");
    assert!(!exported.contains("scalar String"), "{exported}");
    assert!(server.service_sdl().is_none());
    artemis_parser::parse_type_system(exported)
        .into_result()
        .expect("code-first Server::sdl must parse");
    let rebuilt = Server::builder()
        .sdl(exported)
        .requirements(artemis_server::Requirements::none())
        .build()
        .expect("code-first Server::sdl must build valid Server");
    assert_eq!(rebuilt.sdl(), exported);

    Tester::new(server)
        .execute_blocking(r#"{ ping(input: { prefix: "hi" }) }"#)
        .assert_ok()
        .assert_data(r#"{"ping":"hi:pong"}"#);
}

#[test]
fn default_sdl_yields_to_code_first_scalars_and_injects_missing() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_scalar(ScalarMeta::new("DateTime").directive(
                DirectiveMeta::specified_by("https://example.com/code-first"),
            ));
            reg.register_object(
                ObjectMeta::new("Query")
                    .field(FieldMeta::new("now", TypeRef::named("DateTime")))
                    .field(FieldMeta::new("extra", TypeRef::named("ExtraScalar"))),
            );
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("now", |_| Ok("2026-12-21"))
                    .query("extra", |_| Ok("ok"))
            });
        })
        .build();

    let server = Server::builder()
        .default_sdl(
            "
            scalar DateTime
            scalar ExtraScalar
            directive @platformTag on FIELD_DEFINITION
            ",
        )
        .register(schema)
        .build()
        .expect("default_sdl yields to code-first DateTime and injects ExtraScalar");

    let exported = server.sdl();
    assert!(
        exported.contains("scalar DateTime @specifiedBy(url: \"https://example.com/code-first\")"),
        "{exported}"
    );
    assert!(exported.contains("scalar ExtraScalar"), "{exported}");
    assert!(
        exported.contains("directive @platformTag on FIELD_DEFINITION"),
        "{exported}"
    );
    artemis_parser::parse_type_system(exported)
        .into_result()
        .expect("hybrid code-first Server::sdl must parse");
    let rebuilt = Server::builder()
        .sdl(exported)
        .requirements(artemis_server::Requirements::none())
        .build()
        .expect("hybrid code-first Server::sdl must build valid Server");
    assert_eq!(rebuilt.sdl(), exported);

    Tester::new(server)
        .execute_blocking("{ now extra }")
        .assert_ok()
        .assert_data(r#"{"now":"2026-12-21","extra":"ok"}"#);
}

#[test]
fn runtime_only_federation_and_object_extension() {
    let ext = Schema::builder()
        .federation(FederationVersion::V2_3)
        .disable_federation_link()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_object_extension(ObjectExtensionMeta::new("Query").field(FieldMeta::new(
                "version",
                TypeRef::non_null(TypeRef::named("Int")),
            )));
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("version", |_| Ok(2_i64))
            });
        })
        .build();

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .register(ext)
        .build()
        .expect("valid hybrid runtime server");

    Tester::new(server)
        .execute_blocking("{ ok version }")
        .assert_ok()
        .assert_data(r#"{"ok":true,"version":2}"#);
}

#[test]
fn runtime_only_scalar_if_declared_with_code_first_registration() {
    struct Upper;
    impl artemis_server::schema::GraphQLType for Upper {
        fn type_name() -> std::borrow::Cow<'static, str> {
            std::borrow::Cow::Borrowed("Upper")
        }
        fn register(registry: &mut TypeRegistry) {
            if registry.begin_type("Upper") {
                registry.register_scalar(ScalarMeta::new("Upper"));
            }
        }
    }

    let upper = |v: &Value| {
        v.as_str()
            .map(|s| Value::String(s.to_uppercase()))
            .ok_or_else(|| artemis_server::Error::new("Upper must be a string"))
    };

    let schema = Schema::builder()
        .register_type::<Upper>()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_scalar(ScalarMeta::new("Tag"));
            reg.register_object(
                ObjectMeta::new("Query")
                    .field(
                        FieldMeta::new("shout", TypeRef::non_null(TypeRef::named("Upper"))).arg(
                            InputValueMeta::new("word", TypeRef::non_null(TypeRef::named("Upper"))),
                        ),
                    )
                    .field(
                        FieldMeta::new("tag", TypeRef::non_null(TypeRef::named("Tag"))).arg(
                            InputValueMeta::new("value", TypeRef::non_null(TypeRef::named("Tag"))),
                        ),
                    ),
            );
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("shout", |ctx| ctx.arg::<String>("word"))
                    .query("tag", |ctx| ctx.arg::<String>("value"))
            });
        })
        .build();

    let strict = artemis_server::Requirements {
        scalars: true,
        ..artemis_server::Requirements::default()
    };

    // Platform bootstrap registers a bundle of conditional scalars BEFORE or AFTER
    // the code-first `Registration`, without re-parsing SDL.
    let server = Server::builder()
        .requirements(strict)
        .scalar_if_declared("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .scalar_if_declared("Upper", upper, upper)
        .register(schema)
        .scalar_if_declared(
            "Tag",
            |v| Ok(Value::from(format!("#{}", v.as_str().unwrap_or_default()))),
            |v| Ok(v.clone()),
        )
        .scalar_if_declared("UnusedScalar", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .build()
        .expect("code-first Registration works with scalar_if_declared");

    Tester::new(server)
        .execute_blocking(r#"{ shout(word: "hello") tag(value: "rust") }"#)
        .assert_ok()
        .assert_data(r##"{"shout":"HELLO","tag":"#rust"}"##);
}

#[test]
fn runtime_only_federation_v2_11_subgraph() {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_11)
        .configure(|reg: &mut TypeRegistry| {
            reg.register_object(
                ObjectMeta::new("Product")
                    .directive(DirectiveMeta::key("sku", None))
                    .field(FieldMeta::new(
                        "sku",
                        TypeRef::non_null(TypeRef::named("ID")),
                    ))
                    .field(FieldMeta::new(
                        "name",
                        TypeRef::non_null(TypeRef::named("String")),
                    )),
            );
            reg.register_object(ObjectMeta::new("Query").field(FieldMeta::new(
                "ping",
                TypeRef::non_null(TypeRef::named("Boolean")),
            )));
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("ping", |_| Ok(true))
                    .entity("Product", |_ctx, rep| {
                        let sku = rep
                            .get("sku")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        Ok(Value::object([
                            ("sku", Value::from(sku.as_str())),
                            ("name", Value::from(format!("Product {sku}"))),
                        ]))
                    })
            });
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("https://specs.apollo.dev/federation/v2.11"),
        "{sdl}"
    );

    let server = schema
        .into_server_builder()
        .build()
        .expect("valid federation v2.11 subgraph");
    assert!(server.is_federated());

    let tester = Tester::new(server);
    tester
        .execute_blocking(
            r#"{ _entities(representations: [{ __typename: "Product", sku: "A1" }]) { ... on Product { sku name } } }"#,
        )
        .assert_ok()
        .assert_data(r#"{"_entities":[{"sku":"A1","name":"Product A1"}]}"#);
}
