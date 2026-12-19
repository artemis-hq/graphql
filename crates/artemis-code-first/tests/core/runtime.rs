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
    Tester::new(server)
        .execute_blocking(r#"{ ping(input: { prefix: "hi" }) }"#)
        .assert_ok()
        .assert_data(r#"{"ping":"hi:pong"}"#);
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
