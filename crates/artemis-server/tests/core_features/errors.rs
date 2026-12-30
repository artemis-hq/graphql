//! Error mapping from Rust errors to GraphQL errors with extensions.

use std::fmt;
use std::sync::{Arc, Mutex};

use crate::common::{json, run};
use artemis_core::GraphQLError;
use artemis_server::{
    Error, ErrorOrigin, FieldError, PathSegment, Request, Server, ServerBuilder, ToFieldError,
    Value, codes,
};

#[derive(Debug)]
enum ShopError {
    OutOfStock { sku: String, available: i64 },
    Unauthorized,
}

impl fmt::Display for ShopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfStock { sku, .. } => write!(f, "{sku} out of stock"),
            Self::Unauthorized => f.write_str("unauthorized"),
        }
    }
}

impl std::error::Error for ShopError {}

impl ToFieldError for ShopError {
    fn to_field_error(&self) -> FieldError {
        match self {
            Self::OutOfStock { sku, available } => {
                FieldError::new(format!("Only {available} of {sku} left"))
                    .with_extension("code", Value::from("OUT_OF_STOCK"))
                    .with_extension("available", Value::Int(*available))
            }
            Self::Unauthorized => {
                FieldError::new("Not allowed").with_extension("code", Value::from(codes::FORBIDDEN))
            }
        }
    }
}

/// A database error we do not own (mapped with a closure).
#[derive(Debug)]
struct DbError {
    query: &'static str,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "deadlock while running {}", self.query)
    }
}

impl std::error::Error for DbError {}

/// An application error wrapping a lower-level cause.
#[derive(Debug)]
struct ServiceError(DbError);

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("service failed")
    }
}

impl std::error::Error for ServiceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

const SDL: &str = r"
    type Query {
        buy: Int
        forbidden: Int
        io: Int
        parse: Int
        public: Int
        field: Int
        retry: Int
        wrapped: Int
        items: [Int]
        nonNull: Int!
    }
";

fn builder() -> ServerBuilder {
    Server::builder()
        .sdl(SDL)
        .query("buy", |_| -> Result<i64, Error> {
            Err(ShopError::OutOfStock {
                sku: "TEE".into(),
                available: 2,
            })?
        })
        .query("forbidden", |_| -> Result<i64, Error> {
            Err(ShopError::Unauthorized)?
        })
        .query("io", |_| -> Result<i64, Error> {
            Err(std::io::Error::other("disk /var/db full"))?
        })
        .query("parse", |_| Ok("12x".parse::<i64>()?))
        .query("public", |_| -> Result<i64, Error> {
            Err(Error::new("Try again later").with_code("RATE_LIMITED"))
        })
        .query("field", |_| -> Result<i64, Error> {
            Err(FieldError::new("bad cursor").with_extension("code", Value::from("BAD_CURSOR")))?
        })
        .query("retry", |_| -> Result<i64, Error> {
            Err(Error::from(DbError {
                query: "SELECT secret",
            })
            .with_extension("retryable", Value::Boolean(true)))
        })
        .query("wrapped", |_| -> Result<i64, Error> {
            Err(ServiceError(DbError { query: "UPDATE" }))?
        })
        .query("items", |ctx| {
            ctx.report_error_at(
                &[PathSegment::Index(1)],
                Error::new("item 1 is gone").with_code(codes::NOT_FOUND),
            );
            ctx.report_error_at(&[PathSegment::Index(2)], Error::internal_message("secret"));
            Ok(vec![Some(1), None, None])
        })
        .query("nonNull", |_| -> Result<i64, Error> {
            Err(ShopError::Unauthorized)?
        })
        .map_error_impl::<ShopError>()
        .map_error(|e: &DbError| {
            FieldError::new("The database is busy")
                .with_extension("code", Value::from("DB_BUSY"))
                .with_extension("detail", Value::from(e.query.len().to_string()))
        })
}

fn error_of(server: &Server, field: &str) -> FieldError {
    let response = run(server, Request::new(format!("{{ {field} }}")));
    assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
    let e = &response.errors[0];
    assert_eq!(e.path, [PathSegment::Field(field.to_owned())]);
    FieldError {
        message: e.message.clone(),
        extensions: e.extensions.clone(),
    }
}

fn code(e: &FieldError) -> Option<&str> {
    e.extensions.get("code").and_then(Value::as_str)
}

#[test]
fn to_field_error_implementations_map_domain_errors() {
    let server = builder().build().unwrap();
    let e = error_of(&server, "buy");
    assert_eq!(e.message, "Only 2 of TEE left");
    assert_eq!(code(&e), Some("OUT_OF_STOCK"));
    assert_eq!(e.extensions.get("available"), Some(&Value::Int(2)));
    assert_eq!(
        code(&error_of(&server, "forbidden")),
        Some(codes::FORBIDDEN)
    );
}

#[test]
fn closure_mappers_cover_foreign_types_and_source_chains() {
    let server = builder().build().unwrap();
    let e = error_of(&server, "wrapped");
    assert_eq!(e.message, "The database is busy");
    assert_eq!(code(&e), Some("DB_BUSY"));
}

#[test]
fn unmapped_internal_errors_do_not_leak() {
    let server = builder().build().unwrap();
    for field in ["io", "parse"] {
        let e = error_of(&server, field);
        assert_eq!(e.message, "Internal server error", "{field}");
        assert_eq!(code(&e), Some(codes::INTERNAL_SERVER_ERROR));
        assert_eq!(e.extensions.len(), 1);
    }
    let body = json(&server, "{ io }");
    assert!(!body.contains("/var/db"), "{body}");
}

#[test]
fn internal_errors_can_be_exposed_and_observed() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook_seen = Arc::clone(&seen);
    let server = builder()
        .expose_internal_errors(true)
        .on_internal_error(move |e| hook_seen.lock().unwrap().push(e.to_string()))
        .build()
        .unwrap();
    let e = error_of(&server, "io");
    assert_eq!(e.message, "disk /var/db full");
    assert_eq!(code(&e), Some(codes::INTERNAL_SERVER_ERROR));
    // Mapped and public errors never reach the hook.
    error_of(&server, "buy");
    error_of(&server, "public");
    assert_eq!(seen.lock().unwrap().clone(), ["disk /var/db full"]);
}

#[test]
fn public_and_field_errors_pass_through() {
    let server = builder().build().unwrap();
    let e = error_of(&server, "public");
    assert_eq!(e.message, "Try again later");
    assert_eq!(code(&e), Some("RATE_LIMITED"));
    let e = error_of(&server, "field");
    assert_eq!(e.message, "bad cursor");
    assert_eq!(code(&e), Some("BAD_CURSOR"));
}

#[test]
fn extensions_added_at_the_throw_site_are_merged() {
    let server = builder().build().unwrap();
    let e = error_of(&server, "retry");
    assert_eq!(e.message, "The database is busy");
    assert_eq!(code(&e), Some("DB_BUSY"));
    assert_eq!(e.extensions.get("retryable"), Some(&Value::Boolean(true)));
    assert_eq!(
        e.extensions.get("detail"),
        Some(&Value::from("SELECT secret".len().to_string()))
    );
}

#[test]
fn errors_below_a_field_and_null_propagation() {
    let server = builder().build().unwrap();
    assert_eq!(
        json(&server, "{ items }"),
        concat!(
            r#"{"errors":[{"message":"item 1 is gone","locations":[{"line":1,"column":3}],"path":["items",1],"extensions":{"code":"NOT_FOUND"}},"#,
            r#"{"message":"Internal server error","locations":[{"line":1,"column":3}],"path":["items",2],"extensions":{"code":"INTERNAL_SERVER_ERROR"}}],"#,
            r#""data":{"items":[1,null,null]}}"#
        )
    );
    // A non-null field's error nulls the parent (here, `data`).
    assert_eq!(
        json(&server, "{ nonNull }"),
        r#"{"errors":[{"message":"Not allowed","locations":[{"line":1,"column":3}],"path":["nonNull"],"extensions":{"code":"FORBIDDEN"}}],"data":null}"#
    );
}

#[test]
fn transports_map_their_own_errors_consistently() {
    let server = builder().build().unwrap();
    let e = server
        .error_policy()
        .map(Error::from(DbError { query: "x" }));
    assert_eq!(code(&e), Some("DB_BUSY"));
    assert!(!server.error_policy().exposes_internal_errors());
}

#[derive(Debug)]
struct WrappedShopError(ShopError);

impl fmt::Display for WrappedShopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "outer: {}", self.0)
    }
}

impl std::error::Error for WrappedShopError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

#[derive(Debug)]
struct WrappedGraphQLError(GraphQLError);

impl fmt::Display for WrappedGraphQLError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "outer gql: {}", self.0)
    }
}

impl std::error::Error for WrappedGraphQLError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

#[derive(Debug)]
struct WrappedFieldError(FieldError);

impl fmt::Display for WrappedFieldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "outer fe: {}", self.0)
    }
}

impl std::error::Error for WrappedFieldError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

fn origin_name(origin: ErrorOrigin) -> &'static str {
    match origin {
        ErrorOrigin::Public => "public",
        ErrorOrigin::Mapped => "mapped",
        ErrorOrigin::UnmappedInternal => "unmapped",
    }
}

#[test]
fn fallback_error_mapper_overrides_unmapped_errors_and_respects_expose_flag() {
    for expose in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let hook_events = Arc::clone(&events);
        let fb_events = Arc::clone(&events);

        let server = builder()
            .expose_internal_errors(expose)
            .on_internal_error(move |e| hook_events.lock().unwrap().push(format!("hook:{e}")))
            .fallback_error_mapper(|_| FieldError::new("should be replaced"))
            .fallback_error_mapper(move |ctx| {
                assert_eq!(ctx.expose_internal_errors, expose);
                fb_events
                    .lock()
                    .unwrap()
                    .push(format!("fallback:{}", ctx.error));
                let message = if ctx.expose_internal_errors {
                    ctx.error.to_string()
                } else {
                    "Temporary service error".to_owned()
                };
                FieldError::new(message)
                    .with_extension("errorType", Value::from("UNAVAILABLE"))
                    .with_extension("errorDetail", Value::from("SERVICE_ERROR"))
            })
            .build()
            .unwrap();

        let e = error_of(&server, "io");
        let expected_msg = if expose {
            "disk /var/db full"
        } else {
            "Temporary service error"
        };
        assert_eq!(e.message, expected_msg);
        assert_eq!(
            e.extensions.get("errorType"),
            Some(&Value::from("UNAVAILABLE"))
        );
        assert_eq!(
            e.extensions.get("errorDetail"),
            Some(&Value::from("SERVICE_ERROR"))
        );
        assert_eq!(code(&e), None);
        assert_eq!(
            *events.lock().unwrap(),
            ["hook:disk /var/db full", "fallback:disk /var/db full"]
        );
        if !expose {
            assert!(!json(&server, "{ io }").contains("/var/db"));
        }

        let dbg = format!("{:?}", server.error_policy());
        assert!(dbg.contains("fallback: true"), "{dbg}");
        assert!(dbg.contains("transformers: 0"), "{dbg}");
    }
}

#[test]
fn source_chain_mappers_and_graphql_errors_take_precedence_over_fallback() {
    let fallback_calls = Arc::new(Mutex::new(0usize));
    let fc = Arc::clone(&fallback_calls);
    let hook_calls = Arc::new(Mutex::new(0usize));
    let hc = Arc::clone(&hook_calls);

    let server = Server::builder()
        .sdl("type Query { shop: Int db: Int fe: Int gql: Int }")
        .map_error_impl::<ShopError>()
        .map_error(|_: &DbError| FieldError::new("db mapped").with_extension("code", "DB".into()))
        .on_internal_error(move |_| *hc.lock().unwrap() += 1)
        .fallback_error_mapper(move |_| {
            *fc.lock().unwrap() += 1;
            FieldError::new("fallback hit")
        })
        .query("shop", |_| -> Result<i64, Error> {
            Err(WrappedShopError(ShopError::Unauthorized))?
        })
        .query("db", |_| -> Result<i64, Error> {
            Err(ServiceError(DbError { query: "SELECT 1" }))?
        })
        .query("fe", |_| -> Result<i64, Error> {
            Err(WrappedFieldError(FieldError::new("nested fe")))?
        })
        .query("gql", |_| -> Result<i64, Error> {
            Err(WrappedGraphQLError(GraphQLError::new("nested gql")))?
        })
        .build()
        .unwrap();

    assert_eq!(error_of(&server, "shop").message, "Not allowed");
    assert_eq!(error_of(&server, "db").message, "db mapped");
    assert_eq!(error_of(&server, "fe").message, "nested fe");
    assert_eq!(error_of(&server, "gql").message, "nested gql");
    assert_eq!(*hook_calls.lock().unwrap(), 0);
    assert_eq!(*fallback_calls.lock().unwrap(), 0);
}

fn transform_test_server(counts: Arc<Mutex<Vec<&'static str>>>) -> Server {
    Server::builder()
        .sdl("type Query { pubErr: Int mappedErr: Int internalErr: Int asyncInternal: Int reported: [Int] }")
        .map_error_impl::<ShopError>()
        .fallback_error_mapper(|_| FieldError::new("downstream down"))
        .transform_field_error(|err, origin| {
            // First hook injects default code + origin metadata.
            if !err.extensions.contains_key("code") {
                err.extensions
                    .insert("code".to_owned(), Value::from("UNSPECIFIED"));
            }
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_name(origin)));
        })
        .transform_field_error(move |err, origin| {
            // Second hook sees injected fields, strips sensitive keys, and counts by origin.
            assert!(err.extensions.contains_key("origin"));
            err.extensions.shift_remove("internalTrace");
            err.extensions
                .insert("normalized".to_owned(), Value::Boolean(true));
            counts.lock().unwrap().push(origin_name(origin));
        })
        .query("pubErr", |_| -> Result<i64, Error> {
            Err(Error::new("bad input").with_extension("internalTrace", Value::from("stack")))
        })
        .query("mappedErr", |_| -> Result<i64, Error> {
            Err(Error::from(ShopError::Unauthorized)
                .with_extension("internalTrace", Value::from("secret-frame")))
        })
        .query("internalErr", |_| -> Result<i64, Error> {
            Err(Error::internal_message("boom")
                .with_extension("internalTrace", Value::from("trace-1")))
        })
        .query("asyncInternal", |_| async {
            Err::<i64, Error>(std::io::Error::other("timeout").into())
        })
        .query("reported", |ctx| {
            ctx.report_error_at(
                &[PathSegment::Index(0)],
                Error::new("partial").with_extension("internalTrace", Value::from("hide")),
            );
            Ok(vec![Option::<i64>::None])
        })
        .build()
        .unwrap()
}

#[test]
fn chained_transform_field_error_hooks_enrich_redact_and_classify() {
    let counts = Arc::new(Mutex::new(Vec::new()));
    let server = transform_test_server(Arc::clone(&counts));

    let dbg = format!("{:?}", server.error_policy());
    assert!(dbg.contains("fallback: true"), "{dbg}");
    assert!(dbg.contains("transformers: 2"), "{dbg}");

    let pub_err = error_of(&server, "pubErr");
    assert_eq!(code(&pub_err), Some("UNSPECIFIED"));
    assert_eq!(
        pub_err.extensions.get("origin"),
        Some(&Value::from("public"))
    );
    assert_eq!(pub_err.extensions.get("internalTrace"), None);
    assert_eq!(
        pub_err.extensions.get("normalized"),
        Some(&Value::Boolean(true))
    );

    let mapped = error_of(&server, "mappedErr");
    assert_eq!(code(&mapped), Some(codes::FORBIDDEN));
    assert_eq!(
        mapped.extensions.get("origin"),
        Some(&Value::from("mapped"))
    );
    assert_eq!(mapped.extensions.get("internalTrace"), None);

    let internal = error_of(&server, "internalErr");
    assert_eq!(internal.message, "downstream down");
    assert_eq!(code(&internal), Some("UNSPECIFIED"));
    assert_eq!(
        internal.extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );
    assert_eq!(internal.extensions.get("internalTrace"), None);

    let async_internal = error_of(&server, "asyncInternal");
    assert_eq!(async_internal.message, "downstream down");
    assert_eq!(
        async_internal.extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );

    let reported_resp = run(&server, Request::new("{ reported }"));
    assert_eq!(reported_resp.errors.len(), 1);
    assert_eq!(
        reported_resp.errors[0].extensions.get("origin"),
        Some(&Value::from("public"))
    );
    assert_eq!(
        reported_resp.errors[0].extensions.get("internalTrace"),
        None
    );

    let direct = server.error_policy().map(Error::internal_message("direct"));
    assert_eq!(direct.message, "downstream down");
    assert_eq!(
        direct.extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );

    assert_eq!(
        *counts.lock().unwrap(),
        [
            "public", "mapped", "unmapped", "unmapped", "public", "unmapped"
        ]
    );
}

#[test]
fn custom_scalar_errors_flow_through_fallback_and_transformers() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);

    let server = Server::builder()
        .sdl(
            r"
            scalar Custom
            directive @customTag(v: Custom!) on FIELD
            input InnerCustom { c: Custom! }
            input OuterCustom { inner: InnerCustom! }
            type Query {
                out: Custom
                inField(x: Custom!): String
                inList(xs: [Custom!]!): String
                inNested(input: OuterCustom!): String
            }
            ",
        )
        .scalar(
            "Custom",
            |_v| Err(Error::internal_message("secret serialize bug")),
            |_v| Err(Error::internal_message("secret parse bug")),
        )
        .fallback_error_mapper(|_| {
            FieldError::new("scalar failure")
                .with_extension("errorType", Value::from("SCALAR_ERROR"))
        })
        .transform_field_error(move |err, origin| {
            s.lock().unwrap().push(origin_name(origin));
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_name(origin)));
        })
        .query("out", |_| Ok(Value::from("raw")))
        .query("inField", |ctx| ctx.arg::<String>("x"))
        .query("inList", |_| Ok("ok"))
        .query("inNested", |_| Ok("ok"))
        .build()
        .unwrap();

    let assert_scalar_input_err = |resp: &artemis_core::ExecutionResponse| {
        assert!(resp.data.is_none(), "{resp:?}");
        assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
        let err = &resp.errors[0];
        assert!(err.message.contains("scalar failure"), "{err:?}");
        assert!(!err.message.contains("secret parse bug"), "{err:?}");
        assert_eq!(
            err.extensions.get("errorType"),
            Some(&Value::from("SCALAR_ERROR")),
            "{err:?}"
        );
        assert_eq!(
            err.extensions.get("origin"),
            Some(&Value::from("unmapped")),
            "{err:?}"
        );
    };

    // Output serialization errors propagate both message and extensions.
    let ser = error_of(&server, "out");
    assert_eq!(ser.message, "scalar failure");
    assert_eq!(
        ser.extensions.get("errorType"),
        Some(&Value::from("SCALAR_ERROR"))
    );
    assert_eq!(ser.extensions.get("origin"), Some(&Value::from("unmapped")));

    // Runtime variable coercion.
    assert_scalar_input_err(&run(
        &server,
        Request::new("query($x: Custom!) { inField(x: $x) }").variable("x", "abc"),
    ));

    // List-of-scalars fast path.
    assert_scalar_input_err(&run(
        &server,
        Request::new("query($xs: [Custom!]!) { inList(xs: $xs) }")
            .variable("xs", Value::List(vec![Value::from("abc")])),
    ));

    // Nested input object containing custom scalar.
    assert_scalar_input_err(&run(
        &server,
        Request::new("query($in: OuterCustom!) { inNested(input: $in) }").variable(
            "in",
            Value::object([("inner", Value::object([("c", Value::from("abc"))]))]),
        ),
    ));

    // Inline argument literal.
    assert_scalar_input_err(&run(&server, Request::new(r#"{ inField(x: "abc") }"#)));

    // Directive argument literal.
    assert_scalar_input_err(&run(
        &server,
        Request::new(r#"{ out @customTag(v: "abc") }"#),
    ));

    // Variable default value.
    assert_scalar_input_err(&run(
        &server,
        Request::new(r#"query($x: Custom = "abc") { inField(x: $x) }"#),
    ));

    assert_eq!(*seen.lock().unwrap(), ["unmapped"; 7]);
}

#[test]
fn custom_scalar_public_and_mapped_input_extensions() {
    let transformer_hits = Arc::new(Mutex::new(Vec::new()));
    let hits = Arc::clone(&transformer_hits);

    let server = Server::builder()
        .sdl(
            r"
            scalar Token
            directive @reqToken(t: Token!) on FIELD
            type Query {
                tok(t: Token!): String
                num(n: Int!): Int
            }
            ",
        )
        .map_error_impl::<ShopError>()
        .scalar(
            "Token",
            |v| Ok(v.clone()),
            |v| match v.as_str() {
                Some("MAPPED") => Err(ShopError::Unauthorized.into()),
                _ => Err(Error::new("invalid token")
                    .with_code("BAD_TOKEN")
                    .with_extension("hint", Value::from("prefix with tok_"))),
            },
        )
        .transform_field_error(move |err, origin| {
            hits.lock().unwrap().push(origin_name(origin));
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_name(origin)));
        })
        .query("tok", |ctx| ctx.arg::<String>("t"))
        .query("num", |ctx| ctx.arg::<i64>("n"))
        .build()
        .unwrap();

    // Public error from `ServerBuilder::scalar`: variables, literals, directives, defaults.
    for req in [
        Request::new("query($t: Token!) { tok(t: $t) }").variable("t", "bad"),
        Request::new(r#"{ tok(t: "bad") }"#),
        Request::new(r#"{ num(n: 1) @reqToken(t: "bad") }"#),
        Request::new(r#"query($t: Token = "bad") { tok(t: $t) }"#),
    ] {
        let resp = run(&server, req);
        assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
        let e = &resp.errors[0];
        assert!(e.message.contains("invalid token"), "{e:?}");
        assert_eq!(e.extensions.get("code"), Some(&Value::from("BAD_TOKEN")));
        assert_eq!(
            e.extensions.get("hint"),
            Some(&Value::from("prefix with tok_"))
        );
        assert_eq!(e.extensions.get("origin"), Some(&Value::from("public")));
    }

    // Mapped domain error from `ServerBuilder::scalar`.
    for req in [
        Request::new("query($t: Token!) { tok(t: $t) }").variable("t", "MAPPED"),
        Request::new(r#"{ tok(t: "MAPPED") }"#),
    ] {
        let resp = run(&server, req);
        assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
        let e = &resp.errors[0];
        assert!(e.message.contains("Not allowed"), "{e:?}");
        assert_eq!(
            e.extensions.get("code"),
            Some(&Value::from(codes::FORBIDDEN))
        );
        assert_eq!(e.extensions.get("origin"), Some(&Value::from("mapped")));
    }

    assert_eq!(
        *transformer_hits.lock().unwrap(),
        ["public", "public", "public", "public", "mapped", "mapped"]
    );
}

#[test]
fn custom_scalar_coercer_input_extensions_skip_policy() {
    use artemis_server::ScalarCoercer;

    struct StrictCoercer;

    impl ScalarCoercer for StrictCoercer {
        fn serialize(&self, value: &Value) -> std::result::Result<Value, FieldError> {
            Ok(value.clone())
        }

        fn parse_value(&self, value: &Value) -> std::result::Result<Value, FieldError> {
            match value.as_str() {
                Some("EMPTY") => Err(FieldError::new("empty ext value")),
                _ => Err(FieldError::new("coercer rejected value")
                    .with_extension("code", Value::from("COERCER_VAL"))),
            }
        }

        fn parse_literal(
            &self,
            literal: &artemis_parser::Value,
        ) -> std::result::Result<Value, FieldError> {
            match &literal.kind {
                artemis_parser::ValueKind::String(s) if s.value.as_str() == "EMPTY" => {
                    Err(FieldError::new("empty ext literal"))
                }
                _ => Err(FieldError::new("coercer rejected literal")
                    .with_extension("code", Value::from("COERCER_LIT"))),
            }
        }
    }

    let transformer_hits = Arc::new(Mutex::new(0usize));
    let hits = Arc::clone(&transformer_hits);

    let server = Server::builder()
        .sdl(
            r"
            scalar Strict
            directive @reqStrict(s: Strict!) on FIELD
            type Query {
                strict(s: Strict!): String
                num(n: Int!): Int
            }
            ",
        )
        .scalar_impl("Strict", StrictCoercer)
        .transform_field_error(move |err, origin| {
            *hits.lock().unwrap() += 1;
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_name(origin)));
        })
        .query("strict", |ctx| ctx.arg::<String>("s"))
        .query("num", |ctx| ctx.arg::<i64>("n"))
        .build()
        .unwrap();

    // Direct `ScalarCoercer` (`scalar_impl`) preserves its own extensions and skips `ErrorPolicy`.
    let var_resp = run(
        &server,
        Request::new("query($s: Strict!) { strict(s: $s) }").variable("s", "bad"),
    );
    assert_eq!(
        var_resp.errors[0].extensions.get("code"),
        Some(&Value::from("COERCER_VAL"))
    );
    assert_eq!(var_resp.errors[0].extensions.get("origin"), None);

    for src in [
        r#"{ strict(s: "bad") }"#,
        r#"{ num(n: 1) @reqStrict(s: "bad") }"#,
        r#"query($s: Strict = "bad") { strict(s: $s) }"#,
    ] {
        let resp = run(&server, Request::new(src));
        assert_eq!(resp.errors.len(), 1, "{src}: {:?}", resp.errors);
        assert_eq!(
            resp.errors[0].extensions.get("code"),
            Some(&Value::from("COERCER_LIT"))
        );
        assert_eq!(resp.errors[0].extensions.get("origin"), None);
    }

    // Empty-extension `ScalarCoercer` error and built-in scalar error omit `extensions` in JSON.
    let empty_lit_json = json(&server, r#"{ strict(s: "EMPTY") }"#);
    assert!(
        !empty_lit_json.contains("\"extensions\""),
        "{empty_lit_json}"
    );
    let empty_var_resp = run(
        &server,
        Request::new("query($s: Strict!) { strict(s: $s) }").variable("s", "EMPTY"),
    );
    assert!(!empty_var_resp.to_json_string().contains("\"extensions\""));
    let builtin_json = json(&server, r#"{ num(n: "nope") }"#);
    assert!(!builtin_json.contains("\"extensions\""), "{builtin_json}");

    // Confirm `scalar_impl` and built-in errors never hit `transform_field_error`.
    assert_eq!(*transformer_hits.lock().unwrap(), 0);
}
