//! Error mapping from Rust errors to GraphQL errors with extensions.

use std::fmt;
use std::sync::{Arc, Mutex};

use crate::common::{json, run};
use artemis_server::{
    Error, FieldError, PathSegment, Request, Server, ServerBuilder, ToFieldError, Value, codes,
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
