//! `Tester` and `TestResponse`: requests, extraction, and what every
//! assertion says when it fails.

use crate::panic_message;

use artemis_server::{Error, Server, Value};
use artemis_test::{ExpectedError, Tester, block_on};

struct Viewer(&'static str);

fn tester() -> Tester {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                product(sku: ID!): Product
                products: [Product!]!
                me: String
                tenant: String
                version: Int
            }
            type Product { sku: ID! stock: Int! tags: [String!]! }
            ",
        )
        .query("product", |ctx| {
            let sku: String = ctx.arg("sku")?;
            if sku == "nope" {
                return Err(Error::new(format!("no product {sku:?}")).with_code("NOT_FOUND"));
            }
            Ok(product(&sku, 3))
        })
        .query("products", |_| {
            Ok(vec![product("apollo-1", 3), product("gemini-7", 0)])
        })
        .query("me", |ctx| Ok(ctx.data_opt::<Viewer>().map(|v| v.0)))
        .query("tenant", |ctx| {
            Ok(ctx
                .request_extensions()
                .and_then(|e| e.get("tenant"))
                .and_then(Value::as_str)
                .map(str::to_owned))
        })
        .query("version", |_| Ok(2))
        .build()
        .expect("valid server");
    Tester::new(server)
}

fn product(sku: &str, stock: i64) -> Value {
    Value::object([
        ("sku", Value::from(sku)),
        ("stock", Value::from(stock)),
        ("tags", Value::List(vec![Value::from("space")])),
    ])
}

/// The message of the panic `f` raises.
#[test]
fn builds_requests_like_a_transport() {
    let t = tester();
    let r = t
        .query(
            "query Q($sku: ID!) { product(sku: $sku) { sku } me tenant } query Other { version }",
        )
        .operation_name("Q")
        .variables_json(r#"{"sku":"apollo-1"}"#)
        .data(Viewer("ada"))
        .extension("tenant", "acme")
        .execute_blocking();
    r.assert_ok()
        .assert_data(r#"{"product":{"sku":"apollo-1"},"me":"ada","tenant":"acme"}"#);
    // The same request by hand.
    let by_hand = block_on(
        t.server().execute(
            artemis_server::Request::new(
                "query Q($sku: ID!) { product(sku: $sku) { sku } me tenant } query Other { version }",
            )
            .operation_name("Q")
            .variable("sku", "apollo-1")
            .data(Viewer("ada"))
            .extensions([("tenant".to_owned(), Value::from("acme"))].into_iter().collect()),
        ),
    );
    assert_eq!(r.response(), &by_hand);
}

#[test]
fn typed_extraction() {
    let r = tester().execute_blocking("{ products { sku stock tags } }");
    assert_eq!(r.get::<String>("products.1.sku"), "gemini-7");
    assert_eq!(r.get::<i64>("products.0.stock"), 3);
    assert_eq!(r.get::<Vec<String>>("products.0.tags"), ["space"]);
    assert_eq!(r.get::<Option<i64>>("products.1.stock"), Some(0));
    assert_eq!(r.get_ref::<&str>("products.0.sku"), "apollo-1");
    assert_eq!(r.get_ref::<&[Value]>("products").len(), 2);
    assert_eq!(r.get_value("products.0.stock"), &Value::Int(3));
    assert!(r.try_get::<bool>("products.0.sku").is_err());
}

#[test]
fn extraction_failures_say_where_and_why() {
    let r = tester().execute_blocking("{ products { sku stock } }");
    assert_eq!(
        panic_message(|| {
            r.get_value("products.2.sku");
        }),
        "no value at `products.2.sku`: `products` resolved, then index 2 is out of bounds (the list has 2 items)\n\
         response: {\"data\":{\"products\":[{\"sku\":\"apollo-1\",\"stock\":3},{\"sku\":\"gemini-7\",\"stock\":0}]}}"
    );
    let message = panic_message(|| {
        r.get::<i64>("products.0.sku");
    });
    assert!(
        message.starts_with(
            "the value at `products.0.sku` is not a `i64`: expected Int, found String (it is a string \"apollo-1\")\n"
        ),
        "{message}"
    );
    let message = panic_message(|| {
        r.get_value("products.0.price");
    });
    assert!(
        message.starts_with(
            "no value at `products.0.price`: `products.0` resolved, then the object has no field `price` (fields: sku, stock)"
        ),
        "{message}"
    );
}

#[test]
fn error_assertions() {
    let t = tester();
    let r = t.execute_blocking(r#"{ product(sku: "nope") { sku } version }"#);
    r.assert_error(
        ExpectedError::message(r#"no product "nope""#)
            .path("product")
            .code("NOT_FOUND"),
    )
    .assert_error(ExpectedError::message_containing("no product"))
    .assert_error(ExpectedError::any().path("product"))
    .assert_errors(&[ExpectedError::any().code("NOT_FOUND")])
    .assert_data(r#"{"product":null,"version":2}"#)
    .assert_data_at("version", "2")
    .assert_json(
        r#"{"errors":[{"message":"no product \"nope\"","locations":[{"line":1,"column":3}],"path":["product"],"extensions":{"code":"NOT_FOUND"}}],
            "data":{"product":null,"version":2}}"#,
    );
    t.execute_blocking("{ product { sku } }")
        .assert_request_error()
        .assert_error(ExpectedError::message_containing("argument \"sku\"").path(""));
}

#[test]
fn assert_ok_lists_the_errors() {
    let r = tester().execute_blocking(r#"{ product(sku: "nope") { sku } }"#);
    assert_eq!(
        panic_message(|| {
            r.assert_ok();
        }),
        "expected no errors, got 1:\n  [0] \"no product \\\"nope\\\"\" at `product` extensions {\"code\":\"NOT_FOUND\"}\n\
         response: {\"errors\":[{\"message\":\"no product \\\"nope\\\"\",\"locations\":[{\"line\":1,\"column\":3}],\"path\":[\"product\"],\"extensions\":{\"code\":\"NOT_FOUND\"}}],\"data\":{\"product\":null}}"
    );
}

#[test]
fn assert_error_says_which_parts_mismatched() {
    let r = tester().execute_blocking(r#"{ product(sku: "nope") { sku } }"#);
    let message = panic_message(|| {
        r.assert_error(
            ExpectedError::message(r#"no product "nope""#)
                .path("products")
                .code("GONE"),
        );
    });
    assert!(
        message.starts_with(
            "expected an error {message \"no product \\\"nope\\\"\", path `products`, code \"GONE\"}\n\
             but none of the 1 errors matched:\n\
             \x20 [0] \"no product \\\"nope\\\"\" at `product` extensions {\"code\":\"NOT_FOUND\"}\n\
             \x20     mismatched: path, extensions.code\n\
             response: "
        ),
        "{message}"
    );
    let ok = tester().execute_blocking("{ version }");
    assert!(
        panic_message(|| {
            ok.assert_error(ExpectedError::any());
        })
        .starts_with("expected an error {any}\nbut the response has no errors\n")
    );
    let message = panic_message(|| {
        r.assert_errors(&[ExpectedError::any(), ExpectedError::any()]);
    });
    assert!(
        message.starts_with("expected 2 errors, got 1:\n  [0] "),
        "{message}"
    );
    let message = panic_message(|| {
        r.assert_errors(&[ExpectedError::message_containing("product").code("X")]);
    });
    assert!(
        message.starts_with(
            "error [0] does not match {message containing \"product\", code \"X\"}\n  got \"no product \\\"nope\\\"\" at `product` extensions {\"code\":\"NOT_FOUND\"}\n  mismatched: extensions.code\n"
        ),
        "{message}"
    );
}

#[test]
fn data_assertions_show_the_first_difference() {
    let r = tester().execute_blocking("{ products { sku stock } }");
    let message = panic_message(|| {
        r.assert_data(
            r#"{"products":[{"sku":"apollo-1","stock":3},{"sku":"gemini-7","stock":1}]}"#,
        );
    });
    assert!(
        message.starts_with(
            "`data` differs at `products.1.stock`\n  \
             expected: {\"products\":[{\"sku\":\"apollo-1\",\"stock\":3},{\"sku\":\"gemini-7\",\"stock\":1}]}\n    \
             actual: {\"products\":[{\"sku\":\"apollo-1\",\"stock\":3},{\"sku\":\"gemini-7\",\"stock\":0}]}\n"
        ),
        "{message}"
    );
    // Key order is part of the result.
    let message = panic_message(|| {
        r.assert_data_at("products.0", r#"{"stock":3,"sku":"apollo-1"}"#);
    });
    assert!(
        message.starts_with("the value at `products.0` differs\n"),
        "{message}"
    );
    let message = panic_message(|| {
        r.assert_json(r#"{"data":{}}"#);
    });
    assert!(
        message.starts_with("the response differs at `data`\n"),
        "{message}"
    );
    assert_eq!(
        panic_message(|| {
            r.assert_data("{nope");
        }),
        "the expected value is not JSON (expected a string key at byte 1): {nope"
    );
    let request_error = tester().execute_blocking("{ nope }");
    assert!(
        panic_message(|| {
            request_error.data();
        })
        .starts_with("the response has no `data` (a request error)\nresponse: {\"errors\":")
    );
    assert!(
        panic_message(|| {
            r.assert_request_error();
        })
        .starts_with("expected a request error (errors and no `data`)\n")
    );
    let empty = artemis_test::TestResponse::new(artemis_server::Response::new(None, Vec::new()));
    assert!(
        panic_message(|| {
            empty.assert_request_error();
        })
        .starts_with("expected a request error (errors and no `data`)\n")
    );
}

#[tokio::test]
async fn works_under_tokio_with_await() {
    let t = tester();
    t.execute("{ version }")
        .await
        .assert_data(r#"{"version":2}"#);
    t.query("{ me }")
        .data(Viewer("bob"))
        .execute()
        .await
        .assert_data_at("me", r#""bob""#);
}
