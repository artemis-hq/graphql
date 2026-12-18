//! End-to-end: the subgraph's HTTP routes (`app`) driven in process with
//! `artemis-test`'s `HttpTester` — GraphQL over HTTP exactly as a client
//! sends it, without a socket — plus one boot on an ephemeral loopback
//! port, exercised over real HTTP/1.1 with a hyper client.

use std::sync::Arc;

use artemis_example_subgraph::{Inventory, SCHEMA, USER_HEADER, app, serve};
use artemis_server::Value;
use artemis_test::http::HttpTester;
use artemis_test::{EntityRepresentation, ExpectedError, Tester};
use axum::Router;
use axum::body::Body;
use http_body_util::{BodyExt, Full};
use hyper::StatusCode;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use tokio::sync::oneshot;

const GQL: &str = "application/graphql-response+json; charset=utf-8";
const JSON: &str = "application/json; charset=utf-8";

/// The routes over a freshly seeded inventory.
fn subgraph() -> (HttpTester<Router>, Arc<Inventory>) {
    let inventory = Inventory::seeded();
    let app = app(&inventory).expect("valid subgraph");
    (HttpTester::new(app), inventory)
}

#[tokio::test]
async fn query_with_dataloader_and_custom_scalar() {
    let (http, inventory) = subgraph();
    let before = inventory.warehouse_batches();
    let r = http
        .post("{ products { sku name stock updatedAt warehouse { code city } } }")
        .send()
        .await;
    r.assert_status(200);
    assert_eq!(r.content_type(), GQL);
    let r = r.graphql();
    assert_eq!(r.get_ref::<&[Value]>("products").len(), 4);
    r.assert_data_at(
        "products.0",
        r#"{"sku":"apollo-1","name":"Lunar Module","stock":3,"updatedAt":"2024-01-01T00:00:00Z","warehouse":{"code":"HOU","city":"Houston"}}"#,
    );
    // Four products, two warehouses: one batch for the whole level.
    assert_eq!(inventory.warehouse_batches() - before, 1);

    // The scalar parses input too.
    let since = "query($s: DateTime) { products(updatedSince: $s) { sku } }";
    http.post(since)
        .variable("s", "2024-01-03T00:00:00Z")
        .send()
        .await
        .graphql()
        .assert_data(r#"{"products":[{"sku":"artemis-2"},{"sku":"gemini-7"}]}"#);
    let r = http.post(since).variable("s", "yesterday").send().await;
    r.assert_status(400);
    r.graphql()
        .assert_request_error()
        .assert_error(ExpectedError::message_containing("RFC 3339"));
}

#[tokio::test]
async fn mutation_with_context_and_mapped_errors() {
    let (http, _) = subgraph();
    let restock =
        "mutation($sku: ID!, $q: Int!) { restock(sku: $sku, quantity: $q) { sku stock } }";

    // Without the header: an UNAUTHENTICATED field error (data is null).
    let r = http
        .post(restock)
        .variables_json(r#"{"sku":"artemis-2","q":5}"#)
        .send()
        .await;
    r.assert_status(200);
    r.graphql()
        .assert_data("null")
        .assert_error(ExpectedError::any().path("restock").code("UNAUTHENTICATED"));

    let r = http
        .post(restock)
        .variables_json(r#"{"sku":"artemis-2","q":5}"#)
        .header(USER_HEADER, "ada")
        .send()
        .await;
    assert_eq!(
        r.text(),
        r#"{"data":{"restock":{"sku":"artemis-2","stock":5}}}"#
    );
    let r = http
        .post(r#"{ me { id } product(sku: "artemis-2") { stock } }"#)
        .header(USER_HEADER, "ada")
        .send()
        .await;
    assert_eq!(
        r.text(),
        r#"{"data":{"me":{"id":"ada"},"product":{"stock":5}}}"#
    );

    // Domain errors are mapped to codes; their messages are public.
    for (vars, code, message) in [
        (
            r#"{"sku":"nope","q":1}"#,
            "NOT_FOUND",
            "no product with SKU \"nope\"",
        ),
        (
            r#"{"sku":"apollo-1","q":0}"#,
            "BAD_USER_INPUT",
            "quantity must be positive, got 0",
        ),
    ] {
        let r = http
            .post(restock)
            .variables_json(vars)
            .header(USER_HEADER, "ada")
            .send()
            .await;
        r.assert_status(200);
        r.graphql()
            .assert_errors(&[ExpectedError::message(message).path("restock").code(code)]);
    }

    // The context hook can reject.
    http.post("{ me { id } }")
        .header(USER_HEADER, " ")
        .send()
        .await
        .assert_status(400);
}

#[tokio::test]
async fn federation_service_and_entities() {
    let (http, inventory) = subgraph();
    let sdl = http.post("{ _service { sdl } }").send().await.graphql();
    let sdl: String = sdl.get("_service.sdl");
    assert!(sdl.contains("type Product @key(fields: \"sku\")"), "{sdl}");
    assert!(!sdl.contains("_entities"), "{sdl}");

    // The served SDL is the schema file, and the executable schema has the
    // federation additions.
    let tester = Tester::new(artemis_example_subgraph::server(&inventory).unwrap());
    tester.assert_subgraph_sdl(&[SCHEMA]).await;

    let before = inventory.product_batches();
    let r = tester
        .entities(
            ["gemini-7", "missing", "apollo-1"]
                .map(|sku| EntityRepresentation::new("Product").field("sku", sku)),
            "... on Product { sku name warehouse { city } }",
        )
        .execute()
        .await;
    r.assert_ok().assert_data(
        r#"{"_entities":[{"sku":"gemini-7","name":"Gemini Capsule","warehouse":{"city":"Houston"}},null,{"sku":"apollo-1","name":"Lunar Module","warehouse":{"city":"Houston"}}]}"#,
    );
    // Three representations, one batch.
    assert_eq!(inventory.product_batches() - before, 1);

    // Over HTTP too, as the router sends it.
    let r = http
        .post("query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku } } }")
        .variable(
            "r",
            Value::List(vec![
                EntityRepresentation::new("Product")
                    .field("sku", "apollo-1")
                    .into(),
            ]),
        )
        .send()
        .await;
    assert_eq!(r.text(), r#"{"data":{"_entities":[{"sku":"apollo-1"}]}}"#);

    tester
        .entities(
            [EntityRepresentation::new("Product")],
            "... on Product { sku }",
        )
        .execute()
        .await
        .assert_error(ExpectedError::any().code("BAD_USER_INPUT"));
}

#[tokio::test]
async fn get_requests() {
    let (http, _) = subgraph();
    let r = http
        .get("query($sku: ID!) { product(sku: $sku) { name } }")
        .variable("sku", "artemis-1")
        .accept("application/json")
        .send()
        .await;
    r.assert_status(200);
    assert_eq!(r.content_type(), JSON);
    assert_eq!(r.text(), r#"{"data":{"product":{"name":"Orion Capsule"}}}"#);

    let r = http
        .get(r#"mutation { restock(sku: "apollo-1", quantity: 1) { stock } }"#)
        .header(USER_HEADER, "ada")
        .send()
        .await;
    r.assert_status(405);
    assert_eq!(r.header("allow"), Some("POST"));
    // The mutation did not run.
    let r = http
        .post(r#"{ product(sku: "apollo-1") { stock } }"#)
        .send()
        .await;
    assert_eq!(r.text(), r#"{"data":{"product":{"stock":3}}}"#);
}

#[tokio::test]
async fn both_response_media_types() {
    let (http, _) = subgraph();
    let invalid = "{ product { sku } }"; // missing required argument
    for accept in [
        Some("application/graphql-response+json"),
        Some("application/json"),
        None,
    ] {
        // A request error is 4xx for legacy clients too, labelled
        // application/graphql-response+json (GraphQL-over-HTTP draft §5.1, §5.4).
        let mut request = http.post(invalid);
        if let Some(accept) = accept {
            request = request.accept(accept);
        }
        let mut built = request.into_request();
        if accept.is_none() {
            built.headers_mut().remove("accept");
        }
        let r = http.send(built).await;
        assert_eq!(
            (r.status(), r.content_type()),
            (StatusCode::BAD_REQUEST, GQL)
        );
        r.graphql().assert_request_error();
    }

    let ok = r#"{ product(sku: "apollo-1") { sku } }"#;
    for (accept, ct) in [
        ("application/graphql-response+json", GQL),
        ("application/json", JSON),
        (
            "application/graphql-response+json, application/json;q=0.9",
            GQL,
        ),
    ] {
        let r = http.post(ok).accept(accept).send().await;
        assert_eq!((r.status(), r.content_type()), (StatusCode::OK, ct));
    }

    let r = http.post(ok).raw_body("{").send().await;
    assert_eq!(
        (r.status(), r.content_type()),
        (StatusCode::BAD_REQUEST, GQL)
    );
    http.post(ok)
        .accept("text/plain")
        .send()
        .await
        .assert_status(406);
}

#[tokio::test]
async fn health_and_routing() {
    let (http, _) = subgraph();
    let health = http
        .send(http::Request::get("/health").body(Body::empty()).unwrap())
        .await;
    assert_eq!(health.text(), "ok");
    let missing = http
        .send(http::Request::get("/nope").body(Body::empty()).unwrap())
        .await;
    missing.assert_status(404);
}

/// `serve` on a real loopback socket: one query and the health probe over
/// HTTP/1.1, then a graceful shutdown.
#[tokio::test]
async fn serves_over_loopback() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(serve(listener, Inventory::seeded(), async {
        let _ = rx.await;
    }));
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<bytes::Bytes>>();
    let request = hyper::Request::post(format!("http://{addr}/graphql"))
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .body(Full::from(
            r#"{"query":"{ product(sku: \"apollo-1\") { name } }"}"#,
        ))
        .unwrap();
    let response = client.request(request).await.expect("HTTP request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], GQL);
    // hyper frames the (exactly sized) body with a length.
    assert!(response.headers().contains_key("content-length"));
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        &body[..],
        br#"{"data":{"product":{"name":"Lunar Module"}}}"#
    );
    let health = client
        .request(
            hyper::Request::get(format!("http://{addr}/health"))
                .body(Full::default())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = health.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"ok");
    let _ = tx.send(());
    task.await.unwrap().unwrap();
}

/// Compose the subgraph's `_service { sdl }` with Apollo's `rover` into a
/// supergraph. Not run by default: needs `rover` on `PATH` (and network
/// access the first time, to download the composition plugin). Run with
/// `cargo test -p artemis-example-subgraph --test end_to_end -- --ignored`.
#[tokio::test]
#[ignore = "requires the `rover` CLI and network access to download composition"]
async fn rover_composes() {
    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let tester = Tester::new(artemis_example_subgraph::server(&Inventory::seeded()).unwrap());
    let sdl = tester.service_sdl().await;
    let dir = TempDir(
        std::env::temp_dir().join(format!("artemis-example-compose-{}", std::process::id())),
    );
    std::fs::create_dir_all(&dir.0).expect("temp dir");
    let sdl_path = dir.0.join("inventory.graphql");
    std::fs::write(&sdl_path, sdl).expect("write sdl");
    let config = format!(
        "federation_version: =2.3.2\nsubgraphs:\n  inventory:\n    routing_url: http://127.0.0.1:4001/graphql\n    schema:\n      file: {}\n",
        sdl_path.display()
    );
    let config_path = dir.0.join("supergraph.yaml");
    std::fs::write(&config_path, config).expect("write config");
    let output = std::process::Command::new("rover")
        .args([
            "supergraph",
            "compose",
            "--elv2-license",
            "accept",
            "--config",
        ])
        .arg(&config_path)
        .output()
        .expect("run rover");
    assert!(
        output.status.success(),
        "rover supergraph compose failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let supergraph = String::from_utf8_lossy(&output.stdout);
    assert!(supergraph.contains("join__Graph"));
    assert!(supergraph.contains("INVENTORY"));
}
