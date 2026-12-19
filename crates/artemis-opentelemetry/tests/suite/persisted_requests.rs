//! The OpenTelemetry instrumentation has a `REQUEST` hook but never supplies
//! a document (`Instrumentation::supplies_documents` is `false`), so a
//! server with only it installed does not claim to handle requests without
//! `query` text: `artemis-axum` answers a hash-only APQ request with
//! `PERSISTED_QUERY_NOT_SUPPORTED` (the answer Apollo Router falls back on)
//! instead of passing it to execution, which answered
//! `expected a definition, found <EOF>`.

use artemis_axum::GraphQL;
use artemis_core::Instrumentation;
use artemis_opentelemetry::OpenTelemetryInstrumentation;
use artemis_server::{ApqConfig, Server, ServerBuilder, codes, sha256_hex};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tower::ServiceExt;

fn instrumentation() -> OpenTelemetryInstrumentation<opentelemetry_sdk::trace::SdkTracer> {
    OpenTelemetryInstrumentation::new(SdkTracerProvider::builder().build().tracer("test"))
}

fn builder() -> ServerBuilder {
    Server::builder()
        .sdl("type Query { hello: String! }")
        .query("hello", |_| Ok("hi"))
        .instrumentation(instrumentation())
}

async fn post(server: Server, body: String) -> (StatusCode, String) {
    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = GraphQL::new(server).oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn hash_only() -> String {
    format!(
        r#"{{"extensions":{{"persistedQuery":{{"version":1,"sha256Hash":"{}"}}}}}}"#,
        sha256_hex(b"{ hello }")
    )
}

#[test]
fn the_instrumentation_supplies_no_documents() {
    let inst = instrumentation();
    assert!(
        inst.phases()
            .contains(artemis_core::InstrumentationPhases::REQUEST)
    );
    assert!(!inst.supplies_documents());
    assert!(!builder().build().unwrap().handles_persisted_requests());
    assert!(
        builder()
            .apq(ApqConfig::default())
            .build()
            .unwrap()
            .handles_persisted_requests()
    );
}

#[tokio::test]
async fn a_hash_only_request_is_answered_not_supported() {
    let (status, body) = post(builder().build().unwrap(), hash_only()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body.contains(codes::PERSISTED_QUERY_NOT_SUPPORTED),
        "{body}"
    );
    assert!(!body.contains("expected a definition"), "{body}");

    // With APQ installed too, the hash is looked up (and not found).
    let server = builder().apq(ApqConfig::default()).build().unwrap();
    let (status, body) = post(server, hash_only()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("PERSISTED_QUERY_NOT_FOUND"), "{body}");
}
