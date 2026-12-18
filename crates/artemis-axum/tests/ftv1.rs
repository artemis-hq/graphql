//! End-to-end HTTP tests for Apollo federated tracing (`ftv1`) through
//! `artemis-axum`: automatic header translation in [`GraphQL`] and
//! [`GraphQLRequest::execute`] when `.federated_tracing(...)` is enabled,
//! [`GraphQLRequest::federated_trace`] for [`GraphQLRequest::into_parts`], and
//! the [`federated_tracing_request`] helper for custom handlers.

use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse, federated_tracing_request};
use artemis_core::{Value, json};
use artemis_server::{FederatedTracingOptions, Ftv1Trace, Server, decode_ftv1};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::routing::post;
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

fn federated_server() -> Server {
    Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: String! }
            type Product @key(fields: "upc") {
                upc: String!
                name: String!
            }
            "#,
        )
        .query("ping", |_| Ok("pong"))
        .entity("Product", |_ctx, rep| {
            let upc = rep.get("upc").and_then(Value::as_str).unwrap_or("");
            Ok(Value::object([
                ("upc", Value::from(upc)),
                ("name", Value::String(format!("Widget {upc}"))),
            ]))
        })
        .federated_tracing(FederatedTracingOptions::new())
        .build()
        .expect("valid federated server")
}

fn decode_response_ftv1(body: &[u8]) -> Option<Ftv1Trace> {
    let text = std::str::from_utf8(body).expect("utf-8 json");
    let parsed = json::parse(text).expect("valid json");
    let ftv1 = parsed
        .as_object()?
        .get("extensions")?
        .as_object()?
        .get("ftv1")?
        .as_str()?;
    Some(decode_ftv1(ftv1).expect("valid ftv1 trace"))
}

#[tokio::test]
async fn graphql_service_forwards_ftv1_header_end_to_end() {
    let app = Router::new().route_service("/graphql", GraphQL::new(federated_server()));

    let entities_body = r#"{
        "query": "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { upc name } } }",
        "variables": { "reps": [{ "__typename": "Product", "upc": "p1" }] }
    }"#;

    // 1. With `apollo-federation-include-trace: ftv1` -> decoded protobuf trace in extensions.ftv1.
    let traced_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(entities_body))
        .unwrap();
    let traced_resp = app.clone().oneshot(traced_req).await.unwrap();
    assert_eq!(traced_resp.status(), StatusCode::OK);
    let traced_bytes = traced_resp.into_body().collect().await.unwrap().to_bytes();
    let trace = decode_response_ftv1(&traced_bytes).expect("extensions.ftv1 present");
    assert!(trace.start_time.is_some());
    assert!(trace.end_time.is_some());
    let root = trace.root.expect("root");
    let entities = root.child_field("_entities").expect("_entities node");
    assert_eq!(entities.parent_type, "Query");
    let idx0 = entities.child_index(0).expect("index 0 node");
    assert!(idx0.child_field("name").is_some());

    // 2. Without the header (or with an unsupported value) -> no extensions.ftv1.
    let plain_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .body(Body::from(entities_body))
        .unwrap();
    let plain_resp = app.clone().oneshot(plain_req).await.unwrap();
    assert_eq!(plain_resp.status(), StatusCode::OK);
    let plain_bytes = plain_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(decode_response_ftv1(&plain_bytes).is_none());

    let wrong_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .header("apollo-federation-include-trace", "ftv2")
        .body(Body::from(entities_body))
        .unwrap();
    let wrong_resp = app.clone().oneshot(wrong_req).await.unwrap();
    assert_eq!(wrong_resp.status(), StatusCode::OK);
    let wrong_bytes = wrong_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(decode_response_ftv1(&wrong_bytes).is_none());

    // 3. Request error with the header -> 400 response still includes error trace in extensions.ftv1.
    let bad_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(r#"{"query":"{ unknownField }"}"#))
        .unwrap();
    let bad_resp = app.oneshot(bad_req).await.unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_bytes = bad_resp.into_body().collect().await.unwrap().to_bytes();
    let err_trace = decode_response_ftv1(&bad_bytes).expect("error trace present");
    assert_eq!(err_trace.root.unwrap().errors.len(), 1);
}

#[tokio::test]
async fn graphql_request_extractor_forwards_ftv1_header_automatically() {
    async fn handler(State(server): State<Server>, req: GraphQLRequest) -> GraphQLResponse {
        req.execute(&server).await
    }

    let app = Router::new()
        .route("/graphql", post(handler).get(handler))
        .with_state(federated_server());

    // 1. POST with `apollo-federation-include-trace: ftv1` -> automatic trace, no HeaderMap.
    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(r#"{"query":"{ ping }"}"#))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let trace = decode_response_ftv1(&bytes).expect("extensions.ftv1 via GraphQLRequest POST");
    assert!(trace.root.unwrap().child_field("ping").is_some());

    // 2. GET with `apollo-federation-include-trace: ftv1` -> automatic trace as well.
    let get_req = Request::get("/graphql?query=%7B%20ping%20%7D")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::empty())
        .unwrap();
    let get_resp = app.clone().oneshot(get_req).await.unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_bytes = get_resp.into_body().collect().await.unwrap().to_bytes();
    let get_trace =
        decode_response_ftv1(&get_bytes).expect("extensions.ftv1 via GraphQLRequest GET");
    assert!(get_trace.root.unwrap().child_field("ping").is_some());

    // 3. Without the header (or unsupported value) -> no extensions.ftv1.
    let plain_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"query":"{ ping }"}"#))
        .unwrap();
    let plain_resp = app.clone().oneshot(plain_req).await.unwrap();
    assert_eq!(plain_resp.status(), StatusCode::OK);
    let plain_bytes = plain_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(decode_response_ftv1(&plain_bytes).is_none());

    let wrong_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("apollo-federation-include-trace", "ftv2")
        .body(Body::from(r#"{"query":"{ ping }"}"#))
        .unwrap();
    let wrong_resp = app.oneshot(wrong_req).await.unwrap();
    assert_eq!(wrong_resp.status(), StatusCode::OK);
    let wrong_bytes = wrong_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(decode_response_ftv1(&wrong_bytes).is_none());

    // 4. Server without federated tracing enabled does not attach FederatedTracingRequest.
    let untraced_server = Server::builder()
        .sdl("type Query { hasTrace: Boolean! }")
        .query("hasTrace", |ctx| {
            Ok(ctx
                .data_opt::<artemis_server::FederatedTracingRequest>()
                .is_some())
        })
        .build()
        .expect("valid server");
    let untraced_app = Router::new()
        .route("/graphql", post(handler))
        .with_state(untraced_server);
    let untraced_req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(r#"{"query":"{ hasTrace }"}"#))
        .unwrap();
    let untraced_resp = untraced_app.oneshot(untraced_req).await.unwrap();
    assert_eq!(untraced_resp.status(), StatusCode::OK);
    let untraced_bytes = untraced_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(
        std::str::from_utf8(&untraced_bytes).unwrap(),
        r#"{"data":{"hasTrace":false}}"#
    );
}

#[tokio::test]
async fn graphql_request_into_parts_exposes_federated_trace() {
    async fn handler(State(server): State<Server>, req: GraphQLRequest) -> GraphQLResponse {
        let trace = req.federated_trace();
        let (mut request, format) = req.into_parts();
        if server.has_federated_tracing()
            && let Some(trace) = trace
        {
            request = request.data(trace);
        }
        GraphQLResponse::new(server.execute(request).await, format)
    }

    let app = Router::new()
        .route("/graphql", post(handler))
        .with_state(federated_server());

    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(r#"{"query":"{ ping }"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let trace = decode_response_ftv1(&bytes).expect("extensions.ftv1 via into_parts");
    assert!(trace.root.unwrap().child_field("ping").is_some());
}

#[tokio::test]
async fn graphql_request_extractor_with_helper_produces_ftv1_trace() {
    async fn handler(
        State(server): State<Server>,
        headers: HeaderMap,
        req: GraphQLRequest,
    ) -> GraphQLResponse {
        let (mut request, format) = req.into_parts();
        if let Some(trace) = federated_tracing_request(&headers) {
            request = request.data(trace);
        }
        GraphQLResponse::new(server.execute(request).await, format)
    }

    let app = Router::new()
        .route("/graphql", post(handler))
        .with_state(federated_server());

    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("apollo-federation-include-trace", "ftv1")
        .body(Body::from(r#"{"query":"{ ping }"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let trace = decode_response_ftv1(&bytes).expect("extensions.ftv1 via GraphQLRequest");
    assert!(trace.root.unwrap().child_field("ping").is_some());
}
