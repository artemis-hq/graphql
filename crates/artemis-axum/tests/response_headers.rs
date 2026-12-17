//! Integration tests for outbound HTTP response header propagation and
//! `CacheControlInstrumentation` through `artemis_axum::GraphQL` and
//! `GraphQLRequest` / `GraphQLResponse`.

use std::sync::Arc;

use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse, ResponseFormat};
use artemis_core::{
    ExecutionInfo, ExecutionResponse, Instrumentation, InstrumentationPhases, RequestAction,
    RequestContext, RequestEndContext,
};
use artemis_server::{
    ApqConfig, CACHE_CONTROL_DIRECTIVE_SDL, CacheControlOptions, Error, OperationManifest, Server,
    TrustedOperationsConfig, Value, persisted_query_not_found_response, sha256_hex,
};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::post;
use http::header::{ALLOW, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, VARY};
use http::{HeaderValue, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

fn post_graphql(body: &str) -> Request<Body> {
    Request::post("/graphql")
        .header(CONTENT_TYPE, "application/json")
        .header("accept", "application/graphql-response+json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

#[tokio::test]
async fn resolver_sync_and_async_headers_propagate_through_graphql_service() {
    let server = Server::builder()
        .sdl("type Query { syncField: String! asyncField: String! }")
        .query("syncField", |ctx| {
            ctx.set_response_header("x-sync", "yes");
            ctx.append_response_header("vary", "Accept-Encoding");
            Ok("sync-ok")
        })
        .query("asyncField", |ctx| {
            let headers = ctx.response_headers();
            Ok(async move {
                tokio::task::yield_now().await;
                headers.insert("x-async", "done");
                headers.append("vary", "Authorization");
                Ok("async-ok")
            })
        })
        .build()
        .unwrap();

    let app = Router::new().route_service("/graphql", GraphQL::new(server));

    // POST
    let resp = app
        .clone()
        .oneshot(post_graphql(r#"{"query":"{ syncField asyncField }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-sync"], "yes");
    assert_eq!(resp.headers()["x-async"], "done");
    let vary_values: Vec<&str> = resp
        .headers()
        .get_all(VARY)
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(vary_values, vec!["Accept-Encoding", "Authorization"]);

    // GET
    let get_req = Request::get("/graphql?query=%7B%20syncField%20%7D")
        .header("accept", "application/graphql-response+json")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(get_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-sync"], "yes");

    // HEAD preserves all response headers without body.
    let head_req = Request::head("/graphql?query=%7B%20syncField%20%7D")
        .header("accept", "application/graphql-response+json")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(head_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-sync"], "yes");
    assert!(resp.headers().contains_key(CONTENT_LENGTH));
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn transport_invariants_and_invalid_headers_are_protected() {
    struct HeaderTamperer;
    impl Instrumentation for HeaderTamperer {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST.union(InstrumentationPhases::EXECUTE)
        }
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, response: &mut ExecutionResponse) {
            // Attempt to overwrite transport-owned headers and inject invalid values.
            response.set_header("content-type", "text/plain");
            response.append_header("content-type", "text/html");
            response.set_header("allow", "DELETE");
            response.set_header("content-length", "999999");
            response.set_header("content-encoding", "gzip");
            response.set_header("transfer-encoding", "gzip");
            response.set_header("bad header name", "val");
            response.set_header("x-bad-val", "line1\r\nline2");
            response.set_header("x-valid", "kept");
        }
    }

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .instrumentation(HeaderTamperer)
        .build()
        .unwrap();

    let app = Router::new().route_service("/graphql", GraphQL::new(server));
    let resp = app
        .oneshot(post_graphql(r#"{"query":"{ ok }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[CONTENT_TYPE],
        "application/graphql-response+json; charset=utf-8"
    );
    assert_eq!(resp.headers().get_all(CONTENT_TYPE).iter().count(), 1);
    assert!(resp.headers().get(ALLOW).is_none());
    assert!(resp.headers().get(CONTENT_LENGTH).is_none());
    assert!(resp.headers().get("content-encoding").is_none());
    assert!(resp.headers().get("transfer-encoding").is_none());
    assert!(resp.headers().get("x-bad-val").is_none());
    assert_eq!(resp.headers()["x-valid"], "kept");
}

#[tokio::test]
async fn apq_cache_control_takes_precedence_over_custom_headers() {
    struct ShortCircuitApq;
    impl Instrumentation for ShortCircuitApq {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST
        }
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            RequestAction::Respond(
                persisted_query_not_found_response()
                    .with_header("cache-control", "max-age=999, public")
                    .with_header("x-short-circuit", "yes"),
            )
        }
    }

    // 1. Direct GraphQLResponse with conflicting Cache-Control on an APQ retry:
    //    transport's `private, no-cache, must-revalidate` must win, while
    //    unrelated custom headers still propagate.
    let tampered_apq = persisted_query_not_found_response()
        .with_header("cache-control", "max-age=3600, public")
        .with_appended_header("cache-control", "public")
        .with_header("x-hook-ran", "1");
    let http_resp =
        GraphQLResponse::new(tampered_apq, ResponseFormat::GraphQLResponseJson).into_response();
    assert_eq!(http_resp.status(), StatusCode::OK);
    assert_eq!(
        http_resp.headers()[CACHE_CONTROL],
        "private, no-cache, must-revalidate"
    );
    assert_eq!(http_resp.headers().get_all(CACHE_CONTROL).iter().count(), 1);
    assert_eq!(http_resp.headers()["x-hook-ran"], "1");

    // 2. End-to-end APQ miss -> register -> hash-only APQ hit with @cacheControl:
    let server = Server::builder()
        .sdl("type Query { hello: String! @cacheControl(maxAge: 60) }")
        .query("hello", |_| Ok("world"))
        .apq(ApqConfig::default())
        .cache_control(CacheControlOptions::new())
        .build()
        .unwrap();

    let app = Router::new().route_service("/graphql", GraphQL::new(server));
    let query = "{ hello }";
    let hash = sha256_hex(query.as_bytes());
    let miss_body =
        format!(r#"{{"extensions":{{"persistedQuery":{{"version":1,"sha256Hash":"{hash}"}}}}}}"#);
    // Miss: 200 + private, no-cache, must-revalidate.
    let resp = app.clone().oneshot(post_graphql(&miss_body)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[CACHE_CONTROL],
        "private, no-cache, must-revalidate"
    );

    // Register via APQ -> executes and returns max-age=60, public.
    let reg_body = format!(
        r#"{{"query":"{query}","extensions":{{"persistedQuery":{{"version":1,"sha256Hash":"{hash}"}}}}}}"#
    );
    let resp = app.clone().oneshot(post_graphql(&reg_body)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[CACHE_CONTROL], "max-age=60, public");

    // Hash-only APQ hit -> executes cached AST and returns max-age=60, public.
    let resp = app.clone().oneshot(post_graphql(&miss_body)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[CACHE_CONTROL], "max-age=60, public");

    // 3. Instrumentation short-circuiting with a persisted-query error +
    //    conflicting Cache-Control header through `GraphQL` service:
    let sc_server = Server::builder()
        .sdl("type Query { hello: String! }")
        .query("hello", |_| Ok("world"))
        .instrumentation(ShortCircuitApq)
        .build()
        .unwrap();
    let sc_app = Router::new().route_service("/graphql", GraphQL::new(sc_server));
    let resp = sc_app
        .oneshot(post_graphql(r#"{"query":"{ hello }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[CACHE_CONTROL],
        "private, no-cache, must-revalidate"
    );
    assert_eq!(resp.headers()["x-short-circuit"], "yes");

    // 4. Trusted-store miss (`PERSISTED_QUERY_NOT_IN_LIST`): 400 + private, no-cache, must-revalidate.
    let mut manifest = OperationManifest::new();
    manifest.insert("known", "{ hello }");
    let trusted_server = Server::builder()
        .sdl("type Query { hello: String! @cacheControl(maxAge: 60) }")
        .query("hello", |_| Ok("world"))
        .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
        .cache_control(CacheControlOptions::new())
        .build()
        .unwrap();
    let trusted_app = Router::new().route_service("/graphql", GraphQL::new(trusted_server));
    let resp = trusted_app
        .oneshot(post_graphql(r#"{"documentId":"unknown"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        resp.headers()[CACHE_CONTROL],
        "private, no-cache, must-revalidate"
    );
}

#[tokio::test]
async fn error_responses_propagate_custom_headers_without_caching_errors() {
    struct RequestTag;
    impl Instrumentation for RequestTag {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST
        }
        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            response: Option<&mut ExecutionResponse>,
        ) {
            if let Some(resp) = response {
                resp.set_header("x-request-tagged", "true");
            }
        }
    }

    let server = Server::builder()
        .sdl("type Query { fail: String @cacheControl(maxAge: 60) }")
        .cache_control(CacheControlOptions::new())
        .instrumentation(RequestTag)
        .query("fail", |ctx| {
            ctx.set_response_header("x-from-resolver", "before-err");
            Err::<String, _>(Error::new("exploded"))
        })
        .build()
        .unwrap();

    let app = Router::new().route_service("/graphql", GraphQL::new(server));

    // Field error: 200 with data + errors, resolver & instrumentation headers present, NO Cache-Control.
    let resp = app
        .clone()
        .oneshot(post_graphql(r#"{"query":"{ fail }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-from-resolver"], "before-err");
    assert_eq!(resp.headers()["x-request-tagged"], "true");
    assert!(resp.headers().get(CACHE_CONTROL).is_none());

    // Request/validation error: 400 without data, instrumentation header present, NO Cache-Control.
    let resp = app
        .oneshot(post_graphql(r#"{"query":"{ nonexistent }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(resp.headers()["x-request-tagged"], "true");
    assert!(resp.headers().get(CACHE_CONTROL).is_none());
}

#[tokio::test]
async fn cache_control_and_on_response_hook_end_to_end_with_federation() {
    async fn manual_handler(
        State(server): State<Arc<Server>>,
        req: GraphQLRequest,
    ) -> GraphQLResponse {
        req.execute(&server).await
    }

    let server = Server::builder()
        .sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])

            type Product @key(fields: "id") @cacheControl(maxAge: 120) {
                id: ID!
                name: String!
            }
            type Query {
                catalog: [Product!]!
            }
            "#,
        )
        .cache_control(CacheControlOptions::new())
        .query("catalog", |_| {
            Ok(Value::List(vec![Value::object([
                ("id", Value::from("p1")),
                ("name", Value::from("Desk")),
            ])]))
        })
        .entity("Product", |_ctx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Desk")),
            ]))
        })
        .build()
        .unwrap();

    let graphql = GraphQL::new(server.clone()).on_response(|gql, http_resp| {
        let status_label = if gql.is_ok() { "ok" } else { "err" };
        http_resp
            .headers_mut()
            .insert("x-gql-status", HeaderValue::from_static(status_label));
    });

    let app = Router::new().route_service("/graphql", graphql);

    // Normal query gets Cache-Control from @cacheControl + x-gql-status from on_response.
    let resp = app
        .clone()
        .oneshot(post_graphql(r#"{"query":"{ catalog { id name } }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[CACHE_CONTROL], "max-age=120, public");
    assert_eq!(resp.headers()["x-gql-status"], "ok");

    // Federated _entities query gets Cache-Control from concrete Product type.
    let entities_body = r#"{
        "query": "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { id name } } }",
        "variables": { "reps": [{ "__typename": "Product", "id": "p1" }] }
    }"#;
    let resp = app
        .clone()
        .oneshot(post_graphql(entities_body))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[CACHE_CONTROL], "max-age=120, public");
    assert_eq!(resp.headers()["x-gql-status"], "ok");

    // Validation error triggers on_response with status "err".
    let resp = app
        .oneshot(post_graphql(r#"{"query":"{ badField }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(resp.headers().get(CACHE_CONTROL).is_none());
    assert_eq!(resp.headers()["x-gql-status"], "err");

    // Manual GraphQLRequest / GraphQLResponse extractor also propagates Cache-Control automatically.
    let manual_app = Router::new()
        .route("/graphql", post(manual_handler))
        .with_state(Arc::new(server));
    let resp = manual_app
        .oneshot(post_graphql(r#"{"query":"{ catalog { id } }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[CACHE_CONTROL], "max-age=120, public");
}

#[tokio::test]
async fn zero_header_fast_path_leaves_only_content_type() {
    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .build()
        .unwrap();

    let app = Router::new().route_service("/graphql", GraphQL::new(server));
    let resp = app
        .oneshot(post_graphql(r#"{"query":"{ ok }"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().len(), 1);
    assert_eq!(
        resp.headers()[CONTENT_TYPE],
        "application/graphql-response+json; charset=utf-8"
    );
}
