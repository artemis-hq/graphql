//! Regression tests for the findings of `spec/HttpRequest.tla`'s persisted
//! operations rows (`spec/README.md`, "Persisted operations"): each test
//! drives the real transport through the counterexample the model checker
//! printed. P-1 and P-2 failed before the fix; O-1 and O-2 are covered
//! exhaustively in `tests/get_mutation_guard.rs`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse};
use artemis_core::json;
use artemis_server::{
    ApqConfig, OperationManifest, Server, TrustedOperationsConfig, Value, codes, sha256_hex,
};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use http::header::{ACCEPT, ALLOW, CONTENT_TYPE};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

const BUMP: &str = "mutation { bump }";

/// A server whose only mutation counts how often it ran.
fn builder(bumps: &Arc<AtomicUsize>) -> artemis_server::ServerBuilder {
    let bumps = Arc::clone(bumps);
    Server::builder()
        .sdl("type Query { hello: String! } type Mutation { bump: Int! }")
        .query("hello", |_| Ok("hi"))
        .mutation("bump", move |_| {
            let n = bumps.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(i64::try_from(n).unwrap())
        })
}

async fn send_to<S>(service: S, req: Request<Body>) -> (StatusCode, http::HeaderMap, Value)
where
    S: tower::Service<
            Request<Body>,
            Response = axum::response::Response,
            Error = std::convert::Infallible,
        >,
{
    let resp = service.oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        json::parse_slice(&bytes).expect("JSON body"),
    )
}

fn post(body: &str) -> Request<Body> {
    Request::post("/graphql")
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/graphql-response+json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn get_req(uri: &str) -> Request<Body> {
    Request::get(uri)
        .header(ACCEPT, "application/graphql-response+json")
        .body(Body::empty())
        .unwrap()
}

fn code(body: &Value) -> Option<String> {
    let Value::Object(map) = body else {
        return None;
    };
    let Some(Value::List(errors)) = map.get("errors") else {
        return None;
    };
    let Some(Value::Object(error)) = errors.first() else {
        return None;
    };
    let Some(Value::Object(ext)) = error.get("extensions") else {
        return None;
    };
    match ext.get("code") {
        Some(Value::String(c)) => Some(c.clone()),
        _ => None,
    }
}

fn encode(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// P-1: an explicitly empty `query` with no persisted identifier is not a
/// persisted request. Before #53 it was executed (a syntax error, `400`);
/// #53 answered it `200 PERSISTED_QUERY_NOT_SUPPORTED`, telling the client
/// to retry with the full query it had just sent.
#[tokio::test]
async fn an_empty_query_is_a_request_error_not_an_apq_signal() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(builder(&bumps).build().unwrap());
    for req in [post(r#"{"query":""}"#), get_req("/graphql?query=")] {
        let (status, _, body) = send_to(service.clone(), req).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}", body.to_json_string());
        assert_ne!(
            code(&body).as_deref(),
            Some(codes::PERSISTED_QUERY_NOT_SUPPORTED),
            "{}",
            body.to_json_string()
        );
    }
    // A hash-only probe still gets the APQ fallback signal.
    let probe = format!(
        r#"{{"extensions":{{"persistedQuery":{{"version":1,"sha256Hash":"{}"}}}}}}"#,
        sha256_hex(b"{ hello }")
    );
    let (status, _, body) = send_to(service.clone(), post(&probe)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        code(&body).as_deref(),
        Some(codes::PERSISTED_QUERY_NOT_SUPPORTED)
    );
}

/// P-1 through the extractor.
#[tokio::test]
async fn an_empty_query_is_a_request_error_through_the_extractor() {
    async fn handler(State(server): State<Server>, request: GraphQLRequest) -> GraphQLResponse {
        request.execute(&server).await
    }
    let bumps = Arc::new(AtomicUsize::new(0));
    let app: Router = Router::new()
        .route("/graphql", get(handler).post(handler))
        .with_state(builder(&bumps).build().unwrap());
    let (status, _, body) = send_to(app, post(r#"{"query":""}"#)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{}", body.to_json_string());
    assert_ne!(
        code(&body).as_deref(),
        Some(codes::PERSISTED_QUERY_NOT_SUPPORTED)
    );
}

/// P-2: the `GraphQLRequest` extractor has no server when it decodes a GET,
/// so its mutation check only saw inline `query` text: a GET naming a
/// persisted mutation by `documentId` (or APQ hash) executed it.
#[tokio::test]
async fn the_extractor_refuses_a_persisted_mutation_over_get() {
    async fn handler(State(server): State<Server>, request: GraphQLRequest) -> GraphQLResponse {
        request.execute(&server).await
    }
    let bumps = Arc::new(AtomicUsize::new(0));
    let manifest = OperationManifest::new()
        .operation("bump-op", BUMP)
        .operation("hello-op", "{ hello }");
    let server = builder(&bumps)
        .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
        .build()
        .unwrap();
    let app: Router = Router::new()
        .route("/graphql", get(handler).post(handler))
        .with_state(server);

    let (status, headers, body) =
        send_to(app.clone(), get_req("/graphql?documentId=bump-op")).await;
    assert_eq!(
        status,
        StatusCode::METHOD_NOT_ALLOWED,
        "{}",
        body.to_json_string()
    );
    assert_eq!(headers.get(ALLOW).unwrap(), "POST");
    let head = Request::head("/graphql?documentId=bump-op")
        .header(ACCEPT, "application/graphql-response+json")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(head).await.unwrap();
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(bumps.load(Ordering::SeqCst), 0, "the mutation ran over GET");

    // A persisted query over GET and the mutation over POST still run.
    let (status, _, body) = send_to(app.clone(), get_req("/graphql?documentId=hello-op")).await;
    assert_eq!(status, StatusCode::OK, "{}", body.to_json_string());
    let (status, _, body) = send_to(app.clone(), post(r#"{"documentId":"bump-op"}"#)).await;
    assert_eq!(status, StatusCode::OK, "{}", body.to_json_string());
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// P-2 for an APQ hash through the extractor.
#[tokio::test]
async fn the_extractor_refuses_an_apq_mutation_over_get() {
    async fn handler(State(server): State<Server>, request: GraphQLRequest) -> GraphQLResponse {
        request.execute(&server).await
    }
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = builder(&bumps).apq(ApqConfig::default()).build().unwrap();
    let app: Router = Router::new()
        .route("/graphql", get(handler).post(handler))
        .with_state(server);
    let ext = format!(
        r#"{{"persistedQuery":{{"version":1,"sha256Hash":"{}"}}}}"#,
        sha256_hex(BUMP.as_bytes())
    );
    let (status, _, _) = send_to(
        app.clone(),
        post(&format!(r#"{{"query":"{BUMP}","extensions":{ext}}}"#)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bumps.load(Ordering::SeqCst), 1);

    let (status, headers, body) = send_to(
        app.clone(),
        get_req(&format!("/graphql?extensions={}", encode(&ext))),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::METHOD_NOT_ALLOWED,
        "{}",
        body.to_json_string()
    );
    assert_eq!(headers.get(ALLOW).unwrap(), "POST");
    assert_eq!(bumps.load(Ordering::SeqCst), 1, "the mutation ran over GET");
}

/// The WebSocket transport applies the same rule as HTTP
/// (`params::unsupported_persisted`, after the context hook): an empty
/// `query` is executed (a syntax error), and a refusing hook wins over
/// `PERSISTED_QUERY_NOT_SUPPORTED` (before, `NOT_SUPPORTED` was decided
/// before the hook ran, and for an empty `query` too).
#[cfg(feature = "ws")]
mod ws {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use artemis_axum::ws::GraphQLWs;
    use artemis_core::GraphQLError;
    use axum::extract::ws::Message;
    use futures_core::Stream;
    use futures_sink::Sink;
    use tokio::sync::mpsc;

    use super::*;

    struct Socket {
        rx: mpsc::UnboundedReceiver<Message>,
        tx: mpsc::UnboundedSender<Message>,
    }

    impl Stream for Socket {
        type Item = Result<Message, axum::Error>;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.rx.poll_recv(cx).map(|m| m.map(Ok))
        }
    }

    impl Sink<Message> for Socket {
        type Error = axum::Error;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            let _ = self.tx.send(item);
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    async fn exchange(ws: GraphQLWs, subscribe_payload: &str) -> String {
        let (c2s, rx) = mpsc::unbounded_channel();
        let (tx, mut s2c) = mpsc::unbounded_channel();
        let parts = http::Request::get("/ws").body(()).unwrap().into_parts().0;
        let task = tokio::spawn(async move { ws.serve(parts, Socket { rx, tx }).await });
        let mut recv = async || match tokio::time::timeout(Duration::from_secs(5), s2c.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Message::Text(t) => t.to_string(),
            other => panic!("{other:?}"),
        };
        c2s.send(Message::Text(r#"{"type":"connection_init"}"#.into()))
            .unwrap();
        assert_eq!(recv().await, r#"{"type":"connection_ack"}"#);
        c2s.send(Message::Text(
            format!(r#"{{"id":"1","type":"subscribe","payload":{subscribe_payload}}}"#).into(),
        ))
        .unwrap();
        let frame = recv().await;
        drop(c2s);
        let _ = task.await;
        frame
    }

    #[tokio::test]
    async fn an_empty_query_is_a_syntax_error_over_websocket() {
        let bumps = Arc::new(AtomicUsize::new(0));
        let frame = exchange(
            GraphQLWs::new(builder(&bumps).build().unwrap()),
            r#"{"query":""}"#,
        )
        .await;
        assert!(frame.contains(r#""type":"error""#), "{frame}");
        assert!(
            !frame.contains(codes::PERSISTED_QUERY_NOT_SUPPORTED),
            "{frame}"
        );
    }

    #[tokio::test]
    async fn the_context_hook_runs_before_the_unsupported_answer_over_websocket() {
        let bumps = Arc::new(AtomicUsize::new(0));
        let ws = GraphQLWs::new(builder(&bumps).build().unwrap())
            .on_operation(|_, _| Err(vec![GraphQLError::new("unauthenticated")]));
        let frame = exchange(ws, r#"{"documentId":"x"}"#).await;
        assert!(frame.contains("unauthenticated"), "{frame}");
        // Without a hook the probe is still answered NOT_SUPPORTED.
        let frame = exchange(
            GraphQLWs::new(builder(&bumps).build().unwrap()),
            r#"{"documentId":"x"}"#,
        )
        .await;
        assert!(
            frame.contains(codes::PERSISTED_QUERY_NOT_SUPPORTED),
            "{frame}"
        );
    }
}

/// HTTP: a refusing context hook wins over the unsupported answer too
/// (it did before; pinned so the transports cannot drift apart again).
#[tokio::test]
async fn the_context_hook_runs_before_the_unsupported_answer_over_http() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(builder(&bumps).build().unwrap())
        .context(|_, _| Err(StatusCode::UNAUTHORIZED.into_response()));
    let resp = service
        .oneshot(post(r#"{"documentId":"x"}"#))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

/// M-1 (reported, unchanged): the APQ retry signal to a request that
/// negotiated `multipart/mixed` is `200` labelled
/// `application/graphql-response+json`, the request-error type, since there
/// is no negotiated JSON type to use.
#[tokio::test]
async fn an_apq_retry_under_multipart_is_labelled_graphql_response_json() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = builder(&bumps)
        .incremental_delivery(true)
        .apq(ApqConfig::default())
        .build()
        .unwrap();
    let service = GraphQL::new(server).multipart(true);
    let probe = format!(
        r#"{{"extensions":{{"persistedQuery":{{"version":1,"sha256Hash":"{}"}}}}}}"#,
        sha256_hex(b"{ hello }")
    );
    let req = Request::post("/graphql")
        .header(CONTENT_TYPE, "application/json")
        .header(
            ACCEPT,
            "multipart/mixed;deferSpec=20220824, application/json",
        )
        .body(Body::from(probe))
        .unwrap();
    let resp = service.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("application/graphql-response+json")
    );
    assert_eq!(
        resp.headers().get(http::header::CACHE_CONTROL).unwrap(),
        "private, no-cache, must-revalidate"
    );
}
