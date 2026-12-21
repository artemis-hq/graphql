//! GraphQL over Server-Sent Events (distinct connections mode) on the
//! `GraphQL` service: negotiation, byte-for-byte framing, keep-alives,
//! request errors, single-result operations and cancellation, in process
//! (tokio's clock paused for keep-alives) and over a loopback socket.

mod streaming_support;

use std::time::Duration;

use artemis_axum::{GraphQL, Shutdown};
use axum::body::Body;
use axum::response::IntoResponse;
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use streaming_support::{Probe, User, server};
use tower::ServiceExt;

const EVENT_STREAM: &str = "text/event-stream; charset=utf-8";

fn post(body: &str, accept: &str) -> Request<Body> {
    Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", accept)
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn get(query_string: &str, accept: &str) -> Request<Body> {
    Request::get(format!("/graphql?{query_string}"))
        .header("accept", accept)
        .body(Body::empty())
        .unwrap()
}

/// A response whose body is read frame by frame.
struct Reply {
    status: StatusCode,
    headers: http::HeaderMap,
    body: Body,
}

impl Reply {
    async fn of(service: GraphQL, request: Request<Body>) -> Self {
        let response = service.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        Self {
            status: parts.status,
            headers: parts.headers,
            body,
        }
    }

    fn content_type(&self) -> &str {
        self.headers
            .get("content-type")
            .map_or("", |v| v.to_str().unwrap())
    }

    /// The next data frame, as text (`None` at the end).
    async fn frame(&mut self) -> Option<String> {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(600), self.body.frame())
                .await
                .expect("a frame within ten minutes")?
                .unwrap();
            if let Ok(data) = frame.into_data() {
                return Some(String::from_utf8(data.to_vec()).unwrap());
            }
        }
    }

    /// The whole remaining body.
    async fn text(self) -> String {
        let bytes: Bytes = self.body.collect().await.unwrap().to_bytes();
        String::from_utf8(bytes.to_vec()).unwrap()
    }
}

fn service() -> (GraphQL, std::sync::Arc<Probe>) {
    let (server, probe) = server();
    (GraphQL::new(server), probe)
}

async fn settle(probe: &Probe) {
    for _ in 0..1000 {
        if probe.live() == 0 {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("{} source(s) still alive", probe.live());
}

mod framing {
    use super::*;

    #[tokio::test]
    async fn a_subscription_is_next_events_then_complete_byte_for_byte() {
        let (service, probe) = service();
        let reply = Reply::of(
            service,
            post(
                r#"{"query":"subscription { count(to: 3) }"}"#,
                "text/event-stream",
            ),
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.content_type(), EVENT_STREAM);
        assert_eq!(reply.headers["cache-control"], "no-cache");
        assert_eq!(
            reply.text().await,
            ":\n\n\
             event: next\ndata: {\"data\":{\"count\":0}}\n\n\
             event: next\ndata: {\"data\":{\"count\":1}}\n\n\
             event: next\ndata: {\"data\":{\"count\":2}}\n\n\
             event: complete\ndata:\n\n"
        );
        settle(&probe).await;
    }

    #[tokio::test]
    async fn each_event_is_one_frame() {
        let (service, _) = service();
        let mut reply = Reply::of(
            service,
            get("query=subscription%7Bcount(to%3A2)%7D", "text/event-stream"),
        )
        .await;
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: next\ndata: {\"data\":{\"count\":0}}\n\n")
        );
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: next\ndata: {\"data\":{\"count\":1}}\n\n")
        );
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: complete\ndata:\n\n")
        );
        assert_eq!(reply.frame().await, None);
    }

    #[tokio::test]
    async fn queries_and_mutations_are_one_next_then_complete() {
        let (service, _) = service();
        let query = Reply::of(
            service.clone(),
            get("query=%7Bhello%7D", "text/event-stream"),
        )
        .await;
        assert_eq!(query.status, StatusCode::OK);
        assert_eq!(
            query.text().await,
            ":\n\nevent: next\ndata: {\"data\":{\"hello\":\"world\"}}\n\nevent: complete\ndata:\n\n"
        );
        let mutation = Reply::of(
            service,
            post(
                r#"{"query":"mutation { incr(by: 2) }"}"#,
                "text/event-stream",
            ),
        )
        .await;
        assert_eq!(
            mutation.text().await,
            ":\n\nevent: next\ndata: {\"data\":{\"incr\":3}}\n\nevent: complete\ndata:\n\n"
        );
    }

    #[tokio::test]
    async fn field_errors_and_source_errors_are_events() {
        let (service, _) = service();
        let reply = Reply::of(
            service,
            post(
                r#"{"query":"subscription { late(error: true) }"}"#,
                "text/event-stream",
            ),
        )
        .await;
        let text = reply.text().await;
        assert!(
            text.starts_with(":\n\nevent: next\ndata: {\"data\":{\"late\":1}}\n\nevent: next\ndata: {\"errors\":[{\"message\":\"source failed\""),
            "{text}"
        );
        assert!(
            text.ends_with("}]}\n\nevent: complete\ndata:\n\n"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn a_panicking_source_ends_with_an_error_event() {
        let (service, probe) = service();
        let reply = Reply::of(
            service,
            post(r#"{"query":"subscription { boom }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(
            reply.text().await,
            ":\n\nevent: next\ndata: {\"errors\":[{\"message\":\"Internal server error\"}]}\n\nevent: complete\ndata:\n\n"
        );
        settle(&probe).await;
    }
}

mod request_errors {
    use super::*;

    /// GraphQL over SSE: validation errors "MUST be reported through an
    /// accepted SSE connection", as a `next` event.
    #[tokio::test]
    async fn graphql_request_errors_are_one_next_event() {
        let (service, probe) = service();
        for (query, needle) in [
            ("subscription { nope }", "nope"),
            ("subscription {", "expected"),
            ("subscription { refused }", "not allowed"),
            ("query($n: Int!) { hello }", "$n"),
        ] {
            let body = format!(r#"{{"query":"{}"}}"#, query.replace('"', "\\\""));
            let reply = Reply::of(service.clone(), post(&body, "text/event-stream")).await;
            assert_eq!(reply.status, StatusCode::OK, "{query}");
            assert_eq!(reply.content_type(), EVENT_STREAM);
            let text = reply.text().await;
            assert!(
                text.starts_with(":\n\nevent: next\ndata: {\"errors\":[{\"message\":"),
                "{query}: {text}"
            );
            assert!(text.contains(needle), "{query}: {text}");
            assert!(!text.contains("\"data\""), "{query}: {text}");
            assert!(text.ends_with("\n\nevent: complete\ndata:\n\n"), "{text}");
        }
        assert_eq!(probe.live(), 0);
    }

    /// Requests that are not well-formed GraphQL-over-HTTP requests are
    /// rejected before any stream, as for every other media type (the
    /// reference server does the same: `400` / `405` / `415` with a JSON
    /// body).
    #[tokio::test]
    async fn malformed_requests_are_rejected_with_a_status() {
        let (service, _) = service();
        for (request, status) in [
            (post("{", "text/event-stream"), StatusCode::BAD_REQUEST),
            (
                post(r#"{"variables":{}}"#, "text/event-stream"),
                StatusCode::BAD_REQUEST,
            ),
            (
                Request::post("/graphql")
                    .header("content-type", "text/plain")
                    .header("accept", "text/event-stream")
                    .body(Body::from("{}"))
                    .unwrap(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
            (
                get("query=mutation%7Bincr(by%3A1)%7D", "text/event-stream"),
                StatusCode::METHOD_NOT_ALLOWED,
            ),
            (
                Request::delete("/graphql")
                    .header("accept", "text/event-stream")
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::METHOD_NOT_ALLOWED,
            ),
        ] {
            let reply = Reply::of(service.clone(), request).await;
            assert_eq!(reply.status, status);
            assert_eq!(
                reply.content_type(),
                "application/graphql-response+json; charset=utf-8"
            );
            assert!(reply.text().await.starts_with("{\"errors\":[{\"message\":"));
        }
    }
}

mod negotiation {
    use super::*;

    async fn content_type(service: &GraphQL, accept: &str) -> (StatusCode, String) {
        let reply = Reply::of(
            service.clone(),
            post(r#"{"query":"subscription { count(to: 1) }"}"#, accept),
        )
        .await;
        (reply.status, reply.content_type().to_owned())
    }

    /// The extended `Accept` table (`spec/Negotiation.tla`): an exact
    /// `text/event-stream` at least as acceptable as the GraphQL JSON types
    /// streams; wildcards never do; a subscription negotiated as JSON is
    /// still the `400` request error it was.
    #[tokio::test]
    async fn accept_decides_between_the_stream_and_json() {
        let (service, _) = service();
        let gql = "application/graphql-response+json; charset=utf-8";
        let json = "application/json; charset=utf-8";
        for (accept, status, expected) in [
            ("text/event-stream", StatusCode::OK, EVENT_STREAM),
            (
                "text/event-stream, application/json",
                StatusCode::OK,
                EVENT_STREAM,
            ),
            (
                "application/graphql-response+json, text/event-stream",
                StatusCode::OK,
                EVENT_STREAM,
            ),
            (
                "text/event-stream;q=0.5, application/json",
                StatusCode::BAD_REQUEST,
                gql,
            ),
            ("*/*", StatusCode::BAD_REQUEST, gql),
            ("text/*", StatusCode::NOT_ACCEPTABLE, json),
            ("text/event-stream;q=0", StatusCode::NOT_ACCEPTABLE, json),
            ("application/json", StatusCode::BAD_REQUEST, gql),
        ] {
            assert_eq!(
                content_type(&service, accept).await,
                (status, expected.to_owned()),
                "{accept}"
            );
        }
        // Off: as if not listed.
        let off = service.clone().sse(false);
        assert_eq!(
            content_type(&off, "text/event-stream").await,
            (StatusCode::NOT_ACCEPTABLE, json.to_owned())
        );
        assert_eq!(
            content_type(&off, "text/event-stream, application/json").await,
            (StatusCode::BAD_REQUEST, gql.to_owned())
        );
    }

    #[tokio::test]
    async fn the_context_hook_runs_for_streams() {
        let (server, _) = server();
        let service = GraphQL::new(server).context(|parts, request| {
            match parts.headers.get("x-user").and_then(|v| v.to_str().ok()) {
                Some(user) => Ok(request.data(User(user.to_owned()))),
                None => Err(StatusCode::UNAUTHORIZED.into_response()),
            }
        });
        let mut request = post(r#"{"query":"subscription { me }"}"#, "text/event-stream");
        request
            .headers_mut()
            .insert("x-user", "ada".parse().unwrap());
        let reply = Reply::of(service.clone(), request).await;
        assert_eq!(
            reply.text().await,
            ":\n\nevent: next\ndata: {\"data\":{\"me\":\"ada\"}}\n\nevent: complete\ndata:\n\n"
        );
        let reply = Reply::of(
            service,
            post(r#"{"query":"subscription { me }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn head_gets_the_headers_without_a_stream() {
        let (service, probe) = service();
        let request = Request::head("/graphql?query=subscription%7Bforever%7D")
            .header("accept", "text/event-stream")
            .body(Body::empty())
            .unwrap();
        let reply = Reply::of(service, request).await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.content_type(), EVENT_STREAM);
        assert_eq!(reply.text().await, "");
        settle(&probe).await;
    }
}

mod lifecycle {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn keep_alive_comments_while_idle() {
        let (service, probe) = service();
        let mut reply = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        let start = tokio::time::Instant::now();
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(start.elapsed(), artemis_axum::DEFAULT_SSE_KEEP_ALIVE);
        probe.publish(5);
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: next\ndata: {\"data\":{\"feed\":5}}\n\n")
        );
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(start.elapsed(), artemis_axum::DEFAULT_SSE_KEEP_ALIVE * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn keep_alive_is_configurable() {
        let (first, probe) = server();
        let service = GraphQL::new(first).sse_keep_alive(Some(Duration::from_secs(1)));
        let mut reply = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        let start = tokio::time::Instant::now();
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(start.elapsed(), Duration::from_secs(1));

        let (second, _) = server();
        let service = GraphQL::new(second).sse_keep_alive(None);
        let mut reply = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        let next = tokio::time::timeout(Duration::from_secs(3600), reply.body.frame()).await;
        assert!(next.is_err(), "no keep-alive");
        drop(probe);
    }

    /// Regression (`spec/SseResponse.tla`, `ShutdownEnds`): an
    /// open event stream had no way to end but its source, so
    /// `axum::serve`'s graceful shutdown, which waits for in-flight
    /// responses, waited forever. A triggered [`Shutdown`] now ends it with
    /// `complete` (dropping the source), and a stream opened afterwards
    /// ends at once.
    #[tokio::test]
    async fn shutdown_ends_open_streams_with_complete() {
        let (server, probe) = server();
        let shutdown = Shutdown::new();
        let service = GraphQL::new(server).shutdown(shutdown.clone());
        let mut reply = Reply::of(
            service.clone(),
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        probe.publish(1);
        assert!(reply.frame().await.unwrap().starts_with("event: next"));
        shutdown.trigger();
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: complete\ndata:\n\n")
        );
        assert_eq!(reply.frame().await, None);
        assert_eq!(probe.live(), 0, "the source is dropped at once");
        drop(reply);
        let reply = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.text().await, ":\n\nevent: complete\ndata:\n\n");
        settle(&probe).await;
    }

    /// `Shutdown::trigger_and_wait` tracks active SSE streams via RAII guards,
    /// waits until every pre-trigger stream emits `complete` and drops (or is
    /// cancelled/dropped), and is never blocked by streams opened after `trigger`.
    #[tokio::test]
    async fn shutdown_trigger_and_wait_drains_active_sse_streams() {
        let (server, probe) = server();
        let shutdown = Shutdown::new();
        let service = GraphQL::new(server).shutdown(shutdown.clone());

        assert_eq!(shutdown.active_streams(), 0);
        assert!(!shutdown.is_drained());

        let mut r1 = Reply::of(
            service.clone(),
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        let mut r2 = Reply::of(
            service.clone(),
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(r1.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(r2.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(shutdown.active_streams(), 2);

        // Dropping an aborted stream before trigger decrements active_streams cleanly.
        let r_abort = Reply::of(
            service.clone(),
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(shutdown.active_streams(), 3);
        drop(r_abort);
        assert_eq!(shutdown.active_streams(), 2);

        // Start trigger_and_wait concurrently; it must stay pending until r1 and r2 drop.
        let drain_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                shutdown.trigger_and_wait().await;
            }
        });
        while !shutdown.is_triggered() {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        assert!(!drain_task.is_finished());
        assert!(!shutdown.is_drained());

        // A stream opened after trigger does not bump active_streams and ends at once.
        let r_after = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(shutdown.active_streams(), 2);
        assert_eq!(r_after.text().await, ":\n\nevent: complete\ndata:\n\n");

        // r1 emits `complete` and drops; r2 is still open so drain_task stays pending.
        assert_eq!(
            r1.frame().await.as_deref(),
            Some("event: complete\ndata:\n\n")
        );
        assert_eq!(r1.frame().await, None);
        // Guard stays held until body is dropped after flushing `complete`.
        assert_eq!(shutdown.active_streams(), 2);
        drop(r1);
        assert_eq!(shutdown.active_streams(), 1);
        tokio::task::yield_now().await;
        assert!(!drain_task.is_finished());

        // r2 emits `complete` and drops; drain_task resolves promptly.
        assert_eq!(
            r2.frame().await.as_deref(),
            Some("event: complete\ndata:\n\n")
        );
        assert_eq!(r2.frame().await, None);
        drop(r2);

        drain_task.await.unwrap();
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        settle(&probe).await;
    }

    /// The client goes away: the body is dropped, and with it the response
    /// stream and the source.
    #[tokio::test]
    async fn dropping_the_body_drops_the_stream_and_its_source() {
        let (service, probe) = service();
        let mut reply = Reply::of(
            service,
            post(r#"{"query":"subscription { feed }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(probe.live(), 1);
        probe.publish(1);
        assert!(reply.frame().await.unwrap().starts_with("event: next"));
        drop(reply);
        assert_eq!(probe.live(), 0, "dropped synchronously with the body");
        assert_eq!(probe.publish(2), 0);
    }

    /// A slow reader: the body is only polled when the connection can take
    /// more, and each poll pulls at most one event.
    #[tokio::test]
    async fn the_source_is_pulled_only_as_the_body_is_read() {
        let (service, probe) = service();
        let mut reply = Reply::of(
            service,
            post(
                r#"{"query":"subscription { forever }"}"#,
                "text/event-stream",
            ),
        )
        .await;
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(probe.pulled(), 0);
        for n in 0..10 {
            assert_eq!(
                reply.frame().await,
                Some(format!(
                    "event: next\ndata: {{\"data\":{{\"forever\":{n}}}}}\n\n"
                ))
            );
            assert_eq!(probe.pulled(), n + 1);
        }
    }

    /// `spec/WsFrameBuf.tla` `SerPanicContained` / `IdleBufIsEmpty`: a panic inside
    /// `write_json_bytes` during SSE framing must be caught symmetrically with
    /// `stream.poll_next` panics, clean the framing buffer, emit a clean
    /// `Internal server error` `next` event, and finish with `complete`.
    #[tokio::test]
    async fn a_serialization_panic_ends_the_event_stream_cleanly() {
        use std::any::Any;
        use std::sync::Arc;

        use artemis_core::{ObjectField, OrderedMap, TypedObject, Value};
        use artemis_server::Server;

        struct PanickingTyped;
        impl TypedObject for PanickingTyped {
            fn type_name(&self) -> &'static str {
                "PanickingTyped"
            }
            fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
                None
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                panic!("boom during SSE serialization");
            }
            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        let server = Server::builder()
            .sdl("scalar Json type Query { ok: Int } type Subscription { boom: Json! }")
            .query("ok", |_| Ok(1))
            .subscription("boom", |_| {
                let good = Value::object([("step", Value::from(1))]);
                let bad = Value::object([
                    ("pad", Value::from("a".repeat(3000))),
                    (
                        "boom",
                        Value::Typed(Arc::new(PanickingTyped) as Arc<dyn TypedObject>),
                    ),
                ]);
                let after = Value::object([("step", Value::from(3))]);
                Ok(artemis_server::stream::iter(vec![good, bad, after]))
            })
            .build()
            .expect("valid server");

        let mut reply = Reply::of(
            GraphQL::new(server),
            post(r#"{"query":"subscription { boom }"}"#, "text/event-stream"),
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.frame().await.as_deref(), Some(":\n\n"));
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: next\ndata: {\"data\":{\"boom\":{\"step\":1}}}\n\n")
        );
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: next\ndata: {\"errors\":[{\"message\":\"Internal server error\"}]}\n\n")
        );
        assert_eq!(
            reply.frame().await.as_deref(),
            Some("event: complete\ndata:\n\n")
        );
        assert_eq!(reply.frame().await, None);
    }
}

mod loopback {
    use super::*;
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;

    #[tokio::test]
    async fn streams_over_http_and_a_disconnect_releases_the_source() {
        let (server, probe) = server();
        let app = axum::Router::new().route_service("/graphql", GraphQL::new(server));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client: Client<_, Body> = Client::builder(TokioExecutor::new()).build_http::<Body>();
        let request = Request::post(format!("http://{addr}/graphql"))
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .body(Body::from(r#"{"query":"subscription { feed }"}"#))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], EVENT_STREAM);
        let mut body = response.into_body();
        let mut read = String::new();
        while read != ":\n\n" {
            let frame = body.frame().await.unwrap().unwrap();
            read.push_str(std::str::from_utf8(&frame.into_data().unwrap()).unwrap());
        }
        while probe.feeds() < 1 {
            tokio::task::yield_now().await;
        }
        probe.publish(42);
        let mut event = String::new();
        while !event.ends_with("\n\n") {
            let frame = body.frame().await.unwrap().unwrap();
            event.push_str(std::str::from_utf8(&frame.into_data().unwrap()).unwrap());
        }
        assert_eq!(event, "event: next\ndata: {\"data\":{\"feed\":42}}\n\n");
        // Disconnect.
        drop(body);
        drop(client);
        for _ in 0..500 {
            if probe.live() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the source was not released after the client disconnected");
    }

    /// Regression (`spec/SseResponse.tla`, `ShutdownEnds`), over
    /// a real server: `axum::serve`'s graceful shutdown finishes although
    /// a subscription's event stream is open, once the [`Shutdown`] given
    /// to the service is triggered from the same signal.
    #[tokio::test]
    async fn graceful_shutdown_finishes_with_an_open_stream() {
        let (server, probe) = server();
        let shutdown = Shutdown::new();
        let app = axum::Router::new()
            .route_service("/graphql", GraphQL::new(server).shutdown(shutdown.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                    shutdown.trigger();
                })
                .await
        });
        let client: Client<_, Body> = Client::builder(TokioExecutor::new()).build_http::<Body>();
        let request = Request::post(format!("http://{addr}/graphql"))
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .body(Body::from(r#"{"query":"subscription { feed }"}"#))
            .unwrap();
        let mut body = client.request(request).await.unwrap().into_body();
        let mut read = String::new();
        while read != ":\n\n" {
            let frame = body.frame().await.unwrap().unwrap();
            read.push_str(std::str::from_utf8(&frame.into_data().unwrap()).unwrap());
        }
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), serving)
            .await
            .expect("graceful shutdown finished")
            .unwrap()
            .unwrap();
        let rest = body.collect().await.unwrap().to_bytes();
        assert_eq!(rest, "event: complete\ndata:\n\n");
        assert_eq!(probe.live(), 0);
    }

    /// When the server notices a client that went away while nothing is
    /// written (no event, no keep-alive): hyper watches the read side of
    /// an HTTP/1 connection while it writes a response, so a closed (or
    /// even half-closed) connection drops the body, its response stream and
    /// the source at once, not at the next write.
    #[tokio::test]
    async fn a_disconnect_is_noticed_without_a_write() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (server, probe) = server();
        let app = axum::Router::new()
            .route_service("/graphql", GraphQL::new(server).sse_keep_alive(None));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for half_close in [true, false] {
            let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let body = r#"{"query":"subscription { feed }"}"#;
            let request = format!(
                "POST /graphql HTTP/1.1\r\nhost: test\r\ncontent-type: application/json\r\n\
                 accept: text/event-stream\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
            tcp.write_all(request.as_bytes()).await.unwrap();
            let mut head = Vec::new();
            // The opening comment (in a chunk: `3\r\n:\n\n\r\n`).
            while !head.windows(3).any(|w| w == b":\n\n") {
                let mut buf = [0; 512];
                let n = tcp.read(&mut buf).await.unwrap();
                assert!(n > 0);
                head.extend_from_slice(&buf[..n]);
            }
            assert_eq!(probe.live(), 1);
            if half_close {
                tcp.shutdown().await.unwrap();
            } else {
                drop(tcp);
            }
            for _ in 0..500 {
                if probe.live() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(probe.live(), 0, "half_close: {half_close}");
        }
    }
}
