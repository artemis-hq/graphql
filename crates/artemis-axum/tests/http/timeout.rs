//! End-to-end HTTP, multipart, SSE, and WebSocket timeout tests for
//! `artemis-axum`.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::common::{GQL, post, send};
use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse};
use artemis_server::{Server, codes};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::routing::post as axum_post;
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body::{Body as HttpBody, Frame};

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A POST body that stalls after yielding the first partial chunk.
struct StallingBody {
    sent_first: bool,
    dropped: Arc<AtomicBool>,
}

impl HttpBody for StallingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.sent_first {
            Poll::Pending
        } else {
            self.sent_first = true;
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"{\"query\":")))))
        }
    }
}

impl Drop for StallingBody {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn http_execution_timeout_returns_504_and_uses_tokio_timer_under_paused_time() {
    use artemis_core::timeout::REQUEST_TIMEOUT_MESSAGE;
    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);

    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_secs(5)))
        .query("slow", move |_| {
            let flag = DropFlag(Arc::clone(&d));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok("never")
            }
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server);
    let r = send(svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    let code = codes::REQUEST_TIMEOUT;
    assert_eq!(
        r.body,
        format!(
            r#"{{"errors":[{{"message":"{REQUEST_TIMEOUT_MESSAGE}","extensions":{{"code":"{code}"}}}}]}}"#
        )
    );
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn http_context_async_timeout_returns_504_and_drops_hook() {
    let hook_dropped = Arc::new(AtomicBool::new(false));
    let hd = Arc::clone(&hook_dropped);
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let rr = Arc::clone(&resolver_ran);

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .timeout(Some(Duration::from_millis(30)))
        .query("ok", move |_| {
            rr.store(true, Ordering::SeqCst);
            Ok(true)
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server).context(move |_parts, req| {
        let flag = DropFlag(Arc::clone(&hd));
        async move {
            let _flag = flag;
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(req)
        }
    });

    let r = send(svc, post(r#"{"query":"{ ok }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(hook_dropped.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn http_slow_body_read_returns_408_and_drops_body() {
    let body_dropped = Arc::new(AtomicBool::new(false));
    let bd = Arc::clone(&body_dropped);

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .timeout(Some(Duration::from_millis(30)))
        .query("ok", |_| Ok(true))
        .build()
        .unwrap();

    let svc = GraphQL::new(server);
    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", GQL)
        .body(Body::new(StallingBody {
            sent_first: false,
            dropped: bd,
        }))
        .unwrap();

    let r = send(svc, req).await;
    assert_eq!(r.status, StatusCode::REQUEST_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(body_dropped.load(Ordering::SeqCst));
}

// Paused tokio time with a large (10s) budget: the context hook elapses 10ms of
// monotonic `std::time::Instant` so `budget.remaining() <= 9990ms`, and the
// resolver awaits 9995ms of virtual time. If the shared deadline were reset to
// a fresh 10s, the resolver would win; because it is preserved, the 504 fires
// deterministically in ~10ms with >9.9s margin against OS scheduling jitter.
#[tokio::test(start_paused = true)]
async fn http_shared_deadline_spans_context_and_execution() {
    let server = Server::builder()
        .sdl("type Query { work: String! }")
        .timeout(Some(Duration::from_secs(10)))
        .query("work", |_| async {
            tokio::time::sleep(Duration::from_millis(9995)).await;
            Ok("done")
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server).context(|_parts, req| async move {
        let target = std::time::Instant::now() + Duration::from_millis(10);
        while std::time::Instant::now() < target {
            std::hint::spin_loop();
        }
        Ok(req)
    });

    let r = send(svc, post(r#"{"query":"{ work }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
}

#[tokio::test(start_paused = true)]
async fn per_request_timeout_from_http_header_and_endpoint_override() {
    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("done")
        })
        .build()
        .unwrap();

    // 1. Dynamic per-request timeout parsed from a gateway header.
    let svc = GraphQL::new(server.clone()).context(|parts, req| {
        if let Some(ms) = parts
            .headers
            .get("x-timeout-ms")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Ok(req.timeout(Duration::from_millis(ms)));
        }
        Ok(req)
    });
    let mut req = post(r#"{"query":"{ slow }"}"#, Some(GQL));
    req.headers_mut()
        .insert("x-timeout-ms", "25".parse().unwrap());
    let r = send(svc, req).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);

    // 2. Endpoint-level GraphQL::timeout override.
    let svc = GraphQL::new(server).timeout(Some(Duration::from_millis(25)));
    let r = send(svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn graphql_request_extractor_returns_504_on_timeout() {
    async fn handler(State(server): State<Server>, req: GraphQLRequest) -> GraphQLResponse {
        req.execute(&server).await
    }

    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_millis(25)))
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("done")
        })
        .build()
        .unwrap();

    let app = Router::new()
        .route("/graphql", axum_post(handler))
        .with_state(server);
    let r = send(app, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
}

#[tokio::test(start_paused = true)]
async fn multipart_incremental_timeout_mid_stream_aborts_and_closes_cleanly() {
    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);

    let server = Server::builder()
        .sdl("type Query { fast: String! slow: String! }")
        .incremental_delivery(true)
        .timeout(Some(Duration::from_millis(35)))
        .query("fast", |_| Ok("now"))
        .query("slow", move |_| {
            let flag = DropFlag(Arc::clone(&d));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("later")
            }
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server);
    let req = post(
        r#"{"query":"{ fast ... @defer { slow } }"}"#,
        Some("multipart/mixed;deferSpec=20220824, application/json"),
    );
    let r = send(svc, req).await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.content_type().starts_with("multipart/mixed"));
    assert!(r.body.contains(r#""fast":"now""#));
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(r.body.contains(r#""hasNext":false"#));
    assert!(r.body.ends_with("\r\n-----\r\n"));
    assert!(dropped.load(Ordering::SeqCst));
}

#[cfg(feature = "sse")]
#[tokio::test(start_paused = true)]
async fn sse_query_times_out_while_live_subscription_survives() {
    struct ChannelStream(tokio::sync::mpsc::UnboundedReceiver<i64>);
    impl artemis_server::stream::Stream for ChannelStream {
        type Item = i64;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_recv(cx)
        }
    }

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<i64>();
    let rx = Arc::new(std::sync::Mutex::new(Some(rx)));

    let server = Server::builder()
        .sdl("type Query { slow: String! } type Subscription { ticks: Int! }")
        .timeout(Some(Duration::from_millis(30)))
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok("never")
        })
        .subscription("ticks", move |_| {
            let rx = rx.lock().unwrap().take().unwrap();
            Ok(ChannelStream(rx))
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server);

    // 1. Slow query over SSE times out -> single next carrying timeout error + complete.
    let r = send(
        svc.clone(),
        post(r#"{"query":"{ slow }"}"#, Some("text/event-stream")),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(r.body.contains("event: complete\ndata:\n\n"));

    // 2. Live subscription over SSE survives idle wait > 2x timeout.
    let producer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(65)).await;
        let _ = tx.send(42);
        drop(tx);
    });
    let r = send(
        svc,
        post(
            r#"{"query":"subscription { ticks }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    producer.await.unwrap();
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains(r#"{"data":{"ticks":42}}"#));
    assert!(!r.body.contains(codes::REQUEST_TIMEOUT));
}

#[cfg(feature = "ws")]
#[tokio::test(start_paused = true)]
async fn ws_query_times_out_and_drops_resolver() {
    use artemis_axum::ws::GraphQLWs;
    use artemis_server::Value;
    use axum::extract::ws::Message;

    use crate::streaming_support::socket_pair;

    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);

    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_millis(30)))
        .query("slow", move |_| {
            let flag = DropFlag(Arc::clone(&d));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .unwrap();

    let ws = GraphQLWs::new(server);
    let (server_socket, mut client) = socket_pair(1024);

    let (parts, ()) = http::Request::get("/graphql/ws")
        .body(())
        .unwrap()
        .into_parts();
    let driver = tokio::spawn(async move {
        ws.serve(parts, server_socket).await;
    });

    client.send_text(r#"{"type":"connection_init"}"#);
    let ack = client.recv().await.unwrap();
    assert!(matches!(ack, Message::Text(t) if t.contains("connection_ack")));

    client.send_text(r#"{"id":"1","type":"subscribe","payload":{"query":"{ slow }"}}"#);
    let err_msg = client.recv().await.unwrap();
    let Message::Text(text) = err_msg else {
        panic!("expected text message");
    };
    assert!(text.contains(r#""type":"error""#), "{text}");
    assert!(text.contains(codes::REQUEST_TIMEOUT), "{text}");
    assert!(dropped.load(Ordering::SeqCst));

    client.hang_up();
    let _ = client.recv().await;
    let _ = driver.await;
}

/// T-1 (`spec/RequestTimeout.tla`, `EndpointTimeoutNeverDropped`): a sync or
/// async context hook that constructs a fresh `artemis_server::Request` must
/// not silently drop `GraphQL::timeout`.
#[tokio::test(start_paused = true)]
async fn context_hook_replacing_request_preserves_endpoint_timeout() {
    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("never")
        })
        .build()
        .unwrap();

    // Sync context hook replacing `Request`.
    let sync_svc = GraphQL::new(server.clone())
        .timeout(Some(Duration::from_millis(25)))
        .context(|_parts, req| Ok(artemis_server::Request::new(req.query)));
    let r = send(sync_svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(
        r.status,
        StatusCode::GATEWAY_TIMEOUT,
        "sync body: {}",
        r.body
    );
    assert_eq!(r.content_type(), GQL);
    assert!(
        r.body.contains(codes::REQUEST_TIMEOUT),
        "sync body: {}",
        r.body
    );

    // Async context hook replacing `Request`.
    let async_svc = GraphQL::new(server)
        .timeout(Some(Duration::from_millis(25)))
        .context(|_parts, req| async move {
            tokio::task::yield_now().await;
            Ok(artemis_server::Request::new(req.query))
        });
    let r = send(async_svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(
        r.status,
        StatusCode::GATEWAY_TIMEOUT,
        "async body: {}",
        r.body
    );
    assert_eq!(r.content_type(), GQL);
    assert!(
        r.body.contains(codes::REQUEST_TIMEOUT),
        "async body: {}",
        r.body
    );
}

/// T-2 (`spec/RequestTimeout.tla`, `SharedDeadlineNeverReset`): an async
/// context hook replacing `Request` must keep the shared request deadline
/// started at request arrival rather than resetting `Server::timeout` from
/// scratch.
#[tokio::test(start_paused = true)]
async fn async_context_hook_replacing_request_preserves_shared_server_deadline() {
    let server = Server::builder()
        .sdl("type Query { work: String! }")
        .timeout(Some(Duration::from_secs(10)))
        .query("work", |_| async {
            tokio::time::sleep(Duration::from_millis(9995)).await;
            Ok("done")
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server).context(|_parts, req| async move {
        let target = std::time::Instant::now() + Duration::from_millis(10);
        while std::time::Instant::now() < target {
            std::hint::spin_loop();
        }
        Ok(artemis_server::Request::new(req.query))
    });

    let r = send(svc, post(r#"{"query":"{ work }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT, "body: {}", r.body);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT), "body: {}", r.body);
}

/// A context hook may tighten an endpoint timeout, but cannot loosen it past
/// `GraphQL::timeout`.
#[tokio::test(start_paused = true)]
async fn context_hook_can_tighten_but_not_loosen_endpoint_timeout() {
    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("never")
        })
        .build()
        .unwrap();

    // Trying to loosen endpoint timeout from 25ms to 10s by replacing Request.
    let svc = GraphQL::new(server.clone())
        .timeout(Some(Duration::from_millis(25)))
        .context(|_parts, req| {
            Ok(artemis_server::Request::new(req.query).timeout(Duration::from_secs(10)))
        });
    let r = send(svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT, "body: {}", r.body);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));

    // Tightening from 10s to 25ms still works.
    let svc = GraphQL::new(server)
        .timeout(Some(Duration::from_secs(10)))
        .context(|_parts, req| Ok(req.timeout(Duration::from_millis(25))));
    let r = send(svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT, "body: {}", r.body);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
}

/// SSE timeout protocol and `on_response` semantics (`spec/RequestTimeout.tla`):
/// - Pre-execution async context hook timeout -> `504 application/graphql-response+json`,
///   no stream opened, `on_response` does not run.
/// - Execution timeout during `Server::subscribe` -> `200 text/event-stream` with
///   a single `next` carrying `REQUEST_TIMEOUT` + `complete`, `on_response` does not run.
/// - Execution timeout on a single response -> `504 application/graphql-response+json`,
///   `on_response` DOES run.
#[cfg(feature = "sse")]
#[tokio::test(start_paused = true)]
async fn sse_and_single_timeout_protocol_and_on_response_semantics() {
    let on_response_ran = Arc::new(AtomicBool::new(false));
    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_millis(25)))
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok("never")
        })
        .build()
        .unwrap();

    // 1. SSE async context hook timeout -> 504 gql, on_response NOT called.
    let flag = Arc::clone(&on_response_ran);
    let svc = GraphQL::new(server.clone())
        .context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(req)
        })
        .on_response(move |_gql, _http| {
            flag.store(true, Ordering::SeqCst);
        });
    let r = send(
        svc,
        post(r#"{"query":"{ slow }"}"#, Some("text/event-stream")),
    )
    .await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(!on_response_ran.load(Ordering::SeqCst));

    // 2. SSE execution timeout -> 200 text/event-stream with REQUEST_TIMEOUT + complete,
    //    on_response NOT called.
    let flag = Arc::clone(&on_response_ran);
    let svc = GraphQL::new(server.clone()).on_response(move |_gql, _http| {
        flag.store(true, Ordering::SeqCst);
    });
    let r = send(
        svc,
        post(r#"{"query":"{ slow }"}"#, Some("text/event-stream")),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.content_type(), "text/event-stream; charset=utf-8");
    assert!(r.body.contains(codes::REQUEST_TIMEOUT));
    assert!(r.body.contains("event: complete\ndata:\n\n"));
    assert!(!on_response_ran.load(Ordering::SeqCst));

    // 3. Single execution timeout -> 504 gql, on_response IS called.
    let flag = Arc::clone(&on_response_ran);
    let svc = GraphQL::new(server).on_response(move |_gql, http| {
        flag.store(true, Ordering::SeqCst);
        http.headers_mut()
            .insert("x-saw-timeout", http::HeaderValue::from_static("1"));
    });
    let r = send(svc, post(r#"{"query":"{ slow }"}"#, Some(GQL))).await;
    assert_eq!(r.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(r.content_type(), GQL);
    assert_eq!(r.headers["x-saw-timeout"], "1");
    assert!(on_response_ran.load(Ordering::SeqCst));
}

/// T-4 (`spec/RequestTimeout.tla`, `HookNeverLoosensServerTimeoutForSseEvents`):
/// when `Server::timeout` is configured without `GraphQL::timeout`, a sync or
/// async context hook setting a longer `Request::timeout` must NOT loosen the
/// per-event timeout of live SSE subscription events (where `artemis-core`
/// strips setup `deadline` and runs each event with `event_timeout = exec.timeout`).
#[cfg(feature = "sse")]
#[tokio::test(start_paused = true)]
async fn sse_subscription_event_cannot_loosen_server_timeout_in_context_hook() {
    let server = Server::builder()
        .sdl("type Query { ok: Boolean! } type Subscription { ticks: Tick! } type Tick { id: Int! detail: String! }")
        .timeout(Some(Duration::from_millis(25)))
        .query("ok", |_| Ok(true))
        .subscription("ticks", |_| Ok(artemis_server::stream::iter([1_i64])))
        .subscription_event("ticks", |ctx| {
            let id = ctx.parent_value().as_i64().unwrap();
            Ok(artemis_server::Value::object([(
                "id",
                artemis_server::Value::Int(id),
            )]))
        })
        .resolver("Tick", "detail", |_| async {
            // Exceeds Server::timeout (25ms), well under the hook's attempted 10s.
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok("slow-event")
        })
        .build()
        .unwrap();

    // 1. Sync context hook trying to loosen Server::timeout (25ms -> 10s).
    let sync_svc = GraphQL::new(server.clone())
        .sse(true)
        .context(|_parts, req| Ok(req.timeout(Duration::from_secs(10))));
    let r = send(
        sync_svc,
        post(
            r#"{"query":"subscription { ticks { id detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.content_type(), "text/event-stream; charset=utf-8");
    assert!(
        r.body.contains(codes::REQUEST_TIMEOUT),
        "sync hook loosened Server::timeout for SSE event: {}",
        r.body
    );
    assert!(
        !r.body.contains("slow-event"),
        "sync hook let slow SSE event succeed: {}",
        r.body
    );

    // 2. Async context hook trying to loosen Server::timeout (25ms -> 10s).
    let async_svc = GraphQL::new(server.clone())
        .sse(true)
        .context(|_parts, req| async move {
            tokio::task::yield_now().await;
            Ok(req.timeout(Duration::from_secs(10)))
        });
    let r = send(
        async_svc,
        post(
            r#"{"query":"subscription { ticks { id detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(
        r.body.contains(codes::REQUEST_TIMEOUT),
        "async hook loosened Server::timeout for SSE event: {}",
        r.body
    );
    assert!(
        !r.body.contains("slow-event"),
        "async hook let slow SSE event succeed: {}",
        r.body
    );

    // 3. Context hook replacing Request keeps Server::timeout for SSE events.
    let replaced_svc = GraphQL::new(server)
        .sse(true)
        .context(|_parts, req| Ok(artemis_server::Request::new(req.query)));
    let r = send(
        replaced_svc,
        post(
            r#"{"query":"subscription { ticks { id detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(
        r.body.contains(codes::REQUEST_TIMEOUT),
        "replaced request dropped Server::timeout for SSE event: {}",
        r.body
    );
}

/// Complement to `sse_subscription_event_cannot_loosen_server_timeout_in_context_hook`:
/// context hooks may still tighten per-event SSE subscription timeouts, and
/// `GraphQL::timeout` continues to act as the per-endpoint override.
#[cfg(feature = "sse")]
#[tokio::test(start_paused = true)]
async fn sse_subscription_event_hook_tightening_and_endpoint_override() {
    let make_server = |server_timeout: Option<Duration>, event_sleep: Duration| {
        Server::builder()
            .sdl("type Query { ok: Boolean! } type Subscription { ticks: Tick! } type Tick { detail: String! }")
            .timeout(server_timeout)
            .query("ok", |_| Ok(true))
            .subscription("ticks", |_| Ok(artemis_server::stream::iter([1_i64])))
            .subscription_event("ticks", |_| {
                Ok(artemis_server::Value::object([(
                    "id",
                    artemis_server::Value::Int(1),
                )]))
            })
            .resolver("Tick", "detail", move |_| async move {
                tokio::time::sleep(event_sleep).await;
                Ok("event-ok")
            })
            .build()
            .unwrap()
    };

    // 1. Tightening Server::timeout (10s -> 25ms) bounds live SSE events at 25ms.
    let svc = GraphQL::new(make_server(
        Some(Duration::from_secs(10)),
        Duration::from_millis(100),
    ))
    .sse(true)
    .context(|_parts, req| Ok(req.timeout(Duration::from_millis(25))));
    let r = send(
        svc,
        post(
            r#"{"query":"subscription { ticks { detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT), "body: {}", r.body);

    // 2. Endpoint GraphQL::timeout(200ms) overrides shorter Server::timeout(25ms):
    //    a 100ms event succeeds even when hook tries to loosen to 10s, while a
    //    500ms event times out at the 200ms endpoint cap.
    let svc_ok = GraphQL::new(make_server(
        Some(Duration::from_millis(25)),
        Duration::from_millis(100),
    ))
    .sse(true)
    .timeout(Some(Duration::from_millis(200)))
    .context(|_parts, req| Ok(req.timeout(Duration::from_secs(10))));
    let r = send(
        svc_ok,
        post(
            r#"{"query":"subscription { ticks { detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains("event-ok"), "body: {}", r.body);
    assert!(!r.body.contains(codes::REQUEST_TIMEOUT), "body: {}", r.body);

    let svc_to = GraphQL::new(make_server(
        Some(Duration::from_millis(25)),
        Duration::from_millis(500),
    ))
    .sse(true)
    .timeout(Some(Duration::from_millis(200)))
    .context(|_parts, req| Ok(req.timeout(Duration::from_secs(10))));
    let r = send(
        svc_to,
        post(
            r#"{"query":"subscription { ticks { detail } }"}"#,
            Some("text/event-stream"),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.contains(codes::REQUEST_TIMEOUT), "body: {}", r.body);
}
