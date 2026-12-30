//! Caller-location smoke tests: panics in `artemis-test` async helpers must
//! report the caller's file rather than an internal line inside `artemis-test`.
//!
//! Sync `#[track_caller]` checks live in unit tests (`src/runtime.rs`,
//! `src/stream.rs`, `src/ws/mod.rs`) sharing one panic-location hook.

#[cfg(feature = "http")]
mod http_locations {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use artemis_test::http::HttpTester;
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::http::header;
    use axum::routing::post;

    struct FailingBody;

    impl artemis_server::stream::Stream for FailingBody {
        type Item = Result<Bytes, std::io::Error>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(Some(Err(std::io::Error::other("body boom"))))
        }
    }

    #[tokio::test]
    async fn async_http_and_sse_report_caller_location() {
        let http = HttpTester::new(Router::new().route(
            "/graphql",
            post(|| async { Body::from_stream(FailingBody) }),
        ));
        let req = http.post("{ ok }").into_request();
        let err = tokio::spawn(async move {
            let _ = http.send(req).await;
        })
        .await
        .expect_err("expected body read panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("reading the response body"), "{msg}");
        assert!(msg.contains(file!()), "expected caller file in: {msg}");

        let http = HttpTester::new(Router::new().route(
            "/graphql",
            post(|| async {
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    "event: next\ndata: {\"da",
                )
            }),
        ));
        let mut stream = http.post("subscription { a }").sse().await;
        let err = tokio::spawn(async move {
            let _ = stream.next_event().await;
        })
        .await
        .expect_err("expected truncated event panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("ends inside an event"), "{msg}");
        assert!(msg.contains(file!()), "expected caller file in: {msg}");
    }
}

#[cfg(feature = "ws")]
mod ws_locations {
    use artemis_axum::ws::GraphQLWs;
    use artemis_server::Server;
    use artemis_test::ws::WsClient;

    #[tokio::test]
    async fn async_ws_reports_caller_location() {
        let ws = GraphQLWs::new(
            Server::builder()
                .sdl("type Query { ok: Boolean }")
                .query("ok", |_| Ok(true))
                .build()
                .unwrap(),
        );
        let mut client = WsClient::connect(&ws);
        client.hang_up();
        while client.recv().await.is_some() {}
        let err = tokio::spawn(async move {
            let _ = client.recv_text().await;
        })
        .await
        .expect_err("expected ended connection panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("the connection ended"), "{msg}");
        assert!(msg.contains(file!()), "expected caller file in: {msg}");
    }
}
