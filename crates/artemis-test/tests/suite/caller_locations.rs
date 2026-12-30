//! Caller-location tests: panics in `artemis-test` async helpers must name the
//! caller's file in their message rather than an internal line inside
//! `artemis-test`.
//!
//! Sync `#[track_caller]` checks live in unit tests (`src/runtime.rs`,
//! `src/http.rs`, `src/stream.rs`, `src/ws/mod.rs`) sharing one panic-location
//! hook.

#[cfg(any(feature = "http", feature = "ws"))]
use std::future::Future;

/// Run `future`, which must panic with a message containing `expected` and
/// this file's name.
#[cfg(any(feature = "http", feature = "ws"))]
async fn assert_panics_here(what: &str, expected: &str, future: impl Future + Send + 'static) {
    let panic = tokio::spawn(async move {
        future.await;
    })
    .await
    .expect_err(what)
    .into_panic();
    let msg = panic.downcast_ref::<String>().cloned().unwrap_or_default();
    assert!(msg.contains(expected), "{what}: {msg}");
    assert!(msg.contains(file!()), "{what} names the caller: {msg}");
}

#[cfg(feature = "http")]
mod http_locations {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use artemis_test::http::HttpTester;
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::http::header;
    use axum::routing::post;

    use super::assert_panics_here;

    struct FailingBody;

    impl artemis_server::stream::Stream for FailingBody {
        type Item = Result<Bytes, std::io::Error>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(Some(Err(std::io::Error::other("body boom"))))
        }
    }

    fn sse_tester(body: &'static str) -> HttpTester<Router> {
        HttpTester::new(Router::new().route(
            "/graphql",
            post(move || async move { ([(header::CONTENT_TYPE, "text/event-stream")], body) }),
        ))
    }

    #[tokio::test]
    async fn send_reports_caller_location() {
        let http = HttpTester::new(Router::new().route(
            "/graphql",
            post(|| async { Body::from_stream(FailingBody) }),
        ));
        let req = http.post("{ ok }").into_request();
        assert_panics_here("send", "reading the response body", async move {
            http.send(req).await
        })
        .await;
    }

    #[tokio::test]
    async fn sse_stream_methods_report_caller_location() {
        const TRUNCATED: &str = "event: next\ndata: {\"da";

        let http = sse_tester(TRUNCATED);
        let mut s = http.post("subscription { a }").sse().await;
        assert_panics_here("next_event", "ends inside an event", async move {
            s.next_event().await
        })
        .await;

        let s = http.post("subscription { a }").sse().await;
        assert_panics_here("collect", "ends inside an event", async move {
            s.collect().await
        })
        .await;

        // The stream ends without `complete`.
        let http = sse_tester("event: next\ndata: {\"data\":{\"a\":1}}\n\n");
        let mut s = http.post("subscription { a }").sse().await;
        assert!(s.next_response().await.is_some());
        assert_panics_here("next_response", "without `complete`", async move {
            s.next_response().await
        })
        .await;
    }
}

#[cfg(feature = "ws")]
mod ws_locations {
    use artemis_axum::ws::GraphQLWs;
    use artemis_server::Server;
    use artemis_test::ws::WsClient;

    use super::assert_panics_here;

    async fn ended_client() -> WsClient {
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
        client
    }

    #[tokio::test]
    async fn ws_client_methods_report_caller_location() {
        let mut client = ended_client().await;
        assert_panics_here("recv_text", "the connection ended", async move {
            client.recv_text().await
        })
        .await;

        let mut client = ended_client().await;
        assert_panics_here("init", "the connection ended", async move {
            client.init(None).await
        })
        .await;
    }
}
