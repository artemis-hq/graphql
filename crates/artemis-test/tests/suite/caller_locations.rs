//! Caller-location tests: panics in `artemis-test` helpers must report the
//! caller's file and line rather than an internal line inside `artemis-test`.

use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Once;

use artemis_server::Server;
use artemis_test::{Tester, block_on};

thread_local! {
    static CAPTURING: Cell<bool> = const { Cell::new(false) };
    static LAST_LOCATION: RefCell<Option<(String, u32)>> = const { RefCell::new(None) };
}

fn install_hook() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if CAPTURING.with(Cell::get) {
                if let Some(loc) = info.location() {
                    LAST_LOCATION.with(|slot| {
                        *slot.borrow_mut() = Some((loc.file().to_owned(), loc.line()));
                    });
                }
            } else {
                prev(info);
            }
        }));
    });
}

fn capture_panic(f: impl FnOnce()) -> (String, String, u32) {
    install_hook();
    LAST_LOCATION.with(|slot| *slot.borrow_mut() = None);
    CAPTURING.with(|c| c.set(true));
    let res = catch_unwind(AssertUnwindSafe(f));
    CAPTURING.with(|c| c.set(false));
    let payload = res.expect_err("expected a panic");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    let (file, line) = LAST_LOCATION
        .with(|slot| slot.borrow_mut().take())
        .expect("panic hook recorded a location");
    (message, file, line)
}

#[test]
fn block_on_reports_caller_location() {
    let mut expected_line = 0;
    let (msg, file, line) = capture_panic(|| {
        expected_line = line!() + 1;
        block_on(std::future::pending::<()>());
    });
    assert!(msg.contains("can never complete"), "{msg}");
    assert_eq!(file, file!());
    assert_eq!(line, expected_line);
}

#[test]
fn execute_blocking_reports_caller_location() {
    let server = Server::builder()
        .sdl("type Query { stall: String }")
        .query("stall", |_| async {
            std::future::pending::<()>().await;
            Ok::<_, artemis_server::Error>(Some("never"))
        })
        .build()
        .unwrap();
    let tester = Tester::new(server);

    let mut expected_line = 0;
    let (msg, file, line) = capture_panic(|| {
        expected_line = line!() + 1;
        let _ = tester.execute_blocking("{ stall }");
    });
    assert!(msg.contains("can never complete"), "{msg}");
    assert_eq!(file, file!());
    assert_eq!(line, expected_line);

    let mut expected_line = 0;
    let (msg, file, line) = capture_panic(|| {
        let req = tester.query("{ stall }");
        expected_line = line!() + 1;
        let _ = req.execute_blocking();
    });
    assert!(msg.contains("can never complete"), "{msg}");
    assert_eq!(file, file!());
    assert_eq!(line, expected_line);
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

    use super::capture_panic;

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

    #[test]
    fn http_request_into_request_reports_caller_location() {
        let http = HttpTester::new(Router::new()).at("/bad uri");
        let req = http.post("{ ok }");
        let mut expected_line = 0;
        let (msg, file, line) = capture_panic(|| {
            expected_line = line!() + 1;
            let _ = req.into_request();
        });
        assert!(msg.contains("a valid request"), "{msg}");
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);
    }

    #[tokio::test]
    async fn http_tester_send_reports_caller_location() {
        let http = HttpTester::new(Router::new().route(
            "/graphql",
            post(|| async { Body::from_stream(FailingBody) }),
        ));
        let req = http.post("{ ok }").into_request();
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = http.send(req).await;
        })
        .await
        .expect_err("expected body read panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("reading the response body"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn sse_stream_methods_report_caller_location() {
        // next_event on truncated SSE event
        let http = sse_tester("event: next\ndata: {\"da");
        let mut s = http.post("subscription { a }").sse().await;
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = s.next_event().await;
        })
        .await
        .expect_err("expected truncated event panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("ends inside an event"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );

        // next_response on stream ending without `complete`
        let http = sse_tester("event: next\ndata: {\"data\":{\"a\":1}}\n\n");
        let mut s = http.post("subscription { a }").sse().await;
        assert!(s.next_response().await.is_some());
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = s.next_response().await;
        })
        .await
        .expect_err("expected missing complete panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("without `complete`"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );

        // collect on truncated SSE event
        let http = sse_tester("event: next\ndata: {\"da");
        let s = http.post("subscription { a }").sse().await;
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = s.collect().await;
        })
        .await
        .expect_err("expected truncated event panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("ends inside an event"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );
    }
}

#[cfg(feature = "ws")]
mod ws_locations {
    use artemis_axum::ws::GraphQLWs;
    use artemis_server::Server;
    use artemis_test::ws::WsClient;

    use super::capture_panic;

    fn ws() -> GraphQLWs {
        GraphQLWs::new(
            Server::builder()
                .sdl("type Query { ok: Boolean }")
                .query("ok", |_| Ok(true))
                .build()
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn ws_client_methods_report_caller_location() {
        // collect_for: unsubscribed check reports caller location directly
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        let mut expected_line = 0;
        let (msg, file, line) = capture_panic(|| {
            expected_line = line!() + 1;
            drop(client.collect_for("nope"));
        });
        assert!(
            msg.starts_with(r#"collect_for("nope"): operation "nope" has no active subscription"#),
            "{msg}"
        );
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);
        client.close().await;

        // recv_text on ended connection
        let mut client = WsClient::connect(&ws());
        client.hang_up();
        while client.recv().await.is_some() {}
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = client.recv_text().await;
        })
        .await
        .expect_err("expected ended connection panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("the connection ended"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );

        // init on ended connection
        let mut client = WsClient::connect(&ws());
        client.hang_up();
        while client.recv().await.is_some() {}
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = client.init(None).await;
        })
        .await
        .expect_err("expected ended connection panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("the connection ended"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );
    }
}
