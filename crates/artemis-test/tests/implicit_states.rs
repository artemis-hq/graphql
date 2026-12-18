//! Regression tests for the bugs the models in `spec/` found in the
//! helpers' lifecycles (see `spec/README.md`): each failed before its fix.
//! Tests that hung before the fix run on a thread and fail after a bounded
//! wait instead.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use artemis_core::ExecutionResponse;
use artemis_server::Server;
use artemis_server::stream::{self, Stream};
use artemis_test::{Tester, block_on, merge_incremental};

fn panic_message(f: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a panic");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

/// Run `f` on its own thread: `Some` with its result (or its panic
/// message as `Err`), `None` if it did not finish within five seconds
/// (the thread is left behind, parked).
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Option<Result<T, String>> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let result = catch_unwind(AssertUnwindSafe(f)).map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        });
        let _ = tx.send(result);
    });
    rx.recv_timeout(Duration::from_secs(5)).ok()
}

// ---------------------------------------------------------------------------
// block_on (spec/BlockOn.tla)

/// Polled by an outer `block_on`: on its first poll it runs an inner
/// `block_on` whose future wakes the outer waker (and itself) before it
/// returns `Pending` once.
struct Outer {
    polled: bool,
}

struct Inner {
    outer: Waker,
    polled: bool,
}

impl Future for Inner {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.polled {
            return Poll::Ready(());
        }
        self.polled = true;
        self.outer.wake_by_ref();
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Future for Outer {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.polled {
            return Poll::Ready(());
        }
        self.polled = true;
        block_on(Inner {
            outer: cx.waker().clone(),
            polled: false,
        });
        Poll::Pending
    }
}

/// B-1 (`WakeNotLost`): the inner `block_on` consumed the thread's unpark
/// token that the outer future's wake-up left, so the outer `block_on`
/// parked for ever although its future had been woken.
#[test]
fn b1_a_nested_block_on_does_not_swallow_the_outer_wake_up() {
    let result = bounded(|| block_on(Outer { polled: false }));
    assert_eq!(result, Some(Ok(())), "the outer block_on hung");
}

/// B-2 (`NoParkWithoutWaker`): a future that is pending and that nothing
/// can wake (it registered its waker nowhere, or the waker was dropped)
/// parked the test thread for ever; it is now reported.
#[test]
fn b2_a_future_nothing_can_wake_is_reported() {
    let result = bounded(|| block_on(std::future::pending::<()>()));
    let Some(Err(message)) = result else {
        panic!("expected a panic, got {result:?} (None: it hung)");
    };
    assert!(message.contains("can never complete"), "{message}");
}

/// A subscription source that is pending for ever without keeping the
/// waker (a source with nothing that will ever produce).
struct Never;

impl Stream for Never {
    type Item = i64;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<i64>> {
        Poll::Pending
    }
}

/// B-2 through `TestStream::take`: waiting for a response a stalled
/// subscription will never produce failed the test instead of hanging it.
#[test]
fn b2_taking_from_a_stalled_subscription_is_reported() {
    let result = bounded(|| {
        let server = Server::builder()
            .sdl("type Query { ok: Boolean } type Subscription { never: Int! }")
            .query("ok", |_| Ok(true))
            .subscription("never", |_| Ok(Never))
            .build()
            .unwrap();
        let tester = Tester::new(server);
        let mut s = block_on(tester.query("subscription { never }").subscribe()).unwrap();
        block_on(s.take(1)).len()
    });
    let Some(Err(message)) = result else {
        panic!("expected a panic, got {result:?} (None: it hung)");
    };
    assert!(message.contains("can never complete"), "{message}");
}

// ---------------------------------------------------------------------------
// TestStream (spec/TestStream.tla)

/// C-1 (`NothingReadyMeansOpen`): `assert_nothing_ready` passed on a
/// stream that had ended, so a subscription that ended where it should
/// have stayed open went unnoticed.
#[test]
fn c1_assert_nothing_ready_fails_on_an_ended_stream() {
    let server = Server::builder()
        .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
        .query("ok", |_| Ok(true))
        .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
        .build()
        .unwrap();
    let tester = Tester::new(server);
    let mut s = block_on(tester.query("subscription { count(to: 1) }").subscribe()).unwrap();
    assert_eq!(block_on(s.take(1)).len(), 1);
    let message = panic_message(|| {
        s.assert_nothing_ready();
    });
    assert!(message.contains("ended"), "{message}");
}

// ---------------------------------------------------------------------------
// merge_incremental (spec/IncrementalMerge.tla)

fn payloads(json: &[&str]) -> Vec<ExecutionResponse> {
    json.iter()
        .map(|p| artemis_test::decode::response_from_json(p).unwrap())
        .collect()
}

fn merge_error(json: &[&str]) -> String {
    match merge_incremental(&payloads(json)) {
        Ok(merged) => panic!("accepted, merged to {}", merged.to_json_string()),
        Err(e) => e.to_string(),
    }
}

/// M-1 (`AnnouncedOnce`): an id announced again after it completed was
/// accepted.
#[test]
fn m1_an_id_is_not_announced_twice() {
    let e = merge_error(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
        r#"{"incremental":[{"id":"0","data":{"b":2}}],"completed":[{"id":"0"}],"hasNext":true}"#,
        r#"{"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
        r#"{"incremental":[{"id":"0","data":{"c":3}}],"completed":[{"id":"0"}],"hasNext":false}"#,
    ]);
    assert_eq!(e, r#"payload 2: id "0" was announced before"#);
}

/// M-2: results and completions in the initial payload were merged; the
/// initial payload carries `data` and `pending` only.
#[test]
fn m2_the_initial_payload_has_no_results() {
    let e = merge_error(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":[]}],"incremental":[{"id":"0","data":{"b":2}}],"completed":[{"id":"0"}],"hasNext":false}"#,
    ]);
    assert_eq!(
        e,
        "payload 0: the initial payload carries `incremental` or `completed` entries"
    );
}

/// M-3 (`DataOnce`): a field delivered twice (here: again by a deferred
/// fragment after the initial payload) silently replaced the first value.
#[test]
fn m3_a_field_is_not_delivered_twice() {
    let e = merge_error(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
        r#"{"incremental":[{"id":"0","data":{"a":2}}],"completed":[{"id":"0"}],"hasNext":false}"#,
    ]);
    assert_eq!(
        e,
        r#"payload 1: deferred data for id "0" delivers `a` again (already in the data)"#
    );
}

/// M-4: top-level `errors` on a subsequent payload were merged; errors
/// after the initial payload belong to an `incremental` or `completed`
/// entry.
#[test]
fn m4_a_subsequent_payload_has_no_top_level_errors() {
    let e = merge_error(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
        r#"{"errors":[{"message":"stray"}],"completed":[{"id":"0"}],"hasNext":false}"#,
    ]);
    assert_eq!(
        e,
        "payload 1: a subsequent payload carries top-level `errors`"
    );
}

/// M-5 (`ParentFirst`): an id announced at a path that does not exist in
/// the data (its parent was never delivered) was accepted as long as no
/// result for it arrived.
#[test]
fn m5_a_pending_path_exists() {
    let e = merge_error(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":["nope"]}],"hasNext":true}"#,
        r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
    ]);
    assert_eq!(
        e,
        "payload 0: id \"0\" is announced at `nope`, which is not in the data"
    );
}

/// The merge still accepts what the server sends: a nested fragment
/// announced in the payload that delivers its parent, a stream inside it.
#[test]
fn a_child_announced_with_its_parents_data_is_accepted() {
    let merged = merge_incremental(&payloads(&[
        r#"{"data":{"a":1},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
        r#"{"pending":[{"id":"1","path":["o"]},{"id":"2","path":["o","l"]}],"incremental":[{"id":"0","data":{"o":{"x":1,"l":[1]}}}],"completed":[{"id":"0"}],"hasNext":true}"#,
        r#"{"incremental":[{"id":"1","data":{"y":2}},{"id":"2","items":[2]}],"completed":[{"id":"1"},{"id":"2"}],"hasNext":false}"#,
    ]))
    .unwrap();
    assert_eq!(
        merged.to_json_string(),
        r#"{"data":{"a":1,"o":{"x":1,"l":[1,2],"y":2}}}"#
    );
}

// ---------------------------------------------------------------------------
// HTTP readers (spec/SseReader.tla, spec/MultipartReader.tla)

#[cfg(feature = "http")]
mod http_readers {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::panic_message;
    use artemis_test::http::HttpTester;
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::http::{StatusCode, header};
    use axum::routing::post;

    fn body(status: u16, content_type: &'static str, body: &'static str) -> HttpTester<Router> {
        let status = StatusCode::from_u16(status).unwrap();
        HttpTester::new(Router::new().route(
            "/graphql",
            post(move || async move { (status, [(header::CONTENT_TYPE, content_type)], body) }),
        ))
    }

    const NEXT: &str = "event: next\ndata: {\"data\":{\"a\":1}}\n\n";

    /// E-1: an event cut off by the end of the body was dropped silently.
    #[tokio::test]
    async fn e1_a_truncated_event_is_reported() {
        let http = body(
            200,
            "text/event-stream",
            ":\n\nevent: next\ndata: {\"data\":{\"a\":1}}\n\nevent: next\ndata: {\"da",
        );
        let r = http.post("{ a }").send().await;
        let message = panic_message(|| {
            r.sse_events();
        });
        assert!(message.contains("ends inside an event"), "{message}");
    }

    /// E-2: a GraphQL-over-SSE body that ended without `complete` (the
    /// stream was cut, or the response was not an event stream at all) was
    /// read as a complete stream.
    #[tokio::test]
    async fn e2_a_body_without_complete_is_reported() {
        let http = body(
            200,
            "text/event-stream",
            ":\n\nevent: next\ndata: {\"data\":{\"a\":1}}\n\n",
        );
        let r = http.post("{ a }").send().await;
        let message = panic_message(|| {
            r.sse_responses();
        });
        assert!(message.contains("without `complete`"), "{message}");
        // Not an event stream at all: read as one event cut off.
        let http = body(
            400,
            "application/json",
            "{\"errors\":[{\"message\":\"no\"}]}",
        );
        let r = http.post("{ a }").send().await;
        let message = panic_message(|| {
            r.sse_responses();
        });
        assert!(message.contains("ends inside an event"), "{message}");
    }

    /// E-4: `SseStream::next_response` returned `None` at the end of a
    /// body that never sent `complete`, as it does at `complete`.
    #[tokio::test]
    async fn e4_next_response_reports_a_body_cut_before_complete() {
        let http = body(200, "text/event-stream", NEXT);
        let mut s = http.post("subscription { a }").sse().await;
        assert!(s.next_response().await.is_some());
        let r = tokio::spawn(async move { s.next_response().await.is_none() }).await;
        let message = r
            .expect_err("accepted a body without `complete`")
            .into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("without `complete`"), "{message}");
    }

    /// A body in two frames, split inside a two-byte character.
    struct Split(Vec<Bytes>);

    impl super::Stream for Split {
        type Item = Result<Bytes, std::io::Error>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.0.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Ready(Some(Ok(self.0.remove(0))))
            }
        }
    }

    /// E-3: an event stream frame boundary inside a multi-byte character
    /// panicked ("a UTF-8 event stream") on a valid stream.
    #[tokio::test]
    async fn e3_a_character_split_across_frames_is_read() {
        let event =
            "event: next\ndata: {\"data\":{\"a\":\"é\"}}\n\nevent: complete\ndata:\n\n".as_bytes();
        let at = event.iter().position(|&b| b == 0xC3).unwrap() + 1;
        let (first, second) = event.split_at(at);
        let first = Bytes::copy_from_slice(first);
        let second = Bytes::copy_from_slice(second);
        let http = HttpTester::new(Router::new().route(
            "/graphql",
            post(move || {
                let (first, second) = (first.clone(), second.clone());
                async move {
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(Split(vec![first, second])),
                    )
                }
            }),
        ));
        let mut s = http.post("subscription { a }").sse().await;
        s.next_response().await.unwrap().assert_data(r#"{"a":"é"}"#);
        assert!(s.next_response().await.is_none());
    }

    /// E-6 (Bug 1): `SseStream::next_response` returned `None` immediately on
    /// `complete` without draining the body to EOF, so a standard
    /// `while let Some(_) = s.next_response().await {}` loop silently accepted
    /// trailing events, trailing comments, and truncated trailing frames.
    #[tokio::test]
    async fn e6_next_response_drains_after_complete_and_catches_trailing_output() {
        for (label, raw, expected) in [
            (
                "trailing event",
                "event: next\ndata: {\"data\":{\"a\":1}}\n\nevent: complete\ndata:\n\nevent: next\ndata: {\"data\":{\"a\":2}}\n\n",
                "after `complete`",
            ),
            (
                "trailing comment",
                "event: next\ndata: {\"data\":{\"a\":1}}\n\nevent: complete\ndata:\n\n: keep-alive\n\n",
                "after `complete`",
            ),
            (
                "trailing partial frame",
                "event: next\ndata: {\"data\":{\"a\":1}}\n\nevent: complete\ndata:\n\nevent: next\ndata: {\"cut",
                "ends inside an event",
            ),
        ] {
            let http = body(200, "text/event-stream", raw);
            let mut s = http.post("subscription { a }").sse().await;
            let r = tokio::spawn(async move {
                let mut count = 0usize;
                while s.next_response().await.is_some() {
                    count += 1;
                }
                count
            })
            .await;
            let message = r
                .expect_err(&format!("silently accepted {label} after complete"))
                .into_panic();
            let message = message
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_default();
            assert!(message.contains(expected), "{label}: {message}");
        }
    }

    /// E-7 (Bug 2): polling `SseStream::next_response` again after a valid
    /// stream ended panicked (`"the body already ended"`) instead of being fused.
    #[tokio::test]
    async fn e7_next_response_is_fused_after_end() {
        let http = body(
            200,
            "text/event-stream",
            "event: next\ndata: {\"data\":{\"a\":1}}\n\nevent: complete\ndata:\n\n",
        );
        let mut s = http.post("subscription { a }").sse().await;
        s.next_response().await.unwrap().assert_data(r#"{"a":1}"#);
        assert!(s.next_response().await.is_none());
        assert!(s.next_response().await.is_none());
        assert!(s.next_response().await.is_none());
    }

    /// E-8 (Bug 3): `next_event()` advanced `body` and `decoder` without
    /// updating `state`, so mixing `next_event()` and `next_response()` on a
    /// valid GraphQL-over-SSE stream falsely panicked (`"without `complete`"`).
    #[tokio::test]
    async fn e8_mixing_next_event_and_next_response_keeps_state_in_sync() {
        let http = body(
            200,
            "text/event-stream",
            "event: next\ndata: {\"data\":{\"a\":1}}\n\nevent: complete\ndata:\n\n",
        );
        let mut s = http.post("subscription { a }").sse().await;
        let first = s.next_event().await.unwrap();
        assert_eq!(first.event.as_deref(), Some("next"));
        let complete = s.next_event().await.unwrap();
        assert_eq!(complete.event.as_deref(), Some("complete"));
        // Body ends cleanly right after `complete`: `next_response` must see
        // that `complete` was already read and drain cleanly to `None`.
        assert!(s.next_response().await.is_none());
        assert!(s.next_response().await.is_none());
    }

    /// P-1: `multipart()` documents that it panics unless the response is
    /// `200 multipart/mixed`, but never checked the status.
    #[tokio::test]
    async fn p1_multipart_checks_the_status() {
        let http = body(
            500,
            "multipart/mixed; boundary=\"-\"",
            "\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"data\":{\"a\":1}}\r\n-----\r\n",
        );
        let r = tokio::spawn(async move { http.post("{ a }").multipart().await }).await;
        let message = r.expect_err("accepted a 500").into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("expected status 200"), "{message}");
    }
}

// ---------------------------------------------------------------------------
// WebSocket client against the real server (spec/WsClient.tla)

#[cfg(feature = "ws")]
mod ws_client {
    use std::time::Duration;

    use artemis_axum::ws::GraphQLWs;
    use artemis_server::{Server, stream};
    use artemis_test::ws::{WsClient, WsMessage};
    use axum::extract::ws::{CloseFrame, Message};

    fn ws() -> GraphQLWs {
        GraphQLWs::new(
            Server::builder()
                .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
                .query("ok", |_| Ok(true))
                .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
                .build()
                .unwrap(),
        )
    }

    /// W-12: `next_for` an id the client never subscribed waited for ever.
    #[tokio::test]
    async fn w12_next_for_an_id_never_subscribed_is_reported() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::spawn(async move { client.next_for("nope").await.is_ok() }),
        )
        .await
        .expect("next_for waited for ever");
        let message = r.expect_err("expected a panic").into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("never subscribed"), "{message}");
    }

    /// W-13: the in-memory socket did not answer the client's close frame
    /// as axum's WebSocket (tungstenite) does, so the close handshake a
    /// real client completes looked unanswered in process.
    #[tokio::test]
    async fn w13_a_client_close_frame_is_answered() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        client.send_message(Message::Close(Some(CloseFrame {
            code: 1000,
            reason: "bye".into(),
        })));
        let reply = tokio::time::timeout(Duration::from_secs(5), client.recv())
            .await
            .expect("no reply");
        assert_eq!(
            reply,
            Some(WsMessage::Close(Some((1000, "bye".to_owned()))))
        );
        assert_eq!(client.recv().await, None);
    }

    /// W-16 (Bug 4a): `send_message` mutated `subscribed` before checking
    /// `client_gone`, so `subscribe` after `hang_up` bypassed W-12.
    #[tokio::test]
    async fn w16_subscribe_after_hang_up_does_not_mark_subscribed() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        client.hang_up();
        client.subscribe("after-hangup", "{ ok }");
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::spawn(async move { client.next_for("after-hangup").await.is_ok() }),
        )
        .await
        .expect("next_for waited for ever");
        let message = r.expect_err("expected W-12 panic").into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("never subscribed"), "{message}");
    }

    /// W-17 (Bug 4b): `subscribed` was never cleaned up on op completion or
    /// client cancellation, so `next_for` on a finished or cancelled id
    /// bypassed W-12 and hung for ever.
    #[tokio::test]
    async fn w17_next_for_finished_or_cancelled_op_is_reported() {
        // Case 1: operation already completed.
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        client.subscribe("1", "{ ok }");
        let responses = client.collect_for("1").await.unwrap();
        assert_eq!(responses.len(), 1);
        let r = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { client.next_for("1").await.is_ok() }),
        )
        .await
        .expect("next_for on a completed op waited for ever");
        let message = r.expect_err("expected panic on completed op").into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            message.contains("never subscribed") || message.contains("not active"),
            "{message}"
        );

        // Case 2: operation cancelled by client `complete`.
        let ws_never = GraphQLWs::new(
            Server::builder()
                .sdl("type Query { ok: Boolean } type Subscription { never: Int! }")
                .query("ok", |_| Ok(true))
                .subscription("never", |_| Ok(super::Never))
                .build()
                .unwrap(),
        );
        let mut client = WsClient::connect(&ws_never);
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        client.subscribe("2", "subscription { never }");
        client.complete("2");
        let r = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { client.next_for("2").await.is_ok() }),
        )
        .await
        .expect("next_for on a cancelled op waited for ever");
        let message = r.expect_err("expected panic on cancelled op").into_panic();
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            message.contains("never subscribed") || message.contains("not active"),
            "{message}"
        );
    }

    /// W-19 (Bug 5b): `next_for_subscribed` consumed `WsMessage::Close`
    /// without stashing it, so a subsequent `recv()` missed the close frame.
    #[tokio::test]
    async fn w19_next_for_preserves_close_frame_for_subsequent_recv() {
        let mut client = WsClient::connect(&ws());
        // Subscribing before `connection_init` causes the server to close with 4401.
        client.subscribe("a", "{ ok }");
        let expected_close = WsMessage::Close(Some((4401, "Unauthorized".to_owned())));
        match client.next_for("a").await {
            Err(artemis_test::ws::OperationError::Closed(Some(close))) => {
                assert_eq!(close, expected_close);
            }
            other => panic!("expected Closed(Some(4401)), got {other:?}"),
        }
        // A subsequent `recv()` must still observe the close frame, then `None`.
        assert_eq!(client.recv().await, Some(expected_close));
        assert_eq!(client.recv().await, None);
    }
}
