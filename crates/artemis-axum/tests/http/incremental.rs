//! Incremental delivery (`@defer` / `@stream`) over the transports: the
//! `multipart/mixed` response (negotiation, byte-for-byte framing, the
//! merged result for clients that do not ask for multipart, request errors,
//! client disconnects), and successive `next` messages over SSE and
//! `graphql-transport-ws`.

use std::sync::{Arc, Mutex};

use crate::streaming_support::{Probe, Receiver, Tracked};
use artemis_axum::GraphQL;
use artemis_server::{Server, stream};
use axum::body::Body;
use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use tokio::sync::mpsc;

const SDL: &str = r"
type Query { hello: String! slow: String! numbers: [Int!]! feed: [Int!]! }
type Subscription { count: Int! }
";

const MULTIPART: &str = "multipart/mixed; boundary=\"-\"";
const GRAPHQL_RESPONSE: &str = "application/graphql-response+json; charset=utf-8";
const PART: &str = "\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n";
const CLOSE: &str = "\r\n-----\r\n";

/// The senders of open `feed` lists.
type Feeds = Arc<Mutex<Vec<mpsc::UnboundedSender<i64>>>>;

fn server() -> (Server, Arc<Probe>, Feeds) {
    let probe = Arc::new(Probe::default());
    let feeds: Feeds = Arc::default();
    let server = Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .query("hello", |_| Ok("world"))
        .query("slow", |_| Ok("later"))
        .query("numbers", |_| Ok(stream::iter([1_i64, 2, 3])))
        .query("feed", {
            let probe = Arc::clone(&probe);
            let feeds = Arc::clone(&feeds);
            move |_| {
                let (tx, rx) = mpsc::unbounded_channel();
                feeds.lock().unwrap().push(tx);
                Ok(Tracked::new(Receiver(rx), &probe, true))
            }
        })
        .subscription("count", |_| Ok(stream::iter([1_i64])))
        .build()
        .expect("valid server");
    (server, probe, feeds)
}

fn post(query: &str, accept: &str) -> Request<Body> {
    let body = artemis_server::Value::object([("query", artemis_server::Value::from(query))]);
    Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", accept)
        .body(Body::from(body.to_json_string()))
        .unwrap()
}

use crate::common::send_stream as send;

async fn text(body: Body) -> String {
    let bytes: Bytes = body.collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// The multipart body for these payloads.
fn parts(payloads: &[&str]) -> String {
    let mut out = String::new();
    for payload in payloads {
        out.push_str(PART);
        out.push_str(payload);
    }
    out.push_str(CLOSE);
    out
}

const DEFER: &str = "{ hello ... @defer { slow } }";
const DEFER_INITIAL: &str =
    r#"{"data":{"hello":"world"},"pending":[{"id":"0","path":[]}],"hasNext":true}"#;
const DEFER_REST: &str = r#"{"incremental":[{"id":"0","data":{"slow":"later"}}],"completed":[{"id":"0"}],"hasNext":false}"#;
const MERGED: &str = r#"{"data":{"hello":"world","slow":"later"}}"#;

mod multipart {
    use super::*;

    #[tokio::test]
    async fn deferred_fragment_is_a_second_part() {
        let (server, _, _) = server();
        let (status, content_type, body) =
            send(GraphQL::new(server), post(DEFER, "multipart/mixed")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type, MULTIPART);
        assert_eq!(text(body).await, parts(&[DEFER_INITIAL, DEFER_REST]));
    }

    #[tokio::test]
    async fn streamed_list_items_are_parts() {
        let (server, _, _) = server();
        let (status, content_type, body) = send(
            GraphQL::new(server),
            post("{ numbers @stream(initialCount: 1) }", "multipart/mixed"),
        )
        .await;
        assert_eq!((status, content_type.as_str()), (StatusCode::OK, MULTIPART));
        let body = text(body).await;
        assert!(
            body.starts_with(&format!(
                r#"{PART}{{"data":{{"numbers":[1]}},"pending":[{{"id":"0","path":["numbers"]}}],"hasNext":true}}"#
            )),
            "{body}"
        );
        assert!(body.contains(r#""items":[2]"#), "{body}");
        assert!(body.contains(r#""items":[3]"#), "{body}");
        assert!(
            body.ends_with(&format!(r#""hasNext":false}}{CLOSE}"#)),
            "{body}"
        );
    }

    /// Apollo Client's and Relay's `Accept`.
    #[tokio::test]
    async fn defer_spec_parameter_and_json_fallback_negotiate_multipart() {
        let (server, _, _) = server();
        let (status, content_type, body) = send(
            GraphQL::new(server),
            post(
                DEFER,
                "multipart/mixed;deferSpec=20220824, application/json",
            ),
        )
        .await;
        assert_eq!((status, content_type.as_str()), (StatusCode::OK, MULTIPART));
        assert_eq!(text(body).await, parts(&[DEFER_INITIAL, DEFER_REST]));
    }

    /// A client that does not list `multipart/mixed` gets the merged result
    /// as one response: `*/*` never selects multipart.
    #[tokio::test]
    async fn other_clients_get_the_merged_result() {
        let (server, _, _) = server();
        let service = GraphQL::new(server);
        for accept in [
            "*/*",
            "application/json",
            "application/graphql-response+json",
            "multipart/mixed;q=0.5, application/json",
        ] {
            let (status, _, body) = send(service.clone(), post(DEFER, accept)).await;
            assert_eq!(status, StatusCode::OK, "{accept}");
            assert_eq!(text(body).await, MERGED, "{accept}");
        }
    }

    #[tokio::test]
    async fn disabled_multipart_serves_the_merged_result() {
        let (server, _, _) = server();
        let (status, content_type, body) = send(
            GraphQL::new(server).multipart(false),
            post(DEFER, "multipart/mixed, application/json;q=0.1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type, "application/json; charset=utf-8");
        assert_eq!(text(body).await, MERGED);
    }

    #[tokio::test]
    async fn query_without_directives_is_one_part() {
        let (server, _, _) = server();
        let (status, content_type, body) =
            send(GraphQL::new(server), post("{ hello }", "multipart/mixed")).await;
        assert_eq!((status, content_type.as_str()), (StatusCode::OK, MULTIPART));
        assert_eq!(text(body).await, parts(&[r#"{"data":{"hello":"world"}}"#]));
    }

    /// A request error has no payloads: one GraphQL response, `400`.
    #[tokio::test]
    async fn request_errors_are_one_graphql_response() {
        let (server, _, _) = server();
        let service = GraphQL::new(server);
        for query in ["{ nope }", "subscription { count }", "{ hello"] {
            let (status, content_type, body) =
                send(service.clone(), post(query, "multipart/mixed")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
            assert_eq!(content_type, GRAPHQL_RESPONSE, "{query}");
            assert!(text(body).await.starts_with(r#"{"errors":"#), "{query}");
        }
    }

    /// Dropping the body (the client went away) drops the response stream,
    /// and with it the pending streamed list's source.
    #[tokio::test]
    async fn client_disconnect_cancels_pending_work() {
        let (server, probe, feeds) = server();
        let (status, _, mut body) = send(
            GraphQL::new(server),
            post("{ hello feed @stream }", "multipart/mixed"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            String::from_utf8(first.to_vec()).unwrap(),
            format!(
                r#"{PART}{{"data":{{"hello":"world","feed":[]}},"pending":[{{"id":"0","path":["feed"]}}],"hasNext":true}}"#
            )
        );
        for tx in feeds.lock().unwrap().iter() {
            tx.send(7).unwrap();
        }
        let second = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(
            String::from_utf8(second.to_vec())
                .unwrap()
                .ends_with(r#"{"incremental":[{"id":"0","items":[7]}],"hasNext":true}"#)
        );
        assert_eq!(probe.live(), 1);
        drop(body);
        assert_eq!(probe.live(), 0, "the source is dropped with the body");
        assert!(
            feeds
                .lock()
                .unwrap()
                .iter()
                .all(mpsc::UnboundedSender::is_closed)
        );
    }

    /// T-1 (`spec/MultipartBody.tla`, `ShutdownEnds`): a multipart response
    /// whose streamed list never ends is closed (close delimiter, pending
    /// work dropped) when the server's `Shutdown` is triggered, as an event
    /// stream is, so that a graceful shutdown waiting for in-flight
    /// responses finishes. It used to wait for the list — and without the
    /// `sse` feature (`--no-default-features`, or `--features ws` only) the
    /// shutdown wiring was compiled out.
    #[tokio::test(start_paused = true)]
    async fn shutdown_closes_an_open_multipart_response() {
        let (server, probe, _feeds) = server();
        let shutdown = artemis_axum::Shutdown::new();
        let (status, _, mut body) = send(
            GraphQL::new(server).shutdown(shutdown.clone()),
            post("{ hello feed @stream }", "multipart/mixed"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(String::from_utf8(first.to_vec()).unwrap().starts_with(PART));
        assert_eq!(probe.live(), 1);
        shutdown.trigger();
        let close = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
            .await
            .expect("the body ends on shutdown")
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(close, CLOSE.as_bytes());
        assert!(body.frame().await.is_none());
        assert_eq!(probe.live(), 0, "the source is dropped on shutdown");

        // A response opened after the trigger closes at once, like an event
        // stream opened then.
        let (server, _, _) = super::server();
        let (_, _, body) = send(
            GraphQL::new(server).shutdown(shutdown),
            post("{ hello feed @stream }", "multipart/mixed"),
        )
        .await;
        let all = text(body).await;
        assert_eq!(all, CLOSE);
    }

    /// `Shutdown::trigger_and_wait` waits until active `multipart/mixed`
    /// responses emit their close delimiter and drop, and is not blocked by
    /// responses opened after `trigger`.
    #[tokio::test(start_paused = true)]
    async fn shutdown_trigger_and_wait_drains_multipart_response() {
        let (server, probe, _feeds) = server();
        let shutdown = artemis_axum::Shutdown::new();
        let service = GraphQL::new(server).shutdown(shutdown.clone());

        let (status, _, mut body) = send(
            service.clone(),
            post("{ hello feed @stream }", "multipart/mixed"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(String::from_utf8(first.to_vec()).unwrap().starts_with(PART));
        assert_eq!(probe.live(), 1);
        assert_eq!(shutdown.active_streams(), 1);
        assert!(!shutdown.is_drained());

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

        // A multipart response opened after trigger closes at once without
        // bumping active_streams or blocking drain.
        let (_, _, after_body) =
            send(service, post("{ hello feed @stream }", "multipart/mixed")).await;
        assert_eq!(shutdown.active_streams(), 1);

        let close = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(close, CLOSE.as_bytes());
        assert!(body.frame().await.is_none());
        assert_eq!(probe.live(), 0);
        // Guard drops with the body after the close delimiter has been read.
        assert_eq!(shutdown.active_streams(), 1);
        drop(body);

        drain_task.await.unwrap();
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        assert_eq!(text(after_body).await, CLOSE);
    }
}

#[cfg(feature = "sse")]
mod sse {
    use std::time::Duration;

    use super::*;

    /// Each payload is one `next` event; the merged result is never sent.
    #[tokio::test]
    async fn payloads_are_successive_next_events() {
        let (server, _, _) = server();
        let (status, _, body) = send(GraphQL::new(server), post(DEFER, "text/event-stream")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            text(body).await,
            format!(
                ":\n\nevent: next\ndata: {DEFER_INITIAL}\n\nevent: next\ndata: {DEFER_REST}\n\nevent: complete\ndata:\n\n"
            )
        );
    }

    /// SSE wins a tie with multipart: it is also a subscription's delivery.
    #[tokio::test]
    async fn event_stream_wins_a_tie_with_multipart() {
        let (server, _, _) = server();
        let (_, content_type, _) = send(
            GraphQL::new(server),
            post(DEFER, "multipart/mixed, text/event-stream"),
        )
        .await;
        assert!(
            content_type.starts_with("text/event-stream"),
            "{content_type}"
        );
    }

    #[tokio::test]
    async fn client_disconnect_cancels_pending_work() {
        let (server, probe, _) = server();
        let (_, _, mut body) = send(
            GraphQL::new(server),
            post("{ feed @stream }", "text/event-stream"),
        )
        .await;
        // The opening comment, then the initial payload.
        let _ = body.frame().await;
        let _ = tokio::time::timeout(Duration::from_secs(5), body.frame()).await;
        assert_eq!(probe.live(), 1);
        drop(body);
        assert_eq!(probe.live(), 0);
    }
}

#[cfg(feature = "ws")]
mod ws {
    use std::time::Duration;

    use super::*;
    use crate::streaming_support::{Received, socket_pair};
    use artemis_axum::ws::GraphQLWs;

    #[tokio::test(start_paused = true)]
    async fn payloads_are_successive_next_messages_and_complete_cancels() {
        let (server, probe, feeds) = server();
        let ws = GraphQLWs::new(server);
        let (server_socket, client) = socket_pair(1024);
        let parts = http::Request::get("/graphql/ws")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let task = tokio::spawn(async move { ws.serve(parts, server_socket).await });
        let recv = || async {
            match tokio::time::timeout(Duration::from_secs(60), client.recv()).await {
                Ok(Some(message)) => Received::of(message).text(),
                other => panic!("no message: {other:?}"),
            }
        };
        client.send_text(r#"{"type":"connection_init"}"#);
        assert_eq!(recv().await, r#"{"type":"connection_ack"}"#);
        client.send_text(&format!(
            r#"{{"id":"d","type":"subscribe","payload":{{"query":"{DEFER}"}}}}"#
        ));
        assert_eq!(
            recv().await,
            format!(r#"{{"id":"d","type":"next","payload":{DEFER_INITIAL}}}"#)
        );
        assert_eq!(
            recv().await,
            format!(r#"{{"id":"d","type":"next","payload":{DEFER_REST}}}"#)
        );
        assert_eq!(recv().await, r#"{"id":"d","type":"complete"}"#);

        // A client `complete` drops the pending stream's source.
        client.send_text(r#"{"id":"s","type":"subscribe","payload":{"query":"{ feed @stream }"}}"#);
        assert!(recv().await.starts_with(r#"{"id":"s","type":"next""#));
        assert_eq!(probe.live(), 1);
        client.send_text(r#"{"id":"s","type":"complete"}"#);
        client.send_text(r#"{"type":"ping"}"#);
        assert_eq!(recv().await, r#"{"type":"pong"}"#);
        assert_eq!(probe.live(), 0);
        assert!(
            feeds
                .lock()
                .unwrap()
                .iter()
                .all(mpsc::UnboundedSender::is_closed)
        );
        drop(client);
        let _ = task.await;
    }
}
