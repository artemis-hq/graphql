//! `graphql-transport-ws` over a real loopback TCP socket: `GraphQLWs`
//! mounted in an axum router served by `axum::serve`, driven by a real
//! WebSocket client (`tokio-tungstenite`). Covers what the in-process
//! suite (`tests/ws.rs`) cannot: the HTTP upgrade, subprotocol negotiation,
//! real close frames and TCP disconnects.

#![cfg(feature = "ws")]

mod streaming_support;

use std::net::SocketAddr;
use std::time::Duration;

use artemis_axum::ws::{GraphQLWs, SUBPROTOCOL, close_code};
use artemis_axum::{GraphQL, Shutdown};
use futures_util::{SinkExt, StreamExt};
use streaming_support::{Probe, server};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Message, http::HeaderValue};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn serve(ws: GraphQLWs) -> SocketAddr {
    let http = GraphQL::new(ws.server().clone());
    let app = axum::Router::new()
        .route_service("/graphql", http)
        .route_service("/graphql/ws", ws);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn open(addr: SocketAddr, protocols: Option<&str>) -> (Client, Option<String>) {
    let mut request = format!("ws://{addr}/graphql/ws")
        .into_client_request()
        .unwrap();
    if let Some(p) = protocols {
        request
            .headers_mut()
            .insert("sec-websocket-protocol", HeaderValue::from_str(p).unwrap());
    }
    let (client, response) = tokio_tungstenite::connect_async(request).await.unwrap();
    let selected = response
        .headers()
        .get("sec-websocket-protocol")
        .map(|v| v.to_str().unwrap().to_owned());
    (client, selected)
}

async fn recv(client: &mut Client) -> Message {
    tokio::time::timeout(Duration::from_secs(10), client.next())
        .await
        .expect("a message within 10s")
        .expect("open")
        .expect("no error")
}

async fn expect_text(client: &mut Client, expected: &str) {
    match recv(client).await {
        Message::Text(t) => assert_eq!(t.as_str(), expected),
        other => panic!("expected {expected}, got {other:?}"),
    }
}

async fn expect_close(client: &mut Client, code: u16, reason: &str) {
    match recv(client).await {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::from(code));
            assert_eq!(frame.reason.as_str(), reason);
        }
        other => panic!("expected close {code}, got {other:?}"),
    }
}

async fn send(client: &mut Client, text: &str) {
    client.send(Message::Text(text.into())).await.unwrap();
}

async fn settle(probe: &Probe) {
    for _ in 0..500 {
        if probe.live() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} source(s) still alive", probe.live());
}

async fn wait_for_feeds(probe: &Probe, expected: usize) {
    for _ in 0..500 {
        if probe.feeds() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!(
        "timed out waiting for {expected} active feed(s); only {} started",
        probe.feeds()
    );
}

#[tokio::test]
async fn negotiates_the_subprotocol_and_runs_operations() {
    let (server, probe) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    let (mut client, selected) = open(addr, Some("graphql-ws, graphql-transport-ws")).await;
    assert_eq!(selected.as_deref(), Some(SUBPROTOCOL));
    send(&mut client, r#"{"type":"connection_init"}"#).await;
    expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
    send(&mut client, r#"{"type":"ping","payload":{"a":1}}"#).await;
    expect_text(&mut client, r#"{"type":"pong","payload":{"a":1}}"#).await;
    send(
        &mut client,
        r#"{"id":"1","type":"subscribe","payload":{"query":"subscription { count(to: 2) }"}}"#,
    )
    .await;
    expect_text(
        &mut client,
        r#"{"id":"1","type":"next","payload":{"data":{"count":0}}}"#,
    )
    .await;
    expect_text(
        &mut client,
        r#"{"id":"1","type":"next","payload":{"data":{"count":1}}}"#,
    )
    .await;
    expect_text(&mut client, r#"{"id":"1","type":"complete"}"#).await;
    send(
        &mut client,
        r#"{"id":"2","type":"subscribe","payload":{"query":"{ hello }"}}"#,
    )
    .await;
    expect_text(
        &mut client,
        r#"{"id":"2","type":"next","payload":{"data":{"hello":"world"}}}"#,
    )
    .await;
    expect_text(&mut client, r#"{"id":"2","type":"complete"}"#).await;
    client.close(None).await.unwrap();
    settle(&probe).await;
}

/// A client that offers subprotocols, none of them `graphql-transport-ws`,
/// gets an upgrade without a subprotocol, which a conforming client (like a
/// browser, RFC 6455 §4.1) fails itself; the server closes it with `4406`
/// either way. A client offering none sees the `4406`.
#[tokio::test]
async fn legacy_or_missing_subprotocols_close_with_4406() {
    let (server, _) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    for offered in ["graphql-ws", "subscriptions-transport-ws"] {
        let mut request = format!("ws://{addr}/graphql/ws")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("sec-websocket-protocol", HeaderValue::from_static(offered));
        let error = tokio_tungstenite::connect_async(request).await.unwrap_err();
        assert!(
            error.to_string().contains("SubProtocol"),
            "{offered}: {error}"
        );
    }
    let (mut client, selected) = open(addr, None).await;
    assert_eq!(selected, None);
    expect_close(
        &mut client,
        close_code::SUBPROTOCOL_NOT_ACCEPTABLE,
        "Subprotocol not acceptable",
    )
    .await;
}

#[tokio::test]
async fn a_plain_http_request_is_not_upgraded() {
    let (server, _) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(conn);
    let request = http::Request::get("/graphql/ws")
        .header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert!(response.status().is_client_error(), "{}", response.status());
}

#[tokio::test]
async fn timeouts_and_protocol_errors_close_the_socket() {
    let (server, _) = server();
    let ws = GraphQLWs::new(server).connection_init_timeout(Duration::from_millis(25));
    let addr = serve(ws).await;
    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    expect_close(
        &mut client,
        close_code::CONNECTION_INITIALISATION_TIMEOUT,
        "Connection initialisation timeout",
    )
    .await;

    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    send(
        &mut client,
        r#"{"id":"1","type":"subscribe","payload":{"query":"{ hello }"}}"#,
    )
    .await;
    expect_close(&mut client, close_code::UNAUTHORIZED, "Unauthorized").await;

    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    send(&mut client, r#"{"type":"connection_init"}"#).await;
    expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
    send(&mut client, "not json").await;
    expect_close(
        &mut client,
        close_code::BAD_REQUEST,
        "Message is not valid JSON: invalid literal at byte 0",
    )
    .await;
}

#[tokio::test]
async fn client_complete_and_disconnects_release_sources() {
    let (server, probe) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    send(&mut client, r#"{"type":"connection_init"}"#).await;
    expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
    for i in 0..20 {
        send(
            &mut client,
            &format!(r#"{{"id":"{i}","type":"subscribe","payload":{{"query":"subscription {{ feed }}"}}}}"#),
        )
        .await;
    }
    send(&mut client, r#"{"type":"ping"}"#).await;
    expect_text(&mut client, r#"{"type":"pong"}"#).await;
    wait_for_feeds(&probe, 20).await;
    probe.publish(7);
    for _ in 0..20 {
        let Message::Text(t) = recv(&mut client).await else {
            panic!()
        };
        assert!(
            t.as_str()
                .ends_with(r#""type":"next","payload":{"data":{"feed":7}}}"#),
            "{t}"
        );
    }
    send(&mut client, r#"{"id":"0","type":"complete"}"#).await;
    for _ in 0..500 {
        if probe.feeds() == 19 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(probe.feeds(), 19);
    // Drop the TCP connection without a close frame.
    drop(client);
    settle(&probe).await;
}

/// Regression (`spec/asis/WsDriverAsIs.tla`, `PeerCloseAnswered`): a
/// client's close frame was never answered — the connection dropped the
/// socket at once, before the reply axum's WebSocket had queued was
/// flushed, so the client saw `ResetWithoutClosingHandshake` (a browser, an
/// unclean close with `1006`). RFC 6455 §5.5.1: "If an endpoint receives a
/// Close frame and did not previously send a Close frame, the endpoint MUST
/// send a Close frame in response". Its operations are still cancelled.
#[tokio::test]
async fn a_client_close_frame_is_answered() {
    let (server, probe) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    send(&mut client, r#"{"type":"connection_init"}"#).await;
    expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
    send(
        &mut client,
        r#"{"id":"f","type":"subscribe","payload":{"query":"subscription { feed }"}}"#,
    )
    .await;
    wait_for_feeds(&probe, 1).await;
    client
        .send(Message::Close(Some(
            tokio_tungstenite::tungstenite::protocol::CloseFrame {
                code: CloseCode::Normal,
                reason: "bye".into(),
            },
        )))
        .await
        .unwrap();
    match recv(&mut client).await {
        Message::Close(Some(frame)) => assert_eq!(frame.code, CloseCode::Normal),
        other => panic!("expected the close reply, got {other:?}"),
    }
    let end = tokio::time::timeout(Duration::from_secs(10), client.next())
        .await
        .expect("the server closes the TCP connection");
    assert!(end.is_none(), "{end:?}");
    settle(&probe).await;
}

#[tokio::test]
async fn graceful_shutdown_closes_with_1001() {
    let (server, probe) = server();
    let shutdown = Shutdown::new();
    let addr = serve(GraphQLWs::new(server).shutdown(shutdown.clone())).await;
    let mut clients = Vec::new();
    for _ in 0..3 {
        let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
        send(&mut client, r#"{"type":"connection_init"}"#).await;
        expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
        send(
            &mut client,
            r#"{"id":"f","type":"subscribe","payload":{"query":"subscription { feed }"}}"#,
        )
        .await;
        clients.push(client);
    }
    wait_for_feeds(&probe, 3).await;
    shutdown.trigger();
    for client in &mut clients {
        expect_close(client, close_code::GOING_AWAY, "Server shutting down").await;
    }
    settle(&probe).await;
}

/// The slow-client policy through a real socket: a client that stops
/// reading bounds what the server pulls from the source to what the
/// socket buffers hold.
#[tokio::test]
async fn a_client_that_stops_reading_stops_the_source() {
    let (server, probe) = server();
    let addr = serve(GraphQLWs::new(server)).await;
    let (mut client, _) = open(addr, Some(SUBPROTOCOL)).await;
    send(&mut client, r#"{"type":"connection_init"}"#).await;
    expect_text(&mut client, r#"{"type":"connection_ack"}"#).await;
    send(
        &mut client,
        r#"{"id":"f","type":"subscribe","payload":{"query":"subscription { forever }"}}"#,
    )
    .await;
    // Let the server fill the TCP buffers, then check it stops.
    let mut last = 0;
    let mut stable_ticks = 0;
    let mut settled = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let pulled = probe.pulled();
        if pulled > 0 && pulled == last {
            stable_ticks += 1;
            if stable_ticks >= 2 {
                settled = true;
                break;
            }
        } else {
            stable_ticks = 0;
            last = pulled;
        }
    }
    assert!(
        settled && last > 0,
        "backpressure did not stabilize (last={last})"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        probe.pulled(),
        last,
        "the source is not pulled while the client does not read"
    );
    // Reading resumes it, in order.
    for n in 0..100 {
        let Message::Text(t) = recv(&mut client).await else {
            panic!()
        };
        assert_eq!(
            t.as_str(),
            format!(r#"{{"id":"f","type":"next","payload":{{"data":{{"forever":{n}}}}}}}"#)
        );
    }
    drop(client);
    settle(&probe).await;
}
