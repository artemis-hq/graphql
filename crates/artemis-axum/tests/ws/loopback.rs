//! `graphql-transport-ws` over a real loopback TCP socket: `GraphQLWs`
//! mounted in an axum router served by `axum::serve`, driven by a real
//! WebSocket client (`tokio-tungstenite`). Covers what the in-process
//! suite (`tests/ws.rs`) cannot: the HTTP upgrade, subprotocol negotiation,
//! real close frames and TCP disconnects.

use std::net::SocketAddr;
use std::time::Duration;

use crate::streaming_support::{Probe, server};
use artemis_axum::ws::{GraphQLWs, SUBPROTOCOL, close_code};
use artemis_axum::{GraphQL, Shutdown};
use futures_util::{SinkExt, StreamExt};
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

/// Regression (`spec/WsDriver.tla`, `PeerCloseAnswered`): a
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

/// Regression (`spec/ShutdownDrain.tla`, `NoPrematureDrainDuringWsUpgrade`):
/// `GraphQLWs::handle` returns HTTP `101 Switching Protocols` with an
/// `on_upgrade` callback. Triggering `Shutdown` + calling `wait_drained()`
/// in the gap between `handle` returning `101` and hyper executing `on_upgrade`
/// MUST NOT observe `Drained` prematurely: the upgrade must already hold its
/// `StreamGuard`, keep `wait_drained()` pending until `connection::run` sends
/// `1001 Going Away` and finishes, and then drain cleanly.
#[tokio::test]
async fn shutdown_during_ws_upgrade_gap_does_not_drain_prematurely() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let ws = GraphQLWs::new(server).shutdown(shutdown.clone());

    let upgrade_accepted = Arc::new(Notify::new());
    let release_101 = Arc::new(Notify::new());

    let app = axum::Router::new().route(
        "/graphql/ws",
        axum::routing::any({
            let ws = ws.clone();
            let upgrade_accepted = Arc::clone(&upgrade_accepted);
            let release_101 = Arc::clone(&release_101);
            move |req: axum::extract::Request| {
                let ws = ws.clone();
                let upgrade_accepted = Arc::clone(&upgrade_accepted);
                let release_101 = Arc::clone(&release_101);
                async move {
                    let resp = ws.handle(req).await;
                    assert_eq!(resp.status(), axum::http::StatusCode::SWITCHING_PROTOCOLS);
                    // Right here `GraphQLWs::handle` has already committed to
                    // `101 Switching Protocols`, while hyper has NOT yet sent
                    // `101` or resolved `on_upgrade`.
                    upgrade_accepted.notify_one();
                    // Hold the 101 response until the test checks active count,
                    // triggers shutdown, and verifies `wait_drained()` stays pending.
                    release_101.notified().await;
                    resp
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // Start the WebSocket client handshake; it will block until `release_101`.
    let client_task = tokio::spawn(async move { open(addr, Some(SUBPROTOCOL)).await });

    tokio::time::timeout(Duration::from_secs(5), upgrade_accepted.notified())
        .await
        .expect("handler accepted upgrade");
    assert_eq!(
        shutdown.active_streams(),
        1,
        "WebSocket upgrade must be registered before 101 response returns"
    );

    // Trigger shutdown BEFORE `101` is returned and BEFORE `on_upgrade` runs.
    let mut drain_fut = Box::pin(shutdown.trigger_and_wait());
    assert!(shutdown.is_triggered());
    assert!(
        !shutdown.is_drained(),
        "shutdown must NOT report drained while accepted WS upgrade has not run"
    );
    assert_eq!(shutdown.active_streams(), 1);

    // Poll `wait_drained()` once: it MUST remain Pending.
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut drain_fut)
            .await
            .is_err(),
        "wait_drained must stay pending during WS upgrade gap"
    );

    // Release the `101` response so hyper completes the upgrade and spawns
    // `on_upgrade` -> `connection::run`, which must close with `1001 Going Away`.
    release_101.notify_one();
    let (mut client, selected) = tokio::time::timeout(Duration::from_secs(5), client_task)
        .await
        .expect("client handshake completes")
        .unwrap();
    assert_eq!(selected.as_deref(), Some(SUBPROTOCOL));
    expect_close(&mut client, close_code::GOING_AWAY, "Server shutting down").await;
    drop(client);

    // Now that the connection flushed `1001` and closed, `wait_drained()` must finish.
    tokio::time::timeout(Duration::from_secs(5), drain_fut)
        .await
        .expect("wait_drained completes after upgraded WS closes");
    assert!(shutdown.is_drained());
    assert_eq!(shutdown.active_streams(), 0);
    server_task.abort();
}

/// Regression (`spec/ShutdownDrain.tla`, `DrainedEventuallyReached`):
/// if an HTTP upgrade is accepted by `GraphQLWs::handle` (registering its
/// `StreamGuard` eagerly) and the client disconnects / drops the response
/// before the upgrade completes so `on_upgrade` never invokes `connection::run`,
/// dropping the `on_upgrade` closure releases the guard and `wait_drained()`
/// still completes without hanging.
#[tokio::test]
async fn aborted_ws_upgrade_releases_shutdown_guard_and_drains() {
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::Notify;

    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let ws = GraphQLWs::new(server).shutdown(shutdown.clone());

    let upgrade_accepted = Arc::new(Notify::new());
    let release_handler = Arc::new(Notify::new());

    let app = axum::Router::new().route(
        "/graphql/ws",
        axum::routing::any({
            let ws = ws.clone();
            let upgrade_accepted = Arc::clone(&upgrade_accepted);
            let release_handler = Arc::clone(&release_handler);
            move |req: axum::extract::Request| {
                let ws = ws.clone();
                let upgrade_accepted = Arc::clone(&upgrade_accepted);
                let release_handler = Arc::clone(&release_handler);
                async move {
                    let resp = ws.handle(req).await;
                    assert_eq!(resp.status(), axum::http::StatusCode::SWITCHING_PROTOCOLS);
                    upgrade_accepted.notify_one();
                    release_handler.notified().await;
                    // Drop the 101 response without returning it to hyper (or
                    // after peer already disconnected) -> `on_upgrade` never runs
                    // `connection::run`, and the guard must still be released.
                    drop(resp);
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut raw = TcpStream::connect(addr).await.unwrap();
    raw.write_all(
        b"GET /graphql/ws HTTP/1.1\r\n\
          Host: localhost\r\n\
          Connection: Upgrade\r\n\
          Upgrade: websocket\r\n\
          Sec-WebSocket-Version: 13\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Protocol: graphql-transport-ws\r\n\r\n",
    )
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), upgrade_accepted.notified())
        .await
        .expect("handler accepted upgrade");
    assert_eq!(shutdown.active_streams(), 1);

    let drain_fut = shutdown.trigger_and_wait();
    assert!(!shutdown.is_drained());

    // Abort the upgrade by dropping the client TCP socket and releasing the handler.
    drop(raw);
    release_handler.notify_one();

    tokio::time::timeout(Duration::from_secs(5), drain_fut)
        .await
        .expect("wait_drained completes when aborted upgrade drops its guard");
    assert!(shutdown.is_drained());
    assert_eq!(shutdown.active_streams(), 0);
    server_task.abort();
}

/// Middleware that replaces the `101` with an ordinary response refuses the
/// upgrade while the keep-alive connection stays open: the guard must be
/// released with the response, not when the client disconnects (hyper drops
/// the pending upgrade on a non-`101` response since 1.13.1; with 1.13.0
/// this times out).
#[tokio::test]
async fn refused_ws_upgrade_on_an_open_connection_releases_shutdown_guard() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let ws = GraphQLWs::new(server).shutdown(shutdown.clone());
    let app = axum::Router::new().route(
        "/graphql/ws",
        axum::routing::any(move |req: axum::extract::Request| {
            let ws = ws.clone();
            async move {
                let resp = ws.handle(req).await;
                assert_eq!(resp.status(), axum::http::StatusCode::SWITCHING_PROTOCOLS);
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut raw = TcpStream::connect(addr).await.unwrap();
    raw.write_all(
        b"GET /graphql/ws HTTP/1.1\r\n\
          Host: localhost\r\n\
          Connection: Upgrade\r\n\
          Upgrade: websocket\r\n\
          Sec-WebSocket-Version: 13\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Protocol: graphql-transport-ws\r\n\r\n",
    )
    .await
    .unwrap();
    let mut status = [0; 12];
    raw.read_exact(&mut status).await.unwrap();
    assert_eq!(&status, b"HTTP/1.1 503");

    tokio::time::timeout(Duration::from_secs(5), shutdown.trigger_and_wait())
        .await
        .expect("a refused upgrade does not block drain while its client stays connected");
    assert_eq!(shutdown.active_streams(), 0);
    drop(raw);
    server_task.abort();
}

/// Post-trigger WS upgrades accepted via `GraphQLWs::handle` never increment
/// `active_streams`, never block `wait_drained`, and still close with `1001`.
#[tokio::test]
async fn post_trigger_ws_upgrade_does_not_block_drain_and_closes_with_1001() {
    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let addr = serve(GraphQLWs::new(server).shutdown(shutdown.clone())).await;

    shutdown.trigger();
    assert!(shutdown.is_drained());
    assert_eq!(shutdown.active_streams(), 0);

    let (mut client, selected) = open(addr, Some(SUBPROTOCOL)).await;
    assert_eq!(selected.as_deref(), Some(SUBPROTOCOL));
    assert_eq!(shutdown.active_streams(), 0);
    assert!(shutdown.is_drained());
    expect_close(&mut client, close_code::GOING_AWAY, "Server shutting down").await;
}

/// A non-WebSocket HTTP request rejected by `GraphQLWs::handle` must never
/// register a shutdown guard.
#[tokio::test]
async fn rejected_non_ws_request_does_not_register_shutdown_guard() {
    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let ws = GraphQLWs::new(server).shutdown(shutdown.clone());

    let req = axum::http::Request::builder()
        .uri("/graphql/ws")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = ws.handle(req).await;
    assert_ne!(resp.status(), axum::http::StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(shutdown.active_streams(), 0);
    shutdown.trigger();
    assert!(shutdown.is_drained());
}

/// An upgrade without `graphql-transport-ws` accepted before `Shutdown::trigger`
/// still holds its guard through the `4406` close frame and releases it once
/// closed so `wait_drained()` completes cleanly.
#[tokio::test]
async fn shutdown_during_unnegotiated_ws_upgrade_gap_waits_for_4406_and_drains() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let (server, _probe) = server();
    let shutdown = Shutdown::new();
    let ws = GraphQLWs::new(server).shutdown(shutdown.clone());

    let upgrade_accepted = Arc::new(Notify::new());
    let release_101 = Arc::new(Notify::new());

    let app = axum::Router::new().route(
        "/graphql/ws",
        axum::routing::any({
            let ws = ws.clone();
            let upgrade_accepted = Arc::clone(&upgrade_accepted);
            let release_101 = Arc::clone(&release_101);
            move |req: axum::extract::Request| {
                let ws = ws.clone();
                let upgrade_accepted = Arc::clone(&upgrade_accepted);
                let release_101 = Arc::clone(&release_101);
                async move {
                    let resp = ws.handle(req).await;
                    assert_eq!(resp.status(), axum::http::StatusCode::SWITCHING_PROTOCOLS);
                    upgrade_accepted.notify_one();
                    release_101.notified().await;
                    resp
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let client_task = tokio::spawn(async move { open(addr, None).await });

    tokio::time::timeout(Duration::from_secs(5), upgrade_accepted.notified())
        .await
        .expect("handler accepted upgrade");
    assert_eq!(shutdown.active_streams(), 1);

    let drain_fut = shutdown.trigger_and_wait();
    assert!(!shutdown.is_drained());

    release_101.notify_one();
    let (mut client, selected) = tokio::time::timeout(Duration::from_secs(5), client_task)
        .await
        .expect("client handshake completes")
        .unwrap();
    assert!(selected.is_none());
    expect_close(
        &mut client,
        close_code::SUBPROTOCOL_NOT_ACCEPTABLE,
        "Subprotocol not acceptable",
    )
    .await;
    drop(client);

    tokio::time::timeout(Duration::from_secs(5), drain_fut)
        .await
        .expect("wait_drained completes after 4406 closes");
    assert!(shutdown.is_drained());
    assert_eq!(shutdown.active_streams(), 0);
    server_task.abort();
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
    // Let the server fill the TCP buffers, then check it stops: 100ms without
    // a pull. The kernel may still take a little more after a shorter pause
    // (its buffers grow), so a late pull restarts the window; a source that
    // ignores backpressure never leaves one.
    let mut last = 0;
    let mut stable_ticks = 0;
    let mut settled = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let pulled = probe.pulled();
        if pulled > 0 && pulled == last {
            stable_ticks += 1;
            if stable_ticks >= 4 {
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
        "the source is still pulled while the client does not read (last={last})"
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
