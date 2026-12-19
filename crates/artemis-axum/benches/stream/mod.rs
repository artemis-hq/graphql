//! Shared by the streaming benches: the streaming test fixtures (a server
//! whose `forever`, `feed` and `count` subscriptions report pulls, and an
//! in-memory WebSocket), and clients for both transports in process and
//! over loopback.

#![allow(dead_code, unreachable_pub)]

#[path = "../../tests/streaming_support/mod.rs"]
pub mod fixtures;

use std::net::SocketAddr;

use artemis_axum::GraphQL;
use artemis_axum::ws::GraphQLWs;
use artemis_server::{Request, Server};
use axum::extract::ws::Message;
use bytes::{Buf, Bytes};
use fixtures::{ClientSocket, Probe, socket_pair};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tower::ServiceExt;

/// The upgrade request's parts for an in-process connection.
pub fn parts() -> http::request::Parts {
    http::Request::new(()).into_parts().0
}

/// A `subscribe` message (the query must not contain `"`).
pub fn subscribe(id: &str, query: &str) -> String {
    format!(r#"{{"id":"{id}","type":"subscribe","payload":{{"query":"{query}"}}}}"#)
}

/// Whether a text frame is an operation's `complete`.
pub fn is_complete(text: &str) -> bool {
    text.contains(r#""type":"complete""#)
}

/// Wait until `n` feed subscriptions are open.
pub async fn wait_feeds(probe: &Probe, n: usize) {
    let mut spins = 0u32;
    while probe.feeds() != n {
        spins += 1;
        assert!(spins < 1_000_000, "{} feeds, expected {n}", probe.feeds());
        tokio::task::yield_now().await;
    }
}

// ---------------------------------------------------------------------------
// WebSocket, in process (the tests' in-memory socket).

/// An initialised in-process connection whose server-to-client buffer
/// holds `capacity` frames.
pub async fn ws_connect(ws: &GraphQLWs, capacity: usize) -> ClientSocket {
    let (server, client) = socket_pair(capacity);
    let ws = ws.clone();
    tokio::spawn(async move { ws.serve(parts(), server).await });
    client.send_text(r#"{"type":"connection_init"}"#);
    let ack = client.recv().await.expect("connection_ack");
    assert!(matches!(ack, Message::Text(_)), "{ack:?}");
    client
}

/// The next frame's text.
pub async fn ws_text(client: &ClientSocket) -> Message {
    client.recv().await.expect("a frame")
}

// ---------------------------------------------------------------------------
// WebSocket over loopback (tokio-tungstenite).

pub type WsClient = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Connect, initialise and wait for the ack.
pub async fn ws_loopback(addr: SocketAddr) -> WsClient {
    let mut request = format!("ws://{addr}/graphql/ws")
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "sec-websocket-protocol",
        http::HeaderValue::from_static("graphql-transport-ws"),
    );
    let (mut client, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    client
        .send(tungstenite::Message::text(r#"{"type":"connection_init"}"#))
        .await
        .unwrap();
    let ack = ws_loopback_frame(&mut client).await;
    assert!(ack.contains("connection_ack"), "{ack}");
    client
}

pub async fn ws_loopback_send(client: &mut WsClient, text: &str) {
    client.send(tungstenite::Message::text(text)).await.unwrap();
}

/// The next text frame.
pub async fn ws_loopback_frame(client: &mut WsClient) -> String {
    loop {
        match client.next().await.expect("open").expect("no error") {
            tungstenite::Message::Text(t) => return t.as_str().to_owned(),
            tungstenite::Message::Ping(_) | tungstenite::Message::Pong(_) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Server-Sent Events.

/// Events read from an event stream body (keep-alive comments skipped).
pub struct SseReader<B> {
    body: B,
    buf: bytes::BytesMut,
}

impl<B> SseReader<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Debug,
{
    pub fn new(body: B) -> Self {
        Self {
            body,
            buf: bytes::BytesMut::new(),
        }
    }

    /// The next event (without its trailing blank line), or `None` at the
    /// end of the body.
    pub async fn event(&mut self) -> Option<Bytes> {
        loop {
            if let Some(end) = self.buf.windows(2).position(|w| w == b"\n\n") {
                let event = self.buf.split_to(end + 2).freeze();
                if event.first() == Some(&b':') {
                    continue;
                }
                return Some(event.slice(..end));
            }
            let frame = self.body.frame().await?.expect("body");
            if let Ok(mut data) = frame.into_data() {
                while data.has_remaining() {
                    let chunk = data.chunk();
                    self.buf.extend_from_slice(chunk);
                    let n = chunk.len();
                    data.advance(n);
                }
            }
        }
    }

    /// Wait for the opening comment (the response is established).
    pub async fn opened(&mut self) {
        while self.buf.is_empty() {
            let frame = self
                .body
                .frame()
                .await
                .expect("opening comment")
                .expect("body");
            if let Ok(data) = frame.into_data() {
                self.buf.extend_from_slice(&data);
            }
        }
    }
}

/// An SSE request for `query` (no `"` in it).
pub fn sse_request(query: &str) -> http::Request<axum::body::Body> {
    http::Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "text/event-stream")
        .body(axum::body::Body::from(format!(r#"{{"query":"{query}"}}"#)))
        .unwrap()
}

/// An in-process event stream for `query`.
pub async fn sse_open(service: &GraphQL, query: &str) -> SseReader<axum::body::Body> {
    let response = service.clone().oneshot(sse_request(query)).await.unwrap();
    assert_eq!(response.status(), 200);
    SseReader::new(response.into_body())
}

pub type HttpClient = Client<HttpConnector, Full<Bytes>>;

pub fn http_client() -> HttpClient {
    Client::builder(TokioExecutor::new()).build_http()
}

/// An event stream over loopback.
pub async fn sse_loopback(
    client: &HttpClient,
    addr: SocketAddr,
    query: &str,
) -> SseReader<hyper::body::Incoming> {
    let request = hyper::Request::post(format!("http://{addr}/graphql"))
        .header("content-type", "application/json")
        .header("accept", "text/event-stream")
        .body(Full::new(Bytes::from(format!(r#"{{"query":"{query}"}}"#))))
        .unwrap();
    let response = client.request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    SseReader::new(response.into_body())
}

// ---------------------------------------------------------------------------
// Serving.

/// `GraphQL` (with SSE) at `/graphql` and `GraphQLWs` at `/graphql/ws` on a
/// loopback port.
pub async fn serve_loopback(server: Server, max_operations: usize) -> SocketAddr {
    let ws = GraphQLWs::new(server.clone()).max_operations(max_operations);
    let app = axum::Router::new()
        .route_service("/graphql", GraphQL::new(server).sse_keep_alive(None))
        .route_service("/graphql/ws", ws);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

/// Pull every response of `query` straight from `Server::subscribe`.
pub async fn direct_all(server: &Server, query: &str, encode: bool) -> usize {
    let mut stream = server.subscribe(Request::new(query)).await.unwrap();
    let mut n = 0;
    while let Some(response) = stream.next().await {
        if encode {
            std::hint::black_box(response.to_json_string());
        } else {
            std::hint::black_box(&response);
        }
        n += 1;
    }
    n
}

/// Drain every non-`complete` SSE event for `query` in process.
pub async fn sse_all(http: &GraphQL, query: &str) -> usize {
    let mut sse = sse_open(http, query).await;
    let mut n = 0;
    while let Some(event) = sse.event().await {
        if !event.starts_with(b"event: complete") {
            n += 1;
        }
    }
    n
}

/// Drain every non-`complete` WebSocket frame for `query` in process.
pub async fn ws_all(ws: &GraphQLWs, query: &str) -> usize {
    let client = ws_connect(ws, 64).await;
    client.send_text(&subscribe("1", query));
    let mut n = 0;
    loop {
        let frame = ws_text(&client).await;
        if is_complete(frame.to_text().unwrap()) {
            return n;
        }
        n += 1;
    }
}
