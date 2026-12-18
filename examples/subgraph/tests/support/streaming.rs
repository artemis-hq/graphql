//! The example subgraphs' subscription over both transports, on a real
//! loopback socket: `stockChanged` over Server-Sent Events (hyper client)
//! and over WebSocket (`graphql-transport-ws`, tokio-tungstenite client),
//! driven by `restock` mutations over HTTP. Shared by the three examples'
//! tests (`#[path]`): [`transcript`] records everything a client sees, so
//! two servers can be compared byte for byte.

#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use artemis_example_subgraph::{Inventory, USER_HEADER, serve_with};
use artemis_server::{BuildError, Server};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// How a side builds its server.
pub(crate) type Build = fn(&Arc<Inventory>) -> Result<Server, BuildError>;

const WAIT: Duration = Duration::from_secs(10);

/// The selection every stream test uses (no `updatedAt`: it is the time
/// of the restock).
pub(crate) const STOCK_CHANGED: &str =
    "subscription { stockChanged { sku name stock warehouse { city } } }";

/// One deferred fragment and one streamed list (incremental delivery).
pub(crate) const INCREMENTAL: &str = r#"{ product(sku: "apollo-1") { sku ... @defer(label: "where") { warehouse { city } } } products(first: 3) @stream(initialCount: 1) { sku } }"#;

/// A subgraph served on a loopback port by the examples' `serve_with`.
pub(crate) struct Booted {
    pub(crate) addr: SocketAddr,
    pub(crate) inventory: Arc<Inventory>,
    client: Client<HttpConnector, Full<Bytes>>,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Booted {
    pub(crate) async fn boot(build: Build) -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().unwrap();
        let inventory = Inventory::seeded();
        let server = build(&inventory).expect("server");
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(serve_with(listener, server, async {
            let _ = rx.await;
        }));
        Self {
            addr,
            inventory,
            client: Client::builder(TokioExecutor::new()).build_http(),
            shutdown: Some(tx),
            task,
        }
    }

    /// POST `body` to `/graphql`.
    pub(crate) async fn post(
        &self,
        body: &str,
        accept: &str,
        viewer: bool,
    ) -> hyper::Response<Incoming> {
        let mut request = hyper::Request::post(format!("http://{}/graphql", self.addr))
            .header("content-type", "application/json")
            .header("accept", accept);
        if viewer {
            request = request.header(USER_HEADER, "ada");
        }
        let request = request
            .body(Full::new(Bytes::from(body.to_owned())))
            .unwrap();
        tokio::time::timeout(WAIT, self.client.request(request))
            .await
            .expect("a response")
            .expect("HTTP request")
    }

    /// `restock` over HTTP as a viewer; the response body.
    pub(crate) async fn restock(&self, sku: &str, quantity: i64) -> String {
        let body = format!(
            r#"{{"query":"mutation {{ restock(sku: \"{sku}\", quantity: {quantity}) {{ sku stock }} }}"}}"#
        );
        let response = self.post(&body, "application/json", true).await;
        let body = response.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8(body.to_vec()).unwrap()
    }

    /// Wait until `n` stock change streams are open.
    pub(crate) async fn wait_subscribers(&self, n: usize) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while self.inventory.subscribers() != n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} subscribers, expected {n}",
                self.inventory.subscribers()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// An event stream for `query`.
    pub(crate) async fn sse(&self, query: &str) -> Sse {
        let body = format!(r#"{{"query":{}}}"#, quote(query));
        let response = self.post(&body, "text/event-stream", false).await;
        let head = format!(
            "{} {}",
            response.status(),
            response.headers()["content-type"].to_str().unwrap()
        );
        Sse {
            head,
            body: response.into_body(),
            buf: String::new(),
        }
    }

    /// A WebSocket connection, initialised with `payload`.
    pub(crate) async fn ws(&self, payload: &str) -> (Ws, String) {
        let mut request = format!("ws://{}/graphql/ws", self.addr)
            .into_client_request()
            .unwrap();
        request.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_static("graphql-transport-ws"),
        );
        let (client, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        let mut ws = Ws(client);
        ws.send(&format!(
            r#"{{"type":"connection_init","payload":{payload}}}"#
        ))
        .await;
        let ack = ws.recv().await;
        (ws, ack)
    }

    /// Shut the server down (WebSocket connections are closed with 1001).
    pub(crate) async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        tokio::time::timeout(WAIT, &mut self.task)
            .await
            .expect("graceful shutdown")
            .expect("server task")
            .expect("served");
    }
}

/// A JSON string literal.
pub(crate) fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// An event stream response being read.
pub(crate) struct Sse {
    /// Status and content type.
    pub(crate) head: String,
    body: Incoming,
    buf: String,
}

impl Sse {
    /// The next event (keep-alive comments skipped), byte for byte; `None`
    /// once the body ends.
    pub(crate) async fn next_event(&mut self) -> Option<String> {
        loop {
            if let Some(end) = self.buf.find("\n\n") {
                let event: String = self.buf.drain(..end + 2).collect();
                if event.starts_with(':') {
                    continue;
                }
                return Some(event);
            }
            let frame = tokio::time::timeout(WAIT, self.body.frame())
                .await
                .expect("an event")?
                .expect("body");
            if let Ok(data) = frame.into_data() {
                self.buf.push_str(std::str::from_utf8(&data).unwrap());
            }
        }
    }

    /// Every remaining event.
    pub(crate) async fn rest(mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(e) = self.next_event().await {
            out.push(e);
        }
        out
    }
}

/// A `graphql-transport-ws` client.
pub(crate) struct Ws(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Ws {
    pub(crate) async fn send(&mut self, text: &str) {
        self.0.send(Message::text(text)).await.unwrap();
    }

    /// The next message, as text (a close frame as `close <code> <reason>`).
    pub(crate) async fn recv(&mut self) -> String {
        let message = tokio::time::timeout(WAIT, self.0.next())
            .await
            .expect("a message")
            .expect("open")
            .expect("no error");
        match message {
            Message::Text(t) => t.as_str().to_owned(),
            Message::Close(Some(f)) => format!("close {} {}", u16::from(f.code), f.reason),
            other => format!("{other:?}"),
        }
    }

    pub(crate) async fn subscribe(&mut self, id: &str, query: &str) {
        self.send(&format!(
            r#"{{"id":"{id}","type":"subscribe","payload":{{"query":{}}}}}"#,
            quote(query)
        ))
        .await;
    }
}

/// Everything a client of `build`'s server sees in one scenario: request
/// errors over both transports, then one SSE subscription and two
/// WebSocket operations (a filtered subscription and a query with the
/// connection's viewer) while three restocks are made, then cancellation,
/// disconnects and shutdown. Messages of concurrent WebSocket operations
/// are sorted (their relative order is not defined).
pub(crate) async fn transcript(build: Build) -> Vec<String> {
    let side = Booted::boot(build).await;
    let mut t = Vec::new();
    // A request error is one `next` event, then `complete`.
    let bad = side
        .sse("subscription { stockChanged(sku: true) { sku } }")
        .await;
    t.push(bad.head.clone());
    t.extend(bad.rest().await);

    // Incremental delivery: one deferred fragment and one streamed list,
    // as a multipart/mixed response and as successive SSE `next` events.
    let body = format!(r#"{{"query":{}}}"#, quote(INCREMENTAL));
    let response = side.post(&body, "multipart/mixed", false).await;
    t.push(format!(
        "{} {}",
        response.status(),
        response.headers()["content-type"].to_str().unwrap()
    ));
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    t.push(String::from_utf8(bytes.to_vec()).unwrap());
    let incremental = side.sse(INCREMENTAL).await;
    t.push(incremental.head.clone());
    t.extend(incremental.rest().await);

    let mut sse = side.sse(STOCK_CHANGED).await;
    t.push(sse.head.clone());
    let (mut ws, ack) = side.ws(r#"{"x-user-id":"ada"}"#).await;
    t.push(ack);
    ws.subscribe(
        "a",
        r#"subscription { stockChanged(sku: "apollo-1") { sku name stock } }"#,
    )
    .await;
    ws.subscribe("b", "{ me { id } }").await;
    ws.subscribe("c", "subscription { stockChanged(sku: true) { sku } }")
        .await;
    side.wait_subscribers(2).await;

    t.push(side.restock("artemis-2", 5).await);
    t.push(side.restock("apollo-1", 2).await);
    t.push(side.restock("nope", 1).await);

    t.push(sse.next_event().await.expect("first change"));
    t.push(sse.next_event().await.expect("second change"));
    let mut messages = Vec::new();
    for _ in 0..4 {
        messages.push(ws.recv().await);
    }
    messages.sort();
    t.extend(messages);

    // The client completes `a`: its stream is dropped.
    ws.send(r#"{"id":"a","type":"complete"}"#).await;
    side.wait_subscribers(1).await;
    // The SSE client goes away: its stream is dropped.
    drop(sse);
    side.wait_subscribers(0).await;
    // Shutdown closes the WebSocket with 1001.
    side.stop().await;
    t.push(ws.recv().await);
    t
}

/// Assert that a [`transcript`] matches the pinned reference transcript of the
/// hand-written subgraph (all 23 entries: SSE request error, multipart and SSE
/// incremental delivery, WebSocket `connection_ack`, restock mutations, SSE and
/// WS subscription events, ill-typed WS error, and graceful shutdown close frame).
pub(crate) fn assert_expected_transcript(t: &[String]) {
    let expected = [
        // A request error over SSE: 200, one `next` with the error, `complete`.
        "200 OK text/event-stream; charset=utf-8",
        "event: next\ndata: {\"errors\":[{\"message\":\"ID cannot represent a non-string and non-integer value\",\"locations\":[{\"line\":1,\"column\":34}]}]}\n\n",
        "event: complete\ndata:\n\n",
        // Incremental delivery: the initial payload (the first streamed
        // item, the deferred fragment pending), then each later item of the
        // async list in a payload of its own as the resolver's stream
        // yields it (the second beside the deferred fragment), then the
        // stream's end; as multipart/mixed parts, then as SSE.
        "200 OK multipart/mixed; boundary=\"-\"",
        "\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"data\":{\"product\":{\"sku\":\"apollo-1\"},\"products\":[{\"sku\":\"apollo-1\"}]},\"pending\":[{\"id\":\"0\",\"path\":[\"products\"]},{\"id\":\"1\",\"path\":[\"product\"],\"label\":\"where\"}],\"hasNext\":true}\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"incremental\":[{\"id\":\"0\",\"items\":[{\"sku\":\"artemis-1\"}]}],\"hasNext\":true}\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"incremental\":[{\"id\":\"1\",\"data\":{\"warehouse\":{\"city\":\"Houston\"}}},{\"id\":\"0\",\"items\":[{\"sku\":\"artemis-2\"}]}],\"completed\":[{\"id\":\"1\"}],\"hasNext\":true}\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"completed\":[{\"id\":\"0\"}],\"hasNext\":false}\r\n-----\r\n",
        "200 OK text/event-stream; charset=utf-8",
        "event: next\ndata: {\"data\":{\"product\":{\"sku\":\"apollo-1\"},\"products\":[{\"sku\":\"apollo-1\"}]},\"pending\":[{\"id\":\"0\",\"path\":[\"products\"]},{\"id\":\"1\",\"path\":[\"product\"],\"label\":\"where\"}],\"hasNext\":true}\n\n",
        "event: next\ndata: {\"incremental\":[{\"id\":\"0\",\"items\":[{\"sku\":\"artemis-1\"}]}],\"hasNext\":true}\n\n",
        "event: next\ndata: {\"incremental\":[{\"id\":\"1\",\"data\":{\"warehouse\":{\"city\":\"Houston\"}}},{\"id\":\"0\",\"items\":[{\"sku\":\"artemis-2\"}]}],\"completed\":[{\"id\":\"1\"}],\"hasNext\":true}\n\n",
        "event: next\ndata: {\"completed\":[{\"id\":\"0\"}],\"hasNext\":false}\n\n",
        "event: complete\ndata:\n\n",
        "200 OK text/event-stream; charset=utf-8",
        r#"{"type":"connection_ack"}"#,
        r#"{"data":{"restock":{"sku":"artemis-2","stock":5}}}"#,
        r#"{"data":{"restock":{"sku":"apollo-1","stock":5}}}"#,
        "",
        "event: next\ndata: {\"data\":{\"stockChanged\":{\"sku\":\"artemis-2\",\"name\":\"Space Launch System\",\"stock\":5,\"warehouse\":{\"city\":\"Cape Canaveral\"}}}}\n\n",
        "event: next\ndata: {\"data\":{\"stockChanged\":{\"sku\":\"apollo-1\",\"name\":\"Lunar Module\",\"stock\":5,\"warehouse\":{\"city\":\"Houston\"}}}}\n\n",
        r#"{"id":"a","type":"next","payload":{"data":{"stockChanged":{"sku":"apollo-1","name":"Lunar Module","stock":5}}}}"#,
        r#"{"id":"b","type":"complete"}"#,
        r#"{"id":"b","type":"next","payload":{"data":{"me":{"id":"ada"}}}}"#,
        "",
        "close 1001 Server shutting down",
    ];
    for (i, (got, want)) in t.iter().zip(expected).enumerate() {
        if want.is_empty() {
            continue; // checked below
        }
        assert_eq!(got, want, "line {i}");
    }
    assert_eq!(t.len(), expected.len(), "{t:#?}");
    // The unknown SKU's restock: a mapped domain error, no event.
    assert!(t[15].contains("NOT_FOUND"), "{}", t[15]);
    assert!(
        t[15].contains(r#"no product with SKU \"nope\""#),
        "{}",
        t[15]
    );
    // The ill-typed subscription over WebSocket: an `error` message.
    assert_eq!(
        t[21],
        r#"{"id":"c","type":"error","payload":[{"message":"ID cannot represent a non-string and non-integer value","locations":[{"line":1,"column":34}]}]}"#
    );
}
