//! `graphql-transport-ws` suites: in-process conformance, inline-polled panic
//! isolation regressions, and loopback TCP/tungstenite integration.

#[path = "../streaming_support/mod.rs"]
mod streaming_support;

use std::time::Duration;

use artemis_axum::ws::GraphQLWs;
use artemis_core::{OrderedMap, Value};
use streaming_support::{ClientSocket, Probe, Received, socket_pair};
use tokio::task::JoinHandle;

/// A connection under test.
pub(crate) struct Conn {
    pub(crate) client: ClientSocket,
    pub(crate) task: JoinHandle<()>,
}

pub(crate) fn upgrade_parts() -> http::request::Parts {
    http::Request::get("/graphql/ws")
        .header("x-user", "header-user")
        .body(())
        .unwrap()
        .into_parts()
        .0
}

pub(crate) fn connect_with(ws: &GraphQLWs, capacity: usize) -> Conn {
    let (server_socket, client) = socket_pair(capacity);
    let ws = ws.clone();
    let task = tokio::spawn(async move { ws.serve(upgrade_parts(), server_socket).await });
    Conn { client, task }
}

pub(crate) fn connect(ws: &GraphQLWs) -> Conn {
    connect_with(ws, 1024)
}

impl Conn {
    pub(crate) fn send(&self, text: &str) {
        self.client.send_text(text);
    }

    /// The next message (fails after a minute of paused time).
    pub(crate) async fn recv(&self) -> Received {
        match tokio::time::timeout(Duration::from_secs(60), self.client.recv()).await {
            Ok(Some(message)) => Received::of(message),
            Ok(None) => panic!("the server is gone"),
            Err(elapsed) => panic!("no message within a minute: {elapsed}"),
        }
    }

    pub(crate) async fn expect(&self, expected: &str) {
        assert_eq!(self.recv().await.text(), expected);
    }

    pub(crate) async fn expect_close(&self, code: u16, reason: &str) {
        assert_eq!(self.recv().await, Received::Close(code, reason.to_owned()));
        // The connection task ends after the close frame.
        for _ in 0..100 {
            if self.client.server_gone() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the connection did not end after its close frame");
    }

    pub(crate) async fn init(&self) {
        self.send(r#"{"type":"connection_init"}"#);
        self.expect(r#"{"type":"connection_ack"}"#).await;
    }

    pub(crate) fn subscribe(&self, id: &str, query: &str) {
        let mut payload = OrderedMap::new();
        payload.insert("query".to_owned(), Value::from(query));
        let mut message = OrderedMap::new();
        message.insert("id".to_owned(), Value::from(id));
        message.insert("type".to_owned(), Value::from("subscribe"));
        message.insert("payload".to_owned(), Value::Object(payload));
        self.send(&Value::Object(message).to_json_string());
    }

    pub(crate) fn complete(&self, id: &str) {
        self.send(&format!(r#"{{"id":"{id}","type":"complete"}}"#));
    }

    /// Answer a ping: proves every message the server sent before it was
    /// read.
    pub(crate) async fn sync(&self) {
        self.send(r#"{"type":"ping","payload":{"sync":true}}"#);
        self.expect(r#"{"type":"pong","payload":{"sync":true}}"#)
            .await;
    }
}

pub(crate) fn next(id: &str, payload: &str) -> String {
    format!(r#"{{"id":"{id}","type":"next","payload":{payload}}}"#)
}

pub(crate) fn complete(id: &str) -> String {
    format!(r#"{{"id":"{id}","type":"complete"}}"#)
}

pub(crate) async fn settle_to(probe: &Probe, live: usize) {
    for _ in 0..1000 {
        if probe.live() == live {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("{} source(s) still alive, expected {live}", probe.live());
}

pub(crate) async fn settle(probe: &Probe) {
    settle_to(probe, 0).await;
}

mod inline;
mod loopback;
mod protocol;
