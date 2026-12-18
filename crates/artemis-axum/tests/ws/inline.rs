//! Regression tests from the independent pass over the inline-polled
//! WebSocket connection (PR #38: operations polled by the connection task
//! itself, no task per operation). Each test pins a scenario of
//! `spec/WsOpTable.tla` / `spec/asis/WsOpTableAsIs.cfg` or
//! `spec/ShutdownWait.tla` against the real connection, over the in-memory
//! socket with tokio's clock paused.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use artemis_axum::ws::GraphQLWs;
use artemis_server::Server;
use artemis_server::stream::Stream;
use tokio::sync::mpsc;

use crate::streaming_support::{Probe, Received, Receiver};
use crate::{connect, settle_to};

/// A source whose `Drop` panics. Pending forever. (A source that panics in
/// `poll_next` *and* in `Drop` aborts the process whatever the transport:
/// `artemis-core`'s `SourceEventMapper` drops the source during the first
/// unwind, and a panic while unwinding is a non-unwinding panic.)
struct PanicsOnDrop {
    probe: Arc<Probe>,
}

impl PanicsOnDrop {
    fn new(probe: &Arc<Probe>) -> Self {
        probe.live.fetch_add(1, Ordering::SeqCst);
        Self {
            probe: Arc::clone(probe),
        }
    }
}

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        self.probe.live.fetch_sub(1, Ordering::SeqCst);
        panic!("source panicked while dropped");
    }
}

impl Stream for PanicsOnDrop {
    type Item = i64;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<i64>> {
        Poll::Pending
    }
}

fn server() -> (Server, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let server = Server::builder()
        .sdl("type Query { hello: String! } type Subscription { feed: Int! dropBoom: Int! }")
        .query("hello", |_| Ok("world"))
        .subscription("feed", {
            let probe = Arc::clone(&probe);
            move |_| {
                let (tx, rx) = mpsc::unbounded_channel();
                probe.add_feed(tx);
                Ok(Receiver(rx))
            }
        })
        .subscription("dropBoom", {
            let probe = Arc::clone(&probe);
            move |_| Ok(PanicsOnDrop::new(&probe))
        })
        .build()
        .expect("valid server");
    (server, probe)
}

/// `WsOpTableAsIs` `PanicIsolated` (P-1): a source whose `Drop` panics, dropped
/// on the client's `complete`. With a task per operation (PR #36) the drop
/// ran inside that task's cancellation, where tokio catches it; polled
/// inline (PR #38) it unwound through the connection task, which died
/// without a close frame and took every other operation with it.
#[tokio::test(start_paused = true)]
async fn a_source_panicking_in_drop_on_complete_leaves_the_connection_serving() {
    let (server, probe) = server();
    let ws = GraphQLWs::new(server);
    let conn = connect(&ws);
    conn.init().await;
    conn.subscribe("f", "subscription { feed }");
    conn.subscribe("d", "subscription { dropBoom }");
    conn.sync().await;
    settle_to(&probe, 1).await;
    conn.send(r#"{"id":"d","type":"complete"}"#);
    settle_to(&probe, 0).await;
    conn.sync().await;
    assert_eq!(probe.publish(7), 1);
    conn.expect(r#"{"id":"f","type":"next","payload":{"data":{"feed":7}}}"#)
        .await;
    assert!(!conn.task.is_finished());
}

/// P-1 on the closing path: every operation is dropped when the connection
/// closes (here: an invalid message, `4400`); a panicking `Drop` must not
/// swallow the close frame.
#[tokio::test(start_paused = true)]
async fn a_source_panicking_in_drop_on_close_still_gets_the_close_frame() {
    let (server, probe) = server();
    let ws = GraphQLWs::new(server);
    let conn = connect(&ws);
    conn.init().await;
    conn.subscribe("d", "subscription { dropBoom }");
    conn.subscribe("e", "subscription { feed }");
    conn.sync().await;
    conn.send("{}");
    assert!(
        matches!(conn.recv().await, Received::Close(4400, _)),
        "expected a 4400 close frame"
    );
    settle_to(&probe, 0).await;
}
