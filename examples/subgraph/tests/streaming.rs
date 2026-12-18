//! The `stockChanged` subscription over both transports, on a loopback
//! socket: what a client sees, absolutely (the macro and codegen examples
//! compare their own transcripts with this one).

#[path = "support/streaming.rs"]
mod streaming;

use streaming::transcript;

#[tokio::test]
async fn subscriptions_over_sse_and_websocket() {
    let t = transcript(artemis_example_subgraph::server).await;
    streaming::assert_expected_transcript(&t);
}

/// Regression: `serve`'s graceful shutdown waited forever for an open
/// `stockChanged` event stream (a subscription never ends by itself); the
/// shared `Shutdown` now ends it with `complete`, and the server stops.
#[tokio::test]
async fn shutdown_ends_open_event_streams() {
    let side = streaming::Booted::boot(artemis_example_subgraph::server).await;
    let sse = side.sse(streaming::STOCK_CHANGED).await;
    side.wait_subscribers(1).await;
    let inventory = std::sync::Arc::clone(&side.inventory);
    side.stop().await;
    assert_eq!(sse.rest().await, ["event: complete\ndata:\n\n"]);
    assert_eq!(inventory.subscribers(), 0);
}

/// The same subscription in process, without a socket: `artemis-test`
/// drives the response stream directly (nothing is ready until a restock
/// publishes) and over an in-memory `graphql-transport-ws` connection.
#[tokio::test]
async fn stock_changes_in_process() {
    use artemis_axum::ws::GraphQLWs;
    use artemis_example_subgraph::{Inventory, Viewer, server, viewer_from_init};
    use artemis_test::ws::WsClient;
    use artemis_test::{ExpectedError, Tester};

    let inventory = Inventory::seeded();
    let server = server(&inventory).unwrap();
    let tester = Tester::new(server.clone());
    let restock = |sku: &str, quantity: i64| {
        tester
            .query("mutation($sku: ID!, $q: Int!) { restock(sku: $sku, quantity: $q) { stock } }")
            .variable("sku", sku)
            .variable("q", quantity)
            .data(Viewer {
                id: artemis_server::Id::from("ada"),
            })
    };

    let mut events = tester
        .query(r#"subscription { stockChanged(sku: "apollo-1") { sku stock } }"#)
        .subscribe()
        .await
        .unwrap();
    events.assert_nothing_ready();
    restock("gemini-7", 1).execute().await.assert_ok();
    restock("apollo-1", 4).execute().await.assert_ok();
    // Only apollo-1's change (3 + 4) reaches the filtered subscription.
    events
        .next()
        .await
        .unwrap()
        .assert_data(r#"{"stockChanged":{"sku":"apollo-1","stock":7}}"#);
    events.assert_nothing_ready();
    events.close();
    assert_eq!(inventory.subscribers(), 0);

    // An ill-typed subscription is a request error, as over SSE.
    tester
        .query("subscription { stockChanged(sku: true) { sku } }")
        .subscribe()
        .await
        .unwrap_err()
        .assert_request_error()
        .assert_error(ExpectedError::message_containing("ID cannot represent"));

    // Over WebSocket, with the caller from `connection_init`.
    let ws = GraphQLWs::new(server).on_connection_init(viewer_from_init);
    let mut client = WsClient::connect(&ws);
    assert_eq!(
        client.init(Some(r#"{"x-user-id":"ada"}"#)).await,
        r#"{"type":"connection_ack"}"#
    );
    client.subscribe("me", "{ me { id } }");
    client.collect_for("me").await.unwrap()[0].assert_data(r#"{"me":{"id":"ada"}}"#);
    client.subscribe(
        "s",
        r#"subscription { stockChanged(sku: "apollo-1") { stock } }"#,
    );
    while inventory.subscribers() == 0 {
        tokio::task::yield_now().await;
    }
    restock("apollo-1", 1).execute().await.assert_ok();
    client
        .next_for("s")
        .await
        .unwrap()
        .unwrap()
        .assert_data(r#"{"stockChanged":{"stock":8}}"#);
    client.complete("s");
    client.close().await;
}
