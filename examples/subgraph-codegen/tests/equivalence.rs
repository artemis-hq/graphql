//! The codegen-based subgraph against the hand-written one: every request of
//! the hand-written example's end-to-end suite (queries with dataloaders
//! and the custom scalar, mutations with context and mapped errors,
//! `_service`, `_entities`, invalid requests) gets the same response from
//! both servers — data, errors, extensions and paths — and causes the same
//! dataloader batches; HTTP routes work end to end; and the `stockChanged`
//! subscription matches the pinned reference transcript over SSE and WebSocket.

#[path = "../../subgraph/tests/support/equivalence.rs"]
mod equivalence;
#[path = "../../subgraph/tests/support/streaming.rs"]
mod streaming;

#[tokio::test]
async fn codegen_subgraph_answers_like_the_hand_written_one() {
    equivalence::assert_equivalent_to_hand_written(
        artemis_example_subgraph_codegen::server,
        "codegen server",
        true,
    )
    .await;
}

#[tokio::test]
async fn spot_checks() {
    let side = equivalence::Side::new(artemis_example_subgraph_codegen::server, "codegen server");
    equivalence::assert_spot_checks(&side).await;
    // The served SDL is the shared schema file.
    side.tester
        .assert_subgraph_sdl(&[artemis_example_subgraph::SCHEMA])
        .await;
}

#[tokio::test]
async fn serves_queries_mutations_and_entities_over_http() {
    equivalence::assert_http_end_to_end(artemis_example_subgraph_codegen::app).await;
}

/// The `stockChanged` subscription over both transports (SSE and
/// WebSocket, on loopback, driven by `restock` over HTTP): every byte
/// a client sees matches the hand-written subgraph's pinned transcript.
#[tokio::test]
async fn subscriptions_answer_like_the_hand_written_one() {
    let actual = streaming::transcript(artemis_example_subgraph_codegen::server).await;
    streaming::assert_expected_transcript(&actual);
}
