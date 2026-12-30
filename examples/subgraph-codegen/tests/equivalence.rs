//! The codegen-based subgraph against the hand-written one: every request of
//! the hand-written example's end-to-end suite (queries with dataloaders
//! and the custom scalar, mutations with context and mapped errors,
//! `_service`, `_entities`, invalid requests) gets the same response from
//! both servers — data, errors, extensions and paths — and causes the same
//! dataloader batches; HTTP routes work end to end; and subscriptions +
//! incremental delivery match in-process.

#[path = "../../subgraph/tests/support/equivalence.rs"]
mod equivalence;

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
async fn served_service_sdl() {
    let side = equivalence::Side::new(artemis_example_subgraph_codegen::server, "codegen server");
    // The served SDL is the shared schema file.
    side.tester
        .assert_subgraph_sdl(&[artemis_example_subgraph::SCHEMA])
        .await;
}

#[tokio::test]
async fn serves_queries_mutations_and_entities_over_http() {
    equivalence::assert_http_end_to_end(artemis_example_subgraph_codegen::app).await;
}

#[tokio::test]
async fn subscriptions_and_incremental_answer_like_the_hand_written_one() {
    equivalence::assert_streaming_and_incremental_equivalent(
        artemis_example_subgraph_codegen::server,
        "codegen server",
    )
    .await;
}
