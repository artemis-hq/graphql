//! The code-first subgraph against the hand-written SDL-first one: every
//! request of the end-to-end suite (queries with dataloaders and the custom
//! scalar, mutations with context and mapped errors, `_entities`, invalid
//! requests) gets the same response from both servers — data, errors,
//! extensions and paths — and causes the same dataloader batches; and the
//! `stockChanged` subscription matches the pinned reference transcript over
//! SSE and WebSocket.

#[path = "../../subgraph/tests/support/equivalence.rs"]
mod equivalence;
#[path = "../../subgraph/tests/support/streaming.rs"]
mod streaming;

#[tokio::test]
async fn code_first_subgraph_answers_like_the_hand_written_one() {
    equivalence::assert_equivalent_to_hand_written(
        artemis_example_subgraph_code_first::server,
        "code-first server",
        false,
    )
    .await;
}

#[tokio::test]
async fn spot_checks_and_service_sdl() {
    let side = equivalence::Side::new(
        artemis_example_subgraph_code_first::server,
        "code-first server",
    );
    equivalence::assert_spot_checks(&side).await;

    // Exported SDL parses and carries the federation link + @key + all types,
    // descriptions from the shared domain structs, and `Product.warehouse`
    // merged directly into `type Product`.
    let sdl = artemis_example_subgraph_code_first::schema().to_sdl();
    assert!(
        sdl.contains(
            "@link(url: \"https://specs.apollo.dev/federation/v2.3\", import: [\"@key\"])"
        ),
        "{sdl}"
    );
    assert!(sdl.contains("type Product @key(fields: \"sku\")"), "{sdl}");
    assert!(!sdl.contains("extend type Product"), "{sdl}");
    assert!(sdl.contains("warehouse: Warehouse!"), "{sdl}");
    assert!(
        sdl.contains("A product stocked by this subgraph; other subgraphs extend it by SKU."),
        "{sdl}"
    );
    assert!(sdl.contains("A warehouse holding inventory."), "{sdl}");
    assert!(sdl.contains("scalar DateTime"), "{sdl}");
    assert!(sdl.contains("first: Int = 10"), "{sdl}");
    side.tester.assert_subgraph_sdl(&[&sdl]).await;
}

#[tokio::test]
async fn subscriptions_answer_like_the_hand_written_one() {
    let actual = streaming::transcript(artemis_example_subgraph_code_first::server).await;
    streaming::assert_expected_transcript(&actual);
}
