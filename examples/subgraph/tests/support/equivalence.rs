//! Shared equivalence, streaming/incremental parity, and in-process HTTP
//! end-to-end helpers for the example subgraphs (`subgraph-code-first`,
//! `subgraph-codegen`, `subgraph-macros`), included via `#[path]`.

#![allow(dead_code)]

use std::sync::Arc;

use artemis_example_subgraph::{Inventory, USER_HEADER, Viewer};
use artemis_server::{BuildError, Id, Server};
use artemis_test::http::HttpTester;
use artemis_test::{ExpectedError, TestResponse, Tester};
use axum::Router;

/// How a subgraph builds its server.
pub(crate) type BuildServer = fn(&Arc<Inventory>) -> Result<Server, BuildError>;

/// How a subgraph builds its HTTP router.
pub(crate) type BuildApp = fn(&Arc<Inventory>) -> Result<Router, BuildError>;

pub(crate) struct Case {
    pub(crate) name: &'static str,
    pub(crate) query: &'static str,
    pub(crate) variables: &'static str,
    pub(crate) viewer: Option<&'static str>,
}

pub(crate) const fn case(name: &'static str, query: &'static str, variables: &'static str) -> Case {
    Case {
        name,
        query,
        variables,
        viewer: None,
    }
}

pub(crate) const fn as_viewer(mut c: Case) -> Case {
    c.viewer = Some("ada");
    c
}

pub(crate) const RESTOCK: &str =
    "mutation($sku: ID!, $q: Int!) { restock(sku: $sku, quantity: $q) { sku stock } }";
pub(crate) const ENTITIES: &str = "query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku name warehouse { city } } } }";
pub(crate) const INCREMENTAL: &str = r#"{ product(sku: "apollo-1") { sku ... @defer(label: "where") { warehouse { city } } } products(first: 3) @stream(initialCount: 1) { sku } }"#;
pub(crate) const STOCK_CHANGED: &str =
    "subscription { stockChanged { sku name stock warehouse { city } } }";
pub(crate) const STOCK_CHANGED_APOLLO: &str =
    r#"subscription { stockChanged(sku: "apollo-1") { sku name stock } }"#;

/// Every request of the hand-written subgraph's end-to-end suite.
pub(crate) fn cases(include_service_sdl: bool) -> Vec<Case> {
    let mut out = vec![
        case(
            "products with dataloader and scalar",
            "{ products { sku name stock updatedAt warehouse { code city } } }",
            "{}",
        ),
        case("first", "{ products(first: 2) { sku } }", "{}"),
        case("first: null", "{ products(first: null) { sku } }", "{}"),
        case("negative first", "{ products(first: -1) { sku } }", "{}"),
        case(
            "scalar input",
            "query($s: DateTime) { products(updatedSince: $s) { sku } }",
            r#"{"s":"2024-01-03T00:00:00Z"}"#,
        ),
        case(
            "scalar literal",
            r#"{ products(updatedSince: "2024-01-02T00:00:00Z") { sku updatedAt } }"#,
            "{}",
        ),
        case(
            "invalid scalar input",
            "query($s: DateTime) { products(updatedSince: $s) { sku } }",
            r#"{"s":"yesterday"}"#,
        ),
        case(
            "product by sku",
            "query($sku: ID!) { product(sku: $sku) { name warehouse { city } } }",
            r#"{"sku":"artemis-1"}"#,
        ),
        case(
            "unknown product",
            r#"{ product(sku: "nope") { name } }"#,
            "{}",
        ),
        case(
            "aliases share the loader",
            r#"{ a: product(sku: "apollo-1") { sku } b: product(sku: "gemini-7") { sku } c: product(sku: "apollo-1") { name } }"#,
            "{}",
        ),
        case("me without viewer", "{ me { id } }", "{}"),
        as_viewer(case("me", "{ me { id } }", "{}")),
        case(
            "restock without viewer",
            RESTOCK,
            r#"{"sku":"artemis-2","q":5}"#,
        ),
        as_viewer(case("restock", RESTOCK, r#"{"sku":"artemis-2","q":5}"#)),
        as_viewer(case(
            "after restock",
            r#"{ me { id } product(sku: "artemis-2") { stock } }"#,
            "{}",
        )),
        as_viewer(case(
            "restock unknown sku",
            RESTOCK,
            r#"{"sku":"nope","q":1}"#,
        )),
        as_viewer(case(
            "restock invalid quantity",
            RESTOCK,
            r#"{"sku":"apollo-1","q":0}"#,
        )),
        case("missing required argument", "{ product { sku } }", "{}"),
    ];
    if include_service_sdl {
        out.push(case("_service", "{ _service { sdl } }", "{}"));
    }
    out.extend([
        case(
            "subscription through execute",
            "subscription { stockChanged { sku } }",
            "{}",
        ),
        case(
            "_entities",
            ENTITIES,
            r#"{"r":[{"__typename":"Product","sku":"gemini-7"},{"__typename":"Product","sku":"missing"},{"__typename":"Product","sku":"apollo-1"}]}"#,
        ),
        case(
            "_entities without key",
            "query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku } } }",
            r#"{"r":[{"__typename":"Product"}]}"#,
        ),
        case(
            "_entities with a non-string key",
            "query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku } } }",
            r#"{"r":[{"__typename":"Product","sku":7},{"__typename":"Product","sku":"apollo-1"}]}"#,
        ),
        case(
            "_entities and product share one batch",
            r#"query($r: [_Any!]!) { product(sku: "artemis-1") { sku } _entities(representations: $r) { ... on Product { sku } } }"#,
            r#"{"r":[{"__typename":"Product","sku":"artemis-1"},{"__typename":"Product","sku":"gemini-7"}]}"#,
        ),
    ]);
    out
}

pub(crate) struct Side {
    pub(crate) tester: Tester,
    pub(crate) inventory: Arc<Inventory>,
}

impl Side {
    pub(crate) fn new(build: BuildServer, label: &str) -> Self {
        let inventory = Inventory::seeded();
        Self {
            tester: Tester::new(build(&inventory).unwrap_or_else(|e| panic!("{label}: {e}"))),
            inventory,
        }
    }

    pub(crate) fn hand_written() -> Self {
        Self::new(artemis_example_subgraph::server, "hand-written server")
    }

    /// The response and the product and warehouse batches it caused.
    pub(crate) async fn run(&self, c: &Case) -> (TestResponse, usize, usize) {
        let (pb, wb) = (
            self.inventory.product_batches(),
            self.inventory.warehouse_batches(),
        );
        let mut request = self.tester.query(c.query).variables_json(c.variables);
        if let Some(id) = c.viewer {
            request = request.data(Viewer { id: Id::from(id) });
        }
        let response = request.execute().await;
        (
            response,
            self.inventory.product_batches() - pb,
            self.inventory.warehouse_batches() - wb,
        )
    }
}

/// Verify that `build`'s server produces the exact same responses and
/// dataloader batch counts as the hand-written subgraph for every case.
pub(crate) async fn assert_equivalent_to_hand_written(
    build: BuildServer,
    label: &str,
    include_service_sdl: bool,
) {
    let hand = Side::hand_written();
    let other = Side::new(build, label);
    for c in cases(include_service_sdl) {
        let (expected, pb, wb) = hand.run(&c).await;
        let (actual, apb, awb) = other.run(&c).await;
        assert_eq!(
            (actual.to_json_string(), apb, awb),
            (expected.to_json_string(), pb, wb),
            "case {:?}",
            c.name
        );
    }
}

/// Verify in-process (via `artemis-test`) that `build`'s server matches the
/// hand-written subgraph for `@defer`/`@stream` incremental payloads,
/// filtered and unfiltered `stockChanged` subscriptions, request errors on
/// subscriptions, and subscriber cleanup on stream drop.
pub(crate) async fn assert_streaming_and_incremental_equivalent(build: BuildServer, label: &str) {
    let hand = Side::hand_written();
    let other = Side::new(build, label);

    assert_incremental_equivalent(&hand, &other, label).await;
    assert_subscriptions_equivalent(&hand, &other, label).await;
}

async fn assert_incremental_equivalent(hand: &Side, other: &Side, label: &str) {
    let expected: Vec<String> = hand
        .tester
        .query(INCREMENTAL)
        .execute_incremental()
        .await
        .expect("hand-written incremental")
        .collect()
        .await
        .into_iter()
        .map(|r| r.to_json_string())
        .collect();
    assert!(expected.len() > 1, "not incremental: {expected:?}");
    let actual: Vec<String> = other
        .tester
        .query(INCREMENTAL)
        .execute_incremental()
        .await
        .unwrap_or_else(|e| panic!("{label} incremental error: {e:?}"))
        .collect()
        .await
        .into_iter()
        .map(|r| r.to_json_string())
        .collect();
    assert_eq!(actual, expected, "{label}: incremental payloads");
}

async fn assert_subscriptions_equivalent(hand: &Side, other: &Side, label: &str) {
    let bad_sub = "subscription { stockChanged(sku: true) { sku } }";
    let expected_err = hand
        .tester
        .query(bad_sub)
        .subscribe()
        .await
        .expect_err("hand-written bad subscription");
    let actual_err = other
        .tester
        .query(bad_sub)
        .subscribe()
        .await
        .expect_err("bad subscription");
    assert_eq!(
        actual_err.to_json_string(),
        expected_err.to_json_string(),
        "{label}: bad subscription error"
    );

    let mut hand_all = hand.tester.query(STOCK_CHANGED).subscribe().await.unwrap();
    let mut hand_filtered = hand
        .tester
        .query(STOCK_CHANGED_APOLLO)
        .subscribe()
        .await
        .unwrap();
    let mut other_all = other.tester.query(STOCK_CHANGED).subscribe().await.unwrap();
    let mut other_filtered = other
        .tester
        .query(STOCK_CHANGED_APOLLO)
        .subscribe()
        .await
        .unwrap();
    assert_eq!(other.inventory.subscribers(), 2);
    other_all.assert_nothing_ready();
    other_filtered.assert_nothing_ready();

    let restocks = [
        as_viewer(case(
            "restock artemis-2",
            RESTOCK,
            r#"{"sku":"artemis-2","q":5}"#,
        )),
        as_viewer(case(
            "restock apollo-1",
            RESTOCK,
            r#"{"sku":"apollo-1","q":2}"#,
        )),
        as_viewer(case("restock unknown", RESTOCK, r#"{"sku":"nope","q":1}"#)),
    ];
    for c in &restocks {
        let (exp, ..) = hand.run(c).await;
        let (act, ..) = other.run(c).await;
        assert_eq!(
            act.to_json_string(),
            exp.to_json_string(),
            "{label}: {}",
            c.name
        );
    }

    for i in 0..2 {
        let exp = hand_all.next().await.expect("hand event");
        let act = other_all.next().await.expect("other event");
        assert_eq!(
            act.to_json_string(),
            exp.to_json_string(),
            "{label}: unfiltered subscription event {i}"
        );
    }
    other_all.assert_nothing_ready();

    let exp = hand_filtered.next().await.expect("hand filtered event");
    let act = other_filtered.next().await.expect("other filtered event");
    assert_eq!(
        act.to_json_string(),
        exp.to_json_string(),
        "{label}: filtered subscription event"
    );
    other_filtered.assert_nothing_ready();

    hand_all.close();
    hand_filtered.close();
    other_all.close();
    other_filtered.close();
    assert_eq!(other.inventory.subscribers(), 0);
}

/// In-process HTTP end-to-end check for a subgraph's `app` router.
pub(crate) async fn assert_http_end_to_end(build_app: BuildApp) {
    let inventory = Inventory::seeded();
    let http = HttpTester::new(build_app(&inventory).expect("valid subgraph"));

    let r = http
        .post("{ products(first: 1) { sku updatedAt warehouse { city } } }")
        .send()
        .await;
    r.assert_status(200);
    assert_eq!(
        r.text(),
        r#"{"data":{"products":[{"sku":"apollo-1","updatedAt":"2024-01-01T00:00:00Z","warehouse":{"city":"Houston"}}]}}"#
    );

    let restock = "mutation { restock(sku: \"artemis-2\", quantity: 2) { stock } }";
    http.post(restock)
        .send()
        .await
        .graphql()
        .assert_error(ExpectedError::any().code("UNAUTHENTICATED"));
    let r = http.post(restock).header(USER_HEADER, "ada").send().await;
    assert_eq!(r.text(), r#"{"data":{"restock":{"stock":2}}}"#);

    let before = inventory.product_batches();
    let r = http
        .post("query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku stock } } }")
        .variables_json(
            r#"{"r":[{"__typename":"Product","sku":"artemis-2"},{"__typename":"Product","sku":"gemini-7"}]}"#,
        )
        .send()
        .await;
    assert_eq!(
        r.text(),
        r#"{"data":{"_entities":[{"sku":"artemis-2","stock":2},{"sku":"gemini-7","stock":2}]}}"#
    );
    assert_eq!(inventory.product_batches() - before, 1);

    http.post("{ me { id } }")
        .header(USER_HEADER, " ")
        .send()
        .await
        .assert_status(400);
}
