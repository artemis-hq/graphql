//! Shared equivalence, spot-check, and in-process HTTP end-to-end helpers for
//! the example subgraphs (`subgraph-code-first`, `subgraph-codegen`,
//! `subgraph-macros`), included via `#[path]`.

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

/// Absolute spot checks so equivalence assertions are never vacuous.
pub(crate) async fn assert_spot_checks(side: &Side) {
    let run = |q: &'static str, v: &'static str, viewer: bool| {
        let c = Case {
            name: q,
            query: q,
            variables: v,
            viewer: viewer.then_some("ada"),
        };
        async move { side.run(&c).await }
    };
    let (r, products, warehouses) = run(
        "{ products { sku updatedAt warehouse { code city } } }",
        "{}",
        false,
    )
    .await;
    r.assert_ok().assert_data_at(
        "products.0",
        r#"{"sku":"apollo-1","updatedAt":"2024-01-01T00:00:00Z","warehouse":{"code":"HOU","city":"Houston"}}"#,
    );
    assert_eq!((products, warehouses), (0, 1));
    let (r, ..) = run(RESTOCK, r#"{"sku":"artemis-2","q":5}"#, false).await;
    r.assert_error(ExpectedError::any().path("restock").code("UNAUTHENTICATED"));
    let (r, ..) = run(RESTOCK, r#"{"sku":"nope","q":1}"#, true).await;
    r.assert_error(ExpectedError::message(r#"no product with SKU "nope""#).code("NOT_FOUND"));
    let (r, products, _) = run(
        ENTITIES,
        r#"{"r":[{"__typename":"Product","sku":"gemini-7"},{"__typename":"Product","sku":"missing"}]}"#,
        false,
    )
    .await;
    r.assert_ok().assert_data(
        r#"{"_entities":[{"sku":"gemini-7","name":"Gemini Capsule","warehouse":{"city":"Houston"}},null]}"#,
    );
    assert_eq!(products, 1);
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
