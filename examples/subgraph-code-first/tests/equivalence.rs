//! The code-first subgraph against the hand-written SDL-first one: every
//! request of the end-to-end suite (queries with dataloaders and the custom
//! scalar, mutations with context and mapped errors, `_entities`, invalid
//! requests) gets the same response from both servers — data, errors,
//! extensions and paths — and causes the same dataloader batches; and the
//! `stockChanged` subscription gives the same transcript over SSE and
//! WebSocket.

use std::sync::Arc;

#[path = "../../subgraph/tests/support/streaming.rs"]
mod streaming;

use artemis_example_subgraph::{Inventory, Viewer};
use artemis_server::Id;
use artemis_test::{ExpectedError, TestResponse, Tester};

struct Case {
    name: &'static str,
    query: &'static str,
    variables: &'static str,
    viewer: Option<&'static str>,
}

const fn case(name: &'static str, query: &'static str, variables: &'static str) -> Case {
    Case {
        name,
        query,
        variables,
        viewer: None,
    }
}

const fn as_viewer(mut c: Case) -> Case {
    c.viewer = Some("ada");
    c
}

const RESTOCK: &str =
    "mutation($sku: ID!, $q: Int!) { restock(sku: $sku, quantity: $q) { sku stock } }";
const ENTITIES: &str = "query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { sku name warehouse { city } } } }";

fn cases() -> Vec<Case> {
    vec![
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
    ]
}

struct Side {
    tester: Tester,
    inventory: Arc<Inventory>,
}

impl Side {
    fn hand_written() -> Self {
        let inventory = Inventory::seeded();
        Self {
            tester: Tester::new(
                artemis_example_subgraph::server(&inventory).expect("hand-written server"),
            ),
            inventory,
        }
    }

    fn code_first() -> Self {
        let inventory = Inventory::seeded();
        Self {
            tester: Tester::new(
                artemis_example_subgraph_code_first::server(&inventory).expect("code-first server"),
            ),
            inventory,
        }
    }

    async fn run(&self, c: &Case) -> (TestResponse, usize, usize) {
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

#[tokio::test]
async fn code_first_subgraph_answers_like_the_hand_written_one() {
    let hand = Side::hand_written();
    let code_first = Side::code_first();
    for c in cases() {
        let (expected, pb, wb) = hand.run(&c).await;
        let (actual, apb, awb) = code_first.run(&c).await;
        assert_eq!(
            (actual.to_json_string(), apb, awb),
            (expected.to_json_string(), pb, wb),
            "case {:?}",
            c.name
        );
    }
}

#[tokio::test]
async fn spot_checks_and_service_sdl() {
    let side = Side::code_first();
    let run = |q: &'static str, v: &'static str, viewer: bool| {
        let c = Case {
            name: q,
            query: q,
            variables: v,
            viewer: viewer.then_some("ada"),
        };
        let side = &side;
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
    let expected = streaming::transcript(artemis_example_subgraph::server).await;
    let actual = streaming::transcript(artemis_example_subgraph_code_first::server).await;
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 23, "{actual:#?}");
}
