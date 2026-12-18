//! `@defer` execution tests ported from graphql-js 17
//! (`src/execution/__tests__/defer-test.ts`), plus Artemis-specific checks
//! (byte-identical output with disabled directives, request errors, the
//! `subscribe` route).
//!
//! The expectations were first written from memory of the v17 test file
//! (the repository is not vendored here). The lifecycle rules were since
//! checked against graphql-js's `17.x.x` branch
//! (<https://github.com/graphql/graphql-js/blob/17.x.x/src/execution/__tests__/defer-test.ts>,
//! `src/execution/IncrementalPublisher.ts`): a nested fragment is announced
//! in the payload where its parent completes; a fragment that fails before
//! it is announced is still announced and completed with its errors
//! ("Announces a nested fragment before completing its shared failure");
//! shared data goes to the deepest fragment that still has an id
//! (`_getBestIdAndSubPath` skips released records). See
//! `incremental_states.rs` for the cases the publisher got wrong.
//! Differences that are deliberate:
//!
//! - Payload keys are compared as serialized JSON, so the expected strings
//!   use Artemis' key order (`id` first in entries; `pending`,
//!   `incremental`, `completed`, `hasNext` after `data`/`errors`).
//! - graphql-js tests that depend on JavaScript promise-tick ordering
//!   (`resolveOnNextTick` choreography between sibling fragments) are ported
//!   only where the observable payload grouping is the same under Rust
//!   futures: Artemis batches everything that completes in one poll.

use super::incremental_support::{execute_incremental, subscribe};
use artemis_core::{ExecutionRequest, FieldError, OrderedMap, SchemaBuilder, Value, execute};

const SDL: &str = r"
type Friend { id: ID name: String nonNullName: String! }
type DeeperObject { foo: String bar: String baz: String bak: [String] }
type NestedObject { deeperObject: DeeperObject name: String }
type AnotherNestedObject { deeperObject: DeeperObject }
type Hero {
  id: ID
  name: String
  nonNullName: String!
  friends: [Friend]
  nestedObject: NestedObject
  anotherNestedObject: AnotherNestedObject
}
type Query { hero: Hero slowField: String }
type Mutation { first: String second: String }
";

const ROOT: &str = r#"{
  "hero": {
    "id": "1",
    "name": "Luke",
    "friends": [
      {"id": "2", "name": "Han"},
      {"id": "3", "name": "Leia"},
      {"id": "4", "name": "C-3PO"}
    ],
    "nestedObject": {"deeperObject": {"foo": "foo", "bar": "bar", "baz": "baz", "bak": []}},
    "anotherNestedObject": {"deeperObject": {"foo": "foo"}}
  },
  "slowField": "slow",
  "first": "1st",
  "second": "2nd"
}"#;

fn builder() -> SchemaBuilder {
    SchemaBuilder::new().add_sdl(SDL).incremental_delivery(true)
}

fn request(query: &str) -> ExecutionRequest {
    let mut request = ExecutionRequest::new(query);
    request.root_value = Value::from_json(ROOT).expect("valid root");
    request
}

async fn run_with(schema: &artemis_core::Schema, request: ExecutionRequest) -> Vec<String> {
    match execute_incremental(schema, request).await {
        Err(response) => vec![response.to_json_string()],
        Ok(mut stream) => {
            let mut out = Vec::new();
            while let Some(payload) = stream.next().await {
                out.push(payload.to_json_string());
            }
            out
        }
    }
}

async fn run(query: &str) -> Vec<String> {
    run_with(&builder().build().expect("schema"), request(query)).await
}

fn hero_name_error() -> SchemaBuilder {
    builder().sync_resolver("Hero", "name", |_| Err(FieldError::new("bad")))
}

#[tokio::test]
async fn can_defer_fragments_containing_scalar_types() {
    let result = run(r"query HeroNameQuery { hero { id ...NameFragment @defer } }
fragment NameFragment on Hero { name }")
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_disable_defer_using_if_argument() {
    let query = r"query HeroNameQuery { hero { id ...NameFragment @defer(if: false) } }
fragment NameFragment on Hero { name }";
    let result = run(query).await;
    assert_eq!(result, [r#"{"data":{"hero":{"id":"1","name":"Luke"}}}"#]);
}

#[tokio::test]
async fn does_not_disable_defer_with_null_if_argument() {
    let result = run(
        r"query HeroNameQuery($shouldDefer: Boolean) { hero { id ...NameFragment @defer(if: $shouldDefer) } }
fragment NameFragment on Hero { name }",
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_fragments_on_the_top_level_query_field() {
    let result = run(
        r#"query HeroNameQuery { ...QueryFragment @defer(label: "DeferQuery") }
fragment QueryFragment on Query { hero { id } }"#,
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"DeferQuery"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"hero":{"id":"1"}}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_fragments_with_errors_on_the_top_level_query_field() {
    let schema = hero_name_error().build().unwrap();
    let result = run_with(
        &schema,
        request(
            r#"query HeroNameQuery { ...QueryFragment @defer(label: "DeferQuery") }
fragment QueryFragment on Query { hero { name } }"#,
        ),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"DeferQuery"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"hero":{"name":null}},"errors":[{"message":"bad","locations":[{"line":2,"column":42}],"path":["hero","name"]}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_a_fragment_within_an_already_deferred_fragment() {
    let result = run(
        r#"query HeroNameQuery { hero { ...TopFragment @defer(label: "DeferTop") } }
fragment TopFragment on Hero { id ...NestedFragment @defer(label: "DeferNested") }
fragment NestedFragment on Hero { friends { name } }"#,
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{}},"pending":[{"id":"0","path":["hero"],"label":"DeferTop"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":["hero"],"label":"DeferNested"}],"incremental":[{"id":"0","data":{"id":"1"}},{"id":"1","data":{"friends":[{"name":"Han"},{"name":"Leia"},{"name":"C-3PO"}]}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_a_fragment_that_is_also_not_deferred_deferred_first() {
    let result = run(
        r#"query HeroNameQuery { hero { ...TopFragment @defer(label: "DeferTop") ...TopFragment } }
fragment TopFragment on Hero { name }"#,
    )
    .await;
    assert_eq!(result, [r#"{"data":{"hero":{"name":"Luke"}}}"#]);
}

#[tokio::test]
async fn can_defer_a_fragment_that_is_also_not_deferred_non_deferred_first() {
    let result = run(
        r#"query HeroNameQuery { hero { ...TopFragment ...TopFragment @defer(label: "DeferTop") } }
fragment TopFragment on Hero { name }"#,
    )
    .await;
    assert_eq!(result, [r#"{"data":{"hero":{"name":"Luke"}}}"#]);
}

/// A fragment collected only under a `@defer` is collected again by a plain
/// spread, so its fields are not deferred; once it was collected outside
/// every `@defer`, a later deferred spread of it defers nothing (the
/// proposal's visited fragment state; graphql-tla's `deferRevisit`).
#[tokio::test]
async fn a_fragment_spread_plainly_after_a_deferred_visit_is_not_deferred() {
    let result = run(
        r#"{ hero { ... @defer(label: "D") { ...Name } ...Name ...Name @defer(label: "E") } }
fragment Name on Hero { name }"#,
    )
    .await;
    assert_eq!(result, [r#"{"data":{"hero":{"name":"Luke"}}}"#]);
}

/// One `@defer` directive collects its fragment once, however many times
/// the fragment that holds the directive is collected.
#[tokio::test]
async fn a_defer_directive_reached_twice_collects_its_fragment_once() {
    let result = run(r#"{ hero { ...Card @defer(label: "Outer") ...Card } }
fragment Card on Hero { id ...Name @defer(label: "Inner") }
fragment Name on Hero { name }"#)
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"],"label":"Inner"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_an_inline_fragment() {
    let result = run(
        r#"query InlineFragmentQuery { hero { ... on Hero @defer(label: "InlineDeferred") { name } id } }"#,
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"],"label":"InlineDeferred"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn does_not_emit_empty_defer_fragments() {
    let result = run(r"query { hero { ... @defer { name @skip(if: true) } } }").await;
    assert_eq!(result, [r#"{"data":{"hero":{}}}"#]);
}

#[tokio::test]
async fn emits_children_of_empty_defer_fragments() {
    let result = run(r"query { hero { ... @defer { ... @defer { name } } } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_separately_emit_defer_fragments_with_different_labels_with_varying_fields() {
    let result = run(
        r#"query HeroNameQuery { hero { ... @defer(label: "DeferID") { id } ... @defer(label: "DeferName") { name } } }"#,
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{}},"pending":[{"id":"0","path":["hero"],"label":"DeferID"},{"id":"1","path":["hero"],"label":"DeferName"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"id":"1"}},{"id":"1","data":{"name":"Luke"}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn separately_emits_defer_fragments_with_different_labels_with_overlapping_fields() {
    let result = run(
        r#"query HeroNameQuery { hero { ... @defer(label: "DeferID") { id name } ... @defer(label: "DeferName") { name } } }"#,
    )
    .await;
    // `name` belongs to both fragments: it executes once and is delivered
    // once, under the first fragment that completes.
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{}},"pending":[{"id":"0","path":["hero"],"label":"DeferID"},{"id":"1","path":["hero"],"label":"DeferName"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"id":"1"}},{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn deduplicates_fields_present_in_the_initial_payload() {
    let result = run(
        r"query { hero { nestedObject { deeperObject { foo } } anotherNestedObject { deeperObject { foo } } ... @defer { nestedObject { deeperObject { bar } } anotherNestedObject { deeperObject { foo } } } } }",
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"nestedObject":{"deeperObject":{"foo":"foo"}},"anotherNestedObject":{"deeperObject":{"foo":"foo"}}}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"bar":"bar"},"subPath":["nestedObject","deeperObject"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn deduplicates_fields_present_in_a_parent_defer_payload() {
    let result = run(
        r"query { hero { ... @defer { nestedObject { deeperObject { foo ... @defer { foo bar } } } } } }",
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":["hero","nestedObject","deeperObject"]}],"incremental":[{"id":"0","data":{"nestedObject":{"deeperObject":{"foo":"foo"}}}},{"id":"1","data":{"bar":"bar"}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn deduplicates_multiple_defers_on_the_same_object() {
    let result = run(r"query { hero { friends { ... @defer { ...FriendFrag ... @defer { ...FriendFrag ... @defer { ...FriendFrag ... @defer { ...FriendFrag } } } } } } }
fragment FriendFrag on Friend { id name }")
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"friends":[{},{},{}]}},"pending":[{"id":"0","path":["hero","friends",0]},{"id":"1","path":["hero","friends",1]},{"id":"2","path":["hero","friends",2]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"id":"2","name":"Han"}},{"id":"1","data":{"id":"3","name":"Leia"}},{"id":"2","data":{"id":"4","name":"C-3PO"}}],"completed":[{"id":"0"},{"id":"1"},{"id":"2"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_errors_thrown_in_deferred_fragments() {
    let schema = hero_name_error().build().unwrap();
    let result = run_with(
        &schema,
        request(
            r"query HeroNameQuery { hero { id ...NameFragment @defer } }
fragment NameFragment on Hero { name }",
        ),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":null},"errors":[{"message":"bad","locations":[{"line":2,"column":33}],"path":["hero","name"]}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_non_nullable_errors_thrown_in_deferred_fragments() {
    let result = run(r"query HeroNameQuery { hero { id ...NameFragment @defer } }
fragment NameFragment on Hero { nonNullName }")
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0","errors":[{"message":"Cannot return null for non-nullable field Hero.nonNullName.","locations":[{"line":2,"column":33}],"path":["hero","nonNullName"]}]}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_non_nullable_errors_thrown_outside_deferred_fragments() {
    let result = run(
        r"query HeroNameQuery { hero { nonNullName ...NameFragment @defer } }
fragment NameFragment on Hero { id }",
    )
    .await;
    // The deferred fragment's place in the response is gone: it is never
    // announced and the response is a single, complete result.
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"Cannot return null for non-nullable field Hero.nonNullName.","locations":[{"line":1,"column":30}],"path":["hero","nonNullName"]}],"data":{"hero":null}}"#,
        ]
    );
}

#[tokio::test]
async fn fails_only_the_fragment_whose_boundary_was_nulled() {
    let result = run(
        r#"query { ... @defer(label: "A") { hero { nonNullName } } ... @defer(label: "B") { hero { ... @defer(label: "C") { name } } } }"#,
    )
    .await;
    // `hero` is shared by A and B and delivered (as `{}`) by B; A's own
    // `nonNullName` nulls A's fragment boundary, so A completes with errors.
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"A"},{"id":"1","path":[],"label":"B"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":["hero"],"label":"C"}],"incremental":[{"id":"1","data":{"hero":{}}},{"id":"2","data":{"name":"Luke"}}],"completed":[{"id":"1"},{"id":"0","errors":[{"message":"Cannot return null for non-nullable field Hero.nonNullName.","locations":[{"line":1,"column":41}],"path":["hero","nonNullName"]}]},{"id":"2"}],"hasNext":false}"#,
        ]
    );
}

/// graphql-js `DeferStreamDirectiveOnRootFieldRule`: mutation root fields
/// execute serially and are never deferred.
#[tokio::test]
async fn rejects_defer_on_the_mutation_root() {
    let result = run(r"mutation { first ... @defer { second } }").await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"Defer directive cannot be used on root mutation type \"Mutation\".","locations":[{"line":1,"column":22}]}]}"#
        ]
    );
}

#[tokio::test]
async fn delivers_deferred_fragments_with_async_resolvers_as_they_complete() {
    let schema = builder()
        .async_resolver("Query", "slowField", |_| async {
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            Ok(Value::from("slow"))
        })
        .build()
        .unwrap();
    let result = run_with(
        &schema,
        request(r#"{ hero { id } ... @defer(label: "slow") { slowField } ... @defer(label: "fast") { hero { name } } }"#),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":[],"label":"slow"},{"id":"1","path":[],"label":"fast"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"1","data":{"name":"Luke"},"subPath":["hero"]}],"completed":[{"id":"1"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"slowField":"slow"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

// ---------------------------------------------------------------------------
// Artemis-specific
// ---------------------------------------------------------------------------

/// With every directive disabled, the response is byte-identical to the
/// plain executor's (and to a schema without incremental delivery).
#[tokio::test]
async fn disabled_directives_are_byte_identical_to_execute() {
    let incremental = builder().build().unwrap();
    let plain = SchemaBuilder::new().add_sdl(SDL).build().unwrap();
    for query in [
        r"{ hero { id ... @defer(if: false) { name friends { name } } } }",
        r"query($d: Boolean!) { hero { ... @defer(if: $d) { nonNullName } id } }",
        r"{ hero { ...F @defer(if: false) } } fragment F on Hero { id friends { id ...G @defer(if: false) } } fragment G on Friend { name }",
    ] {
        let mut req = request(query);
        req.variables = OrderedMap::from_iter([("d".to_owned(), Value::Boolean(false))]);
        let streamed = run_with(&incremental, req).await;
        let mut req = request(query);
        req.variables = OrderedMap::from_iter([("d".to_owned(), Value::Boolean(false))]);
        let merged = execute(&incremental, req).await.to_json_string();
        assert_eq!(streamed, std::slice::from_ref(&merged), "{query}");
        let plain_query = query
            .replace(" @defer(if: false)", "")
            .replace(" @defer(if: $d)", "")
            .replace("($d: Boolean!)", "");
        if !merged.contains("errors") {
            // (Error locations would differ: the query text changed.)
            let req = request(&plain_query);
            assert_eq!(
                execute(&plain, req).await.to_json_string(),
                merged,
                "{query}"
            );
        }
    }
}

/// `execute` ignores the directives and returns the merged result.
#[tokio::test]
async fn execute_returns_the_merged_result() {
    let schema = builder().build().unwrap();
    let response = execute(
        &schema,
        request(r#"{ hero { id ... @defer(label: "x") { name friends { name } } } }"#),
    )
    .await;
    assert_eq!(
        response.to_json_string(),
        r#"{"data":{"hero":{"id":"1","name":"Luke","friends":[{"name":"Han"},{"name":"Leia"},{"name":"C-3PO"}]}}}"#
    );
}

/// Without the schema option the directives do not exist.
#[tokio::test]
async fn directives_are_unknown_without_the_schema_option() {
    let schema = SchemaBuilder::new().add_sdl(SDL).build().unwrap();
    let result = run_with(&schema, request(r"{ hero { ... @defer { name } } }")).await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"Unknown directive \"@defer\".","locations":[{"line":1,"column":14}]}]}"#
        ]
    );
}

/// `subscribe` routes queries with active directives to incremental
/// execution (what the SSE and WebSocket transports use).
#[tokio::test]
async fn subscribe_streams_incremental_queries() {
    let schema = builder().build().unwrap();
    let mut stream = subscribe(&schema, request(r"{ hero { id ... @defer { name } } }"))
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }
    assert_eq!(
        out,
        [
            r#"{"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

/// Request errors are `Err`, like `subscribe`'s.
#[tokio::test]
async fn request_errors_are_err() {
    let schema = builder()
        .add_sdl("type Subscription { tick: Int }")
        .build()
        .unwrap();
    let err = execute_incremental(&schema, request("{ hero { "))
        .await
        .unwrap_err();
    assert!(err.data.is_none());
    let err = execute_incremental(&schema, request("subscription { tick }"))
        .await
        .unwrap_err();
    assert_eq!(
        err.errors[0].message,
        artemis_core::incremental::INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE
    );
}

/// `is_last` marks the end of an incremental response.
#[tokio::test]
async fn is_last_follows_has_next() {
    let schema = builder().build().unwrap();
    let mut stream = execute_incremental(&schema, request(r"{ hero { id ... @defer { name } } }"))
        .await
        .unwrap();
    let first = stream.next().await.unwrap();
    assert!(!first.is_last());
    let second = stream.next().await.unwrap();
    assert!(second.is_last());
    assert!(stream.next().await.is_none());
    assert!(stream.is_finished());
}
