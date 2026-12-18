//! `@stream` execution tests ported from graphql-js 17
//! (`src/execution/__tests__/stream-test.ts`), plus async-list resolver
//! (early termination, cancellation) and instrumentation checks.
//!
//! The expectations were first written from memory of the v17 test file
//! (it is not vendored here). The rules below were since checked against
//! the file on graphql-js's `17.x.x` branch
//! (<https://github.com/graphql/graphql-js/blob/17.x.x/src/execution/__tests__/stream-test.ts>)
//! and its executor (`src/execution/execute.ts`, `IncrementalPublisher.ts`):
//!
//! - The stream record starts when the item index reaches `initialCount`,
//!   checked before the iterator's next item is requested: a list of
//!   exactly `initialCount` items announces a stream that completes empty
//!   (as here).
//! - An async iterator error after `initialCount` completes the stream with
//!   the error, its path being the list field's (as here).
//!
//! Deliberate differences:
//!
//! - graphql-js batches async items that are ready together, and the
//!   stream's `completed` with its last items ("Can stream a field that
//!   returns an async iterable": `incremental: [{ items: [Han, Leia] }]`
//!   and `completed` in the final payload). Artemis sends one item per
//!   payload for an async list and the `completed` in its own payload once
//!   the source ends; the tests below expect Artemis' grouping.
//! - graphql-js async iterables are Artemis [`ItemStream`]s registered with
//!   `async_list_stream`; "a list of promises" is a list whose items are
//!   resolved by async field resolvers.
//! - A literal negative `initialCount` is a validation error in Artemis
//!   (graphql-js reports it at execution); the execution error is tested
//!   with a variable.
//! - Expected JSON uses Artemis' key order.

/// `false`: the incremental executor takes its fast paths where it can.
/// `tests/incremental_on_general.rs` re-runs this file with `true` (its own
/// crate-root constant; this one is then unused).
#[allow(dead_code)]
const FORCE_GENERAL: bool = false;

mod incremental_support;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use artemis_core::incremental::{ItemStream, item_stream};
use artemis_core::{
    ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldError, Instrumentation, OrderedMap,
    SchemaBuilder, Value, execute,
};
use incremental_support::execute_incremental;

const SDL: &str = r"
type Friend { id: ID name: String nonNullName: String! }
type NestedObject {
  scalarField: String
  nonNullScalarField: String!
  nestedFriendList: [Friend]
}
type Query {
  scalarList: [String]
  scalarListList: [[String]]
  friendList: [Friend]
  nonNullFriendList: [Friend!]
  asyncFriends: [Friend]
  asyncNonNullFriends: [Friend!]!
  nestedObject: NestedObject
}
";

const ROOT: &str = r#"{
  "scalarList": ["apple", "banana", "coconut"],
  "scalarListList": [["apple", "apple", "apple"], ["banana", "banana", "banana"], ["coconut", "coconut", "coconut"]],
  "friendList": [{"id": "1", "name": "Luke"}, {"id": "2", "name": "Han"}, {"id": "3", "name": "Leia"}],
  "nonNullFriendList": [{"id": "1", "name": "Luke"}, null, {"id": "2", "name": "Han"}],
  "nestedObject": {"scalarField": "slow", "nonNullScalarField": null}
}"#;

fn friend(id: i64, name: &str) -> Value {
    Value::object([
        ("id", Value::String(id.to_string())),
        ("name", Value::String(name.to_owned())),
    ])
}

fn friends() -> Vec<Value> {
    vec![friend(1, "Luke"), friend(2, "Han"), friend(3, "Leia")]
}

/// An item stream that waits a tick before each item (graphql-js
/// `resolveOnNextTick`) and records being dropped.
fn ticking(items: Vec<Result<Value, FieldError>>, dropped: Arc<AtomicBool>) -> ItemStream {
    struct Guard(Arc<AtomicBool>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let guard = Guard(dropped);
    let mut items = items.into_iter();
    let mut ready = false;
    item_stream(futures_util_free::poll_fn_stream(move |cx| {
        let _keep = &guard;
        if ready {
            ready = false;
            std::task::Poll::Ready(items.next())
        } else {
            ready = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }))
}

/// A minimal `poll_fn` stream (no `futures-util` dependency in this crate).
mod futures_util_free {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use artemis_core::Stream;

    pub(crate) struct PollFn<F>(F);

    pub(crate) fn poll_fn_stream<T, F>(f: F) -> PollFn<F>
    where
        F: FnMut(&mut Context<'_>) -> Poll<Option<T>>,
    {
        PollFn(f)
    }

    impl<T, F> Stream for PollFn<F>
    where
        F: FnMut(&mut Context<'_>) -> Poll<Option<T>> + Unpin,
    {
        type Item = T;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            (self.0)(cx)
        }
    }
}

struct Fixture {
    items: Vec<Result<Value, FieldError>>,
    dropped: Arc<AtomicBool>,
}

fn schema_with(
    async_items: Vec<Result<Value, FieldError>>,
) -> (artemis_core::Schema, Arc<AtomicBool>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let fixture = Arc::new(std::sync::Mutex::new(Some(Fixture {
        items: async_items,
        dropped: Arc::clone(&dropped),
    })));
    let take = move || {
        let fixture = fixture.lock().unwrap().take().expect("streamed once");
        Ok(ticking(fixture.items, fixture.dropped))
    };
    let take = Arc::new(take);
    let take2 = Arc::clone(&take);
    let schema = SchemaBuilder::new()
        .add_sdl(SDL)
        .incremental_delivery(true)
        .sync_list_stream("Query", "asyncFriends", move |_| take())
        .sync_list_stream("Query", "asyncNonNullFriends", move |_| take2())
        .build()
        .expect("schema");
    (schema, dropped)
}

fn schema() -> artemis_core::Schema {
    schema_with(friends().into_iter().map(Ok).collect()).0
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
    run_with(&schema(), request(query)).await
}

#[tokio::test]
async fn can_stream_a_list_field() {
    let result = run("{ scalarList @stream(initialCount: 1) }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarList":["apple"]},"pending":[{"id":"0","path":["scalarList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":["banana","coconut"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_use_default_value_of_initial_count() {
    let result = run("{ scalarList @stream }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarList":[]},"pending":[{"id":"0","path":["scalarList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":["apple","banana","coconut"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn negative_values_of_initial_count_throw_field_errors() {
    let mut req = request("query($c: Int!) { scalarList @stream(initialCount: $c) }");
    req.variables = OrderedMap::from_iter([("c".to_owned(), Value::Int(-2))]);
    let result = run_with(&schema(), req).await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"initialCount must be a positive integer","locations":[{"line":1,"column":19}],"path":["scalarList"]}],"data":{"scalarList":null}}"#
        ]
    );
}

#[tokio::test]
async fn returns_label_from_stream_directive() {
    let result = run(r#"{ scalarList @stream(initialCount: 1, label: "scalar-stream") }"#).await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarList":["apple"]},"pending":[{"id":"0","path":["scalarList"],"label":"scalar-stream"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":["banana","coconut"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_disable_stream_using_if_argument() {
    let result = run("{ scalarList @stream(initialCount: 0, if: false) }").await;
    assert_eq!(
        result,
        [r#"{"data":{"scalarList":["apple","banana","coconut"]}}"#]
    );
}

#[tokio::test]
async fn does_not_disable_stream_with_null_if_argument() {
    let result = run(
        "query ($shouldStream: Boolean) { scalarList @stream(initialCount: 2, if: $shouldStream) }",
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarList":["apple","banana"]},"pending":[{"id":"0","path":["scalarList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":["coconut"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_stream_multi_dimensional_lists() {
    let result = run("{ scalarListList @stream(initialCount: 1) }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarListList":[["apple","apple","apple"]]},"pending":[{"id":"0","path":["scalarListList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[["banana","banana","banana"],["coconut","coconut","coconut"]]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_stream_a_list_of_objects() {
    let result = run("{ friendList @stream(initialCount: 2) { name id } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"friendList":[{"name":"Luke","id":"1"},{"name":"Han","id":"2"}]},"pending":[{"id":"0","path":["friendList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"name":"Leia","id":"3"}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn does_not_stream_when_initial_count_covers_the_list() {
    // graphql-js creates the stream once the index reaches `initialCount`,
    // even if the list then turns out to be exhausted.
    let result = run("{ scalarList @stream(initialCount: 3) }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"scalarList":["apple","banana","coconut"]},"pending":[{"id":"0","path":["scalarList"]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_null_returned_in_non_null_list_items_after_initial_count() {
    let result = run("{ nonNullFriendList @stream(initialCount: 1) { name } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"nonNullFriendList":[{"name":"Luke"}]},"pending":[{"id":"0","path":["nonNullFriendList"]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0","errors":[{"message":"Cannot return null for non-nullable field Query.nonNullFriendList.","locations":[{"line":1,"column":3}],"path":["nonNullFriendList",1]}]}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_errors_in_nullable_items_after_initial_count() {
    let result = run("{ friendList @stream(initialCount: 1) { nonNullName } }").await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"Cannot return null for non-nullable field Friend.nonNullName.","locations":[{"line":1,"column":41}],"path":["friendList",0,"nonNullName"]}],"data":{"friendList":[null]},"pending":[{"id":"0","path":["friendList"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[null,null],"errors":[{"message":"Cannot return null for non-nullable field Friend.nonNullName.","locations":[{"line":1,"column":41}],"path":["friendList",1,"nonNullName"]},{"message":"Cannot return null for non-nullable field Friend.nonNullName.","locations":[{"line":1,"column":41}],"path":["friendList",2,"nonNullName"]}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_stream_a_field_that_returns_an_async_iterable() {
    let result = run("{ asyncFriends @stream { name id } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"asyncFriends":[]},"pending":[{"id":"0","path":["asyncFriends"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"name":"Luke","id":"1"}]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"name":"Han","id":"2"}]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"name":"Leia","id":"3"}]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_stream_an_async_iterable_with_a_non_zero_initial_count() {
    let result = run("{ asyncFriends @stream(initialCount: 2) { name id } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"asyncFriends":[{"name":"Luke","id":"1"},{"name":"Han","id":"2"}]},"pending":[{"id":"0","path":["asyncFriends"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"name":"Leia","id":"3"}]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn async_iterables_are_collected_without_stream() {
    let schema = schema();
    let response = execute(&schema, request("{ asyncFriends { name } }")).await;
    assert_eq!(
        response.to_json_string(),
        r#"{"data":{"asyncFriends":[{"name":"Luke"},{"name":"Han"},{"name":"Leia"}]}}"#
    );
}

#[tokio::test]
async fn handles_error_in_async_iterable_before_initial_count_is_reached() {
    let (schema, _) = schema_with(vec![Ok(friend(1, "Luke")), Err(FieldError::new("bad"))]);
    let result = run_with(
        &schema,
        request("{ asyncFriends @stream(initialCount: 2) { name id } }"),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"bad","locations":[{"line":1,"column":3}],"path":["asyncFriends"]}],"data":{"asyncFriends":null}}"#
        ]
    );
}

#[tokio::test]
async fn handles_error_in_async_iterable_after_initial_count_is_reached() {
    let (schema, _) = schema_with(vec![Ok(friend(1, "Luke")), Err(FieldError::new("bad"))]);
    let result = run_with(
        &schema,
        request("{ asyncFriends @stream(initialCount: 1) { name id } }"),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"asyncFriends":[{"name":"Luke","id":"1"}]},"pending":[{"id":"0","path":["asyncFriends"]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0","errors":[{"message":"bad","locations":[{"line":1,"column":3}],"path":["asyncFriends"]}]}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn handles_null_for_non_null_async_items_after_initial_count() {
    let (schema, dropped) = schema_with(vec![
        Ok(friend(1, "Luke")),
        Ok(Value::Null),
        Ok(friend(2, "Han")),
    ]);
    let result = run_with(
        &schema,
        request("{ asyncNonNullFriends @stream(initialCount: 1) { name } }"),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"data":{"asyncNonNullFriends":[{"name":"Luke"}]},"pending":[{"id":"0","path":["asyncNonNullFriends"]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0","errors":[{"message":"Cannot return null for non-nullable field Query.asyncNonNullFriends.","locations":[{"line":1,"column":3}],"path":["asyncNonNullFriends",1]}]}],"hasNext":false}"#,
        ]
    );
    assert!(dropped.load(Ordering::SeqCst), "the item stream is dropped");
}

#[tokio::test]
async fn can_stream_inside_a_deferred_fragment() {
    let result = run("{ ... @defer { friendList @stream(initialCount: 1) { id } } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":["friendList"]}],"incremental":[{"id":"0","data":{"friendList":[{"id":"1"}]}},{"id":"1","items":[{"id":"2"},{"id":"3"}]}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn can_defer_inside_streamed_items() {
    let result = run("{ friendList @stream(initialCount: 1) { id ... @defer { name } } }").await;
    assert_eq!(
        result,
        [
            r#"{"data":{"friendList":[{"id":"1"}]},"pending":[{"id":"0","path":["friendList",0]},{"id":"1","path":["friendList"]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":["friendList",1]},{"id":"3","path":["friendList",2]}],"incremental":[{"id":"0","data":{"name":"Luke"}},{"id":"1","items":[{"id":"2"},{"id":"3"}]},{"id":"2","data":{"name":"Han"}},{"id":"3","data":{"name":"Leia"}}],"completed":[{"id":"0"},{"id":"1"},{"id":"2"},{"id":"3"}],"hasNext":false}"#,
        ]
    );
}

#[tokio::test]
async fn filters_streams_when_null_bubbles_above_them() {
    let (schema, dropped) = schema_with(friends().into_iter().map(Ok).collect());
    let result = run_with(
        &schema,
        request("{ nestedObject { nonNullScalarField scalarField } ... on Query { nestedObject { scalarField } } asyncFriends @stream { id } }"),
    )
    .await;
    assert_eq!(result.len(), 5, "{result:#?}");
    assert!(!result[0].contains("nonNullScalarField\":"));
    assert!(result[0].starts_with(r#"{"errors":[{"message":"Cannot return null for non-nullable field NestedObject.nonNullScalarField."#));
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn drops_async_streams_whose_place_is_nulled() {
    // The stream lives inside `nestedObject`, which a sibling's null nulls:
    // the stream is never announced, and its item stream is dropped
    // with the initial result (graphql-js calls `return()`).
    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl(SDL)
        .incremental_delivery(true)
        .sync_list_stream("NestedObject", "nestedFriendList", move |_| {
            Ok(ticking(
                friends().into_iter().map(Ok).collect(),
                Arc::clone(&d),
            ))
        })
        .build()
        .unwrap();
    let result = run_with(
        &schema,
        request("{ nestedObject { nestedFriendList @stream { id } nonNullScalarField } }"),
    )
    .await;
    assert_eq!(
        result,
        [
            r#"{"errors":[{"message":"Cannot return null for non-nullable field NestedObject.nonNullScalarField.","locations":[{"line":1,"column":50}],"path":["nestedObject","nonNullScalarField"]}],"data":{"nestedObject":null}}"#
        ]
    );
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn dropping_the_response_stream_drops_the_item_stream() {
    let (schema, dropped) = schema_with(friends().into_iter().map(Ok).collect());
    let mut stream = execute_incremental(&schema, request("{ asyncFriends @stream { id } }"))
        .await
        .unwrap();
    let first = stream.next().await.unwrap();
    assert!(!first.is_last());
    let second = stream.next().await.unwrap();
    assert!(second.to_json_string().contains(r#""items":[{"id":"1"}]"#));
    assert!(!dropped.load(Ordering::SeqCst));
    drop(stream);
    assert!(dropped.load(Ordering::SeqCst), "early termination");
}

#[tokio::test]
async fn close_cancels_pending_work() {
    let (schema, dropped) = schema_with(friends().into_iter().map(Ok).collect());
    let mut stream = execute_incremental(&schema, request("{ asyncFriends @stream { id } }"))
        .await
        .unwrap();
    let _ = stream.next().await.unwrap();
    stream.close();
    assert!(dropped.load(Ordering::SeqCst));
    assert!(stream.next().await.is_none());
}

/// Every unit (initial result, deferred grouped field set, stream batch) is
/// one execution: one start and exactly one end each.
#[tokio::test]
async fn instrumentation_sees_one_execution_per_unit() {
    #[derive(Default)]
    struct Count {
        starts: AtomicUsize,
        ends: AtomicUsize,
        cancelled: AtomicUsize,
    }
    impl Instrumentation for Count {
        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.starts.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.ends.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
    let schema = schema();
    let count = Arc::new(Count::default());
    let mut req =
        request("{ scalarList @stream(initialCount: 1) ... @defer { friendList { id } } }");
    req.instrumentations.push(count.clone());
    let result = run_with(&schema, req).await;
    assert_eq!(result.len(), 2, "{result:#?}");
    // initial + one grouped field set + one stream batch
    assert_eq!(count.starts.load(Ordering::SeqCst), 3);
    assert_eq!(count.ends.load(Ordering::SeqCst), 3);
    assert_eq!(count.cancelled.load(Ordering::SeqCst), 0);

    // Dropped mid-stream: the running batch reports cancelled.
    let count = Arc::new(Count::default());
    let (schema, _) = schema_with(friends().into_iter().map(Ok).collect());
    let mut req = request("{ asyncFriends @stream { id } }");
    req.instrumentations.push(count.clone());
    let mut stream = execute_incremental(&schema, req).await.unwrap();
    let _ = stream.next().await.unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let _ = std::pin::Pin::new(&mut stream).poll_next(&mut cx);
    drop(stream);
    let starts = count.starts.load(Ordering::SeqCst);
    assert_eq!(
        starts,
        count.ends.load(Ordering::SeqCst) + count.cancelled.load(Ordering::SeqCst),
        "every started unit ended or was cancelled exactly once"
    );
    assert_eq!(count.cancelled.load(Ordering::SeqCst), 1);
}

use artemis_core::Stream as _;
