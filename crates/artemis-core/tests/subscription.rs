//! Subscription behaviour beyond the graphql-js ports: per-event null
//! propagation, source completion and errors, cancellation (dropping the
//! response stream drops the source, in every phase), variables, fragments
//! and aliases, instrumentation and limits, per-event dataloader dispatch,
//! and how `execute` and `subscribe` treat each operation type.

/// `false`: `subscribe` chooses the compiled plan where it can.
/// `tests/subscription_on_executor.rs` re-runs this file with `true` (its
/// own crate-root constant; this one is then unused).
#[allow(dead_code)]
const FORCE_EXECUTOR: bool = false;

mod support;

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE;
use artemis_core::{
    BatchDispatcher, BoxFuture, EventContext, EventScope, ExecutionId, ExecutionInfo,
    ExecutionRequest, ExecutionResponse, FieldError, FieldInstrumentationContext, GraphQLError,
    Instrumentation, MaxComplexityInstrumentation, MaxDepthInstrumentation, RequestData, Schema,
    SchemaBuilder, Value, execute, subscription,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};
use support::subscribe;
use support::{Sender, channel};

const SDL: &str = r##"
    type Query { hello: String }
    type Mutation { bump: Int }
    type Tick { n: Int! label(prefix: String = "#"): String doubled: Int }
    type Subscription {
        tick(from: Int = 0, step: Int!): Tick!
        maybeTick: Tick
        count: Int!
    }
"##;

/// A schema whose `tick` and `count` subscriptions read from channels handed
/// out by `sources`.
fn schema_with(sources: Arc<Mutex<Vec<support::Receiver>>>) -> Schema {
    let take = move || {
        sources
            .lock()
            .unwrap()
            .pop()
            .map(subscription::event_stream)
            .ok_or_else(|| FieldError::new("no source"))
    };
    let take = Arc::new(take);
    let (t1, t2, t3) = (Arc::clone(&take), Arc::clone(&take), take);
    SchemaBuilder::new()
        .add_sdl(SDL)
        .sync_resolver("Query", "hello", |_| Ok(Value::from("world")))
        .sync_resolver("Mutation", "bump", |_| Ok(Value::Int(1)))
        .sync_subscription("Subscription", "tick", move |_| t1())
        .sync_subscription("Subscription", "maybeTick", move |_| t2())
        .sync_subscription("Subscription", "count", move |_| t3())
        .sync_resolver("Tick", "label", |ctx| {
            let prefix = ctx
                .arg_value("prefix")
                .and_then(Value::as_str)
                .unwrap_or("");
            let n = ctx.parent.as_object().and_then(|o| o.get("n")).cloned();
            Ok(match n {
                Some(Value::Int(n)) => Value::from(format!("{prefix}{n}")),
                _ => Value::Null,
            })
        })
        .build()
        .unwrap()
}

/// One schema with one channel.
fn one_channel() -> (Schema, Sender) {
    let (tx, rx) = channel();
    (schema_with(Arc::new(Mutex::new(vec![rx]))), tx)
}

fn tick(n: i64) -> Value {
    Value::object([("n", Value::Int(n))])
}

fn json(r: &ExecutionResponse) -> String {
    r.to_json_string()
}

#[tokio::test]
async fn multiple_events_then_source_completion() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n label } }"),
    )
    .await
    .unwrap();
    for n in 1..=3 {
        tx.send(tick(n));
    }
    for n in 1..=3 {
        assert_eq!(
            json(&stream.next().await.unwrap()),
            format!(r##"{{"data":{{"tick":{{"n":{n},"label":"#{n}"}}}}}}"##)
        );
    }
    tx.close();
    assert!(stream.next().await.is_none());
    assert!(stream.is_finished());
    assert!(tx.receiver_dropped(), "completion releases the source");
}

#[tokio::test]
async fn null_propagation_is_per_event() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n } }"),
    )
    .await
    .unwrap();
    // `Tick.n: Int!` is null: bubbles to the non-null root field, so `data`
    // is null for this event only.
    tx.send(Value::object([("n", Value::Null)]));
    tx.send(tick(2));
    // The whole event is null for a non-null root field.
    tx.send(Value::Null);
    tx.send(tick(4));
    let first = stream.next().await.unwrap();
    assert_eq!(first.data, Some(Value::Null));
    assert_eq!(first.errors.len(), 1);
    assert_eq!(
        first.errors[0].path,
        vec![
            artemis_core::PathSegment::Field("tick".into()),
            artemis_core::PathSegment::Field("n".into())
        ]
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"tick":{"n":2}}}"#
    );
    let third = stream.next().await.unwrap();
    assert_eq!(third.data, Some(Value::Null));
    assert_eq!(
        third.errors[0].message,
        "Cannot return null for non-nullable field Subscription.tick."
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"tick":{"n":4}}}"#
    );
}

#[tokio::test]
async fn nullable_root_field_takes_a_null_event() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { maybeTick { n } }"),
    )
    .await
    .unwrap();
    tx.send(Value::Null);
    tx.send(Value::object([("n", Value::Null)]));
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"maybeTick":null}}"#
    );
    let second = stream.next().await.unwrap();
    assert_eq!(
        second.data,
        Some(Value::object([("maybeTick", Value::Null)]))
    );
    assert_eq!(second.errors.len(), 1);
}

#[tokio::test]
async fn source_error_ends_the_stream_and_releases_the_source() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(&schema, ExecutionRequest::new("subscription { c: count }"))
        .await
        .unwrap();
    tx.send(Value::Int(1));
    tx.fail(FieldError::new("broker went away"));
    tx.send(Value::Int(2));
    assert_eq!(json(&stream.next().await.unwrap()), r#"{"data":{"c":1}}"#);
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"errors":[{"message":"broker went away","locations":[{"line":1,"column":16}],"path":["c"]}]}"#
    );
    assert!(tx.receiver_dropped(), "an errored stream drops its source");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn subscribe_errors_are_request_errors_and_event_errors_are_field_errors() {
    // No source available: the subscribe resolver fails, nothing streams.
    let schema = schema_with(Arc::new(Mutex::new(Vec::new())));
    let err = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .unwrap_err();
    assert!(err.data.is_none());
    assert_eq!(err.errors[0].message, "no source");

    // A field error while executing an event is that event's field error.
    let (schema, tx) = one_channel();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n doubled } }"),
    )
    .await
    .unwrap();
    tx.send(Value::object([
        ("n", Value::Int(1)),
        ("doubled", Value::from("not an int")),
    ]));
    let response = stream.next().await.unwrap();
    assert_eq!(
        response.data,
        Some(Value::object([(
            "tick",
            Value::object([("n", Value::Int(1)), ("doubled", Value::Null)])
        )]))
    );
    assert_eq!(response.errors.len(), 1);
    // The stream goes on.
    tx.send(tick(2));
    assert!(stream.next().await.unwrap().is_ok());
}

// ---------------------------------------------------------------------------
// Cancellation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dropping_an_unpolled_stream_drops_the_source() {
    let (schema, tx) = one_channel();
    let stream = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .unwrap();
    assert!(!tx.receiver_dropped());
    drop(stream);
    assert!(tx.receiver_dropped());
    assert!(!tx.send(Value::Int(1)));
}

#[tokio::test]
async fn dropping_a_waiting_stream_drops_the_source() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .unwrap();
    assert!(support::poll_once(&mut stream).is_pending());
    drop(stream);
    assert!(tx.receiver_dropped());
}

/// Counts execute-level hooks per `ExecutionId`.
#[derive(Default)]
struct ExecHooks {
    started: Mutex<Vec<ExecutionId>>,
    ended: AtomicUsize,
    cancelled: AtomicUsize,
    parses: AtomicUsize,
    validations: AtomicUsize,
    fields: AtomicUsize,
}

impl Instrumentation for ExecHooks {
    fn on_parse_start(&self, _: &str) {
        self.parses.fetch_add(1, Ordering::SeqCst);
    }
    fn on_validate_start(&self, _: &Schema, _: &artemis_parser::Document) {
        self.validations.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        assert_eq!(
            info.operation_type,
            artemis_parser::OperationType::Subscription
        );
        self.started.lock().unwrap().push(info.execution_id);
    }
    fn on_execute_end(&self, _: &ExecutionInfo<'_>, _: &mut ExecutionResponse) {
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_cancelled(&self, _: &ExecutionInfo<'_>) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
    fn on_field_start(&self, _: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        self.fields.fetch_add(1, Ordering::SeqCst);
        None
    }
    fn on_field_end(
        &self,
        _: &FieldInstrumentationContext<'_>,
        _: Option<Box<dyn Any + Send>>,
        _: Result<&Value, &GraphQLError>,
    ) {
    }
}

#[tokio::test]
async fn dropping_a_stream_mid_execution_cancels_the_execution_and_drops_the_source() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { slow: Int }")
        .sync_subscription("Subscription", "slow", move |_| {
            Ok(subscription::event_stream(rx.lock().unwrap().take().unwrap()))
        })
        // The per-event step never finishes.
        .async_resolver("Subscription", "slow", |_| std::future::pending())
        .build()
        .unwrap();
    let hooks = Arc::new(ExecHooks::default());
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { slow }").instrumentation(hooks.clone()),
    )
    .await
    .unwrap();
    tx.send(Value::Int(1));
    assert!(support::poll_once(&mut stream).is_pending(), "executing");
    assert_eq!(hooks.started.lock().unwrap().len(), 1);
    drop(stream);
    assert!(tx.receiver_dropped());
    assert_eq!(hooks.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.ended.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn close_is_idempotent_and_finishes_the_stream() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .unwrap();
    tx.send(Value::Int(1));
    stream.close();
    stream.close();
    assert!(tx.receiver_dropped());
    assert!(stream.next().await.is_none());
}

// ---------------------------------------------------------------------------
// Variables, arguments, fragments, aliases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscribe_resolver_sees_coerced_arguments_and_variables() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = Arc::clone(&seen);
    let schema = SchemaBuilder::new()
        .add_sdl(SDL)
        .sync_subscription("Subscription", "tick", move |ctx| {
            let from = ctx.arg_value("from").and_then(Value::as_i64).unwrap();
            let step = ctx.arg_value("step").and_then(Value::as_i64).unwrap();
            seen2.lock().unwrap().push((from, step, ctx.path.to_vec()));
            Ok(subscription::event_stream(subscription::iter(
                (0..2).map(move |i| Ok(tick(from + i * step))),
            )))
        })
        .build()
        .unwrap();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new(
            "subscription S($step: Int!) { t: tick(step: $step) { n label(prefix: \"n=\") } }",
        )
        .variable("step", Value::Int(5)),
    )
    .await
    .unwrap();
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"t":{"n":0,"label":null}}}"#
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"t":{"n":5,"label":null}}}"#
    );
    assert!(stream.next().await.is_none());
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, 0, "default applied");
    assert_eq!(seen[0].1, 5, "variable coerced");
    assert_eq!(
        seen[0].2,
        vec![artemis_core::PathSegment::Field("t".into())],
        "path uses the alias"
    );

    // A missing required variable is a request error.
    let err = subscribe(
        &schema,
        ExecutionRequest::new("subscription S($step: Int!) { tick(step: $step) { n } }"),
    )
    .await
    .unwrap_err();
    assert!(err.data.is_none());
}

#[tokio::test]
async fn fragments_and_aliases_select_the_root_field() {
    let (schema, tx) = one_channel();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new(
            "subscription { ...Root } fragment Root on Subscription { first: tick(step: 1) { ... on Tick { n } ...Label } } fragment Label on Tick { l: label(prefix: \"x\") }",
        ),
    )
    .await
    .unwrap();
    tx.send(tick(7));
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"first":{"n":7,"l":"x7"}}}"#
    );
}

// ---------------------------------------------------------------------------
// Instrumentation and limits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn each_event_is_its_own_execution_for_instrumentation() {
    let (schema, tx) = one_channel();
    let hooks = Arc::new(ExecHooks::default());
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n } }")
            .instrumentation(hooks.clone()),
    )
    .await
    .unwrap();
    assert_eq!(hooks.parses.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.validations.load(Ordering::SeqCst), 1);
    assert!(
        hooks.started.lock().unwrap().is_empty(),
        "subscribe runs no execution"
    );
    for n in 0..3 {
        tx.send(tick(n));
        stream.next().await.unwrap();
    }
    let started = hooks.started.lock().unwrap().clone();
    assert_eq!(started.len(), 3);
    assert!(started[0] != started[1] && started[1] != started[2]);
    assert_eq!(hooks.ended.load(Ordering::SeqCst), 3);
    // Two fields (`tick`, `n`) per event.
    assert_eq!(hooks.fields.load(Ordering::SeqCst), 6);
    assert_eq!(hooks.parses.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn depth_and_complexity_limits_reject_the_subscription() {
    let (schema, _tx) = one_channel();
    let err = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n } }")
            .instrumentation(Arc::new(MaxDepthInstrumentation::new(1))),
    )
    .await
    .unwrap_err();
    assert!(err.data.is_none());
    assert!(err.errors[0].message.contains("depth"), "{:?}", err.errors);
    let err = subscribe(
        &schema,
        ExecutionRequest::new("subscription { tick(step: 1) { n label doubled } }")
            .instrumentation(Arc::new(MaxComplexityInstrumentation::new(2))),
    )
    .await
    .unwrap_err();
    assert!(
        err.errors[0].message.contains("complexity"),
        "{:?}",
        err.errors
    );
}

// ---------------------------------------------------------------------------
// Executor-driven dataloader dispatch, per event
// ---------------------------------------------------------------------------

struct NameLoader {
    batches: Arc<Mutex<Vec<Vec<i64>>>>,
}

impl BatchLoader for NameLoader {
    type Key = i64;
    type Value = String;
    type Error = String;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl std::future::Future<Output = Result<HashMap<i64, String>, String>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.batches.lock().unwrap().push(sorted);
        std::future::ready(Ok(keys.iter().map(|&k| (k, format!("user {k}"))).collect()))
    }
}

struct Dispatch(Arc<LoaderRegistry>);

impl BatchDispatcher for Dispatch {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }
    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

/// A fresh loader registry for every event.
struct FreshLoaders {
    batches: Arc<Mutex<Vec<Vec<i64>>>>,
    created: AtomicUsize,
}

impl EventScope for FreshLoaders {
    fn event_context(&self, data: &RequestData) -> EventContext {
        self.created.fetch_add(1, Ordering::SeqCst);
        let registry = Arc::new(LoaderRegistry::new().loader(DataLoader::new(NameLoader {
            batches: Arc::clone(&self.batches),
        })));
        EventContext {
            data: data.clone().with_arc(Arc::clone(&registry)),
            dispatcher: Some(Arc::new(Dispatch(registry))),
        }
    }
}

fn users_schema(tx_slot: Arc<Mutex<Option<support::Receiver>>>) -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            "type Query { a: Int } type User { id: Int! name: String! } type Subscription { group: [User!]! }",
        )
        .sync_subscription("Subscription", "group", move |_| {
            Ok(subscription::event_stream(tx_slot.lock().unwrap().take().unwrap()))
        })
        .async_resolver("User", "name", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap();
            let registry = ctx.data_arc::<LoaderRegistry>().expect("event loaders");
            async move {
                let loader = registry.get::<NameLoader>().unwrap();
                let name = loader
                    .load(id)
                    .await
                    .map_err(|e| FieldError::new(format!("{e:?}")))?
                    .unwrap_or_default();
                Ok(Value::String(name))
            }
        })
        .build()
        .unwrap()
}

fn group(ids: &[i64]) -> Value {
    Value::List(
        ids.iter()
            .map(|&id| Value::object([("id", Value::Int(id))]))
            .collect(),
    )
}

#[tokio::test]
async fn dataloaders_batch_within_an_event_and_are_fresh_per_event() {
    let (tx, rx) = channel();
    let schema = users_schema(Arc::new(Mutex::new(Some(rx))));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let scope = Arc::new(FreshLoaders {
        batches: Arc::clone(&batches),
        created: AtomicUsize::new(0),
    });
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { group { id name } }").event_scope(scope.clone()),
    )
    .await
    .unwrap();
    assert_eq!(scope.created.load(Ordering::SeqCst), 0, "no event yet");
    tx.send(group(&[1, 2, 2, 3]));
    tx.send(group(&[2, 3]));
    let first = stream.next().await.unwrap();
    assert!(first.is_ok(), "{:?}", first.errors);
    assert_eq!(
        json(&first),
        r#"{"data":{"group":[{"id":1,"name":"user 1"},{"id":2,"name":"user 2"},{"id":2,"name":"user 2"},{"id":3,"name":"user 3"}]}}"#
    );
    stream.next().await.unwrap();
    // One deduplicated batch per event, and the second event loads again:
    // nothing is served from the first event's cache.
    assert_eq!(*batches.lock().unwrap(), vec![vec![1, 2, 3], vec![2, 3]]);
    assert_eq!(scope.created.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn without_an_event_scope_the_request_dispatcher_is_shared_by_events() {
    let (tx, rx) = channel();
    let schema = users_schema(Arc::new(Mutex::new(Some(rx))));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(LoaderRegistry::new().loader(DataLoader::new(NameLoader {
        batches: Arc::clone(&batches),
    })));
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { group { id name } }")
            .data_arc(Arc::clone(&registry))
            .dispatcher(Arc::new(Dispatch(registry))),
    )
    .await
    .unwrap();
    tx.send(group(&[1, 2]));
    tx.send(group(&[2, 3]));
    assert!(stream.next().await.unwrap().is_ok());
    assert!(stream.next().await.unwrap().is_ok());
    // Batches still fire per event, but the cache spans the subscription.
    assert_eq!(*batches.lock().unwrap(), vec![vec![1, 2], vec![3]]);
}

// ---------------------------------------------------------------------------
// execute vs subscribe, per operation type
// ---------------------------------------------------------------------------

#[tokio::test]
async fn execute_rejects_a_subscription_without_subscribing() {
    let (schema, tx) = one_channel();
    let response = execute(&schema, ExecutionRequest::new("subscription { count }")).await;
    assert!(response.data.is_none());
    assert_eq!(response.errors.len(), 1);
    assert_eq!(
        response.errors[0].message,
        SUBSCRIPTION_NEEDS_STREAM_MESSAGE
    );
    // The subscribe resolver did not run: the source was never taken.
    tx.close();
    let mut stream = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .expect("the source is still available");
    assert!(stream.next().await.is_none(), "closed source: completes");
}

#[tokio::test]
async fn subscribe_answers_queries_and_mutations_with_one_response() {
    let (schema, _tx) = one_channel();
    let mut stream = subscribe(&schema, ExecutionRequest::new("{ hello }"))
        .await
        .unwrap();
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"hello":"world"}}"#
    );
    assert!(stream.next().await.is_none());

    let mut stream = subscribe(&schema, ExecutionRequest::new("mutation { bump }"))
        .await
        .unwrap();
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"bump":1}}"#
    );
    assert!(stream.next().await.is_none());

    // Request errors are `Err`, for every operation type.
    let err = subscribe(&schema, ExecutionRequest::new("{ nope }"))
        .await
        .unwrap_err();
    assert!(err.data.is_none());
    let err = subscribe(&schema, ExecutionRequest::new("{"))
        .await
        .unwrap_err();
    assert!(err.data.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_over_a_shared_schema_is_static_and_moves_across_tasks() {
    let (tx, rx) = channel();
    let schema = Arc::new(schema_with(Arc::new(Mutex::new(vec![rx]))));
    let mut stream = subscribe(
        Arc::clone(&schema),
        ExecutionRequest::new("subscription { count }"),
    )
    .await
    .unwrap();
    let consumer = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Some(r) = stream.next().await {
            seen.push(r.to_json_string());
        }
        seen
    });
    for n in 0..3 {
        tx.send(Value::Int(n));
        tokio::task::yield_now().await;
    }
    tx.close();
    let seen = consumer.await.unwrap();
    assert_eq!(
        seen,
        vec![
            r#"{"data":{"count":0}}"#,
            r#"{"data":{"count":1}}"#,
            r#"{"data":{"count":2}}"#
        ]
    );
}

#[tokio::test]
async fn two_subscriptions_do_not_share_state() {
    let (tx1, rx1) = channel();
    let (tx2, rx2) = channel();
    let schema = schema_with(Arc::new(Mutex::new(vec![rx2, rx1])));
    let mut s1 = subscribe(&schema, ExecutionRequest::new("subscription { count }"))
        .await
        .unwrap();
    let mut s2 = subscribe(&schema, ExecutionRequest::new("subscription { c: count }"))
        .await
        .unwrap();
    tx1.send(Value::Int(1));
    tx2.send(Value::Int(2));
    assert_eq!(json(&s2.next().await.unwrap()), r#"{"data":{"c":2}}"#);
    assert_eq!(json(&s1.next().await.unwrap()), r#"{"data":{"count":1}}"#);
    drop(s1);
    assert!(tx1.receiver_dropped());
    assert!(!tx2.receiver_dropped());
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn compiled_plan_handles_aliases_typename_duplicates_lists_enums_and_errors() {
    use artemis_core::PathSegment;
    struct Doubler;
    impl artemis_core::ScalarCoercer for Doubler {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            value
                .as_i64()
                .map(|n| Value::Int(n * 2))
                .ok_or_else(|| FieldError::new("expected int"))
        }
        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            Ok(value.clone())
        }
    }

    let (tx, rx) = channel();
    let rx = Arc::new(Mutex::new(Some(rx)));
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            scalar Twice
            enum Status { OPEN CLOSED }
            type Item { id: Int! status: Status! }
            type Payload {
                id: Int!
                twice: Twice
                tags: [String!]
                items: [Item!]!
                optItems: [Item]
            }
            type Query { ok: Boolean }
            type Subscription { feed: Payload }
            ",
        )
        .scalar_coercer("Twice", Doubler)
        .sync_subscription("Subscription", "feed", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();

    // Duplicate aliased fields + aliased __typename + list of scalars + list of objects + custom scalar + enum.
    let query = r"
        subscription {
            f: feed {
                __typename
                t: __typename
                a: id
                b: id
                twice
                tags
                items { __typename id status }
                optItems { id }
            }
        }
    ";
    let mut stream = subscribe(&schema, ExecutionRequest::new(query))
        .await
        .unwrap();

    // 1. Happy path.
    tx.send(Value::object([
        ("id", Value::Int(5)),
        ("twice", Value::Int(21)),
        (
            "tags",
            Value::List(vec![Value::from("x"), Value::from("y")]),
        ),
        (
            "items",
            Value::List(vec![Value::object([
                ("id", Value::Int(1)),
                ("status", Value::from("OPEN")),
            ])]),
        ),
        (
            "optItems",
            Value::List(vec![Value::Null, Value::object([("id", Value::Int(2))])]),
        ),
    ]));
    let r1 = stream.next().await.unwrap();
    assert!(r1.is_ok(), "{:?}", r1.errors);
    assert_eq!(
        json(&r1),
        r#"{"data":{"f":{"__typename":"Payload","t":"Payload","a":5,"b":5,"twice":42,"tags":["x","y"],"items":[{"__typename":"Item","id":1,"status":"OPEN"}],"optItems":[null,{"id":2}]}}}"#
    );

    // 2. Non-null item bubbling inside nullable `tags: [String!]` + custom scalar error on nullable `twice`.
    tx.send(Value::object([
        ("id", Value::Int(6)),
        ("twice", Value::from("bad")),
        ("tags", Value::List(vec![Value::from("ok"), Value::Null])),
        ("items", Value::List(vec![])),
        ("optItems", Value::Null),
    ]));
    let r2 = stream.next().await.unwrap();
    assert_eq!(r2.errors.len(), 2);
    assert_eq!(
        r2.errors[0].path,
        vec![
            PathSegment::Field("f".to_owned()),
            PathSegment::Field("twice".to_owned()),
        ]
    );
    assert_eq!(
        r2.errors[1].path,
        vec![
            PathSegment::Field("f".to_owned()),
            PathSegment::Field("tags".to_owned()),
            PathSegment::Index(1),
        ]
    );
    assert_eq!(
        r2.data.as_ref().unwrap().to_json_string(),
        r#"{"f":{"__typename":"Payload","t":"Payload","a":6,"b":6,"twice":null,"tags":null,"items":[],"optItems":null}}"#
    );

    // 3. Non-iterable list on non-null `items` bubbles to nullable root `feed`.
    tx.send(Value::object([
        ("id", Value::Int(7)),
        ("items", Value::Int(99)),
    ]));
    let r3 = stream.next().await.unwrap();
    assert_eq!(r3.errors.len(), 1);
    assert!(r3.errors[0].message.contains("Expected Iterable"));
    assert_eq!(r3.data.as_ref().unwrap().to_json_string(), r#"{"f":null}"#);

    // 4. Null event on nullable root field.
    tx.send(Value::Null);
    let r4 = stream.next().await.unwrap();
    assert!(r4.is_ok());
    assert_eq!(json(&r4), r#"{"data":{"f":null}}"#);

    tx.close();
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn resolver_only_event_scope_and_inactive_dispatcher_are_skipped_for_compiled_plan() {
    struct ResolverOnlyScope(Arc<AtomicUsize>);
    impl EventScope for ResolverOnlyScope {
        fn event_context(&self, subscription_data: &RequestData) -> EventContext {
            self.0.fetch_add(1, Ordering::SeqCst);
            EventContext {
                data: subscription_data.clone(),
                dispatcher: None,
            }
        }
        fn resolver_only(&self) -> bool {
            true
        }
    }

    struct InactiveDispatcher(Arc<AtomicUsize>);
    impl BatchDispatcher for InactiveDispatcher {
        fn has_pending(&self) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            false
        }
        fn dispatch(&self) -> artemis_core::BoxFuture<'_, usize> {
            Box::pin(std::future::ready(0))
        }
        fn is_active(&self) -> bool {
            false
        }
    }

    let (tx, rx) = channel();
    let rx = Arc::new(Mutex::new(Some(rx)));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: Boolean } type Subscription { n: Int! }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let scope_calls = Arc::new(AtomicUsize::new(0));
    let pending_checks = Arc::new(AtomicUsize::new(0));
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { n }")
            .event_scope(Arc::new(ResolverOnlyScope(Arc::clone(&scope_calls))))
            .dispatcher(Arc::new(InactiveDispatcher(Arc::clone(&pending_checks)))),
    )
    .await
    .unwrap();
    tx.send(Value::Int(1));
    tx.send(Value::Int(2));
    tx.close();
    assert_eq!(json(&stream.next().await.unwrap()), r#"{"data":{"n":1}}"#);
    assert_eq!(json(&stream.next().await.unwrap()), r#"{"data":{"n":2}}"#);
    assert!(stream.next().await.is_none());
    // The executor (forced by `subscription_on_executor.rs`) calls every
    // event scope once per event; only the compiled plan skips it.
    assert_eq!(
        scope_calls.load(Ordering::SeqCst),
        if crate::FORCE_EXECUTOR { 2 } else { 0 },
        "resolver-only scope skipped when selection has no resolvers"
    );
    assert_eq!(
        pending_checks.load(Ordering::SeqCst),
        0,
        "inactive subscribe-time dispatcher not driven on source polls"
    );
}
