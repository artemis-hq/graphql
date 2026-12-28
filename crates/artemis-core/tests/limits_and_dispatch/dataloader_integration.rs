//! End-to-end integration tests wiring `artemis-core`'s `BatchDispatcher` hook
//! to `artemis-dataloader::LoaderRegistry` + `DataLoader`, plus built-in
//! instrumentation tests (depth, complexity, field timing).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ExecutionRequest, FieldError, FieldTimingInstrumentation, MaxComplexityInstrumentation,
    MaxDepthInstrumentation, SchemaBuilder, Value, execute,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};

use crate::common::RegistryDispatcher;

struct ProfileBatchLoader {
    batch_calls: Arc<AtomicUsize>,
    total_keys: Arc<AtomicUsize>,
}

impl BatchLoader for ProfileBatchLoader {
    type Key = i64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl std::future::Future<Output = Result<HashMap<i64, Self::Value>, Self::Error>> + Send
    {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        self.total_keys.fetch_add(keys.len(), Ordering::SeqCst);
        std::future::ready(Ok(keys
            .iter()
            .map(|&id| (id, format!("Bio for user {id}")))
            .collect()))
    }
}

struct OrgBatchLoader {
    batch_calls: Arc<AtomicUsize>,
}

impl BatchLoader for OrgBatchLoader {
    type Key = i64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl std::future::Future<Output = Result<HashMap<i64, Self::Value>, Self::Error>> + Send
    {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(keys
            .iter()
            .map(|&id| (id, format!("Org #{id}")))
            .collect()))
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn executor_batches_nested_dataloader_waves_across_list_fanout() {
    let profile_batches = Arc::new(AtomicUsize::new(0));
    let profile_keys = Arc::new(AtomicUsize::new(0));
    let org_batches = Arc::new(AtomicUsize::new(0));

    let profile_loader = DataLoader::new(ProfileBatchLoader {
        batch_calls: Arc::clone(&profile_batches),
        total_keys: Arc::clone(&profile_keys),
    });
    let org_loader = DataLoader::new(OrgBatchLoader {
        batch_calls: Arc::clone(&org_batches),
    });

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(profile_loader)
            .loader(org_loader),
    );

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                users: [User!]!
            }
            type User {
                id: Int!
                orgId: Int!
                profile: Profile!
            }
            type Profile {
                bio: String!
                orgName: String!
            }
            ",
        )
        .sync_resolver("Query", "users", |_| {
            // 50 users sharing 5 organizations (tests deduplication + batching across 2 waves)
            let users = (1..=50_i64)
                .map(|id| {
                    Value::object([("id", Value::Int(id)), ("orgId", Value::Int((id % 5) + 1))])
                })
                .collect();
            Ok(Value::List(users))
        })
        .async_resolver("User", "profile", |ctx| {
            let user_id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap();
            let org_id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("orgId"))
                .and_then(Value::as_i64)
                .unwrap();
            let reg = ctx
                .data_arc::<LoaderRegistry>()
                .expect("LoaderRegistry in RequestData");
            async move {
                let loader = reg.get::<ProfileBatchLoader>().unwrap();
                let bio = loader
                    .load(user_id)
                    .await
                    .map_err(FieldError::new)?
                    .unwrap_or_default();
                Ok(Value::object([
                    ("bio", Value::String(bio)),
                    ("orgId", Value::Int(org_id)),
                ]))
            }
        })
        .async_resolver("Profile", "orgName", |ctx| {
            let org_id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("orgId"))
                .and_then(Value::as_i64)
                .unwrap();
            let reg = ctx
                .data_arc::<LoaderRegistry>()
                .expect("LoaderRegistry in RequestData");
            async move {
                let loader = reg.get::<OrgBatchLoader>().unwrap();
                let name = loader
                    .load(org_id)
                    .await
                    .map_err(FieldError::new)?
                    .unwrap_or_default();
                Ok(Value::String(name))
            }
        })
        .build()
        .expect("valid schema");

    let dispatcher = Arc::new(RegistryDispatcher(Arc::clone(&registry)));

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ users { id profile { bio orgName } } }")
            .data_arc(Arc::clone(&registry))
            .dispatcher(dispatcher),
    )
    .await;

    assert!(resp.is_ok(), "unexpected errors: {:?}", resp.errors);

    // Wave 1: all 50 user profiles fetched in ONE batch!
    assert_eq!(profile_batches.load(Ordering::SeqCst), 1);
    assert_eq!(profile_keys.load(Ordering::SeqCst), 50);

    // Wave 2: all 50 profiles' org lookups deduplicated and fetched in ONE batch!
    assert_eq!(org_batches.load(Ordering::SeqCst), 1);

    let data = resp.data.unwrap();
    let users = data
        .as_object()
        .unwrap()
        .get("users")
        .unwrap()
        .as_list()
        .unwrap();
    assert_eq!(users.len(), 50);
    let first_profile = users[0]
        .as_object()
        .unwrap()
        .get("profile")
        .unwrap()
        .as_object()
        .unwrap();
    assert_eq!(
        first_profile.get("bio"),
        Some(&Value::from("Bio for user 1"))
    );
    assert_eq!(first_profile.get("orgName"), Some(&Value::from("Org #2")));
}

#[tokio::test]
async fn instrumentation_enforces_depth_and_complexity_and_records_timings() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                user: User
                users(first: Int): [User!]!
            }
            type User {
                id: ID!
                friend: User
            }
            ",
        )
        .sync_resolver("Query", "user", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("friend", Value::object([("id", Value::from("2"))])),
            ]))
        })
        .build()
        .unwrap();

    // Depth 3 exceeds max_depth 2
    let deep_resp = execute(
        &schema,
        ExecutionRequest::new("{ user { friend { id } } }")
            .instrumentation(Arc::new(MaxDepthInstrumentation::new(2))),
    )
    .await;
    assert!(deep_resp.data.is_none());
    assert!(
        deep_resp.errors[0]
            .message
            .contains("Query depth 3 exceeds maximum allowed depth of 2")
    );

    // Complexity with list limit arg: 1 (users) + 10 * (1 (id) + 1 (friend) + 1 (id)) = 31 > 20
    let complex_resp = execute(
        &schema,
        ExecutionRequest::new("{ users(first: 10) { id friend { id } } }")
            .instrumentation(Arc::new(MaxComplexityInstrumentation::new(20))),
    )
    .await;
    assert!(complex_resp.data.is_none());
    assert!(complex_resp.errors[0].message.contains("Query complexity"));

    // Field timing instrumentation attaches tracing extension and records every resolved field
    let timing = Arc::new(FieldTimingInstrumentation::new(true));
    let timed_resp = execute(
        &schema,
        ExecutionRequest::new("{ user { id friend { id } } }")
            .instrumentation(Arc::clone(&timing) as Arc<dyn artemis_core::Instrumentation>),
    )
    .await;
    assert!(timed_resp.is_ok());
    assert_eq!(timing.timings().len(), 4); // user, id, friend, id
    assert!(timed_resp.extensions.contains_key("tracing"));
}

/// Loads issued by deferred fragments and streamed items dispatch (the
/// publisher drives the request's dispatcher), and loads of sibling deferred
/// fragments that run together batch into one wave.
#[tokio::test]
async fn incremental_delivery_dispatches_and_batches_deferred_loads() {
    let profile_batches = Arc::new(AtomicUsize::new(0));
    let profile_keys = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(ProfileBatchLoader {
            batch_calls: Arc::clone(&profile_batches),
            total_keys: Arc::clone(&profile_keys),
        })),
    );
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { users: [User!]! } type User { id: Int! bio: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "users", |_| {
            Ok(Value::List(
                (1..=4_i64)
                    .map(|id| Value::object([("id", Value::Int(id))]))
                    .collect(),
            ))
        })
        .async_resolver("User", "bio", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap();
            let reg = ctx.data_arc::<LoaderRegistry>().unwrap();
            async move {
                let loader = reg.get::<ProfileBatchLoader>().unwrap();
                let bio = loader.load(id).await.map_err(FieldError::new)?;
                Ok(Value::String(bio.unwrap_or_default()))
            }
        })
        .build()
        .unwrap();
    let request = ExecutionRequest::new(
        "{ users { id ... @defer { bio } } more: users @stream(initialCount: 2) { bio } }",
    )
    .data_arc(Arc::clone(&registry))
    .dispatcher(Arc::new(RegistryDispatcher(Arc::clone(&registry))));
    let mut stream = artemis_core::execute_incremental(&schema, request)
        .await
        .unwrap();
    let mut payloads = Vec::new();
    while let Some(payload) = stream.next().await {
        payloads.push(payload.to_json_string());
    }
    assert_eq!(
        payloads[0],
        r#"{"data":{"users":[{"id":1},{"id":2},{"id":3},{"id":4}],"more":[{"bio":"Bio for user 1"},{"bio":"Bio for user 2"}]},"pending":[{"id":"0","path":["users",0]},{"id":"1","path":["users",1]},{"id":"2","path":["users",2]},{"id":"3","path":["users",3]},{"id":"4","path":["more"]}],"hasNext":true}"#
    );
    // Fragments whose keys are cached complete at once; the rest wait for
    // one wave shared by the remaining fragments and the stream batch.
    assert_eq!(
        payloads[1..],
        [
            r#"{"incremental":[{"id":"0","data":{"bio":"Bio for user 1"}},{"id":"1","data":{"bio":"Bio for user 2"}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"2","data":{"bio":"Bio for user 3"}},{"id":"3","data":{"bio":"Bio for user 4"}},{"id":"4","items":[{"bio":"Bio for user 3"},{"bio":"Bio for user 4"}]}],"completed":[{"id":"2"},{"id":"3"},{"id":"4"}],"hasNext":false}"#,
        ]
    );
    // One wave for the initial result (users 1, 2), one for every deferred
    // fragment and the stream batch together (cached keys are not reloaded).
    assert_eq!(profile_batches.load(Ordering::SeqCst), 2);
    assert_eq!(profile_keys.load(Ordering::SeqCst), 4);
}

/// I-6 (`spec/IncrementalDispatch.tla`, `DeferredLoadsResolve`): a deferred
/// fragment waiting on a load must not be starved by a stream whose items
/// are always ready. The publisher only dispatched when every running unit
/// was waiting; an async list that never waits kept it busy, so the
/// fragment's keys stayed queued for as long as the list produced items.
#[tokio::test]
async fn a_ready_stream_does_not_starve_a_deferred_load() {
    let registry = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(ProfileBatchLoader {
            batch_calls: Arc::new(AtomicUsize::new(0)),
            total_keys: Arc::new(AtomicUsize::new(0)),
        })),
    );
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { user: User numbers: [Int] } type User { id: Int! bio: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "user", |_| {
            Ok(Value::object([("id", Value::Int(1))]))
        })
        .async_resolver("User", "bio", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>().unwrap();
            async move {
                let loader = reg.get::<ProfileBatchLoader>().unwrap();
                let bio = loader.load(1).await.map_err(FieldError::new)?;
                Ok(Value::String(bio.unwrap_or_default()))
            }
        })
        // An endless async list whose items are always ready.
        .sync_list_stream("Query", "numbers", |_| {
            Ok(artemis_core::incremental::item_stream(
                artemis_core::subscription::iter((0..).map(|i| Ok(Value::Int(i)))),
            ))
        })
        .build()
        .unwrap();
    let request = ExecutionRequest::new(
        "{ user { id ... @defer { bio } } numbers @stream(initialCount: 0) }",
    )
    .data_arc(Arc::clone(&registry))
    .dispatcher(Arc::new(RegistryDispatcher(Arc::clone(&registry))));
    let mut stream = artemis_core::execute_incremental(&schema, request)
        .await
        .unwrap();
    let mut delivered_at = None;
    for n in 0..100 {
        let payload = stream.next().await.unwrap().to_json_string();
        if payload.contains("Bio for user 1") {
            delivered_at = Some(n);
            break;
        }
    }
    // The initial payload, then at most one stream payload before the wave.
    assert!(
        delivered_at.is_some_and(|n| n <= 2),
        "deferred load delivered at payload {delivered_at:?}"
    );
}
