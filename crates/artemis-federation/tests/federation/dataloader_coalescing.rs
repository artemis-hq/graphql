//! Coalescing tests for `artemis-federation`'s `EntitiesResolver::resolve_many_batches`
//! driven by `artemis-core`'s `BatchDispatcher` + `DispatchDriver`.

use crate::common;

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use artemis_core::{BatchDispatcher, BoxFuture, ExecutionRequest, Value, execute};
use artemis_federation::{
    EntityBatchResult, EntityContext, EntityResolver, Representation, SubgraphBuilder,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Minimal shared batch queue implementing `BatchDispatcher` so we can verify
/// `EntitiesResolver::resolve_many_batches` polls every distinct `__typename`
/// batch before `DispatchDriver` fires Wave 1.
#[derive(Default)]
struct SharedBatchQueue {
    inner: Mutex<QueueState>,
}

#[derive(Default)]
struct QueueState {
    pending: BTreeSet<String>,
    resolved: HashMap<String, String>,
    waiters: Vec<Waker>,
    dispatched_waves: Vec<Vec<String>>,
}

impl SharedBatchQueue {
    fn load_many(self: &Arc<Self>, keys: Vec<String>) -> SharedLoadFuture {
        let mut state = self.inner.lock().unwrap();
        for k in &keys {
            if !state.resolved.contains_key(k) {
                state.pending.insert(k.clone());
            }
        }
        drop(state);
        SharedLoadFuture {
            queue: Arc::clone(self),
            keys,
        }
    }

    fn waves(&self) -> Vec<Vec<String>> {
        self.inner.lock().unwrap().dispatched_waves.clone()
    }
}

struct SharedLoadFuture {
    queue: Arc<SharedBatchQueue>,
    keys: Vec<String>,
}

impl Future for SharedLoadFuture {
    type Output = HashMap<String, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.queue.inner.lock().unwrap();
        if self.keys.iter().all(|k| state.resolved.contains_key(k)) {
            let out = self
                .keys
                .iter()
                .filter_map(|k| state.resolved.get(k).map(|v| (k.clone(), v.clone())))
                .collect();
            return Poll::Ready(out);
        }
        state.waiters.push(cx.waker().clone());
        Poll::Pending
    }
}

impl BatchDispatcher for SharedBatchQueue {
    fn has_pending(&self) -> bool {
        !self.inner.lock().unwrap().pending.is_empty()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        // Drain pending keys synchronously at wave start so `has_pending()` clears immediately.
        let keys: Vec<String> = {
            let mut state = self.inner.lock().unwrap();
            if state.pending.is_empty() {
                return Box::pin(std::future::ready(0));
            }
            let keys: Vec<String> = state.pending.iter().cloned().collect();
            state.pending.clear();
            keys
        };
        Box::pin(async move {
            tokio::task::yield_now().await;
            let count = keys.len();
            let waiters = {
                let mut state = self.inner.lock().unwrap();
                for k in &keys {
                    state.resolved.insert(k.clone(), format!("resolved-{k}"));
                }
                state.dispatched_waves.push(keys);
                std::mem::take(&mut state.waiters)
            };
            for w in waiters {
                w.wake();
            }
            count
        })
    }
}

struct SharedQueueEntityResolver {
    queue: Arc<SharedBatchQueue>,
}

impl EntityResolver for SharedQueueEntityResolver {
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let type_name = ctx.type_name.to_owned();
        let ids: Vec<String> = representations
            .iter()
            .map(|r| r.get("id").and_then(Value::as_str).unwrap().to_owned())
            .collect();
        let queue = Arc::clone(&self.queue);
        Box::pin(async move {
            let loaded = queue.load_many(ids.clone()).await;
            Ok(ids
                .into_iter()
                .map(|id| {
                    let label = loaded
                        .get(&id)
                        .cloned()
                        .unwrap_or_else(|| "missing".to_owned());
                    Ok(Value::object([
                        ("__typename", Value::String(type_name.clone())),
                        ("id", Value::String(id)),
                        ("label", Value::String(label)),
                    ])
                    .into())
                })
                .collect())
        })
    }
}

#[tokio::test]
async fn entities_multi_type_batches_coalesce_into_single_dispatch_wave() {
    let run = async {
        let queue = Arc::new(SharedBatchQueue::default());
        let sdl = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type TypeA @key(fields: "id") { id: ID! label: String! }
            type TypeB @key(fields: "id") { id: ID! label: String! }
            type TypeC @key(fields: "id") { id: ID! label: String! }
        "#;

        let subgraph = SubgraphBuilder::new()
            .add_sdl(sdl)
            .entity_resolver_impl(
                "TypeA",
                SharedQueueEntityResolver {
                    queue: Arc::clone(&queue),
                },
            )
            .entity_resolver_impl(
                "TypeB",
                SharedQueueEntityResolver {
                    queue: Arc::clone(&queue),
                },
            )
            .entity_resolver_impl(
                "TypeC",
                SharedQueueEntityResolver {
                    queue: Arc::clone(&queue),
                },
            )
            .build()
            .unwrap();

        let vars = common::v(&common::reps(
            r#"[
                { __typename: "TypeB", id: "1" },
                { __typename: "TypeA", id: "2" },
                { __typename: "TypeB", id: "3" },
                { __typename: "TypeC", id: "4" },
                { __typename: "TypeA", id: "1" },
                { __typename: "TypeB", id: "2" }
            ]"#,
        ));
        let Value::Object(vars_map) = vars else {
            unreachable!()
        };

        let query = r"
            query($representations: [_Any!]!) {
                _entities(representations: $representations) {
                    __typename
                    ... on TypeA { id label }
                    ... on TypeB { id label }
                    ... on TypeC { id label }
                }
            }
        ";

        let resp = execute(
            subgraph.schema(),
            ExecutionRequest::new(query)
                .variables(vars_map)
                .dispatcher(Arc::clone(&queue) as Arc<dyn BatchDispatcher>),
        )
        .await;

        assert!(resp.is_ok(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.unwrap().to_json_string(),
            concat!(
                r#"{"_entities":["#,
                r#"{"__typename":"TypeB","id":"1","label":"resolved-1"},"#,
                r#"{"__typename":"TypeA","id":"2","label":"resolved-2"},"#,
                r#"{"__typename":"TypeB","id":"3","label":"resolved-3"},"#,
                r#"{"__typename":"TypeC","id":"4","label":"resolved-4"},"#,
                r#"{"__typename":"TypeA","id":"1","label":"resolved-1"},"#,
                r#"{"__typename":"TypeB","id":"2","label":"resolved-2"}"#,
                r#"]}"#,
            )
        );

        // `resolve_many_batches` polled TypeB, TypeA, and TypeC before `DispatchDriver`
        // triggered Wave 1, so every key coalesced into ONE dispatch wave.
        assert_eq!(
            queue.waves(),
            vec![vec![
                "1".to_owned(),
                "2".to_owned(),
                "3".to_owned(),
                "4".to_owned()
            ]]
        );
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("federation multi-type coalescing timed out");
}
