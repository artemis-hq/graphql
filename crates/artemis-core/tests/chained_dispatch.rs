//! End-to-end GraphQL execution tests for chained, re-entrant, and large-fanout
//! `DataLoader` dispatch through `artemis-core`'s `DispatchDriver`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, FieldError, SchemaBuilder, Value, execute,
};
use artemis_dataloader::{BatchLoader, DataLoader, Dispatchable, LoaderConfig, LoaderRegistry};
use tokio::sync::Notify;

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Dispatcher calling `LoaderRegistry::dispatch_all()`.
struct RegistryDispatcher(Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

/// One-shot dispatcher mirroring `artemis-server::RequestScope`: each `dispatch()`
/// call only dispatches loaders that are pending at the moment `dispatch()` starts,
/// forcing `DispatchDriver`'s `ChainedDispatch` to drive any chained/re-entrant waves.
struct OneShotDispatcher {
    loaders: Vec<Arc<dyn Dispatchable>>,
}

impl OneShotDispatcher {
    fn new(loaders: Vec<Arc<dyn Dispatchable>>) -> Self {
        Self { loaders }
    }
}

impl BatchDispatcher for OneShotDispatcher {
    fn has_pending(&self) -> bool {
        self.loaders.iter().any(|l| l.has_pending())
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        let mut futs = Vec::new();
        for l in &self.loaders {
            if l.has_pending() {
                futs.push(Some(l.dispatch_boxed()));
            }
        }
        Box::pin(OneShotJoin { futs, total: 0 })
    }
}

struct OneShotJoin<'a> {
    futs: Vec<Option<BoxFuture<'a, usize>>>,
    total: usize,
}

impl Future for OneShotJoin<'_> {
    type Output = usize;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut pending = false;
        for slot in &mut this.futs {
            if let Some(fut) = slot {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(n) => {
                        this.total += n;
                        *slot = None;
                    }
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(this.total)
        }
    }
}

#[derive(Clone, Default)]
struct RecordedBatches(Arc<Mutex<Vec<Vec<u64>>>>);

impl RecordedBatches {
    fn record(&self, keys: &[u64]) {
        self.0.lock().unwrap().push(keys.to_vec());
    }

    fn batches(&self) -> Vec<Vec<u64>> {
        self.0.lock().unwrap().clone()
    }
}

struct LeafLoaderC {
    recorded: RecordedBatches,
}

impl BatchLoader for LeafLoaderC {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, String>, String>> + Send {
        self.recorded.record(keys);
        let keys = keys.to_vec();
        async move {
            tokio::task::yield_now().await;
            Ok(keys.into_iter().map(|k| (k, format!("C-{k}"))).collect())
        }
    }
}

struct MidLoaderB {
    leaf: DataLoader<LeafLoaderC>,
    recorded: RecordedBatches,
}

impl BatchLoader for MidLoaderB {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, String>, String>> + Send {
        self.recorded.record(keys);
        let keys = keys.to_vec();
        let leaf = self.leaf.clone();
        async move {
            let map = leaf.load_many(keys.iter().map(|&k| k * 10)).await?;
            Ok(keys
                .into_iter()
                .map(|k| (k, format!("B({k})->{}", map[&(k * 10)])))
                .collect())
        }
    }
}

struct TopLoaderA {
    mid: DataLoader<MidLoaderB>,
    recorded: RecordedBatches,
}

impl BatchLoader for TopLoaderA {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, String>, String>> + Send {
        self.recorded.record(keys);
        let keys = keys.to_vec();
        let mid = self.mid.clone();
        async move {
            let map = mid.load_many(keys.iter().map(|&k| k + 100)).await?;
            Ok(keys
                .into_iter()
                .map(|k| (k, format!("A({k})->{}", map[&(k + 100)])))
                .collect())
        }
    }
}

#[tokio::test]
async fn graphql_execution_three_level_chained_loaders_registry_and_oneshot_dispatcher() {
    let run = async {
        for use_oneshot in [false, true] {
            let rec_a = RecordedBatches::default();
            let rec_b = RecordedBatches::default();
            let rec_c = RecordedBatches::default();

            let loader_c = DataLoader::new(LeafLoaderC {
                recorded: rec_c.clone(),
            });
            let loader_b = DataLoader::new(MidLoaderB {
                leaf: loader_c.clone(),
                recorded: rec_b.clone(),
            });
            let loader_a = DataLoader::new(TopLoaderA {
                mid: loader_b.clone(),
                recorded: rec_a.clone(),
            });

            let dispatcher: Arc<dyn BatchDispatcher> = if use_oneshot {
                Arc::new(OneShotDispatcher::new(vec![
                    Arc::new(loader_a.clone()),
                    Arc::new(loader_b.clone()),
                    Arc::new(loader_c.clone()),
                ]))
            } else {
                let registry = Arc::new(
                    LoaderRegistry::new()
                        .loader(loader_a.clone())
                        .loader(loader_b.clone())
                        .loader(loader_c.clone()),
                );
                Arc::new(RegistryDispatcher(registry))
            };

            let schema = SchemaBuilder::new()
                .add_sdl("type Query { items: [Item!]! } type Item { id: Int! resolved: String! }")
                .sync_resolver("Query", "items", |_| {
                    Ok(Value::List(
                        (1..=4_i64)
                            .map(|id| Value::object([("id", Value::Int(id))]))
                            .collect(),
                    ))
                })
                .async_resolver("Item", "resolved", move |ctx| {
                    let id = u64::try_from(
                        ctx.parent
                            .as_object()
                            .and_then(|o| o.get("id"))
                            .and_then(Value::as_i64)
                            .unwrap(),
                    )
                    .unwrap();
                    let loader = loader_a.clone();
                    async move {
                        let v = loader
                            .load(id)
                            .await
                            .map_err(FieldError::new)?
                            .unwrap_or_default();
                        Ok(Value::String(v))
                    }
                })
                .build()
                .unwrap();

            let resp = execute(
                &schema,
                ExecutionRequest::new("{ items { id resolved } }").dispatcher(dispatcher),
            )
            .await;

            assert!(resp.is_ok(), "{:?}", resp.errors);
            let data = resp.data.unwrap();
            let items = data
                .as_object()
                .unwrap()
                .get("items")
                .unwrap()
                .as_list()
                .unwrap();
            assert_eq!(items.len(), 4);
            assert_eq!(
                items[0].as_object().unwrap().get("resolved"),
                Some(&Value::from("A(1)->B(101)->C-1010"))
            );
            assert_eq!(
                items[3].as_object().unwrap().get("resolved"),
                Some(&Value::from("A(4)->B(104)->C-1040"))
            );

            // Each loader fired exactly ONE coalesced batch across all 4 sibling items.
            assert_eq!(rec_a.batches(), vec![vec![1, 2, 3, 4]]);
            assert_eq!(rec_b.batches(), vec![vec![101, 102, 103, 104]]);
            assert_eq!(rec_c.batches(), vec![vec![1010, 1020, 1030, 1040]]);
        }
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("3-level chained execution timed out");
}

#[tokio::test]
async fn graphql_execution_reentrant_loader_a() {
    struct ReentrantLoader {
        self_handle: Arc<Mutex<Option<DataLoader<Self>>>>,
        recorded: RecordedBatches,
    }

    impl BatchLoader for ReentrantLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            let handle = self.self_handle.lock().unwrap().clone().unwrap();
            async move {
                tokio::task::yield_now().await;
                let next: Vec<u64> = keys
                    .iter()
                    .copied()
                    .filter(|&k| k < 100)
                    .map(|k| k + 100)
                    .collect();
                let next_map = if next.is_empty() {
                    HashMap::new()
                } else {
                    handle.load_many(next).await?
                };
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let v = if k < 100 {
                            k + next_map[&(k + 100)]
                        } else {
                            k * 10
                        };
                        (k, v)
                    })
                    .collect())
            }
        }
    }

    let run = async {
        for use_oneshot in [false, true] {
            let self_handle = Arc::new(Mutex::new(None));
            let rec = RecordedBatches::default();
            let loader = DataLoader::new(ReentrantLoader {
                self_handle: Arc::clone(&self_handle),
                recorded: rec.clone(),
            });
            *self_handle.lock().unwrap() = Some(loader.clone());

            let dispatcher: Arc<dyn BatchDispatcher> = if use_oneshot {
                Arc::new(OneShotDispatcher::new(vec![Arc::new(loader.clone())]))
            } else {
                Arc::new(RegistryDispatcher(Arc::new(
                    LoaderRegistry::new().loader(loader.clone()),
                )))
            };

            let schema = SchemaBuilder::new()
                .add_sdl("type Query { values: [Int!]! }")
                .async_resolver("Query", "values", {
                    let loader = loader.clone();
                    move |_| {
                        let loader = loader.clone();
                        async move {
                            let vals = loader
                                .load_many_ordered([1, 2, 3])
                                .await
                                .map_err(FieldError::new)?;
                            Ok(Value::List(
                                vals.into_iter()
                                    .map(|v| Value::Int(i64::try_from(v.unwrap_or(0)).unwrap()))
                                    .collect(),
                            ))
                        }
                    }
                })
                .build()
                .unwrap();

            let resp = execute(
                &schema,
                ExecutionRequest::new("{ values }").dispatcher(dispatcher),
            )
            .await;

            assert!(resp.is_ok(), "{:?}", resp.errors);
            assert_eq!(
                resp.data.unwrap().to_json_string(),
                r#"{"values":[1011,1022,1033]}"#
            );
            assert_eq!(rec.batches(), vec![vec![1, 2, 3], vec![101, 102, 103]]);

            *self_handle.lock().unwrap() = None;
        }
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("reentrant GraphQL execution timed out");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn graphql_execution_recursive_1500_block_fanout_max_batch_size_200() {
    struct BlockDataLoader {
        recorded: RecordedBatches,
    }

    impl BatchLoader for BlockDataLoader {
        type Key = u64;
        type Value = Value;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Value>, String>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            async move {
                tokio::task::yield_now().await;
                Ok(keys
                    .into_iter()
                    .map(|id| {
                        // Blocks 1..=1500 point to grandchild (id + 1500) so the first 100
                        // trigger uncached grandchild loads while cached blocks resolve inline.
                        let child_id = if id <= 1500 { Some(id + 1500) } else { None };
                        (
                            id,
                            Value::object([
                                ("id", Value::Int(i64::try_from(id).unwrap())),
                                ("label", Value::String(format!("block-{id}"))),
                                (
                                    "childId",
                                    child_id.map_or(Value::Null, |c| {
                                        Value::Int(i64::try_from(c).unwrap())
                                    }),
                                ),
                            ]),
                        )
                    })
                    .collect())
            }
        }
    }

    let run = async {
        let recorded = RecordedBatches::default();
        let loader = DataLoader::with_config(
            BlockDataLoader {
                recorded: recorded.clone(),
            },
            LoaderConfig::new().max_batch_size(200),
        );
        let dispatcher: Arc<dyn BatchDispatcher> =
            Arc::new(OneShotDispatcher::new(vec![Arc::new(loader.clone())]));

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query { experience: Experience! }
                type Experience { blocks: [Block!]! }
                type Block { id: Int! label: String! childBlock: Block }
                ",
            )
            .sync_resolver("Query", "experience", |_| {
                Ok(Value::object(std::iter::empty::<(&str, Value)>()))
            })
            .async_resolver("Experience", "blocks", {
                let loader = loader.clone();
                move |_| {
                    let loader = loader.clone();
                    async move {
                        // Reverse / mixed 1,500 keys to verify exact input ordering preservation.
                        let ids: Vec<u64> = (1..=1500).rev().collect();
                        let blocks = loader
                            .load_many_ordered(ids)
                            .await
                            .map_err(FieldError::new)?;
                        Ok(Value::List(
                            blocks
                                .into_iter()
                                .map(|b| b.unwrap_or(Value::Null))
                                .collect(),
                        ))
                    }
                }
            })
            .async_resolver("Block", "childBlock", {
                let loader = loader.clone();
                move |ctx| {
                    let child_id = ctx
                        .parent
                        .as_object()
                        .and_then(|o| o.get("childId"))
                        .and_then(Value::as_i64);
                    let loader = loader.clone();
                    async move {
                        let Some(id) = child_id else {
                            return Ok(Value::Null);
                        };
                        Ok(loader
                            .load(u64::try_from(id).unwrap())
                            .await
                            .map_err(FieldError::new)?
                            .unwrap_or(Value::Null))
                    }
                }
            })
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new("{ experience { blocks { id label childBlock { id label } } } }")
                .dispatcher(dispatcher),
        )
        .await;

        assert!(resp.is_ok(), "{:?}", resp.errors);
        let data = resp.data.unwrap();
        let blocks = data
            .as_object()
            .unwrap()
            .get("experience")
            .unwrap()
            .as_object()
            .unwrap()
            .get("blocks")
            .unwrap()
            .as_list()
            .unwrap();
        assert_eq!(blocks.len(), 1500);
        // First element corresponds to key 1500 (reversed input) and has grandchild 3000.
        let first = blocks[0].as_object().unwrap();
        assert_eq!(first.get("id"), Some(&Value::Int(1500)));
        assert_eq!(
            first
                .get("childBlock")
                .unwrap()
                .as_object()
                .unwrap()
                .get("label"),
            Some(&Value::from("block-3000"))
        );
        // Last element corresponds to key 1 and has grandchild 1501.
        let last = blocks[1499].as_object().unwrap();
        assert_eq!(last.get("id"), Some(&Value::Int(1)));
        assert_eq!(
            last.get("childBlock")
                .unwrap()
                .as_object()
                .unwrap()
                .get("id"),
            Some(&Value::Int(1501))
        );

        // Wave 1: 1,500 blocks split into 8 chunks <= 200 (7 x 200 + 1 x 100).
        // Wave 2: 1,500 grandchild blocks (1501..=3000) split into 8 chunks <= 200.
        let batches = recorded.batches();
        assert_eq!(batches.len(), 16);
        let mut sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        assert!(sizes.iter().all(|&s| s <= 200));
        sizes.sort_unstable_by(|a, b| b.cmp(a));
        assert_eq!(
            sizes,
            vec![
                200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 100, 100
            ]
        );
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("1500-block recursive fanout timed out");
}

#[tokio::test]
async fn dispatch_driver_empty_chained_wave_does_not_spin() {
    struct StallingChainedDispatcher {
        wave_calls: AtomicUsize,
        primary_pending: AtomicBool,
        chained_pending: AtomicBool,
        chained_done: AtomicBool,
        chained_notify: Notify,
    }

    impl BatchDispatcher for StallingChainedDispatcher {
        fn has_pending(&self) -> bool {
            self.primary_pending.load(Ordering::SeqCst)
                || self.chained_pending.load(Ordering::SeqCst)
        }

        fn dispatch(&self) -> BoxFuture<'_, usize> {
            Box::pin(async move {
                let call = self.wave_calls.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    // Primary wave finishes only after chained dependency is resolved.
                    self.primary_pending.store(false, Ordering::SeqCst);
                    self.chained_pending.store(true, Ordering::SeqCst);
                    if !self.chained_done.load(Ordering::SeqCst) {
                        self.chained_notify.notified().await;
                    }
                    1
                } else if call == 1 {
                    // First chained attempt stalls with 0 keys while `has_pending()` remains true.
                    0
                } else {
                    self.chained_pending.store(false, Ordering::SeqCst);
                    self.chained_done.store(true, Ordering::SeqCst);
                    self.chained_notify.notify_waiters();
                    1
                }
            })
        }
    }

    let run = async {
        let dispatcher = Arc::new(StallingChainedDispatcher {
            wave_calls: AtomicUsize::new(0),
            primary_pending: AtomicBool::new(false),
            chained_pending: AtomicBool::new(false),
            chained_done: AtomicBool::new(false),
            chained_notify: Notify::new(),
        });

        let disp_clone = Arc::clone(&dispatcher);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .async_resolver("Query", "ok", move |_| {
                let disp = Arc::clone(&disp_clone);
                async move {
                    let notified = disp.chained_notify.notified();
                    disp.primary_pending.store(true, Ordering::SeqCst);
                    if !disp.chained_done.load(Ordering::SeqCst) {
                        notified.await;
                    }
                    Ok(Value::from("done"))
                }
            })
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new("{ ok }").dispatcher(Arc::clone(&dispatcher) as Arc<_>),
        )
        .await;
        assert!(resp.is_ok(), "{:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([("ok", Value::from("done"))]))
        );
        assert_eq!(dispatcher.wave_calls.load(Ordering::SeqCst), 3);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("empty chained wave test timed out");
}

/// Regression: the incremental publisher's I-6 resume path (a stream with
/// always-ready items) dispatches waves itself rather than through
/// `DispatchDriver`. With a one-shot dispatcher (mirroring
/// `artemis-server::RequestScope`), a deferred load whose `load_batch` chains
/// into another loader must still have its downstream waves driven instead of
/// hanging forever on the first wave.
#[tokio::test]
async fn incremental_resume_path_drives_chained_waves() {
    let run = async {
        let recorded_b = RecordedBatches::default();
        let recorded_c = RecordedBatches::default();
        let loader_c = DataLoader::new(LeafLoaderC {
            recorded: recorded_c.clone(),
        });
        let loader_b = DataLoader::new(MidLoaderB {
            leaf: loader_c.clone(),
            recorded: recorded_b.clone(),
        });
        let dispatcher = Arc::new(OneShotDispatcher::new(vec![
            Arc::new(loader_b.clone()) as Arc<dyn Dispatchable>,
            Arc::new(loader_c.clone()) as Arc<dyn Dispatchable>,
        ]));

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { user: User numbers: [Int] } type User { id: Int! bio: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "user", |_| {
                Ok(Value::object([("id", Value::Int(1))]))
            })
            .async_resolver("User", "bio", move |_| {
                let loader_b = loader_b.clone();
                async move {
                    let bio = loader_b.load(1).await.map_err(FieldError::new)?;
                    Ok(Value::String(bio.unwrap_or_default()))
                }
            })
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
        .dispatcher(dispatcher as Arc<dyn BatchDispatcher>);
        let mut stream = artemis_core::execute_incremental(&schema, request)
            .await
            .unwrap();
        let mut delivered = false;
        for _ in 0..100 {
            let payload = stream.next().await.unwrap().to_json_string();
            if payload.contains("B(1)->C-10") {
                delivered = true;
                break;
            }
        }
        assert!(delivered, "chained deferred load never delivered");
        assert_eq!(recorded_b.batches(), vec![vec![1]]);
        assert_eq!(recorded_c.batches(), vec![vec![10]]);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("incremental resume path deadlocked on a chained wave");
}
