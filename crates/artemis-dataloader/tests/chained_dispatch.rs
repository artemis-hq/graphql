//! Chained, re-entrant, and large-fanout dispatch tests for `artemis-dataloader`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderRegistry};
use futures_util_join::join_all_futures;
use tokio::sync::Notify;

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

mod futures_util_join {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    pub(super) fn join_all_futures<F: Future>(futs: Vec<F>) -> JoinVec<F> {
        JoinVec {
            slots: futs
                .into_iter()
                .map(|f| Slot::Pending(Box::pin(f)))
                .collect(),
        }
    }

    enum Slot<F: Future> {
        Pending(Pin<Box<F>>),
        Ready(F::Output),
        Taken,
    }

    pub(super) struct JoinVec<F: Future> {
        slots: Vec<Slot<F>>,
    }

    impl<F: Future> Unpin for JoinVec<F> {}

    impl<F: Future> Future for JoinVec<F> {
        type Output = Vec<F::Output>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut any_pending = false;
            for slot in &mut self.slots {
                if let Slot::Pending(fut) = slot {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(out) => *slot = Slot::Ready(out),
                        Poll::Pending => any_pending = true,
                    }
                }
            }
            if any_pending {
                Poll::Pending
            } else {
                let out = self
                    .slots
                    .iter_mut()
                    .map(|slot| match std::mem::replace(slot, Slot::Taken) {
                        Slot::Ready(v) => v,
                        Slot::Pending(_) | Slot::Taken => unreachable!("all slots ready"),
                    })
                    .collect();
                Poll::Ready(out)
            }
        }
    }
}

#[derive(Clone, Default)]
struct RecordedBatches {
    batches: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl RecordedBatches {
    fn record(&self, keys: &[u64]) {
        self.batches.lock().unwrap().push(keys.to_vec());
    }

    fn take(&self) -> Vec<Vec<u64>> {
        self.batches.lock().unwrap().clone()
    }
}

struct LoaderB {
    async_yield: bool,
    recorded: RecordedBatches,
}

impl BatchLoader for LoaderB {
    type Key = u64;
    type Value = String;
    type Error = &'static str;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
        self.recorded.record(keys);
        let keys = keys.to_vec();
        let async_yield = self.async_yield;
        async move {
            if async_yield {
                tokio::task::yield_now().await;
            }
            Ok(keys.into_iter().map(|k| (k, format!("B-{k}"))).collect())
        }
    }
}

struct LoaderA {
    loader_b: DataLoader<LoaderB>,
    use_load_many: bool,
    recorded: RecordedBatches,
}

impl BatchLoader for LoaderA {
    type Key = u64;
    type Value = String;
    type Error = &'static str;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
        self.recorded.record(keys);
        let keys = keys.to_vec();
        let loader_b = self.loader_b.clone();
        let use_load_many = self.use_load_many;
        async move {
            if use_load_many {
                let b_keys: Vec<u64> = keys.iter().map(|&k| k * 10).collect();
                let b_map = loader_b.load_many(b_keys).await?;
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let b_val = b_map.get(&(k * 10)).cloned().unwrap_or_default();
                        (k, format!("A({k})->{b_val}"))
                    })
                    .collect())
            } else {
                // Enqueue all `.load()` calls concurrently so LoaderB receives a single coalesced wave.
                let futs: Vec<_> = keys.iter().map(|&k| loader_b.load(k * 10)).collect();
                let results = join_all_futures(futs).await;
                let mut out = HashMap::with_capacity(keys.len());
                for (k, res) in keys.into_iter().zip(results) {
                    let b_val = res?.unwrap_or_default();
                    out.insert(k, format!("A({k})->{b_val}"));
                }
                Ok(out)
            }
        }
    }
}

#[tokio::test]
async fn loader_a_to_loader_b_single_load_and_load_many_coalesced() {
    let run = async {
        for async_yield in [false, true] {
            for use_load_many in [false, true] {
                for use_until_empty in [false, true] {
                    let rec_a = RecordedBatches::default();
                    let rec_b = RecordedBatches::default();
                    let loader_b = DataLoader::new(LoaderB {
                        async_yield,
                        recorded: rec_b.clone(),
                    });
                    let loader_a = DataLoader::new(LoaderA {
                        loader_b: loader_b.clone(),
                        use_load_many,
                        recorded: rec_a.clone(),
                    });

                    let registry = LoaderRegistry::new().loader(loader_a).loader(loader_b);
                    let a = registry.get::<LoaderA>().unwrap();
                    let f1 = a.load(1);
                    let f2 = a.load(2);
                    let f3 = a.load(3);

                    let dispatched = if use_until_empty {
                        registry.dispatch_until_empty().await
                    } else {
                        registry.dispatch_all().await
                    };
                    assert_eq!(dispatched, 6);
                    assert!(!registry.has_pending());
                    assert_eq!(f1.await.unwrap().as_deref(), Some("A(1)->B-10"));
                    assert_eq!(f2.await.unwrap().as_deref(), Some("A(2)->B-20"));
                    assert_eq!(f3.await.unwrap().as_deref(), Some("A(3)->B-30"));

                    assert_eq!(rec_a.take(), vec![vec![1, 2, 3]]);
                    let mut b_batches = rec_b.take();
                    assert_eq!(
                        b_batches.len(),
                        1,
                        "LoaderB must coalesce into 1 batch (async_yield={async_yield}, use_load_many={use_load_many})"
                    );
                    b_batches[0].sort_unstable();
                    assert_eq!(b_batches[0], vec![10, 20, 30]);
                }
            }
        }
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("chained LoaderA -> LoaderB dispatch timed out");
}

#[tokio::test]
async fn concurrent_wave_one_loaders_coalesce_into_single_downstream_batch() {
    struct SiblingLoader {
        target: DataLoader<LoaderB>,
        offset: u64,
    }

    impl BatchLoader for SiblingLoader {
        type Key = u64;
        type Value = String;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            let keys = keys.to_vec();
            let target = self.target.clone();
            let offset = self.offset;
            async move {
                let b_keys: Vec<u64> = keys.iter().map(|&k| k + offset).collect();
                let b_map = target.load_many(b_keys).await?;
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let b = b_map.get(&(k + offset)).cloned().unwrap_or_default();
                        (k, format!("{offset}:{b}"))
                    })
                    .collect())
            }
        }
    }

    let run = async {
        let rec_b = RecordedBatches::default();
        let loader_b = DataLoader::new(LoaderB {
            async_yield: true,
            recorded: rec_b.clone(),
        });
        let s1 = DataLoader::new(SiblingLoader {
            target: loader_b.clone(),
            offset: 100,
        });
        let s2 = DataLoader::new(SiblingLoader {
            target: loader_b.clone(),
            offset: 200,
        });

        let registry = LoaderRegistry::new()
            .loader_named("s1", s1)
            .loader_named("s2", s2)
            .loader(loader_b);

        let f1 = registry
            .get_named::<SiblingLoader>("s1")
            .unwrap()
            .load_many([1, 2]);
        let f2 = registry
            .get_named::<SiblingLoader>("s2")
            .unwrap()
            .load_many([1, 2]);

        assert_eq!(registry.dispatch_all().await, 8);
        let r1 = f1.await.unwrap();
        let r2 = f2.await.unwrap();
        assert_eq!(r1.get(&1).map(String::as_str), Some("100:B-101"));
        assert_eq!(r2.get(&2).map(String::as_str), Some("200:B-202"));

        let mut batches = rec_b.take();
        assert_eq!(
            batches.len(),
            1,
            "downstream LoaderB must coalesce keys from all Wave 1 loaders"
        );
        batches[0].sort_unstable();
        assert_eq!(batches[0], vec![101, 102, 201, 202]);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("sibling coalesced chain timed out");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn three_level_chain_a_to_b_to_c_and_sequential_chain() {
    struct LeafC {
        async_yield: bool,
        recorded: RecordedBatches,
    }
    impl BatchLoader for LeafC {
        type Key = u64;
        type Value = String;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            let async_yield = self.async_yield;
            async move {
                if async_yield {
                    tokio::task::yield_now().await;
                }
                Ok(keys.into_iter().map(|k| (k, format!("C-{k}"))).collect())
            }
        }
    }

    struct MidB {
        leaf_c: DataLoader<LeafC>,
        recorded: RecordedBatches,
    }
    impl BatchLoader for MidB {
        type Key = u64;
        type Value = String;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            let leaf_c = self.leaf_c.clone();
            async move {
                let c_map = leaf_c.load_many(keys.iter().map(|&k| k + 1000)).await?;
                Ok(keys
                    .into_iter()
                    .map(|k| (k, format!("B({k})->{}", c_map[&(k + 1000)])))
                    .collect())
            }
        }
    }

    struct TopA {
        mid_b: DataLoader<MidB>,
        leaf_c: DataLoader<LeafC>,
        sequential_extra_c: bool,
        recorded: RecordedBatches,
    }
    impl BatchLoader for TopA {
        type Key = u64;
        type Value = String;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            let mid_b = self.mid_b.clone();
            let leaf_c = self.leaf_c.clone();
            let seq = self.sequential_extra_c;
            async move {
                let b_map = mid_b.load_many(keys.iter().map(|&k| k * 10)).await?;
                if seq {
                    let extra = leaf_c.load_many(keys.iter().map(|&k| k + 5000)).await?;
                    Ok(keys
                        .into_iter()
                        .map(|k| {
                            (
                                k,
                                format!("A({k})->{}+{}", b_map[&(k * 10)], extra[&(k + 5000)]),
                            )
                        })
                        .collect())
                } else {
                    Ok(keys
                        .into_iter()
                        .map(|k| (k, format!("A({k})->{}", b_map[&(k * 10)])))
                        .collect())
                }
            }
        }
    }

    let run = async {
        for async_yield in [false, true] {
            for sequential_extra_c in [false, true] {
                let rec_a = RecordedBatches::default();
                let rec_b = RecordedBatches::default();
                let rec_c = RecordedBatches::default();

                let c = DataLoader::new(LeafC {
                    async_yield,
                    recorded: rec_c.clone(),
                });
                let b = DataLoader::new(MidB {
                    leaf_c: c.clone(),
                    recorded: rec_b.clone(),
                });
                let a = DataLoader::new(TopA {
                    mid_b: b.clone(),
                    leaf_c: c.clone(),
                    sequential_extra_c,
                    recorded: rec_a.clone(),
                });
                let registry = LoaderRegistry::new().loader(a).loader(b).loader(c);

                let out = registry.get::<TopA>().unwrap().load_many_ordered([1, 2, 3]);
                let expected_dispatched = if sequential_extra_c { 12 } else { 9 };
                assert_eq!(registry.dispatch_all().await, expected_dispatched);
                let vals = out.await.unwrap();
                if sequential_extra_c {
                    assert_eq!(
                        vals,
                        vec![
                            Some("A(1)->B(10)->C-1010+C-5001".to_owned()),
                            Some("A(2)->B(20)->C-1020+C-5002".to_owned()),
                            Some("A(3)->B(30)->C-1030+C-5003".to_owned()),
                        ]
                    );
                    assert_eq!(rec_c.take().len(), 2);
                } else {
                    assert_eq!(
                        vals,
                        vec![
                            Some("A(1)->B(10)->C-1010".to_owned()),
                            Some("A(2)->B(20)->C-1020".to_owned()),
                            Some("A(3)->B(30)->C-1030".to_owned()),
                        ]
                    );
                    assert_eq!(rec_c.take().len(), 1);
                }
                assert_eq!(rec_a.take().len(), 1);
                assert_eq!(rec_b.take().len(), 1);
            }
        }
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("3-level chain timed out");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn reentrant_self_load_standalone_and_registry() {
    struct ReentrantLoader {
        self_handle: Arc<Mutex<Option<DataLoader<Self>>>>,
        async_yield: bool,
        recorded: RecordedBatches,
    }

    impl BatchLoader for ReentrantLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            self.recorded.record(keys);
            let keys = keys.to_vec();
            let handle = self
                .self_handle
                .lock()
                .unwrap()
                .clone()
                .expect("self wired");
            let async_yield = self.async_yield;
            async move {
                if async_yield {
                    tokio::task::yield_now().await;
                }
                // Keys < 100 recursively load k + 100 (2nd level) -> < 200 loads k + 100 (3rd level).
                let next_keys: Vec<u64> = keys
                    .iter()
                    .copied()
                    .filter(|&k| k < 200)
                    .map(|k| k + 100)
                    .collect();
                let next_vals = if next_keys.is_empty() {
                    HashMap::new()
                } else {
                    handle.load_many(next_keys).await?
                };
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let v = if k < 200 {
                            k + next_vals[&(k + 100)]
                        } else {
                            k
                        };
                        (k, v)
                    })
                    .collect())
            }
        }
    }

    struct RegistryCaller {
        registry: Weak<LoaderRegistry>,
    }

    impl BatchLoader for RegistryCaller {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            let keys = keys.to_vec();
            let reg = self.registry.upgrade().expect("registry alive");
            async move {
                let target = reg.get::<ReentrantLoader>().unwrap();
                let loaded = target.load_many(keys.iter().map(|&k| k + 100)).await?;
                Ok(keys.into_iter().map(|k| (k, loaded[&(k + 100)])).collect())
            }
        }
    }

    let run = async {
        // 1. Standalone `DataLoader::dispatch()` with 3-level re-entrant self-loads.
        for async_yield in [false, true] {
            let self_handle = Arc::new(Mutex::new(None));
            let rec = RecordedBatches::default();
            let loader = DataLoader::new(ReentrantLoader {
                self_handle: Arc::clone(&self_handle),
                async_yield,
                recorded: rec.clone(),
            });
            *self_handle.lock().unwrap() = Some(loader.clone());

            let f1 = loader.load(1);
            let f2 = loader.load(2);
            // Wave 1: [1, 2], Wave 2: [101, 102], Wave 3: [201, 202] -> 6 keys total.
            assert_eq!(loader.dispatch().await, 6);
            assert_eq!(f1.await.unwrap(), Some(1 + 101 + 201));
            assert_eq!(f2.await.unwrap(), Some(2 + 102 + 202));
            assert_eq!(rec.take().len(), 3);

            // Break strong Arc cycle before dropping.
            *self_handle.lock().unwrap() = None;
        }

        // 2. Registry `dispatch_all()` coalescing re-entrant LoaderA + sibling LoaderB onto LoaderA!
        let self_handle = Arc::new(Mutex::new(None));
        let rec = RecordedBatches::default();
        let loader_a = DataLoader::new(ReentrantLoader {
            self_handle: Arc::clone(&self_handle),
            async_yield: true,
            recorded: rec.clone(),
        });
        *self_handle.lock().unwrap() = Some(loader_a.clone());

        let registry = Arc::new_cyclic(|weak| {
            LoaderRegistry::new()
                .loader(loader_a)
                .loader(DataLoader::new(RegistryCaller {
                    registry: Weak::clone(weak),
                }))
        });

        let fa = registry.get::<ReentrantLoader>().unwrap().load(1);
        let fb = registry.get::<RegistryCaller>().unwrap().load(5);

        // Wave 1: LoaderA(1), Caller(5) -> both enqueue onto LoaderA (101 and 105)
        // Wave 2: LoaderA(101, 105) coalesced in ONE batch -> enqueues (201, 205)
        // Wave 3: LoaderA(201, 205) coalesced in ONE batch.
        assert_eq!(registry.dispatch_all().await, 6);
        assert_eq!(fa.await.unwrap(), Some(1 + 101 + 201));
        assert_eq!(fb.await.unwrap(), Some(105 + 205));

        let mut batches = rec.take();
        assert_eq!(
            batches.len(),
            3,
            "Wave 2 must coalesce re-entrant LoaderA keys with sibling RegistryCaller keys: {batches:?}"
        );
        batches[1].sort_unstable();
        batches[2].sort_unstable();
        assert_eq!(batches[0], vec![1]);
        assert_eq!(batches[1], vec![101, 105]);
        assert_eq!(batches[2], vec![201, 205]);

        *self_handle.lock().unwrap() = None;
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("re-entrant self-load timed out");
}

#[tokio::test]
async fn load_many_ordered_1500_keys_max_batch_size_200() {
    struct ChunkRecordingLoader {
        out_of_order_async: bool,
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl BatchLoader for ChunkRecordingLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            self.batches.lock().unwrap().push(keys.to_vec());
            let keys = keys.to_vec();
            let out_of_order = self.out_of_order_async;
            async move {
                if out_of_order {
                    // Earlier chunks yield more times so chunk 7 settles before chunk 0.
                    let yields = if keys.first().copied().unwrap_or(0) < 200 {
                        3
                    } else {
                        0
                    };
                    for _ in 0..yields {
                        tokio::task::yield_now().await;
                    }
                }
                Ok(keys
                    .into_iter()
                    .filter(|&k| k % 17 != 0)
                    .map(|k| (k, k * 3 + 7))
                    .collect())
            }
        }
    }

    let run = async {
        // 1. 1,500 unique keys with max_batch_size = 200 -> 8 chunks (7 x 200 + 1 x 100).
        for out_of_order_async in [false, true] {
            let batches = Arc::new(Mutex::new(Vec::new()));
            let loader = DataLoader::with_config(
                ChunkRecordingLoader {
                    out_of_order_async,
                    batches: Arc::clone(&batches),
                },
                LoaderConfig::new().max_batch_size(200),
            );
            let input: Vec<u64> = (1..=1500).collect();
            let fut = loader.load_many_ordered(input.clone());
            assert_eq!(loader.dispatch().await, 1500);
            let out = fut.await.unwrap();

            assert_eq!(out.len(), 1500);
            for (idx, (&k, val)) in input.iter().zip(out.iter()).enumerate() {
                let expected = if k % 17 == 0 { None } else { Some(k * 3 + 7) };
                assert_eq!(*val, expected, "mismatch at index {idx} (key {k})");
            }

            let recorded = batches.lock().unwrap().clone();
            assert_eq!(recorded.len(), 8);
            let sizes: Vec<usize> = recorded.iter().map(Vec::len).collect();
            assert_eq!(sizes, vec![200, 200, 200, 200, 200, 200, 200, 100]);
            assert!(sizes.iter().all(|&s| s <= 200));
        }

        // 2. 1,500 input keys with 1,200 unique + 300 duplicates across chunk boundaries -> 6 chunks.
        let batches = Arc::new(Mutex::new(Vec::new()));
        let loader = DataLoader::with_config(
            ChunkRecordingLoader {
                out_of_order_async: true,
                batches: Arc::clone(&batches),
            },
            LoaderConfig::new().max_batch_size(200),
        );
        let input: Vec<u64> = (0..1500).map(|i| (i % 1200) + 1).collect();
        let fut = loader.load_many_ordered(input.clone());
        assert_eq!(loader.dispatch().await, 1200);
        let out = fut.await.unwrap();

        assert_eq!(out.len(), 1500);
        for (idx, (&k, val)) in input.iter().zip(out.iter()).enumerate() {
            let expected = if k % 17 == 0 { None } else { Some(k * 3 + 7) };
            assert_eq!(*val, expected, "dedup mismatch at index {idx} (key {k})");
        }
        let recorded = batches.lock().unwrap().clone();
        assert_eq!(recorded.len(), 6);
        assert!(recorded.iter().all(|chunk| chunk.len() <= 200));
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("1500-key chunked ordered load timed out");
}

#[tokio::test]
async fn chunked_loader_a_chains_into_chunked_loader_b() {
    let run = async {
        let rec_a = RecordedBatches::default();
        let rec_b = RecordedBatches::default();
        let loader_b = DataLoader::with_config(
            LoaderB {
                async_yield: true,
                recorded: rec_b.clone(),
            },
            LoaderConfig::new().max_batch_size(200),
        );
        let loader_a = DataLoader::with_config(
            LoaderA {
                loader_b: loader_b.clone(),
                use_load_many: true,
                recorded: rec_a.clone(),
            },
            LoaderConfig::new().max_batch_size(200),
        );

        let registry = LoaderRegistry::new().loader(loader_a).loader(loader_b);
        let keys: Vec<u64> = (1..=500).collect();
        let fut = registry.get::<LoaderA>().unwrap().load_many_ordered(keys);

        assert_eq!(registry.dispatch_all().await, 1000);
        let out = fut.await.unwrap();
        assert_eq!(out.len(), 500);
        assert_eq!(out[0].as_deref(), Some("A(1)->B-10"));
        assert_eq!(out[499].as_deref(), Some("A(500)->B-5000"));

        let a_batches = rec_a.take();
        let b_batches = rec_b.take();
        assert_eq!(
            a_batches.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![200, 200, 100]
        );
        // All 3 chunks of LoaderA are polled before Wave 2 fires LoaderB, so LoaderB
        // receives 500 keys coalesced and splits them cleanly into [200, 200, 100].
        let mut b_lens: Vec<usize> = b_batches.iter().map(Vec::len).collect();
        b_lens.sort_unstable_by(|x, y| y.cmp(x));
        assert_eq!(b_lens, vec![200, 200, 100]);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("chunked LoaderA -> chunked LoaderB timed out");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn chained_error_propagation_and_mid_chain_cancellation() {
    struct GatedFailLoader {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        fail: Arc<AtomicBool>,
    }

    impl BatchLoader for GatedFailLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            let keys = keys.to_vec();
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            let fail = Arc::clone(&self.fail);
            async move {
                entered.notify_waiters();
                release.notified().await;
                if fail.load(Ordering::SeqCst) {
                    return Err("downstream failure");
                }
                Ok(keys.into_iter().map(|k| (k, k * 2)).collect())
            }
        }
    }

    struct WrapperLoader {
        inner: DataLoader<GatedFailLoader>,
    }

    impl BatchLoader for WrapperLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
            let keys = keys.to_vec();
            let inner = self.inner.clone();
            async move {
                let map = inner.load_many(keys.iter().map(|&k| k + 10)).await?;
                Ok(keys.into_iter().map(|k| (k, map[&(k + 10)])).collect())
            }
        }
    }

    let run = async {
        // 1. Downstream error propagates cleanly without poisoning either loader's cache.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let fail = Arc::new(AtomicBool::new(true));
        let downstream = DataLoader::new(GatedFailLoader {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            fail: Arc::clone(&fail),
        });
        let upstream = DataLoader::new(WrapperLoader {
            inner: downstream.clone(),
        });
        let registry = Arc::new(LoaderRegistry::new().loader(upstream).loader(downstream));

        let f_err = registry.get::<WrapperLoader>().unwrap().load(1);
        let disp = {
            let reg = Arc::clone(&registry);
            tokio::spawn(async move { reg.dispatch_all().await })
        };
        entered.notified().await;
        release.notify_one();
        assert_eq!(disp.await.unwrap(), 2);
        assert_eq!(f_err.await, Err("downstream failure"));

        // Retry after clearing failure flag succeeds with no poisoned cache entries.
        fail.store(false, Ordering::SeqCst);
        release.notify_waiters();
        let f_ok = registry.get::<WrapperLoader>().unwrap().load(1);
        let disp = {
            let reg = Arc::clone(&registry);
            tokio::spawn(async move { reg.dispatch_all().await })
        };
        entered.notified().await;
        release.notify_one();
        assert_eq!(disp.await.unwrap(), 2);
        assert_eq!(f_ok.await, Ok(Some(22)));

        // 2. Cancelling `dispatch_all` while mid-chain aborts all waiters cleanly and leaves cache clean.
        let f_cancel_a = registry.get::<WrapperLoader>().unwrap().load(2);
        let f_cancel_b = registry.get::<GatedFailLoader>().unwrap().load(99);
        {
            let dispatch_fut = std::pin::pin!(registry.dispatch_all());
            let mut dispatch_fut = dispatch_fut;
            tokio::select! {
                _ = &mut dispatch_fut => panic!("gated downstream must still be pending"),
                () = entered.notified() => {}
            }
            // `dispatch_fut` drops here mid-chain, triggering `DispatchGuard` on both waves.
        }

        let panicked_a = tokio::spawn(f_cancel_a).await;
        let panicked_b = tokio::spawn(f_cancel_b).await;
        assert!(
            panicked_a.is_err(),
            "aborted upstream waiter must panic cleanly"
        );
        assert!(
            panicked_b.is_err(),
            "aborted downstream waiter must panic cleanly"
        );

        // Fresh keys load cleanly after cancellation.
        let f_recover = registry.get::<WrapperLoader>().unwrap().load(2);
        let disp = {
            let reg = Arc::clone(&registry);
            tokio::spawn(async move { reg.dispatch_all().await })
        };
        entered.notified().await;
        release.notify_one();
        assert_eq!(disp.await.unwrap(), 2);
        assert_eq!(f_recover.await, Ok(Some(24)));
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("chained error/cancellation test timed out");
}

#[tokio::test]
async fn dispatch_all_with_more_than_four_loaders_and_chained_spills_past_inline_cap() {
    struct Leaf(RecordedBatches);
    impl BatchLoader for Leaf {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            self.0.record(keys);
            let map = keys.iter().map(|&k| (k, k * 100)).collect();
            async move {
                tokio::task::yield_now().await;
                Ok(map)
            }
        }
    }

    struct Forward {
        id: u64,
        leaf: DataLoader<Leaf>,
    }
    impl BatchLoader for Forward {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let keys = keys.to_vec();
            let leaf = self.leaf.clone();
            let id = self.id;
            async move {
                let map = leaf.load_many(keys.iter().map(|&k| k + id)).await?;
                Ok(keys.into_iter().map(|k| (k, map[&(k + id)])).collect())
            }
        }
    }

    let run = async {
        let leaf_rec = RecordedBatches::default();
        let leaf = DataLoader::new(Leaf(leaf_rec.clone()));
        let mut reg = LoaderRegistry::new();
        for i in 0..5u64 {
            reg.register_named(
                format!("fwd-{i}"),
                DataLoader::new(Forward {
                    id: i,
                    leaf: leaf.clone(),
                }),
            );
        }
        reg.register(leaf);

        let futs: Vec<_> = (0..5u64)
            .map(|i| {
                reg.get_named::<Forward>(&format!("fwd-{i}"))
                    .unwrap()
                    .load(10)
            })
            .collect();

        // 5 Forward keys in Wave 1 (spilled past INLINE_JOIN_CAP = 4) + 5 Leaf keys in Wave 2.
        assert_eq!(reg.dispatch_all().await, 10);
        for (i, fut) in futs.into_iter().enumerate() {
            assert_eq!(fut.await.unwrap(), Some((10 + i as u64) * 100));
        }
        let mut batches = leaf_rec.take();
        assert_eq!(batches.len(), 1);
        batches[0].sort_unstable();
        assert_eq!(batches[0], vec![10, 11, 12, 13, 14]);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("spilled chained dispatch timed out");
}
