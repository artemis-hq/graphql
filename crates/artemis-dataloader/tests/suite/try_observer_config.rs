//! Integration tests for [`TryBatchLoader`], [`TryLoader`],
//! [`TryPositionalBatchLoader`], [`TryPositional`], [`LoaderObserver`], and
//! `default_config()`.

use std::any::TypeId;
use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use artemis_dataloader::{
    BatchEndEvent, BatchLoader, BatchStartEvent, DataLoader, LoadFuture, LoaderConfig,
    LoaderObserver, LoaderRegistry, Positional, PositionalBatchLoader, TryBatchLoader, TryLoader,
    TryPositional, TryPositionalBatchLoader,
};
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedStart {
    loader_name: String,
    loader_type_id: TypeId,
    key_count: usize,
    chunk_index: usize,
    chunk_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedEnd {
    loader_name: String,
    loader_type_id: TypeId,
    key_count: usize,
    chunk_index: usize,
    chunk_count: usize,
    elapsed: Duration,
    ok_count: usize,
    missing_count: usize,
    err_count: usize,
    batch_failed: bool,
}

#[derive(Clone, Default)]
struct RecordingObserver {
    starts: Arc<Mutex<Vec<RecordedStart>>>,
    ends: Arc<Mutex<Vec<RecordedEnd>>>,
}

impl RecordingObserver {
    fn starts(&self) -> Vec<RecordedStart> {
        self.starts.lock().unwrap().clone()
    }

    fn ends(&self) -> Vec<RecordedEnd> {
        self.ends.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.starts.lock().unwrap().clear();
        self.ends.lock().unwrap().clear();
    }
}

impl LoaderObserver for RecordingObserver {
    fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
        self.starts.lock().unwrap().push(RecordedStart {
            loader_name: event.loader_name.to_owned(),
            loader_type_id: event.loader_type_id,
            key_count: event.key_count,
            chunk_index: event.chunk_index,
            chunk_count: event.chunk_count,
        });
    }

    fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
        assert_eq!(
            event.ok_count + event.missing_count + event.err_count,
            event.key_count,
            "observer count invariant violated for {}",
            event.loader_name
        );
        self.ends.lock().unwrap().push(RecordedEnd {
            loader_name: event.loader_name.to_owned(),
            loader_type_id: event.loader_type_id,
            key_count: event.key_count,
            chunk_index: event.chunk_index,
            chunk_count: event.chunk_count,
            elapsed: event.elapsed,
            ok_count: event.ok_count,
            missing_count: event.missing_count,
            err_count: event.err_count,
            batch_failed: event.batch_failed,
        });
    }
}

/// Rules for synthetic key outcomes:
/// - `key % 4 == 0`: `Ok(Some("v-{key}"))`
/// - `key % 4 == 1`: omitted / `None`
/// - `key % 4 == 2`: per-key `Err("err-{key}")` (unless recovered)
/// - `key % 4 == 3`: `Ok(Some("v-{key}"))`
#[derive(Clone, Default)]
struct PartialKvLoader {
    batches: Arc<Mutex<Vec<Vec<u64>>>>,
    recover_errors: Arc<AtomicBool>,
    fail_outer: Arc<AtomicBool>,
    extra_unrequested_err: Arc<AtomicBool>,
    panic_next: Arc<AtomicBool>,
}

impl PartialKvLoader {
    fn batches(&self) -> Vec<Vec<u64>> {
        self.batches.lock().unwrap().clone()
    }
}

impl TryBatchLoader for PartialKvLoader {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch_try(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, Result<String, String>>, String>> + Send {
        self.batches.lock().unwrap().push(keys.to_vec());
        assert!(
            !self.panic_next.swap(false, Ordering::SeqCst),
            "try loader panic"
        );
        if self.fail_outer.load(Ordering::SeqCst) {
            return std::future::ready(Err("outer batch failure".to_owned()));
        }
        let recover = self.recover_errors.load(Ordering::SeqCst);
        let mut map = HashMap::new();
        for &k in keys {
            match k % 4 {
                0 | 3 => {
                    map.insert(k, Ok(format!("v-{k}")));
                }
                1 => {}
                2 => {
                    if recover {
                        map.insert(k, Ok(format!("recovered-{k}")));
                    } else {
                        map.insert(k, Err(format!("err-{k}")));
                    }
                }
                _ => unreachable!(),
            }
        }
        if self.extra_unrequested_err.load(Ordering::SeqCst) {
            map.insert(999_999, Err("unrequested error".to_owned()));
        }
        std::future::ready(Ok(map))
    }
}

// ============================================================================
// TryBatchLoader / TryLoader tests
// ============================================================================

#[tokio::test]
async fn try_loader_mixed_ok_missing_err_and_unrequested_error() {
    let backend = PartialKvLoader::default();
    let loader = DataLoader::from_try(backend.clone());

    let f0 = loader.load(0); // Ok(Some)
    let f1 = loader.load(1); // Ok(None)
    let f2 = loader.load(2); // Err
    let f3 = loader.load(3); // Ok(Some)
    assert_eq!(loader.dispatch().await, 4);

    assert_eq!(f0.await, Ok(Some("v-0".to_owned())));
    assert_eq!(f1.await, Ok(None));
    assert_eq!(f2.await, Err("err-2".to_owned()));
    assert_eq!(f3.await, Ok(Some("v-3".to_owned())));
    assert_eq!(backend.batches(), vec![vec![0, 1, 2, 3]]);

    // An unrequested errored key in TryMap must not fail requested keys.
    backend.extra_unrequested_err.store(true, Ordering::SeqCst);
    let ok_many = loader.load_many([4, 5, 7]);
    assert_eq!(loader.dispatch().await, 3);
    assert_eq!(
        ok_many.await,
        Ok(HashMap::from([
            (4, "v-4".to_owned()),
            (7, "v-7".to_owned()),
        ]))
    );
}

#[tokio::test]
async fn try_loader_cache_errors_false_evicts_only_failed_keys() {
    let backend = PartialKvLoader::default();
    let loader =
        DataLoader::from_try_with_config(backend.clone(), LoaderConfig::new().cache_errors(false));

    let f0 = loader.load(0);
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f3 = loader.load(3);
    assert_eq!(loader.dispatch().await, 4);
    assert_eq!(f0.await, Ok(Some("v-0".to_owned())));
    assert_eq!(f1.await, Ok(None));
    assert_eq!(f2.await, Err("err-2".to_owned()));
    assert_eq!(f3.await, Ok(Some("v-3".to_owned())));

    // Wave 2: recover errors; only key 2 must be re-queried.
    backend.recover_errors.store(true, Ordering::SeqCst);
    let f0_cached = loader.load(0);
    let f1_cached = loader.load(1);
    let f2_retry = loader.load(2);
    let f3_cached = loader.load(3);
    assert_eq!(loader.pending_len(), 1);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f0_cached.await, Ok(Some("v-0".to_owned())));
    assert_eq!(f1_cached.await, Ok(None));
    assert_eq!(f2_retry.await, Ok(Some("recovered-2".to_owned())));
    assert_eq!(f3_cached.await, Ok(Some("v-3".to_owned())));
    assert_eq!(backend.batches(), vec![vec![0, 1, 2, 3], vec![2]]);
}

#[tokio::test]
async fn try_loader_cache_errors_true_replays_per_key_errors_and_rolls_back_load_many() {
    let backend = PartialKvLoader::default();
    let loader =
        DataLoader::from_try_with_config(backend.clone(), LoaderConfig::new().cache_errors(true));

    let f0 = loader.load(0);
    let f2 = loader.load(2);
    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(f0.await, Ok(Some("v-0".to_owned())));
    assert_eq!(f2.await, Err("err-2".to_owned()));

    // Subsequent load replays cached error without dispatching.
    assert_eq!(loader.load(2).await, Err("err-2".to_owned()));
    assert_eq!(loader.pending_len(), 0);

    // load_many encountering cached error key 2 must roll back uncached sibling 8!
    let many_err = loader.load_many([8, 2]);
    assert_eq!(loader.pending_len(), 0);
    assert_eq!(many_err.await, Err("err-2".to_owned()));

    let ordered_err = loader.load_many_ordered([12, 2, 0]);
    assert_eq!(loader.pending_len(), 0);
    assert_eq!(ordered_err.await, Err("err-2".to_owned()));

    // Selective clear(&2) evicts only the cached error.
    backend.recover_errors.store(true, Ordering::SeqCst);
    loader.clear(&2);
    let f0_still_cached = loader.load(0);
    let f2_reloaded = loader.load(2);
    assert_eq!(loader.pending_len(), 1);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f0_still_cached.await, Ok(Some("v-0".to_owned())));
    assert_eq!(f2_reloaded.await, Ok(Some("recovered-2".to_owned())));
    assert_eq!(backend.batches(), vec![vec![0, 2], vec![2]]);
}

#[tokio::test]
async fn try_loader_outer_error_and_uncached_modes() {
    let backend = PartialKvLoader::default();
    backend.fail_outer.store(true, Ordering::SeqCst);
    let cached =
        DataLoader::from_try_with_config(backend.clone(), LoaderConfig::new().cache_errors(false));

    let a = cached.load(0);
    let b = cached.load(2);
    assert_eq!(cached.dispatch().await, 2);
    assert_eq!(a.await, Err("outer batch failure".to_owned()));
    assert_eq!(b.await, Err("outer batch failure".to_owned()));

    backend.fail_outer.store(false, Ordering::SeqCst);
    let a2 = cached.load(0);
    assert_eq!(cached.dispatch().await, 1);
    assert_eq!(a2.await, Ok(Some("v-0".to_owned())));

    // Outer error with cache_errors(true) caches all failed keys.
    backend.fail_outer.store(true, Ordering::SeqCst);
    let cached_errs =
        DataLoader::from_try_with_config(backend.clone(), LoaderConfig::new().cache_errors(true));
    let e0 = cached_errs.load(0);
    let e1 = cached_errs.load(1);
    assert_eq!(cached_errs.dispatch().await, 2);
    assert_eq!(e0.await, Err("outer batch failure".to_owned()));
    assert_eq!(e1.await, Err("outer batch failure".to_owned()));
    backend.fail_outer.store(false, Ordering::SeqCst);
    assert_eq!(
        cached_errs.load(0).await,
        Err("outer batch failure".to_owned())
    );

    // Uncached with dedup.
    let uncached_dedup = DataLoader::from_try_with_config(
        backend.clone(),
        LoaderConfig::new().caching(false).deduplication(true),
    );
    let d1 = uncached_dedup.load(2);
    let d2 = uncached_dedup.load(2);
    let d3 = uncached_dedup.load(0);
    assert_eq!(uncached_dedup.dispatch().await, 2);
    assert_eq!(d1.await, Err("err-2".to_owned()));
    assert_eq!(d2.await, Err("err-2".to_owned()));
    assert_eq!(d3.await, Ok(Some("v-0".to_owned())));

    // Uncached without dedup.
    let uncached_raw = DataLoader::from_try_with_config(
        backend,
        LoaderConfig::new().caching(false).deduplication(false),
    );
    let r1 = uncached_raw.load(2);
    let r2 = uncached_raw.load(2);
    let r3 = uncached_raw.load(0);
    assert_eq!(uncached_raw.dispatch().await, 3);
    assert_eq!(r1.await, Err("err-2".to_owned()));
    assert_eq!(r2.await, Err("err-2".to_owned()));
    assert_eq!(r3.await, Ok(Some("v-0".to_owned())));
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn try_loader_chunked_sync_unified_and_multi_group_partial_isolation() {
    let backend = PartialKvLoader::default();
    let observer = RecordingObserver::default();
    // 10 keys, max_batch_size(2) -> 5 chunks (> CHUNK_GROUP_SIZE = 4).
    let loader = DataLoader::from_try_with_config(
        backend.clone(),
        LoaderConfig::new().max_batch_size(2).cache_errors(false),
    )
    .with_observer(observer.clone());

    // Chunk 0: [0, 1] -> Ok, Missing
    // Chunk 1: [2, 3] -> Err(2), Ok(3)
    // Chunk 2: [4, 5] -> Ok, Missing
    // Chunk 3: [6, 7] -> Err(6), Ok(7)
    // Chunk 4: [8, 9] -> Ok, Missing
    let keys: Vec<u64> = (0..10).collect();
    let ok_from_partial = loader.load_many([3, 7]);
    let ordered_ok_only = loader.load_many_ordered([0, 1, 3, 4, 8]);
    let ordered_hits_err = loader.load_many_ordered([0, 2, 4]);
    let single_futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();

    assert_eq!(loader.dispatch().await, 10);

    // Waiters selecting only Ok keys from Partial chunks must succeed!
    assert_eq!(
        ok_from_partial.await,
        Ok(HashMap::from([
            (3, "v-3".to_owned()),
            (7, "v-7".to_owned()),
        ]))
    );
    assert_eq!(
        ordered_ok_only.await,
        Ok(vec![
            Some("v-0".to_owned()),
            None,
            Some("v-3".to_owned()),
            Some("v-4".to_owned()),
            Some("v-8".to_owned()),
        ])
    );
    assert_eq!(ordered_hits_err.await, Err("err-2".to_owned()));

    for (k, fut) in keys.iter().zip(single_futs) {
        let got = fut.await;
        match k % 4 {
            0 | 3 => assert_eq!(got, Ok(Some(format!("v-{k}")))),
            1 => assert_eq!(got, Ok(None)),
            2 => assert_eq!(got, Err(format!("err-{k}"))),
            _ => unreachable!(),
        }
    }

    // Observer saw start & end exactly once per chunk (0..5).
    let starts = observer.starts();
    let ends = observer.ends();
    assert_eq!(starts.len(), 5);
    assert_eq!(ends.len(), 5);
    for chunk_idx in 0..5 {
        assert!(
            starts
                .iter()
                .any(|s| s.chunk_index == chunk_idx && s.chunk_count == 5)
        );
        assert!(
            ends.iter()
                .any(|e| e.chunk_index == chunk_idx && e.chunk_count == 5)
        );
    }
    // Enqueue order: [3, 7] (chunk 0), [0, 1] (chunk 1), [4, 8] (chunk 2),
    // [2, 5] (chunk 3), [6, 9] (chunk 4).
    let chunk0_end = ends.iter().find(|e| e.chunk_index == 0).unwrap();
    assert_eq!(
        (
            chunk0_end.ok_count,
            chunk0_end.missing_count,
            chunk0_end.err_count,
            chunk0_end.batch_failed
        ),
        (2, 0, 0, false)
    );
    let chunk1_end = ends.iter().find(|e| e.chunk_index == 1).unwrap();
    assert_eq!(
        (
            chunk1_end.ok_count,
            chunk1_end.missing_count,
            chunk1_end.err_count,
            chunk1_end.batch_failed
        ),
        (1, 1, 0, false)
    );
    let chunk3_end = ends.iter().find(|e| e.chunk_index == 3).unwrap();
    assert_eq!(
        (
            chunk3_end.ok_count,
            chunk3_end.missing_count,
            chunk3_end.err_count,
            chunk3_end.batch_failed
        ),
        (0, 1, 1, false)
    );
    let chunk4_end = ends.iter().find(|e| e.chunk_index == 4).unwrap();
    assert_eq!(
        (
            chunk4_end.ok_count,
            chunk4_end.missing_count,
            chunk4_end.err_count,
            chunk4_end.batch_failed
        ),
        (0, 1, 1, false)
    );

    // Wave 2: only errored keys (2 and 6) are uncached and re-queried.
    backend.recover_errors.store(true, Ordering::SeqCst);
    let r2 = loader.load(2);
    let r6 = loader.load(6);
    assert_eq!(loader.pending_len(), 2);
    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(r2.await, Ok(Some("recovered-2".to_owned())));
    assert_eq!(r6.await, Ok(Some("recovered-6".to_owned())));
}

#[tokio::test]
async fn try_loader_async_chunked_partial_and_whole_chunk_error() {
    struct AsyncPartialChunkLoader {
        gate: Arc<Notify>,
    }

    impl TryBatchLoader for AsyncPartialChunkLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch_try(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Result<u64, String>>, String>> + Send
        {
            let keys = keys.to_vec();
            let gate = Arc::clone(&self.gate);
            async move {
                if keys.contains(&100) {
                    gate.notified().await;
                    return Ok(keys.into_iter().map(|k| (k, Ok(k * 10))).collect());
                }
                if keys.contains(&200) {
                    return Err("whole chunk boom".to_owned());
                }
                let mut map = HashMap::new();
                for k in keys {
                    if k == 2 {
                        map.insert(k, Err("key-2-err".to_owned()));
                    } else {
                        map.insert(k, Ok(k * 10));
                    }
                }
                Ok(map)
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let observer = RecordingObserver::default();
    let loader = DataLoader::from_try_with_config(
        AsyncPartialChunkLoader {
            gate: Arc::clone(&gate),
        },
        LoaderConfig::new().max_batch_size(2),
    )
    .with_observer(observer.clone());

    // Chunk 0: [1, 2] (partial err on 2)
    // Chunk 1: [100, 101] (delayed on gate)
    // Chunk 2: [200, 201] (whole chunk err)
    let f_ok_in_partial = loader.load(1);
    let mut f_err_in_partial = pin!(loader.load(2));
    let f_many_ok_and_err = loader.load_many([1, 2]);
    let f_delayed = loader.load(100);
    let f_delayed_sib = loader.load(101);
    let f_whole_err = loader.load(200);
    let f_whole_err_sib = loader.load(201);

    let mut dispatch_fut = pin!(loader.dispatch());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(dispatch_fut.as_mut().poll(&mut cx).is_pending());

    // Per-key error in chunk 0 is already settled before delayed chunk 1 finishes!
    assert_eq!(
        f_err_in_partial.as_mut().poll(&mut cx),
        Poll::Ready(Err("key-2-err".to_owned()))
    );
    assert_eq!(f_ok_in_partial.await, Ok(Some(10)));
    assert_eq!(f_many_ok_and_err.await, Err("key-2-err".to_owned()));
    assert_eq!(f_whole_err.await, Err("whole chunk boom".to_owned()));
    assert_eq!(f_whole_err_sib.await, Err("whole chunk boom".to_owned()));

    gate.notify_one();
    assert_eq!(dispatch_fut.await, 6);
    assert_eq!(f_delayed.await, Ok(Some(1000)));
    assert_eq!(f_delayed_sib.await, Ok(Some(1010)));

    let ends = observer.ends();
    assert_eq!(ends.len(), 3);
    let c0 = ends.iter().find(|e| e.chunk_index == 0).unwrap();
    assert_eq!(
        (c0.ok_count, c0.missing_count, c0.err_count, c0.batch_failed),
        (1, 0, 1, false)
    );
    let c1 = ends.iter().find(|e| e.chunk_index == 1).unwrap();
    assert_eq!(
        (c1.ok_count, c1.missing_count, c1.err_count, c1.batch_failed),
        (2, 0, 0, false)
    );
    let c2 = ends.iter().find(|e| e.chunk_index == 2).unwrap();
    assert_eq!(
        (c2.ok_count, c2.missing_count, c2.err_count, c2.batch_failed),
        (0, 0, 2, true)
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn try_loader_chained_cross_loader_and_reentrant_dispatch() {
    struct LeafTryLoader;
    impl TryBatchLoader for LeafTryLoader {
        type Key = u64;
        type Value = String;
        type Error = String;
        fn load_batch_try(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Result<String, String>>, String>> + Send
        {
            let map = keys
                .iter()
                .map(|&k| {
                    if k == 20 {
                        (k, Err("leaf-20-fail".to_owned()))
                    } else {
                        (k, Ok(format!("leaf-{k}")))
                    }
                })
                .collect();
            std::future::ready(Ok(map))
        }
    }

    struct OuterTryLoader {
        leaf: DataLoader<TryLoader<LeafTryLoader>>,
    }
    impl TryBatchLoader for OuterTryLoader {
        type Key = u64;
        type Value = String;
        type Error = String;
        async fn load_batch_try(
            &self,
            keys: &[u64],
        ) -> Result<HashMap<u64, Result<String, String>>, String> {
            let mut map = HashMap::new();
            for &k in keys {
                let res = self.leaf.load(k * 10).await;
                match res {
                    Ok(Some(v)) => {
                        map.insert(k, Ok(format!("outer({v})")));
                    }
                    Ok(None) => {}
                    Err(e) => {
                        map.insert(k, Err(e));
                    }
                }
            }
            Ok(map)
        }
    }

    struct ReentrantTryLoader {
        self_ref: Mutex<Option<std::sync::Weak<DataLoader<TryLoader<Self>>>>>,
    }
    impl TryBatchLoader for ReentrantTryLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;
        async fn load_batch_try(
            &self,
            keys: &[u64],
        ) -> Result<HashMap<u64, Result<u64, String>>, String> {
            let mut map = HashMap::new();
            for &k in keys {
                if k == 0 {
                    map.insert(k, Ok(100));
                } else if k == 99 {
                    map.insert(k, Err("bad-99".to_owned()));
                } else {
                    let dl = self
                        .self_ref
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .upgrade()
                        .unwrap();
                    let next = if k == 1 { 0 } else { 99 };
                    match dl.load(next).await {
                        Ok(Some(v)) => {
                            map.insert(k, Ok(v + k));
                        }
                        Ok(None) => {}
                        Err(e) => {
                            map.insert(k, Err(e));
                        }
                    }
                }
            }
            Ok(map)
        }
    }

    let leaf = DataLoader::from_try(LeafTryLoader);
    let outer = DataLoader::from_try(OuterTryLoader { leaf: leaf.clone() });
    let obs = RecordingObserver::default();
    let registry = LoaderRegistry::new()
        .with_observer(obs.clone())
        .loader(leaf)
        .loader(outer.clone());

    let f1 = outer.load(1);
    let f2 = outer.load(2);
    assert_eq!(registry.dispatch_all().await, 4);
    assert_eq!(f1.await, Ok(Some("outer(leaf-10)".to_owned())));
    assert_eq!(f2.await, Err("leaf-20-fail".to_owned()));
    // Sequential `.await` inside `OuterTryLoader` runs 1 outer batch + 2 leaf batches.
    assert_eq!(obs.ends().len(), 3);

    // Re-entrant self-loading on a single TryBatchLoader.
    let dl = Arc::new(DataLoader::from_try(ReentrantTryLoader {
        self_ref: Mutex::new(None),
    }));
    *dl.batch_loader().inner().self_ref.lock().unwrap() = Some(Arc::downgrade(&dl));
    let a = dl.load(1);
    let b = dl.load(2);
    assert_eq!(dl.dispatch().await, 4);
    assert_eq!(a.await, Ok(Some(101)));
    assert_eq!(b.await, Err("bad-99".to_owned()));
}

#[tokio::test]
async fn try_loader_cancellation_panic_and_concurrent_prime_overwrite() {
    struct PendingTryLoader(Arc<Notify>);
    impl TryBatchLoader for PendingTryLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;
        async fn load_batch_try(
            &self,
            _keys: &[u64],
        ) -> Result<HashMap<u64, Result<u64, String>>, String> {
            self.0.notified().await;
            Ok(HashMap::new())
        }
    }

    struct RacingTryLoader {
        entered: Arc<Notify>,
        gate: Arc<Notify>,
    }
    impl TryBatchLoader for RacingTryLoader {
        type Key = u64;
        type Value = String;
        type Error = String;
        async fn load_batch_try(
            &self,
            keys: &[u64],
        ) -> Result<HashMap<u64, Result<String, String>>, String> {
            self.entered.notify_one();
            self.gate.notified().await;
            Ok(keys
                .iter()
                .map(|&k| (k, Err("stale-err".to_owned())))
                .collect())
        }
    }

    // 1. Cancel mid-.await cleans cache and aborts waiter.
    let gate = Arc::new(Notify::new());
    let obs = RecordingObserver::default();
    let loader =
        DataLoader::from_try(PendingTryLoader(Arc::clone(&gate))).with_observer(obs.clone());
    let mut fut = loader.load(1);
    {
        let mut dispatch = pin!(loader.dispatch());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(dispatch.as_mut().poll(&mut cx).is_pending());
        // Drop dispatch mid-.await!
    }
    assert_eq!(obs.starts().len(), 1);
    assert_eq!(obs.ends().len(), 0);
    assert_eq!(loader.cache_len(), 0);
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let mut cx = Context::from_waker(Waker::noop());
        let _ = pin!(&mut fut).poll(&mut cx);
    }));
    assert!(panicked.is_err());

    // 2. Panic inside load_batch_try cleans cache and aborts waiter.
    let backend = PartialKvLoader::default();
    backend.panic_next.store(true, Ordering::SeqCst);
    let loader = DataLoader::from_try(backend.clone());
    let mut fut = loader.load(2);
    let dispatch_panic = catch_unwind(AssertUnwindSafe(|| {
        let mut d = pin!(loader.dispatch());
        let mut cx = Context::from_waker(Waker::noop());
        let _ = d.as_mut().poll(&mut cx);
    }));
    assert!(dispatch_panic.is_err());
    assert_eq!(loader.cache_len(), 0);
    let waiter_panic = catch_unwind(AssertUnwindSafe(|| {
        let mut cx = Context::from_waker(Waker::noop());
        let _ = pin!(&mut fut).poll(&mut cx);
    }));
    assert!(waiter_panic.is_err());

    // 3. Concurrent prime_overwrite / clear while in flight: failed key scrub
    // must NOT evict the newly primed or re-queued entry.
    let gate2 = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let race = DataLoader::from_try_with_config(
        RacingTryLoader {
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate2),
        },
        LoaderConfig::new().cache_errors(false),
    );
    let f_old = race.load(10);
    let f_old2 = race.load(20);
    let mut dispatch = pin!(race.dispatch());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(dispatch.as_mut().poll(&mut cx).is_pending());
    entered.notified().await;

    race.prime_overwrite(10, "primed-10".to_owned());
    race.clear(&20);
    let f_requeued = race.load(20);
    assert_eq!(race.pending_len(), 1);

    gate2.notify_one();
    // Wave 1 finishes with the 2 original keys; externally queued key 20 waits
    // for Wave 2 (per WaveDispatch semantics) and must not have been evicted.
    assert_eq!(dispatch.await, 2);
    assert_eq!(race.pending_len(), 1);
    gate2.notify_one();
    assert_eq!(race.dispatch().await, 1);
    assert_eq!(f_old.await, Err("stale-err".to_owned()));
    assert_eq!(f_old2.await, Err("stale-err".to_owned()));
    assert_eq!(f_requeued.await, Err("stale-err".to_owned()));
    // Key 10 must retain its primed value!
    assert_eq!(race.load(10).await, Ok(Some("primed-10".to_owned())));
}

#[tokio::test]
async fn try_loader_clone_panic_in_settlement_marks_future_completed() {
    #[derive(Debug)]
    struct BombErr {
        should_panic: bool,
    }
    impl Clone for BombErr {
        fn clone(&self) -> Self {
            assert!(!self.should_panic, "err clone boom");
            Self {
                should_panic: self.should_panic,
            }
        }
    }
    struct BombLoader;
    impl TryBatchLoader for BombLoader {
        type Key = u64;
        type Value = u64;
        type Error = BombErr;
        fn load_batch_try(
            &self,
            _keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Result<u64, BombErr>>, BombErr>> + Send
        {
            std::future::ready(Ok(HashMap::from([(
                1,
                Err(BombErr { should_panic: true }),
            )])))
        }
    }

    let loader = DataLoader::from_try(BombLoader);
    let mut f_single = loader.load(1);
    let mut f_many = loader.load_many([1]);
    let mut f_ordered = loader.load_many_ordered([1]);
    assert_eq!(loader.dispatch().await, 1);

    let mut cx = Context::from_waker(Waker::noop());
    let first_single = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_single).poll(&mut cx)));
    let first_many = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_many).poll(&mut cx)));
    let first_ordered = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_ordered).poll(&mut cx)));
    assert!(first_single.is_err());
    assert!(first_many.is_err());
    assert!(first_ordered.is_err());

    // Re-poll after caught panic must trap with completed panic, not re-clone!
    let repoll_single = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_single).poll(&mut cx)))
        .expect_err("single repoll must panic");
    let repoll_many = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_many).poll(&mut cx)))
        .expect_err("many repoll must panic");
    let repoll_ordered = catch_unwind(AssertUnwindSafe(|| pin!(&mut f_ordered).poll(&mut cx)))
        .expect_err("ordered repoll must panic");
    for payload in [repoll_single, repoll_many, repoll_ordered] {
        let msg = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("");
        assert!(msg.contains("polled after completion"), "got: {msg}");
    }
}

// ============================================================================
// TryPositionalBatchLoader / TryPositional tests
// ============================================================================

#[tokio::test]
async fn try_positional_mixed_short_long_cache_errors_and_no_dedup() {
    struct PosTryLoader {
        recover: Arc<AtomicBool>,
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }
    impl TryPositionalBatchLoader for PosTryLoader {
        type Key = u64;
        type Value = (usize, u64);
        type Error = String;
        fn load_batch_try_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<Result<(usize, u64), String>>>, String>> + Send
        {
            self.batches.lock().unwrap().push(keys.to_vec());
            let recover = self.recover.load(Ordering::SeqCst);
            let mut out: Vec<_> = keys
                .iter()
                .enumerate()
                .map(|(i, &k)| match k {
                    1 => None,
                    2 if !recover => Some(Err(format!("pos-err-{i}"))),
                    _ => Some(Ok((i, k))),
                })
                .collect();
            if keys.len() == 4 {
                // Shorten by 1 so trailing key 99 resolves to Ok(None).
                out.pop();
            } else if keys.len() == 1 {
                // Extra trailing element is ignored.
                out.push(Some(Err("ignored-extra".to_owned())));
            }
            std::future::ready(Ok(out))
        }
    }

    let recover = Arc::new(AtomicBool::new(false));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let obs = RecordingObserver::default();
    let loader = DataLoader::from_try_positional_with_config(
        PosTryLoader {
            recover: Arc::clone(&recover),
            batches: Arc::clone(&batches),
        },
        LoaderConfig::new().cache_errors(false),
    )
    .with_observer(obs.clone());

    let f0 = loader.load(0);
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f99 = loader.load(99);
    assert_eq!(loader.dispatch().await, 4);
    assert_eq!(f0.await, Ok(Some((0, 0))));
    assert_eq!(f1.await, Ok(None));
    assert_eq!(f2.await, Err("pos-err-2".to_owned()));
    assert_eq!(f99.await, Ok(None));

    let end0 = &obs.ends()[0];
    assert_eq!(
        (
            end0.ok_count,
            end0.missing_count,
            end0.err_count,
            end0.batch_failed
        ),
        (1, 2, 1, false)
    );

    // Recover key 2; extra trailing element is ignored.
    recover.store(true, Ordering::SeqCst);
    let f2_retry = loader.load(2);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f2_retry.await, Ok(Some((0, 2))));
    assert_eq!(*batches.lock().unwrap(), vec![vec![0, 1, 2, 99], vec![2]]);

    // Uncached without dedup delivers distinct positional results for dup keys.
    let uncached = DataLoader::from_try_positional_with_config(
        PosTryLoader {
            recover: Arc::new(AtomicBool::new(false)),
            batches: Arc::new(Mutex::new(Vec::new())),
        },
        LoaderConfig::new().caching(false).deduplication(false),
    );
    let a = uncached.load(2);
    let b = uncached.load(2);
    assert_eq!(uncached.dispatch().await, 2);
    assert_eq!(a.await, Err("pos-err-0".to_owned()));
    assert_eq!(b.await, Err("pos-err-1".to_owned()));
}

// ============================================================================
// LoaderObserver & LoaderRegistry tests
// ============================================================================

#[derive(Default)]
struct NamedLoader {
    events: Arc<Mutex<Vec<&'static str>>>,
    /// How long `load_batch` measured itself to take.
    load_elapsed: Arc<Mutex<Duration>>,
}

impl BatchLoader for NamedLoader {
    type Key = u64;
    type Value = u64;
    type Error = ();
    async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
        // Suspend at least once and until the clock visibly advances, so an
        // observer that times nothing cannot pass for one that times the load.
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(1) {
            tokio::task::yield_now().await;
        }
        *self.load_elapsed.lock().unwrap() = start.elapsed();
        self.events.lock().unwrap().push("load_batch");
        Ok(keys
            .iter()
            .copied()
            .filter(|&k| k % 2 == 0)
            .map(|k| (k, k * 2))
            .collect())
    }
}

#[tokio::test]
async fn observer_metadata_composition_dedup_timing_and_registry() {
    struct OrderedObs(Arc<Mutex<Vec<&'static str>>>);
    impl LoaderObserver for OrderedObs {
        fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {
            self.0.lock().unwrap().push("start");
        }
        fn on_batch_end(&self, _event: &BatchEndEvent<'_>) {
            self.0.lock().unwrap().push("end");
        }
    }

    let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let obs_a = Arc::new(RecordingObserver::default());
    let dyn_obs: Arc<dyn LoaderObserver> = obs_a.clone();
    let load_elapsed = Arc::new(Mutex::new(Duration::ZERO));
    let loader = DataLoader::new(NamedLoader {
        events: Arc::clone(&events),
        load_elapsed: Arc::clone(&load_elapsed),
    })
    .with_name("custom-loader")
    .with_default_name("should-not-override")
    .with_observer(dyn_obs.clone())
    .add_observer(dyn_obs) // deduplicated via Arc::ptr_eq
    .add_observer(OrderedObs(Arc::clone(&events)));

    assert_eq!(loader.loader_name(), "custom-loader");
    let (f1, f2) = (loader.load(1), loader.load(2));
    let wall_start = Instant::now();
    assert_eq!(loader.dispatch().await, 2);
    let wall_elapsed = wall_start.elapsed();
    assert_eq!((f1.await, f2.await), (Ok(None), Ok(Some(4))));

    assert_eq!((obs_a.starts().len(), obs_a.ends().len()), (1, 1));
    assert_eq!(
        events.lock().unwrap().as_slice(),
        &["start", "load_batch", "end"]
    );
    let (start, end) = (&obs_a.starts()[0], &obs_a.ends()[0]);
    assert_eq!(start.loader_name, "custom-loader");
    assert_eq!(start.loader_type_id, TypeId::of::<NamedLoader>());
    assert_eq!(
        (
            end.ok_count,
            end.missing_count,
            end.err_count,
            end.batch_failed
        ),
        (1, 1, 0, false)
    );
    // `load_batch`'s own interval nests inside the reported one, which nests
    // inside the dispatch, however slowly the test runs.
    let load_elapsed = *load_elapsed.lock().unwrap();
    assert!(load_elapsed >= Duration::from_millis(1));
    assert!(
        load_elapsed <= end.elapsed && end.elapsed <= wall_elapsed,
        "load {load_elapsed:?} <= reported {:?} <= dispatch {wall_elapsed:?}",
        end.elapsed
    );

    // Registry attaches observer both to loaders registered before AND after.
    let reg_obs = RecordingObserver::default();
    let pre = DataLoader::new(NamedLoader::default());
    let post_named = DataLoader::new(NamedLoader::default());
    let registry = LoaderRegistry::new()
        .loader(pre.clone())
        .with_observer(reg_obs.clone())
        .loader_named("named-after", post_named.clone());

    let (f_pre, f_post) = (pre.load(2), post_named.load(3));
    assert_eq!(registry.dispatch_all().await, 2);
    assert_eq!((f_pre.await, f_post.await), (Ok(Some(4)), Ok(None)));
    let names: Vec<_> = reg_obs.ends().into_iter().map(|e| e.loader_name).collect();
    assert!(names.iter().any(|n| n.contains("NamedLoader")));
    assert!(names.iter().any(|n| n == "named-after"));

    // Explicit with_name overrides registry's fallback name.
    reg_obs.clear();
    let explicit = DataLoader::new(NamedLoader::default()).with_name("explicit");
    let registry2 = LoaderRegistry::new()
        .with_observer(reg_obs.clone())
        .loader_named("fallback", explicit.clone());
    let f_exp = explicit.load(4);
    assert_eq!(registry2.dispatch_all().await, 1);
    assert_eq!(f_exp.await, Ok(Some(8)));
    assert_eq!(reg_obs.ends()[0].loader_name, "explicit");
}

#[tokio::test]
async fn observer_hostile_no_deadlock_and_panic_safety() {
    struct InspectingLoader;
    impl BatchLoader for InspectingLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
        }
    }

    struct InspectObserver {
        slot: Arc<Mutex<Option<DataLoader<InspectingLoader>>>>,
        counts: Arc<AtomicUsize>,
    }
    impl LoaderObserver for InspectObserver {
        fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {
            if let Some(dl) = self.slot.lock().unwrap().as_ref() {
                let _ = (dl.cache_len(), dl.pending_len());
                self.counts.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn on_batch_end(&self, _event: &BatchEndEvent<'_>) {
            if let Some(dl) = self.slot.lock().unwrap().as_ref() {
                let _ = (dl.cache_len(), dl.pending_len());
                self.counts.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    struct PanicStartObs;
    impl LoaderObserver for PanicStartObs {
        fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {
            panic!("on_batch_start boom");
        }
    }
    struct PanicEndObs;
    impl LoaderObserver for PanicEndObs {
        fn on_batch_end(&self, _event: &BatchEndEvent<'_>) {
            panic!("on_batch_end boom");
        }
    }

    // 1. Inspecting cache_len/pending_len inside observer callbacks must not deadlock.
    let slot: Arc<Mutex<Option<DataLoader<InspectingLoader>>>> = Arc::new(Mutex::new(None));
    let observed_counts = Arc::new(AtomicUsize::new(0));
    let dl = DataLoader::with_config_and_observer(
        InspectingLoader,
        LoaderConfig::new(),
        InspectObserver {
            slot: Arc::clone(&slot),
            counts: Arc::clone(&observed_counts),
        },
    );
    *slot.lock().unwrap() = Some(dl.clone());
    let f = dl.load(1);
    assert_eq!(dl.dispatch().await, 1);
    assert_eq!(f.await, Ok(Some(1)));
    assert_eq!(observed_counts.load(Ordering::SeqCst), 2);

    // 2. Panic in on_batch_start cleans cache and aborts waiters.
    let dl = DataLoader::new(InspectingLoader).with_observer(PanicStartObs);
    let mut fut = dl.load(1);
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut d = pin!(dl.dispatch());
        let mut cx = Context::from_waker(Waker::noop());
        let _ = d.as_mut().poll(&mut cx);
    }));
    assert!(res.is_err());
    assert_eq!(dl.cache_len(), 0);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(Waker::noop());
            let _ = pin!(&mut fut).poll(&mut cx);
        }))
        .is_err()
    );

    // 3. Panic in on_batch_end (single chunk) leaves published result intact!
    let dl = DataLoader::new(InspectingLoader).with_observer(PanicEndObs);
    let fut = dl.load(42);
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut d = pin!(dl.dispatch());
        let mut cx = Context::from_waker(Waker::noop());
        let _ = d.as_mut().poll(&mut cx);
    }));
    assert!(res.is_err());
    assert_eq!(fut.await, Ok(Some(42)));
}

/// Every constructor without an explicit config takes the loader's own
/// `default_config()`, through each adapter; an explicit config replaces it.
#[test]
fn default_config_applies_through_every_adapter_and_explicit_config_overrides() {
    struct Configured;
    fn configured() -> LoaderConfig {
        LoaderConfig::new().max_batch_size(2).cache_errors(true)
    }
    impl BatchLoader for Configured {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            _: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            std::future::ready(Err(()))
        }
        fn default_config(&self) -> LoaderConfig {
            configured()
        }
    }
    impl PositionalBatchLoader for Configured {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch_positional(
            &self,
            _: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, ()>> + Send {
            std::future::ready(Err(()))
        }
        fn default_config(&self) -> LoaderConfig {
            configured()
        }
    }
    impl TryBatchLoader for Configured {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch_try(
            &self,
            _: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, Result<u64, ()>>, ()>> + Send {
            std::future::ready(Err(()))
        }
        fn default_config(&self) -> LoaderConfig {
            configured()
        }
    }
    impl TryPositionalBatchLoader for Configured {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch_try_positional(
            &self,
            _: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<Result<u64, ()>>>, ()>> + Send {
            std::future::ready(Err(()))
        }
        fn default_config(&self) -> LoaderConfig {
            configured()
        }
    }

    let want = configured();
    assert_ne!(want, LoaderConfig::new());
    assert_eq!(DataLoader::new(Configured).config(), &want);
    assert_eq!(DataLoader::from_positional(Configured).config(), &want);
    assert_eq!(DataLoader::from_try(Configured).config(), &want);
    assert_eq!(DataLoader::from_try_positional(Configured).config(), &want);
    // The adapters forward it as `BatchLoader`s too.
    assert_eq!(DataLoader::new(Positional(Configured)).config(), &want);
    assert_eq!(DataLoader::new(TryLoader(Configured)).config(), &want);
    assert_eq!(DataLoader::new(TryPositional(Configured)).config(), &want);

    let plain = LoaderConfig::new();
    assert_eq!(
        DataLoader::with_config(Configured, plain.clone()).config(),
        &plain
    );
    assert_eq!(
        DataLoader::from_positional_with_config(Configured, plain.clone()).config(),
        &plain
    );
    assert_eq!(
        DataLoader::from_try_with_config(Configured, plain.clone()).config(),
        &plain
    );
    assert_eq!(
        DataLoader::from_try_positional_with_config(Configured, plain.clone()).config(),
        &plain
    );
}

// ============================================================================
// Observer publication order, handle scoping, and composition regressions
// ============================================================================

/// Synchronous identity loader that panics when asked for `panic_on`.
struct EchoLoader {
    panic_on: Option<u64>,
}

impl BatchLoader for EchoLoader {
    type Key = u64;
    type Value = u64;
    type Error = ();

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
        assert!(
            !self.panic_on.is_some_and(|k| keys.contains(&k)),
            "echo loader panic"
        );
        std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
    }
}

type EchoFuture = LoadFuture<u64, ()>;

fn poll_dispatch_catching(loader: &DataLoader<EchoLoader>) -> std::thread::Result<Poll<usize>> {
    catch_unwind(AssertUnwindSafe(|| {
        let mut cx = Context::from_waker(Waker::noop());
        pin!(loader.dispatch()).poll(&mut cx)
    }))
}

/// `Some(outcome)` if the key loaded, `None` if its batch was aborted. Fails the
/// test if the waiter is still pending.
fn settled_value(fut: EchoFuture) -> Option<u64> {
    let mut fut = pin!(fut);
    match catch_unwind(AssertUnwindSafe(|| {
        fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    })) {
        Ok(Poll::Ready(res)) => Some(res.expect("echo never errors").expect("echo never misses")),
        Ok(Poll::Pending) => panic!("waiter left pending"),
        Err(_) => None,
    }
}

#[test]
fn observer_chunk_end_fires_only_after_that_chunk_is_readable() {
    struct ReadOnEnd {
        chunk_size: usize,
        futures: Arc<Mutex<Vec<Option<EchoFuture>>>>,
        ended: Arc<AtomicUsize>,
    }
    impl LoaderObserver for ReadOnEnd {
        fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
            let start = event.chunk_index * self.chunk_size;
            for slot in start..start + event.key_count {
                let fut = self.futures.lock().unwrap()[slot].take().unwrap();
                let got = pin!(fut).poll(&mut Context::from_waker(Waker::noop()));
                assert_eq!(got, Poll::Ready(Ok(Some(slot as u64))));
            }
            self.ended.fetch_add(1, Ordering::SeqCst);
        }
    }

    // One group (3 chunks), an exact group (4), and several groups (5 and 9).
    for chunks in [3usize, 4, 5, 9] {
        let futures = Arc::new(Mutex::new(Vec::new()));
        let ended = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::with_config_and_observer(
            EchoLoader { panic_on: None },
            LoaderConfig::new().max_batch_size(2),
            ReadOnEnd {
                chunk_size: 2,
                futures: Arc::clone(&futures),
                ended: Arc::clone(&ended),
            },
        );
        let keys = chunks * 2 - 1;
        *futures.lock().unwrap() = (0..keys as u64).map(|k| Some(loader.load(k))).collect();
        let polled = poll_dispatch_catching(&loader).expect("no panic");
        assert_eq!(polled, Poll::Ready(keys));
        assert_eq!(ended.load(Ordering::SeqCst), chunks);
    }
}

#[test]
fn chunked_panics_keep_every_chunk_reported_to_the_observer() {
    struct PanicOnEnd {
        ended: Arc<Mutex<Vec<usize>>>,
        panic_chunk: Option<usize>,
    }
    impl LoaderObserver for PanicOnEnd {
        fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
            self.ended.lock().unwrap().push(event.chunk_index);
            assert_ne!(Some(event.chunk_index), self.panic_chunk, "observer boom");
        }
    }

    // (loader panics on key, observer panics on chunk, chunks reported as ended)
    let cases = [
        (None, Some(1), vec![0, 1]),
        (None, Some(4), vec![0, 1, 2, 3, 4]),
        (Some(8), None, vec![0, 1, 2, 3]),
    ];
    for (panic_on, panic_chunk, want_ended) in cases {
        let ended = Arc::new(Mutex::new(Vec::new()));
        let loader = DataLoader::with_config_and_observer(
            EchoLoader { panic_on },
            LoaderConfig::new().max_batch_size(2),
            PanicOnEnd {
                ended: Arc::clone(&ended),
                panic_chunk,
            },
        );
        let futures: Vec<_> = (0..12).map(|k| loader.load(k)).collect();
        assert!(poll_dispatch_catching(&loader).is_err());
        assert_eq!(*ended.lock().unwrap(), want_ended);
        assert_eq!(loader.cache_len(), 0);
        for (k, fut) in (0u64..).zip(futures) {
            let reported = want_ended.contains(&(usize::try_from(k).unwrap() / 2));
            assert_eq!(settled_value(fut), reported.then_some(k), "key {k}");
        }
    }
}

#[test]
fn observer_elapsed_excludes_waking_waiters() {
    // Instead of a fixed wall-clock sleep, spin inside `wake()` until its own
    // duration strictly exceeds the entire pre-wake interval (`dispatch_start`
    // -> `wake_start`). Because `end.elapsed <= pre_wake` whenever elapsed is
    // captured before waking waiters (and `end.elapsed >= wake_elapsed` if
    // captured after), `end.elapsed < wake_elapsed` is deterministic under any
    // scheduler load without long sleeps.
    struct MeasuringWaker {
        dispatch_start: Instant,
        wake_duration: Mutex<Option<Duration>>,
    }
    impl std::task::Wake for MeasuringWaker {
        fn wake(self: Arc<Self>) {
            let wake_start = Instant::now();
            let pre_wake = wake_start.saturating_duration_since(self.dispatch_start);
            let target = pre_wake + Duration::from_millis(1);
            while wake_start.elapsed() <= target {
                std::thread::yield_now();
            }
            *self.wake_duration.lock().unwrap() = Some(wake_start.elapsed());
        }
    }

    for config in [
        LoaderConfig::new(),
        LoaderConfig::new().max_batch_size(1), // chunked
    ] {
        let observer = RecordingObserver::default();
        let loader = DataLoader::with_config_and_observer(
            EchoLoader { panic_on: None },
            config,
            observer.clone(),
        );
        let mut parked = loader.load(1);
        let _other = loader.load(2);
        let measuring = Arc::new(MeasuringWaker {
            dispatch_start: Instant::now(),
            wake_duration: Mutex::new(None),
        });
        let waker = Waker::from(Arc::clone(&measuring));
        assert!(
            pin!(&mut parked)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(poll_dispatch_catching(&loader).is_ok());
        // Chunk 0 is the one whose waiter ran `MeasuringWaker::wake`.
        let wake_dur = measuring
            .wake_duration
            .lock()
            .unwrap()
            .expect("parked waiter must be woken before on_batch_end");
        let end = &observer.ends()[0];
        assert_eq!(end.chunk_index, 0);
        assert!(
            end.elapsed < wake_dur,
            "chunk 0 of {}: elapsed {:?} was not strictly less than wake duration {:?}",
            end.chunk_count,
            end.elapsed,
            wake_dur
        );
    }
}

#[tokio::test]
async fn observers_compose_on_shared_handles_and_fire_once_each() {
    let [a, b, own] = [(); 3].map(|()| Arc::new(RecordingObserver::default()));
    let ends = || [a.ends().len(), b.ends().len(), own.ends().len()];

    // Another live handle (`dl`), an observer already attached, and `a`
    // attached twice through the registry around `b`.
    let dl = DataLoader::new(EchoLoader { panic_on: None }).with_observer(Arc::clone(&own));
    let registry = LoaderRegistry::new()
        .loader(dl.clone())
        .with_observer(Arc::clone(&a))
        .with_observer(Arc::clone(&b))
        .with_observer(Arc::clone(&a));
    let _f = dl.load(1);
    assert_eq!(registry.dispatch_all().await, 1);
    assert_eq!(ends(), [1, 1, 1]);

    // Same, registering after the observers: `a` is already on the loader.
    let dl = DataLoader::new(EchoLoader { panic_on: None })
        .with_observer(Arc::clone(&own))
        .add_observer(Arc::clone(&a));
    let registry = LoaderRegistry::new()
        .with_observer(Arc::clone(&a))
        .with_observer(Arc::clone(&b))
        .loader_named("users", dl.clone());
    let _f = dl.load(1);
    assert_eq!(registry.dispatch_all().await, 1);
    assert_eq!(ends(), [2, 2, 2]);
    // The fallback name applies although `dl` is shared and was observed.
    assert_eq!(b.ends()[1].loader_name, "users");

    // Names belong to the handle too.
    let renamed = dl.clone().with_name("renamed");
    assert_eq!(renamed.clone().loader_name(), "renamed");
    assert!(dl.loader_name().contains("EchoLoader"));
}

#[tokio::test]
async fn registry_observer_does_not_outlive_its_registry_on_a_shared_loader() {
    let shared = DataLoader::new(EchoLoader { panic_on: None });
    let probes = [(); 2].map(|()| Arc::new(RecordingObserver::default()));
    for (key, probe) in (0u64..).zip(&probes) {
        let registry = LoaderRegistry::new()
            .with_observer(Arc::clone(probe))
            .loader(shared.clone());
        let f = registry.get::<EchoLoader>().unwrap().load(key);
        assert_eq!(registry.dispatch_all().await, 1);
        assert_eq!(f.await, Ok(Some(key)));
    }
    assert_eq!(probes[0].ends().len(), 1);
    assert_eq!(probes[1].ends().len(), 1);
    // Nothing keeps a finished request's probe alive.
    assert_eq!(Arc::strong_count(&probes[0]), 1);
}

/// A loader registered by name reports that name to an observer it brought
/// along itself, whether or not the registry has observers of its own.
#[tokio::test]
async fn registered_name_reaches_an_observer_attached_to_the_loader() {
    let own = Arc::new(RecordingObserver::default());
    let registry = LoaderRegistry::new()
        .loader_named(
            "users",
            DataLoader::new(EchoLoader { panic_on: None }).with_observer(Arc::clone(&own)),
        )
        .loader_named(
            "ignored",
            DataLoader::new(EchoLoader { panic_on: None })
                .with_name("explicit")
                .with_observer(Arc::clone(&own)),
        );
    for name in ["users", "ignored"] {
        let _f = registry.get_named::<EchoLoader>(name).unwrap().load(1);
        assert_eq!(registry.dispatch_all().await, 1);
    }
    let names: Vec<_> = own.ends().into_iter().map(|e| e.loader_name).collect();
    assert_eq!(names, ["users", "explicit"]);
}
