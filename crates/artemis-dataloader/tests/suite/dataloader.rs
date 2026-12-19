//! Integration and concurrency tests for `artemis-dataloader`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use artemis_dataloader::{BatchLoader, DataLoader, Dispatchable, LoaderConfig, LoaderRegistry};
use tokio::sync::{Barrier, Notify};

/// Minimal `std`-only `block_on` executor proving `artemis-dataloader` is
/// genuinely runtime-agnostic.
fn std_block_on<F: Future>(future: F) -> F::Output {
    struct ThreadWaker(thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(future);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => thread::park(),
        }
    }
}

/// Recording batch loader returning `k * 10` for keys where `k % 2 == 0` or all keys
/// depending on configuration.
#[derive(Clone, Default)]
struct RecordingLoader {
    batches: Arc<Mutex<Vec<Vec<u64>>>>,
    skip_odd: bool,
    fail_next: Arc<AtomicBool>,
    fail_always: Arc<AtomicBool>,
}

impl RecordingLoader {
    fn batches(&self) -> Vec<Vec<u64>> {
        self.batches.lock().unwrap().clone()
    }
}

impl BatchLoader for RecordingLoader {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, Self::Value>, Self::Error>> + Send {
        self.batches.lock().unwrap().push(keys.to_vec());

        if self.fail_always.load(Ordering::SeqCst) || self.fail_next.swap(false, Ordering::SeqCst) {
            return std::future::ready(Err("backend unavailable".to_string()));
        }

        let mut map = HashMap::with_capacity(keys.len());
        for &k in keys {
            if self.skip_odd && k % 2 == 1 {
                continue;
            }
            map.insert(k, format!("val-{k}"));
        }
        std::future::ready(Ok(map))
    }
}

#[test]
fn runtime_agnostic_std_executor_works() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend.clone());

    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f3 = loader.load(1); // deduplicated

    assert_eq!(loader.pending_len(), 2);
    assert!(loader.has_pending());
    assert_eq!(loader.batch_loader().batches(), Vec::<Vec<u64>>::new());

    let dispatched = std_block_on(loader.dispatch());
    assert_eq!(dispatched, 2);
    assert!(!loader.has_pending());

    assert_eq!(std_block_on(f1).unwrap().as_deref(), Some("val-1"));
    assert_eq!(std_block_on(f2).unwrap().as_deref(), Some("val-2"));
    assert_eq!(std_block_on(f3).unwrap().as_deref(), Some("val-1"));
    assert_eq!(backend.batches(), vec![vec![1, 2]]);
}

#[tokio::test]
async fn empty_dispatch_does_not_call_backend() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend.clone());

    assert_eq!(loader.dispatch().await, 0);
    assert_eq!(backend.batches(), Vec::<Vec<u64>>::new());
}

#[tokio::test]
async fn missing_keys_resolve_to_none_and_are_cached() {
    let backend = RecordingLoader {
        skip_odd: true,
        ..Default::default()
    };
    let loader = DataLoader::new(backend.clone());

    let f1 = loader.load(1);
    let f2 = loader.load(2);
    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(f1.await.unwrap(), None);
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-2"));

    // Both missing and found keys should now be served from cache.
    assert_eq!(loader.load(1).await.unwrap(), None);
    assert_eq!(loader.load(2).await.unwrap().as_deref(), Some("val-2"));
    assert!(!loader.has_pending());
    assert_eq!(backend.batches().len(), 1);
}

#[tokio::test]
async fn uncached_with_deduplication_coalesces_within_batch_only() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::with_config(
        backend.clone(),
        LoaderConfig::new().caching(false).deduplication(true),
    );

    let a1 = loader.load(10);
    let a2 = loader.load(10);
    let b = loader.load(20);
    assert_eq!(loader.pending_len(), 2);

    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(a1.await.unwrap().as_deref(), Some("val-10"));
    assert_eq!(a2.await.unwrap().as_deref(), Some("val-10"));
    assert_eq!(b.await.unwrap().as_deref(), Some("val-20"));
    assert_eq!(loader.cache_len(), 0);

    // Second wave must re-fetch key 10 since caching is disabled.
    let a3 = loader.load(10);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(a3.await.unwrap().as_deref(), Some("val-10"));
    assert_eq!(backend.batches(), vec![vec![10, 20], vec![10]]);
}

#[tokio::test]
async fn uncached_without_deduplication_resolves_all_duplicate_slots() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::with_config(
        backend.clone(),
        LoaderConfig::new().caching(false).deduplication(false),
    );

    let f1 = loader.load(7);
    let f2 = loader.load(7);
    let f3 = loader.load(8);
    assert_eq!(loader.pending_len(), 3);

    assert_eq!(loader.dispatch().await, 3);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-7"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-7"));
    assert_eq!(f3.await.unwrap().as_deref(), Some("val-8"));
    assert_eq!(backend.batches(), vec![vec![7, 7, 8]]);
}

#[tokio::test]
async fn prime_clear_and_overwrite_behaviour() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend.clone());

    assert!(loader.prime(1, "primed-1".to_string()));
    // Second prime does not overwrite existing entry.
    assert!(!loader.prime(1, "ignored".to_string()));
    assert!(loader.prime_none(2));
    loader.prime_many([
        (3, "primed-3".to_string()),
        (1, "still-ignored".to_string()),
    ]);

    assert_eq!(loader.load(1).await.unwrap().as_deref(), Some("primed-1"));
    assert_eq!(loader.load(2).await.unwrap(), None);
    assert_eq!(loader.load(3).await.unwrap().as_deref(), Some("primed-3"));
    assert_eq!(backend.batches(), Vec::<Vec<u64>>::new());

    // Overwrite updates cache immediately.
    loader.prime_overwrite(1, "overwritten-1".to_string());
    assert_eq!(
        loader.load(1).await.unwrap().as_deref(),
        Some("overwritten-1")
    );

    // Clear single key triggers a fresh batch fetch for that key only.
    loader.clear(&1);
    let f1 = loader.load(1);
    let f3 = loader.load(3);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-1"));
    assert_eq!(f3.await.unwrap().as_deref(), Some("primed-3"));
    assert_eq!(backend.batches(), vec![vec![1]]);

    // Clear all invalidates everything.
    loader.clear_all();
    assert_eq!(loader.cache_len(), 0);
    let f3_fresh = loader.load(3);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f3_fresh.await.unwrap().as_deref(), Some("val-3"));

    // Priming is a no-op when caching is disabled.
    let uncached = DataLoader::with_config(backend, LoaderConfig::new().caching(false));
    assert!(!uncached.prime(1, "x".to_string()));
    assert!(!uncached.prime_none(2));
    uncached.prime_overwrite(1, "y".to_string());
    uncached.prime_many([(1, "z".to_string())]);
    assert_eq!(uncached.cache_len(), 0);
}

#[tokio::test]
async fn load_clear_load_before_dispatch_resolves_both_waiters() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend.clone());

    let f1 = loader.load(5);
    loader.clear(&5);
    let f2 = loader.load(5);

    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-5"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-5"));
}

#[tokio::test]
async fn in_flight_deduplication_and_stale_write_protection() {
    struct GatedLoader {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl BatchLoader for GatedLoader {
        type Key = u64;
        type Value = String;
        type Error = String;

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, String>, String> {
            let call_num = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.entered.notify_one();
            self.release.notified().await;
            Ok(keys
                .iter()
                .map(|&k| (k, format!("call{call_num}-{k}")))
                .collect())
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let loader = DataLoader::new(GatedLoader {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        calls: Arc::clone(&calls),
    });

    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let dispatch_handle = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };

    // Wait until the batch loader is actively in-flight.
    entered.notified().await;

    // Key 1 loaded while in-flight shares the in-flight slot without queuing a new batch.
    let f1_inflight = loader.load(1);
    assert!(!loader.has_pending());

    // Key 2 is overwritten while in-flight: stale result must NOT overwrite primed value.
    loader.prime_overwrite(2, "fresh-2".to_string());

    release.notify_one();
    assert_eq!(dispatch_handle.await.unwrap(), 2);

    assert_eq!(f1.await.unwrap().as_deref(), Some("call1-1"));
    assert_eq!(f1_inflight.await.unwrap().as_deref(), Some("call1-1"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("call1-2"));
    assert_eq!(loader.load(2).await.unwrap().as_deref(), Some("fresh-2"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn max_batch_size_splits_and_executes_chunks_concurrently() {
    struct BarrierLoader {
        barrier: Arc<Barrier>,
        chunk_sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl BatchLoader for BarrierLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
            self.chunk_sizes.lock().unwrap().push(keys.len());
            // All 4 chunks MUST be polled concurrently or this barrier will deadlock.
            self.barrier.wait().await;
            Ok(keys.iter().map(|&k| (k, k * 2)).collect())
        }
    }

    let chunk_sizes = Arc::new(Mutex::new(Vec::new()));
    let loader = DataLoader::with_config(
        BarrierLoader {
            barrier: Arc::new(Barrier::new(4)),
            chunk_sizes: Arc::clone(&chunk_sizes),
        },
        LoaderConfig::new().max_batch_size(3),
    );

    let futs: Vec<_> = (0..10).map(|k| loader.load(k)).collect();
    assert_eq!(loader.dispatch().await, 10);

    for (k, fut) in futs.into_iter().enumerate() {
        assert_eq!(fut.await.unwrap(), Some((k as u64) * 2));
    }

    let mut sizes = chunk_sizes.lock().unwrap().clone();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![1, 3, 3, 3]);
}

#[tokio::test]
async fn max_batch_size_zero_clamps_to_one() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().max_batch_size(0));

    let f1 = loader.load(1);
    let f2 = loader.load(2);
    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-1"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-2"));
    assert_eq!(backend.batches().len(), 2);
    assert!(backend.batches().iter().all(|b| b.len() == 1));
}

#[tokio::test]
async fn load_many_and_load_many_ordered() {
    let backend = RecordingLoader {
        skip_odd: true,
        ..Default::default()
    };
    let loader = DataLoader::new(backend.clone());
    loader.prime(2, "primed-2".to_string());

    let many_fut = loader.load_many([2, 3, 4, 2, 6]);
    let ordered_fut = loader.load_many_ordered([6, 1, 2, 4, 6]);

    // Pending keys should only be unique uncached keys: 3, 4, 6, 1.
    assert_eq!(loader.pending_len(), 4);
    assert_eq!(loader.dispatch().await, 4);

    let map = many_fut.await.unwrap();
    assert_eq!(map.len(), 3);
    assert_eq!(map.get(&2).map(String::as_str), Some("primed-2"));
    assert_eq!(map.get(&4).map(String::as_str), Some("val-4"));
    assert_eq!(map.get(&6).map(String::as_str), Some("val-6"));
    assert!(!map.contains_key(&3));

    let ordered = ordered_fut.await.unwrap();
    assert_eq!(
        ordered,
        vec![
            Some("val-6".to_string()),
            None,
            Some("primed-2".to_string()),
            Some("val-4".to_string()),
            Some("val-6".to_string()),
        ]
    );
}

#[tokio::test]
async fn errors_not_cached_by_default_and_can_be_retried() {
    let backend = RecordingLoader::default();
    backend.fail_next.store(true, Ordering::SeqCst);
    let loader = DataLoader::new(backend.clone());

    let f1 = loader.load(1);
    let f2 = loader.load(2);
    assert_eq!(loader.dispatch().await, 2);
    assert!(f1.await.is_err());
    assert!(f2.await.is_err());
    assert_eq!(loader.cache_len(), 0);

    // Retry succeeds because failed entries were removed from cache.
    let retry = loader.load(1);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(retry.await.unwrap().as_deref(), Some("val-1"));
}

#[tokio::test]
async fn cache_errors_option_caches_failures_until_cleared() {
    let backend = RecordingLoader::default();
    backend.fail_next.store(true, Ordering::SeqCst);
    let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().cache_errors(true));

    let f1 = loader.load(1);
    assert_eq!(loader.dispatch().await, 1);
    assert!(f1.await.is_err());

    // Cached error returns immediately without dispatching.
    assert!(loader.load(1).await.is_err());
    assert!(loader.load_many([1, 2]).await.is_err());
    assert!(loader.load_many_ordered([1, 2]).await.is_err());
    assert_eq!(backend.batches().len(), 1);

    // Clearing allows a fresh retry to succeed.
    loader.clear(&1);
    let fresh = loader.load(1);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(fresh.await.unwrap().as_deref(), Some("val-1"));
}

#[tokio::test]
async fn dropping_one_deduplicated_waiter_still_wakes_others() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend);

    let f1 = loader.load(42);
    let f2 = loader.load(42);
    let f3 = loader.load(42);

    let t1 = tokio::spawn(f1);
    let t2 = tokio::spawn(f2);
    let t3 = tokio::spawn(f3);

    // Give tasks a chance to register their wakers.
    tokio::task::yield_now().await;
    t1.abort();
    let _ = t1.await;

    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(t2.await.unwrap().unwrap().as_deref(), Some("val-42"));
    assert_eq!(t3.await.unwrap().unwrap().as_deref(), Some("val-42"));
}

#[tokio::test]
async fn cancelled_dispatch_cleans_cache_and_aborts_waiter() {
    struct HangingLoader {
        entered: Arc<Notify>,
        allow_finish: Arc<AtomicBool>,
    }

    impl BatchLoader for HangingLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
            self.entered.notify_one();
            if !self.allow_finish.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(keys.iter().map(|&k| (k, k)).collect())
        }
    }

    let entered = Arc::new(Notify::new());
    let allow_finish = Arc::new(AtomicBool::new(false));
    let loader = DataLoader::new(HangingLoader {
        entered: Arc::clone(&entered),
        allow_finish: Arc::clone(&allow_finish),
    });

    let waiter = loader.load(99);
    let dispatch_task = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };

    entered.notified().await;
    dispatch_task.abort();
    let _ = dispatch_task.await;

    // Waiter should panic cleanly when polled rather than deadlocking.
    let panic_res = tokio::spawn(waiter).await;
    assert!(panic_res.is_err());

    // Cache must NOT be poisoned: a subsequent load + dispatch works cleanly.
    allow_finish.store(true, Ordering::SeqCst);
    assert_eq!(loader.cache_len(), 0);
    let fresh = loader.load(99);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(fresh.await.unwrap(), Some(99));
}

#[tokio::test]
async fn registry_type_and_name_lookup_and_concurrent_dispatch_all() {
    struct BarrierStringLoader {
        barrier: Arc<Barrier>,
    }

    impl BatchLoader for BarrierStringLoader {
        type Key = String;
        type Value = usize;
        type Error = ();

        async fn load_batch(&self, keys: &[String]) -> Result<HashMap<String, usize>, ()> {
            self.barrier.wait().await;
            Ok(keys.iter().map(|k| (k.clone(), k.len())).collect())
        }
    }

    struct BarrierIntLoader {
        barrier: Arc<Barrier>,
    }

    impl BatchLoader for BarrierIntLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
            self.barrier.wait().await;
            Ok(keys.iter().map(|&k| (k, k + 1)).collect())
        }
    }

    // Both loaders share a 2-party barrier so `dispatch_all` MUST run them concurrently.
    let barrier = Arc::new(Barrier::new(2));
    let registry = LoaderRegistry::new()
        .loader(DataLoader::new(BarrierStringLoader {
            barrier: Arc::clone(&barrier),
        }))
        .loader_named(
            "ints",
            DataLoader::new(BarrierIntLoader {
                barrier: Arc::clone(&barrier),
            }),
        );

    assert_eq!(registry.len(), 2);
    assert!(!registry.is_empty());
    assert!(!registry.has_pending());

    let str_loader = registry.get::<BarrierStringLoader>().unwrap();
    let int_loader = registry.get_named::<BarrierIntLoader>("ints").unwrap();
    assert!(registry.get_named::<BarrierStringLoader>("ints").is_none());

    let fs = str_loader.load("artemis".to_string());
    let fi = int_loader.load(41);
    assert_eq!(registry.pending_len(), 2);

    let loader_debug = format!("{str_loader:?}");
    assert!(loader_debug.contains("cache_len:"));
    assert!(loader_debug.contains("pending_len: 1"));
    assert!(loader_debug.contains(".."));

    let registry_debug = format!("{registry:?}");
    assert!(registry_debug.contains("len: 2"));
    assert!(registry_debug.contains("pending_len: 2"));
    assert!(registry_debug.contains(".."));

    assert_eq!(registry.dispatch_all().await, 2);
    assert_eq!(fs.await.unwrap(), Some(7));
    assert_eq!(fi.await.unwrap(), Some(42));
    assert_eq!(registry.dispatch_all().await, 0);

    // Exercise Dispatchable trait object on LoaderRegistry.
    let disp: &dyn Dispatchable = &registry;
    assert!(!disp.has_pending());
    assert_eq!(disp.pending_len(), 0);
    assert_eq!(disp.dispatch_boxed().await, 0);

    // Clear all caches without removing loaders from the registry.
    registry.clear_caches();
    assert_eq!(registry.len(), 2);
    assert_eq!(str_loader.cache_len(), 0);
    assert_eq!(int_loader.cache_len(), 0);
}

#[tokio::test]
async fn registry_dispatch_until_empty_drains_secondary_loads() {
    struct PrimaryLoader {
        secondary: DataLoader<RecordingLoader>,
        secondary_futures: Arc<Mutex<Vec<artemis_dataloader::LoadFuture<String, String>>>>,
    }

    impl BatchLoader for PrimaryLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let mut futs = self.secondary_futures.lock().unwrap();
            for &k in keys {
                futs.push(self.secondary.load(k * 10));
            }
            std::future::ready(Ok(keys.iter().map(|&k| (k, k * 10)).collect()))
        }
    }

    let secondary_backend = RecordingLoader::default();
    let secondary = DataLoader::new(secondary_backend.clone());
    let secondary_futures = Arc::new(Mutex::new(Vec::new()));
    let primary = DataLoader::new(PrimaryLoader {
        secondary: secondary.clone(),
        secondary_futures: Arc::clone(&secondary_futures),
    });

    let registry = LoaderRegistry::new().loader(primary).loader(secondary);

    // Empty registry returns 0.
    assert_eq!(registry.dispatch_until_empty().await, 0);

    let p = registry.get::<PrimaryLoader>().unwrap();
    let f1 = p.load(1);
    let f2 = p.load(2);
    assert_eq!(registry.pending_len(), 2);

    // Wave 1 dispatches 2 primary keys, which enqueue 2 secondary keys;
    // wave 2 dispatches those 2 secondary keys; wave 3 sees nothing pending.
    assert_eq!(registry.dispatch_until_empty().await, 4);
    assert!(!registry.has_pending());
    assert_eq!(registry.pending_len(), 0);

    assert_eq!(f1.await.unwrap(), Some(10));
    assert_eq!(f2.await.unwrap(), Some(20));

    let sec_futs = std::mem::take(&mut *secondary_futures.lock().unwrap());
    assert_eq!(sec_futs.len(), 2);
    let mut resolved = Vec::new();
    for fut in sec_futs {
        resolved.push(fut.await.unwrap().unwrap());
    }
    assert_eq!(resolved, vec!["val-10", "val-20"]);
    assert_eq!(secondary_backend.batches(), vec![vec![10, 20]]);
}

#[derive(Clone, Default)]
struct PostLoader(Arc<AtomicUsize>);
impl BatchLoader for PostLoader {
    type Key = u64;
    type Value = u64; // author_id
    type Error = ();
    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(keys
            .iter()
            .map(|&post_id| (post_id, post_id % 5))
            .collect()))
    }
}

#[derive(Clone, Default)]
struct AuthorLoader(Arc<AtomicUsize>);
impl BatchLoader for AuthorLoader {
    type Key = u64;
    type Value = u64; // org_id
    type Error = ();
    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(keys
            .iter()
            .map(|&author_id| (author_id, author_id % 2))
            .collect()))
    }
}

#[derive(Clone, Default)]
struct OrgLoader(Arc<AtomicUsize>);
impl BatchLoader for OrgLoader {
    type Key = u64;
    type Value = String;
    type Error = ();
    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, String>, ()>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(keys
            .iter()
            .map(|&org_id| (org_id, format!("org-{org_id}")))
            .collect()))
    }
}

#[tokio::test]
async fn multi_level_executor_driven_dispatch_simulation() {
    // Models a 3-level GraphQL query:
    // Level 1: fetch posts -> each post has an author_id
    // Level 2: fetch authors -> each author has an org_id
    // Level 3: fetch orgs

    let post_calls = Arc::new(AtomicUsize::new(0));
    let author_calls = Arc::new(AtomicUsize::new(0));
    let org_calls = Arc::new(AtomicUsize::new(0));

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(PostLoader(Arc::clone(&post_calls))))
            .loader(DataLoader::new(AuthorLoader(Arc::clone(&author_calls))))
            .loader(DataLoader::new(OrgLoader(Arc::clone(&org_calls)))),
    );

    // Spawn 25 concurrent field resolvers that traverse all 3 levels.
    let mut handles = Vec::new();
    for post_id in 0..25u64 {
        let reg = Arc::clone(&registry);
        handles.push(tokio::spawn(async move {
            let author_id = reg
                .get::<PostLoader>()
                .unwrap()
                .load(post_id)
                .await
                .unwrap()
                .unwrap();
            let org_id = reg
                .get::<AuthorLoader>()
                .unwrap()
                .load(author_id)
                .await
                .unwrap()
                .unwrap();
            reg.get::<OrgLoader>()
                .unwrap()
                .load(org_id)
                .await
                .unwrap()
                .unwrap()
        }));
    }

    // Executor driver: yield to let all resolvers enqueue the current level, then dispatch_all.
    let mut waves = 0usize;
    loop {
        // Yield several times so all spawned tasks reach their next `.await`.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        if registry.has_pending() {
            registry.dispatch_all().await;
            waves += 1;
        } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
            break;
        }
    }

    let mut results = Vec::new();
    for h in handles {
        results.push(h.await.unwrap());
    }

    assert_eq!(results.len(), 25);
    for (post_id, org_name) in results.iter().enumerate() {
        let expected_org = ((post_id as u64) % 5) % 2;
        assert_eq!(org_name, &format!("org-{expected_org}"));
    }
    // 25 resolvers across 3 levels should collapse into 1 batch per level (3 waves)!
    assert_eq!(waves, 3);
    assert_eq!(post_calls.load(Ordering::SeqCst), 1);
    assert_eq!(author_calls.load(Ordering::SeqCst), 1);
    assert_eq!(org_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn load_many_and_ordered_with_max_batch_size_and_pending_waiters() {
    let backend = RecordingLoader {
        skip_odd: true,
        ..Default::default()
    };
    let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().max_batch_size(3));

    // Enqueue single-batch contiguous load_many and mixed ordered load_many while awaiting
    // concurrently before dispatch fires.
    let many_fut = loader.load_many([0, 1, 2, 3, 4, 5, 2, 4]);
    let ordered_fut = loader.load_many_ordered([4, 6, 7, 0, 8, 6]);

    let t_many = tokio::spawn(many_fut);
    let t_ordered = tokio::spawn(ordered_fut);

    // Let both tasks register their waiters before dispatch.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }

    assert_eq!(loader.dispatch().await, 9);

    let map = t_many.await.unwrap().unwrap();
    assert_eq!(map.len(), 3);
    assert_eq!(map.get(&0).map(String::as_str), Some("val-0"));
    assert_eq!(map.get(&2).map(String::as_str), Some("val-2"));
    assert_eq!(map.get(&4).map(String::as_str), Some("val-4"));
    assert!(!map.contains_key(&1));

    let ordered = t_ordered.await.unwrap().unwrap();
    assert_eq!(
        ordered,
        vec![
            Some("val-4".to_string()),
            Some("val-6".to_string()),
            None,
            Some("val-0".to_string()),
            Some("val-8".to_string()),
            Some("val-6".to_string()),
        ]
    );

    // Subsequent loads hit the resolved lock-free chunk cache without new batches.
    let before = backend.batches().len();
    let warm_map = loader.load_many([0, 1, 6, 8]).await.unwrap();
    assert_eq!(warm_map.len(), 3);
    assert_eq!(warm_map.get(&6).map(String::as_str), Some("val-6"));
    let warm_ord = loader.load_many_ordered([7, 8]).await.unwrap();
    assert_eq!(warm_ord, vec![None, Some("val-8".to_string())]);
    assert_eq!(backend.batches().len(), before);
}

#[tokio::test]
async fn load_many_spanning_multiple_in_flight_batches() {
    struct GatedLoader {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl BatchLoader for GatedLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(keys.iter().map(|&k| (k, k * 10)).collect())
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let loader = DataLoader::new(GatedLoader {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });

    // Wave 1 in flight for key 1.
    let f1 = loader.load(1);
    let wave1 = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };
    entered.notified().await;

    // While wave 1 is in flight, load_many and load_many_ordered reference key 1 (wave 1)
    // AND key 2 (new wave 2) -> exercises the Multi fallback path.
    let many = loader.load_many([1, 2]);
    let ordered = loader.load_many_ordered([2, 1, 2]);

    let wave2 = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };
    entered.notified().await;

    release.notify_waiters();
    assert_eq!(wave1.await.unwrap(), 1);
    assert_eq!(wave2.await.unwrap(), 1);

    assert_eq!(f1.await.unwrap(), Some(10));
    let map = many.await.unwrap();
    assert_eq!(map.get(&1), Some(&10));
    assert_eq!(map.get(&2), Some(&20));
    assert_eq!(ordered.await.unwrap(), vec![Some(20), Some(10), Some(20)]);
}

#[tokio::test]
async fn clear_all_while_batch_in_flight_does_not_collide_batch_ids() {
    struct FailFirstLoader {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl BatchLoader for FailFirstLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, &'static str> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                self.entered.notify_one();
                self.release.notified().await;
                return Err("wave1 failed");
            }
            Ok(keys.iter().map(|&k| (k, k + 100)).collect())
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let loader = DataLoader::new(FailFirstLoader {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        calls: Arc::new(AtomicUsize::new(0)),
    });

    let f_old = loader.load(1);
    let wave1 = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };
    entered.notified().await;

    // Clear all while wave 1 is in flight, then enqueue key 1 again in wave 2.
    loader.clear_all();
    let f_new = loader.load(1);

    // Let wave 1 fail: its error cleanup must NOT remove wave 2's cache entry!
    release.notify_one();
    assert_eq!(wave1.await.unwrap(), 1);
    assert!(f_old.await.is_err());

    // Wave 2 resolves cleanly and populates the cache.
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f_new.await.unwrap(), Some(101));
    assert_eq!(loader.load(1).await.unwrap(), Some(101));
    assert!(!loader.has_pending());
}

#[tokio::test]
async fn chunked_dispatch_partial_async_and_partial_error() {
    // 1. Chunk 0 completes immediately while chunk 1 yields Pending: chunk 0's
    //    waiters must resolve before chunk 1 is released (`flush_unified_prefix`).
    struct FirstSyncSecondAsync {
        second_entered: Arc<Notify>,
        release_second: Arc<Notify>,
    }

    impl BatchLoader for FirstSyncSecondAsync {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, &'static str>> + Send {
            let map: HashMap<u64, u64> = keys.iter().map(|&k| (k, k * 10)).collect();
            let is_second = keys.contains(&2);
            let entered = Arc::clone(&self.second_entered);
            let release = Arc::clone(&self.release_second);
            async move {
                if is_second {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(map)
            }
        }
    }

    // 2. Chunk 0 succeeds while chunk 1 fails on the first poll: partial error
    //    isolation must keep chunk 0 Ok and fail/evict chunk 1.
    struct FailSecondChunk {
        fail_two: Arc<AtomicBool>,
    }

    impl BatchLoader for FailSecondChunk {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, &'static str>> + Send {
            if self.fail_two.load(Ordering::SeqCst) && keys.contains(&2) {
                return std::future::ready(Err("chunk 1 failed"));
            }
            let map: HashMap<u64, u64> = keys.iter().map(|&k| (k, k * 10)).collect();
            std::future::ready(Ok(map))
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let loader = DataLoader::with_config(
        FirstSyncSecondAsync {
            second_entered: Arc::clone(&entered),
            release_second: Arc::clone(&release),
        },
        LoaderConfig::new().max_batch_size(2),
    );

    let f0 = loader.load(0);
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f3 = loader.load(3);

    let dispatch_task = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };

    entered.notified().await;
    // Chunk 0 must already be resolved while chunk 1 is still blocked.
    assert_eq!(f0.await.unwrap(), Some(0));
    assert_eq!(f1.await.unwrap(), Some(10));

    release.notify_one();
    assert_eq!(dispatch_task.await.unwrap(), 4);
    assert_eq!(f2.await.unwrap(), Some(20));
    assert_eq!(f3.await.unwrap(), Some(30));

    let fail_two = Arc::new(AtomicBool::new(true));
    let loader = DataLoader::with_config(
        FailSecondChunk {
            fail_two: Arc::clone(&fail_two),
        },
        LoaderConfig::new().max_batch_size(2),
    );

    let f0 = loader.load(0);
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f3 = loader.load(3);

    assert_eq!(loader.dispatch().await, 4);
    assert_eq!(f0.await.unwrap(), Some(0));
    assert_eq!(f1.await.unwrap(), Some(10));
    assert_eq!(f2.await, Err("chunk 1 failed"));
    assert_eq!(f3.await, Err("chunk 1 failed"));

    // Failed chunk keys were evicted and can be retried cleanly.
    fail_two.store(false, Ordering::SeqCst);
    let retry = loader.load(2);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(retry.await.unwrap(), Some(20));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_poll_and_dispatch_no_missed_wakeups() {
    #[derive(Clone, Copy)]
    struct FastIdentity;

    impl BatchLoader for FastIdentity {
        type Key = u64;
        type Value = u64;
        type Error = ();

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let map = keys.iter().map(|&k| (k, k.wrapping_mul(31))).collect();
            std::future::ready(Ok(map))
        }
    }

    let run = async {
        for round in 0..80 {
            let config = if round % 2 == 0 {
                LoaderConfig::new()
            } else {
                LoaderConfig::new().max_batch_size(16)
            };
            let loader = DataLoader::with_config(FastIdentity, config);

            let mut handles = Vec::with_capacity(64);
            for k in 0..64u64 {
                let l = loader.clone();
                handles.push(tokio::spawn(async move {
                    l.load(k % 32).await.unwrap().unwrap()
                }));
            }

            loop {
                tokio::task::yield_now().await;
                if loader.has_pending() {
                    loader.dispatch().await;
                } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    break;
                }
            }

            for (idx, h) in handles.into_iter().enumerate() {
                let k = (idx as u64) % 32;
                assert_eq!(h.await.unwrap(), k.wrapping_mul(31));
            }
        }
    };

    tokio::time::timeout(std::time::Duration::from_secs(10), run)
        .await
        .expect("concurrent poll/dispatch deadlocked (missed wakeup)");
}

/// Found by model-checking the key/cache lifecycle (`spec/KeyCache.tla`):
/// `prime_overwrite` on a still-queued key followed by `clear` and a second
/// `load` queues the key twice in one batch. Both waiters must get the value.
#[tokio::test]
async fn load_prime_overwrite_clear_load_before_dispatch_resolves_both_waiters() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::new(backend.clone());

    let f1 = loader.load(5);
    loader.prime_overwrite(5, "primed-5".to_string());
    loader.clear(&5);
    let f2 = loader.load(5);

    assert_eq!(loader.dispatch().await, 2);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-5"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-5"));
    // The cache must not remember a false "missing" for a key the backend returned.
    assert_eq!(loader.load(5).await.unwrap().as_deref(), Some("val-5"));
}

/// Same lifecycle through the `max_batch_size` path: the duplicate lands in one chunk.
#[tokio::test]
async fn load_prime_overwrite_clear_load_resolves_both_waiters_when_chunked() {
    let backend = RecordingLoader::default();
    let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().max_batch_size(2));

    let f1 = loader.load(5);
    loader.prime_overwrite(5, "primed-5".to_string());
    loader.clear(&5);
    let f2 = loader.load(5);
    let f3 = loader.load(6);

    assert_eq!(loader.dispatch().await, 3);
    assert_eq!(f1.await.unwrap().as_deref(), Some("val-5"));
    assert_eq!(f2.await.unwrap().as_deref(), Some("val-5"));
    assert_eq!(f3.await.unwrap().as_deref(), Some("val-6"));
}

#[tokio::test]
async fn registry_spills_past_inline_limits_and_dispatches_concurrently() {
    struct SharedBarrierLoader {
        id: u64,
        barrier: Arc<Barrier>,
    }

    impl BatchLoader for SharedBarrierLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, ()> {
            self.barrier.wait().await;
            Ok(keys.iter().map(|&k| (k, k + self.id * 1_000)).collect())
        }
    }

    // 10 loaders (exceeds SMALL_REGISTRY_LIMIT = 8) and 6 pending loaders
    // concurrently (exceeds INLINE_JOIN_CAP = 4).
    let barrier = Arc::new(Barrier::new(6));
    let mut registry = LoaderRegistry::new();
    registry.register(DataLoader::new(RecordingLoader::default()));
    for i in 0..9u64 {
        registry.register_named(
            format!("loader-{i}"),
            DataLoader::new(SharedBarrierLoader {
                id: i,
                barrier: Arc::clone(&barrier),
            }),
        );
    }
    assert_eq!(registry.len(), 10);

    // Replacing a named loader after crossing SMALL_REGISTRY_LIMIT updates it in place.
    registry.register_named(
        "loader-0",
        DataLoader::new(SharedBarrierLoader {
            id: 99,
            barrier: Arc::clone(&barrier),
        }),
    );
    assert_eq!(registry.len(), 10);
    assert!(registry.get::<RecordingLoader>().is_some());

    let mut futs = Vec::new();
    for i in 0..6u64 {
        let loader = registry
            .get_named::<SharedBarrierLoader>(&format!("loader-{i}"))
            .unwrap();
        futs.push((i, loader.load(i + 1)));
    }

    assert_eq!(registry.dispatch_all().await, 6);
    for (i, fut) in futs {
        let expected_id = if i == 0 { 99 } else { i };
        assert_eq!(fut.await.unwrap(), Some((i + 1) + expected_id * 1_000));
    }
}

#[tokio::test]
async fn chunked_dispatch_multi_group_concurrent_barrier_and_mid_group_pending() {
    struct MultiGroupBarrierLoader {
        barrier: Arc<Barrier>,
    }

    impl BatchLoader for MultiGroupBarrierLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, u64>, &'static str> {
            self.barrier.wait().await;
            Ok(keys.iter().map(|&k| (k, k * 3)).collect())
        }
    }

    struct MixedGroupLoader {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl BatchLoader for MixedGroupLoader {
        type Key = u64;
        type Value = u64;
        type Error = &'static str;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, &'static str>> + Send {
            let map: HashMap<u64, u64> = keys.iter().map(|&k| (k, k * 10)).collect();
            let is_pending = keys.contains(&10);
            let is_err = keys.contains(&12);
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            async move {
                if is_err {
                    return Err("chunk 6 failed");
                }
                if is_pending {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(map)
            }
        }
    }

    // 10 chunks across 3 groups (4 + 4 + 2) must all run concurrently.
    let loader = DataLoader::with_config(
        MultiGroupBarrierLoader {
            barrier: Arc::new(Barrier::new(10)),
        },
        LoaderConfig::new().max_batch_size(2),
    );
    let futs: Vec<_> = (0..20u64).map(|k| loader.load(k)).collect();
    assert_eq!(loader.dispatch().await, 20);
    for (k, fut) in futs.into_iter().enumerate() {
        assert_eq!(fut.await.unwrap(), Some((k as u64) * 3));
    }

    // Group 0 (chunks 0..4) finishes synchronously, group 1 chunk 5 yields Pending,
    // group 1 chunk 6 returns Err: group 0 prefix must flush immediately while chunk 5 waits.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let loader = DataLoader::with_config(
        MixedGroupLoader {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        },
        LoaderConfig::new().max_batch_size(2),
    );

    let futs: Vec<_> = (0..16u64).map(|k| loader.load(k)).collect();
    let dispatch_task = {
        let loader = loader.clone();
        tokio::spawn(async move { loader.dispatch().await })
    };

    entered.notified().await;
    // Group 0 (keys 0..8) and chunk 4 (keys 8..10) must already be readable.
    let mut futs = futs.into_iter();
    for k in 0..10u64 {
        assert_eq!(futs.next().unwrap().await.unwrap(), Some(k * 10));
    }

    release.notify_one();
    assert_eq!(dispatch_task.await.unwrap(), 16);
    // Chunk 5 (keys 10..12) succeeds after release, chunk 6 (keys 12..14) errors, chunk 7 succeeds.
    assert_eq!(futs.next().unwrap().await.unwrap(), Some(100));
    assert_eq!(futs.next().unwrap().await.unwrap(), Some(110));
    assert_eq!(futs.next().unwrap().await, Err("chunk 6 failed"));
    assert_eq!(futs.next().unwrap().await, Err("chunk 6 failed"));
    assert_eq!(futs.next().unwrap().await.unwrap(), Some(140));
    assert_eq!(futs.next().unwrap().await.unwrap(), Some(150));
}

#[tokio::test]
async fn prime_clear_overwrite_slot_reuse_preserves_values() {
    let loader = DataLoader::new(RecordingLoader::default());
    for round in 0..5u64 {
        assert!(loader.prime(1, format!("v1-{round}")));
        assert!(loader.prime_none(2));
        assert_eq!(
            loader.load(1).await.unwrap().as_deref(),
            Some(format!("v1-{round}").as_str())
        );
        assert_eq!(loader.load(2).await.unwrap(), None);

        loader.prime_overwrite(1, format!("ov1-{round}"));
        loader.prime_overwrite(2, format!("ov2-{round}"));
        assert_eq!(
            loader.load(1).await.unwrap().as_deref(),
            Some(format!("ov1-{round}").as_str())
        );
        assert_eq!(
            loader.load(2).await.unwrap().as_deref(),
            Some(format!("ov2-{round}").as_str())
        );

        loader.clear(&1);
        loader.clear(&2);
        assert_eq!(loader.cache_len(), 0);
    }
}
