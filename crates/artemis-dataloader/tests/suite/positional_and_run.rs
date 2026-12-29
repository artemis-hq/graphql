//! Integration tests for [`PositionalBatchLoader`], [`Positional`],
//! [`DataLoader::run_with_dispatch`], and [`LoaderRegistry::run_with_dispatch`].

use std::collections::HashMap;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use artemis_dataloader::{
    BatchLoader, DataLoader, LoaderConfig, LoaderRegistry, Positional, PositionalBatchLoader,
};
use tokio::sync::Notify;

/// Minimal `std`-only `block_on` executor proving `run_with_dispatch` is
/// completely runtime-agnostic.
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

#[derive(Clone, Default)]
struct RecordingPositionalLoader {
    batches: Arc<Mutex<Vec<Vec<u64>>>>,
    skip_odd: bool,
    fail_next: Arc<AtomicBool>,
    fail_always: Arc<AtomicBool>,
    panic_next: Arc<AtomicBool>,
}

impl RecordingPositionalLoader {
    fn batches(&self) -> Vec<Vec<u64>> {
        self.batches.lock().unwrap().clone()
    }
}

impl PositionalBatchLoader for RecordingPositionalLoader {
    type Key = u64;
    type Value = String;
    type Error = String;

    fn load_batch_positional(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<Vec<Option<String>>, String>> + Send {
        self.batches.lock().unwrap().push(keys.to_vec());
        assert!(
            !self.panic_next.swap(false, Ordering::SeqCst),
            "positional loader panic"
        );
        if self.fail_always.load(Ordering::SeqCst) || self.fail_next.swap(false, Ordering::SeqCst) {
            return std::future::ready(Err("positional failure".to_owned()));
        }
        let values = keys
            .iter()
            .map(|&k| {
                if self.skip_odd && k % 2 == 1 {
                    None
                } else {
                    Some(format!("val-{k}"))
                }
            })
            .collect();
        std::future::ready(Ok(values))
    }
}

// ============================================================================
// PositionalBatchLoader tests
// ============================================================================

#[tokio::test]
async fn positional_basic_load_load_many_ordered_missing_dedup_and_cache() {
    let backend = RecordingPositionalLoader {
        skip_odd: true,
        ..Default::default()
    };
    let loader = DataLoader::from_positional(backend.clone());

    // Single loads with duplicates and missing (odd) keys.
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f2_dup = loader.load(2);
    let f4 = loader.load(4);
    assert_eq!(loader.pending_len(), 3);

    assert_eq!(loader.dispatch().await, 3);
    assert_eq!(f1.await.unwrap(), None);
    assert_eq!(f2.await.unwrap(), Some("val-2".to_owned()));
    assert_eq!(f2_dup.await.unwrap(), Some("val-2".to_owned()));
    assert_eq!(f4.await.unwrap(), Some("val-4".to_owned()));
    assert_eq!(backend.batches(), vec![vec![1, 2, 4]]);

    // Cache hit across waves: keys 1, 2, 4 should not hit the backend again.
    let many_fut = loader.load_many([2, 3, 4, 6, 6]);
    let ordered_fut = loader.load_many_ordered([6, 1, 5, 2, 6]);
    assert_eq!(loader.pending_len(), 3); // only 3, 6, 5 are uncached

    assert_eq!(loader.dispatch().await, 3);
    let many = many_fut.await.unwrap();
    assert_eq!(
        many,
        HashMap::from([
            (2, "val-2".to_owned()),
            (4, "val-4".to_owned()),
            (6, "val-6".to_owned()),
        ])
    );
    let ordered = ordered_fut.await.unwrap();
    assert_eq!(
        ordered,
        vec![
            Some("val-6".to_owned()),
            None,
            None,
            Some("val-2".to_owned()),
            Some("val-6".to_owned()),
        ]
    );
    assert_eq!(backend.batches(), vec![vec![1, 2, 4], vec![3, 6, 5]]);
}

#[tokio::test]
async fn positional_duplicate_keys_without_dedup_map_positionally() {
    struct IndexTaggedLoader;

    impl PositionalBatchLoader for IndexTaggedLoader {
        type Key = u64;
        type Value = (usize, u64);
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<(usize, u64)>>, Self::Error>> + Send {
            let out = keys
                .iter()
                .enumerate()
                .map(|(idx, &k)| Some((idx, k)))
                .collect();
            std::future::ready(Ok(out))
        }
    }

    let loader = DataLoader::from_positional_with_config(
        IndexTaggedLoader,
        LoaderConfig::new().caching(false).deduplication(false),
    );
    let a = loader.load(7);
    let b = loader.load(8);
    let c = loader.load(7);

    assert_eq!(loader.dispatch().await, 3);
    assert_eq!(a.await.unwrap(), Some((0, 7)));
    assert_eq!(b.await.unwrap(), Some((1, 8)));
    assert_eq!(c.await.unwrap(), Some((2, 7)));
}

#[tokio::test]
async fn positional_max_batch_size_chunking_sync_unified_and_multi_group() {
    let backend = RecordingPositionalLoader {
        skip_odd: true,
        ..Default::default()
    };
    // 11 keys with max_batch_size(2) -> 6 chunks (> CHUNK_GROUP_SIZE = 4),
    // exercising the multi-group Unified path end-to-end.
    let loader = DataLoader::from_positional_with_config(
        backend.clone(),
        LoaderConfig::new().max_batch_size(2),
    );

    let keys: Vec<u64> = (0..11).collect();
    let ordered_fut = loader.load_many_ordered(keys.clone());
    assert_eq!(loader.dispatch().await, 11);

    let got = ordered_fut.await.unwrap();
    let expected: Vec<Option<String>> = keys
        .iter()
        .map(|&k| (k % 2 == 0).then(|| format!("val-{k}")))
        .collect();
    assert_eq!(got, expected);
    assert_eq!(
        backend.batches(),
        vec![
            vec![0, 1],
            vec![2, 3],
            vec![4, 5],
            vec![6, 7],
            vec![8, 9],
            vec![10],
        ]
    );
}

#[tokio::test]
async fn positional_max_batch_size_async_chunked_mode_with_partial_error() {
    struct AsyncChunkPositionalLoader {
        fail_chunk_key: u64,
        gate: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl PositionalBatchLoader for AsyncChunkPositionalLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, String>> + Send {
            let fail = keys.contains(&self.fail_chunk_key);
            let is_delayed = keys.contains(&0);
            let gate = Arc::clone(&self.gate);
            let keys_owned = keys.to_vec();
            self.calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if is_delayed {
                    gate.notified().await;
                }
                if fail {
                    return Err("chunk boom".to_owned());
                }
                Ok(keys_owned
                    .into_iter()
                    .map(|k| (k != 5).then_some(k * 10))
                    .collect())
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let loader = DataLoader::from_positional_with_config(
        AsyncChunkPositionalLoader {
            fail_chunk_key: 2,
            gate: Arc::clone(&gate),
            calls: Arc::clone(&calls),
        },
        LoaderConfig::new().max_batch_size(2),
    );

    // Chunk 0: [0, 1] (async Pending -> switches Unified -> Chunked)
    // Chunk 1: [2, 3] (Err)
    // Chunk 2: [4, 5] (Ok([Some(40), None]))
    let f0 = loader.load(0);
    let f1 = loader.load(1);
    let f2 = loader.load(2);
    let f3 = loader.load(3);
    let f4 = loader.load(4);
    let f5 = loader.load(5);

    let dispatch = loader.dispatch();
    let release = async {
        tokio::task::yield_now().await;
        gate.notify_one();
    };
    let (dispatched, ()) = tokio::join!(dispatch, release);
    assert_eq!(dispatched, 6);
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    assert_eq!(f0.await.unwrap(), Some(0));
    assert_eq!(f1.await.unwrap(), Some(10));
    assert_eq!(f2.await, Err("chunk boom".to_owned()));
    assert_eq!(f3.await, Err("chunk boom".to_owned()));
    assert_eq!(f4.await.unwrap(), Some(40));
    assert_eq!(f5.await.unwrap(), None);

    // Failed chunk keys (2, 3) were evicted from cache because cache_errors == false.
    assert_eq!(loader.cache_len(), 4);
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn positional_short_and_overlong_vec_normalization_single_and_chunked() {
    #[derive(Clone)]
    struct VariableLenLoader {
        mode: &'static str,
        dropped_extra: Arc<AtomicUsize>,
    }

    #[derive(Clone, Debug)]
    struct DropTracked {
        val: u64,
        drops: Option<Arc<AtomicUsize>>,
    }

    impl PartialEq for DropTracked {
        fn eq(&self, other: &Self) -> bool {
            self.val == other.val
        }
    }

    impl Eq for DropTracked {}

    impl Drop for DropTracked {
        fn drop(&mut self) {
            if let Some(counter) = &self.drops {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl PositionalBatchLoader for VariableLenLoader {
        type Key = u64;
        type Value = DropTracked;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<DropTracked>>, Self::Error>> + Send {
            let out = match self.mode {
                "short" => {
                    // Return only the first element (trailing keys must become Ok(None)).
                    keys.first()
                        .map(|&k| {
                            Some(DropTracked {
                                val: k * 10,
                                drops: None,
                            })
                        })
                        .into_iter()
                        .collect()
                }
                "long" => {
                    // Return all keys plus 2 extra elements (extras must be ignored & dropped).
                    let mut v: Vec<Option<DropTracked>> = keys
                        .iter()
                        .map(|&k| {
                            Some(DropTracked {
                                val: k * 10,
                                drops: None,
                            })
                        })
                        .collect();
                    v.push(Some(DropTracked {
                        val: 999,
                        drops: Some(Arc::clone(&self.dropped_extra)),
                    }));
                    v.push(Some(DropTracked {
                        val: 1000,
                        drops: Some(Arc::clone(&self.dropped_extra)),
                    }));
                    v
                }
                _ => unreachable!(),
            };
            std::future::ready(Ok(out))
        }
    }

    // 1. Short Vec, single batch
    let short_single = DataLoader::from_positional(VariableLenLoader {
        mode: "short",
        dropped_extra: Arc::new(AtomicUsize::new(0)),
    });
    let res = short_single
        .run_with_dispatch(short_single.load_many_ordered([1, 2, 3]))
        .await
        .unwrap();
    assert_eq!(
        res,
        vec![
            Some(DropTracked {
                val: 10,
                drops: None
            }),
            None,
            None,
        ]
    );

    // 2. Short Vec, chunked (Unified path)
    let short_chunked = DataLoader::from_positional_with_config(
        VariableLenLoader {
            mode: "short",
            dropped_extra: Arc::new(AtomicUsize::new(0)),
        },
        LoaderConfig::new().max_batch_size(2),
    );
    let res = short_chunked
        .run_with_dispatch(short_chunked.load_many_ordered([1, 2, 3, 4]))
        .await
        .unwrap();
    assert_eq!(
        res,
        vec![
            Some(DropTracked {
                val: 10,
                drops: None
            }),
            None,
            Some(DropTracked {
                val: 30,
                drops: None
            }),
            None,
        ]
    );

    // 3. Over-long Vec, single batch: extra elements dropped immediately on settlement
    let dropped_single = Arc::new(AtomicUsize::new(0));
    let long_single = DataLoader::from_positional(VariableLenLoader {
        mode: "long",
        dropped_extra: Arc::clone(&dropped_single),
    });
    let res = long_single
        .run_with_dispatch(long_single.load_many_ordered([1, 2]))
        .await
        .unwrap();
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].as_ref().unwrap().val, 10);
    assert_eq!(res[1].as_ref().unwrap().val, 20);
    assert_eq!(
        dropped_single.load(Ordering::SeqCst),
        2,
        "over-long trailing elements should be dropped immediately"
    );

    // 4. Over-long Vec, chunked (Unified path): extra elements per chunk dropped
    let dropped_chunked = Arc::new(AtomicUsize::new(0));
    let long_chunked = DataLoader::from_positional_with_config(
        VariableLenLoader {
            mode: "long",
            dropped_extra: Arc::clone(&dropped_chunked),
        },
        LoaderConfig::new().max_batch_size(2),
    );
    let res = long_chunked
        .run_with_dispatch(long_chunked.load_many_ordered([1, 2, 3, 4]))
        .await
        .unwrap();
    assert_eq!(
        res.iter()
            .map(|v| v.as_ref().unwrap().val)
            .collect::<Vec<_>>(),
        vec![10, 20, 30, 40]
    );
    assert_eq!(
        dropped_chunked.load(Ordering::SeqCst),
        4,
        "2 extra elements per chunk across 2 chunks should be dropped"
    );
}

#[tokio::test]
async fn positional_error_caching_and_panic_cleanup_leaves_cache_unpoisoned() {
    // 1. Default cache_errors = false evicts failed keys so retry succeeds.
    let backend = RecordingPositionalLoader::default();
    backend.fail_next.store(true, Ordering::SeqCst);
    let loader = DataLoader::from_positional(backend.clone());

    let f1 = loader.load(10);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f1.await, Err("positional failure".to_owned()));
    assert_eq!(loader.cache_len(), 0);

    let f1_retry = loader.load(10);
    assert_eq!(loader.dispatch().await, 1);
    assert_eq!(f1_retry.await.unwrap(), Some("val-10".to_owned()));

    // 2. cache_errors = true caches the error without hitting backend again.
    let err_backend = RecordingPositionalLoader::default();
    err_backend.fail_next.store(true, Ordering::SeqCst);
    let err_loader = DataLoader::from_positional_with_config(
        err_backend.clone(),
        LoaderConfig::new().cache_errors(true),
    );
    let e1 = err_loader.load(1);
    assert_eq!(err_loader.dispatch().await, 1);
    assert_eq!(e1.await, Err("positional failure".to_owned()));
    assert_eq!(
        err_loader.load(1).await,
        Err("positional failure".to_owned())
    );
    assert_eq!(err_backend.batches().len(), 1);

    // 3. Panic inside load_batch_positional cleans up pending cache entries
    // and aborts unresolved waiters without poisoning the loader.
    let panic_backend = RecordingPositionalLoader::default();
    panic_backend.panic_next.store(true, Ordering::SeqCst);
    let panic_loader = DataLoader::from_positional(panic_backend.clone());

    let aborted_fut = panic_loader.load(42);
    let panic_res = tokio::spawn({
        let loader = panic_loader.clone();
        async move { loader.dispatch().await }
    })
    .await;
    assert!(panic_res.is_err(), "dispatch task should panic");
    assert_eq!(
        panic_loader.cache_len(),
        0,
        "panic must clean up pending cache entries"
    );

    // Waiter from the panicked batch panics with aborted instead of hanging.
    let aborted = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut pinned = pin!(aborted_fut);
        pinned.as_mut().poll(&mut cx)
    }));
    assert!(aborted.is_err());

    // Subsequent loads succeed cleanly.
    let recovered = panic_loader.run_with_dispatch(panic_loader.load(42)).await;
    assert_eq!(recovered.unwrap(), Some("val-42".to_owned()));
}

#[tokio::test]
async fn positional_zero_hashing_during_dispatch() {
    #[derive(Clone)]
    struct HashCountingKey {
        id: u64,
        hashes: Arc<AtomicUsize>,
    }

    impl PartialEq for HashCountingKey {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }

    impl Eq for HashCountingKey {}

    impl Hash for HashCountingKey {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.hashes.fetch_add(1, Ordering::SeqCst);
            self.id.hash(state);
        }
    }

    struct EchoPositional;

    impl PositionalBatchLoader for EchoPositional {
        type Key = HashCountingKey;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[HashCountingKey],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            std::future::ready(Ok(keys.iter().map(|k| Some(k.id * 3)).collect()))
        }
    }

    // Test both single-batch and chunked (Unified) paths!
    for max_batch_size in [None, Some(4)] {
        let hashes = Arc::new(AtomicUsize::new(0));
        let mut config = LoaderConfig::new();
        if let Some(limit) = max_batch_size {
            config = config.max_batch_size(limit);
        }
        let loader = DataLoader::from_positional_with_config(EchoPositional, config);

        let keys: Vec<HashCountingKey> = (0..16)
            .map(|id| HashCountingKey {
                id,
                hashes: Arc::clone(&hashes),
            })
            .collect();
        let fut = loader.load_many_ordered(keys);

        let hashes_before_dispatch = hashes.load(Ordering::SeqCst);
        assert_eq!(loader.dispatch().await, 16);
        let hashes_after_dispatch = hashes.load(Ordering::SeqCst);

        assert_eq!(
            hashes_after_dispatch, hashes_before_dispatch,
            "PositionalBatchLoader dispatch must perform ZERO key hashes (max_batch_size={max_batch_size:?})"
        );
        let values = fut.await.unwrap();
        assert_eq!(values, (0..16).map(|id| Some(id * 3)).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn positional_wrapper_methods_and_batch_loader_fallback() {
    let backend = RecordingPositionalLoader::default();
    let wrapped = Positional::new(backend.clone());
    assert_eq!(wrapped.inner().batches().len(), 0);

    // Calling BatchLoader::load_batch directly on Positional<L> works as fallback.
    let map = wrapped.load_batch(&[1, 2, 1]).await.unwrap();
    assert_eq!(
        map,
        HashMap::from([(1, "val-1".to_owned()), (2, "val-2".to_owned())])
    );

    let unwrapped = wrapped.into_inner();
    assert_eq!(unwrapped.batches(), vec![vec![1, 2, 1]]);
}

#[tokio::test]
async fn positional_chained_cross_loader_dispatch() {
    struct LeafPositional {
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl PositionalBatchLoader for LeafPositional {
        type Key = u64;
        type Value = String;
        type Error = String;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<String>>, String>> + Send {
            self.batches.lock().unwrap().push(keys.to_vec());
            let values = keys.iter().map(|&k| Some(format!("leaf-{k}"))).collect();
            std::future::ready(Ok(values))
        }
    }

    struct RootPositional {
        leaf: OnceLock<Weak<LoaderRegistry>>,
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl PositionalBatchLoader for RootPositional {
        type Key = u64;
        type Value = String;
        type Error = String;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<String>>, String>> + Send {
            self.batches.lock().unwrap().push(keys.to_vec());
            let keys_owned = keys.to_vec();
            let reg = self
                .leaf
                .get()
                .expect("registry wired")
                .upgrade()
                .expect("registry alive");
            async move {
                let leaf_loader = reg
                    .get::<Positional<LeafPositional>>()
                    .expect("leaf positional loader registered");
                let child_keys: Vec<u64> = keys_owned.iter().map(|&k| k * 100).collect();
                let children = leaf_loader.load_many_ordered(child_keys).await?;
                Ok(keys_owned
                    .into_iter()
                    .zip(children)
                    .map(|(k, child)| child.map(|c| format!("root-{k}({c})")))
                    .collect())
            }
        }
    }

    let root_batches = Arc::new(Mutex::new(Vec::new()));
    let leaf_batches = Arc::new(Mutex::new(Vec::new()));

    let root_loader = DataLoader::from_positional(RootPositional {
        leaf: OnceLock::new(),
        batches: Arc::clone(&root_batches),
    });
    let leaf_loader = DataLoader::from_positional(LeafPositional {
        batches: Arc::clone(&leaf_batches),
    });

    let mut reg = LoaderRegistry::new();
    reg.register(root_loader);
    reg.register(leaf_loader);
    let reg = Arc::new(reg);

    reg.get::<Positional<RootPositional>>()
        .unwrap()
        .batch_loader()
        .inner()
        .leaf
        .set(Arc::downgrade(&reg))
        .ok();

    let result = reg
        .run_with_dispatch(async {
            let root = reg.get::<Positional<RootPositional>>().unwrap();
            tokio::join!(root.load(1), root.load(2))
        })
        .await;

    assert_eq!(result.0.unwrap(), Some("root-1(leaf-100)".to_owned()));
    assert_eq!(result.1.unwrap(), Some("root-2(leaf-200)".to_owned()));
    let mut root_b = root_batches.lock().unwrap().clone();
    assert_eq!(root_b.len(), 1);
    root_b[0].sort_unstable();
    assert_eq!(root_b[0], vec![1, 2]);
    let mut leaf_b = leaf_batches.lock().unwrap().clone();
    assert_eq!(leaf_b.len(), 1);
    leaf_b[0].sort_unstable();
    assert_eq!(leaf_b[0], vec![100, 200]);
}

// ============================================================================
// run_with_dispatch tests
// ============================================================================

#[tokio::test]
async fn loader_run_with_dispatch_single_and_join_coalesce_into_one_batch() {
    let backend = RecordingPositionalLoader::default();
    let loader = DataLoader::from_positional(backend.clone());

    let single = loader.run_with_dispatch(loader.load(1)).await.unwrap();
    assert_eq!(single, Some("val-1".to_owned()));
    assert_eq!(backend.batches(), vec![vec![1]]);

    let (a, b) = loader
        .run_with_dispatch(async { tokio::join!(loader.load(2), loader.load(3)) })
        .await;
    assert_eq!(a.unwrap(), Some("val-2".to_owned()));
    assert_eq!(b.unwrap(), Some("val-3".to_owned()));
    let mut batches = backend.batches();
    assert_eq!(
        batches.len(),
        2,
        "concurrent sibling loads must coalesce into a single batch"
    );
    assert_eq!(batches[0], vec![1]);
    batches[1].sort_unstable();
    assert_eq!(batches[1], vec![2, 3]);
}

#[test]
fn run_with_dispatch_is_runtime_agnostic_with_std_block_on() {
    let backend = RecordingPositionalLoader::default();
    let loader = DataLoader::from_positional(backend.clone());

    // Local !Send future (holds an Rc) works on a std-only executor.
    let local_tag = Rc::new("tag");
    let res = std_block_on(loader.run_with_dispatch(async {
        let a = loader.load(10);
        let b = loader.load(20);
        let va = a.await.unwrap();
        let vb = b.await.unwrap();
        (format!("{}:{:?}", *local_tag, va), vb)
    }));
    assert_eq!(res.0, "tag:Some(\"val-10\")");
    assert_eq!(res.1, Some("val-20".to_owned()));
    assert_eq!(backend.batches(), vec![vec![10, 20]]);
}

#[tokio::test]
async fn loader_run_with_dispatch_multi_wave_chained_resolution() {
    struct AsyncDoubler {
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl PositionalBatchLoader for AsyncDoubler {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let keys_owned = keys.to_vec();
            self.batches.lock().unwrap().push(keys_owned.clone());
            async move {
                tokio::task::yield_now().await;
                Ok(keys_owned.into_iter().map(|k| Some(k * 2)).collect())
            }
        }
    }

    let batches = Arc::new(Mutex::new(Vec::new()));
    let loader = DataLoader::from_positional(AsyncDoubler {
        batches: Arc::clone(&batches),
    });

    // Wave 1 loads 3 -> 6; Wave 2 loads 6 -> 12.
    let final_val = loader
        .run_with_dispatch(async {
            let a = loader.load(3).await.unwrap().unwrap();
            loader.load(a).await.unwrap().unwrap()
        })
        .await;

    assert_eq!(final_val, 12);
    assert_eq!(*batches.lock().unwrap(), vec![vec![3], vec![6]]);
}

#[tokio::test]
async fn registry_run_with_dispatch_heterogeneous_loaders_concurrent_waves() {
    struct UserLoader {
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl BatchLoader for UserLoader {
        type Key = u64;
        type Value = (String, u64); // (name, org_id)
        type Error = std::convert::Infallible;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, (String, u64)>, Self::Error>> + Send {
            let keys_owned = keys.to_vec();
            self.batches.lock().unwrap().push(keys_owned.clone());
            async move {
                tokio::task::yield_now().await;
                Ok(keys_owned
                    .into_iter()
                    .map(|id| (id, (format!("user-{id}"), id + 100)))
                    .collect())
            }
        }
    }

    struct OrgLoader {
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl PositionalBatchLoader for OrgLoader {
        type Key = u64;
        type Value = String;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<String>>, Self::Error>> + Send {
            let keys_owned = keys.to_vec();
            self.batches.lock().unwrap().push(keys_owned.clone());
            async move {
                tokio::task::yield_now().await;
                Ok(keys_owned
                    .into_iter()
                    .map(|id| Some(format!("org-{id}")))
                    .collect())
            }
        }
    }

    let user_batches = Arc::new(Mutex::new(Vec::new()));
    let org_batches = Arc::new(Mutex::new(Vec::new()));

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(UserLoader {
                batches: Arc::clone(&user_batches),
            }))
            .loader(DataLoader::from_positional(OrgLoader {
                batches: Arc::clone(&org_batches),
            })),
    );

    // Also verifies the returned future is `Send` (spawnable on Tokio).
    let handle = tokio::spawn({
        let registry = Arc::clone(&registry);
        async move {
            registry
                .run_with_dispatch(async {
                    let users = registry.get::<UserLoader>().unwrap();
                    let orgs = registry.get::<Positional<OrgLoader>>().unwrap();

                    // Two concurrent user->org chains: Wave 1 batches users [1, 2],
                    // Wave 2 batches orgs [101, 102].
                    let (r1, r2) = tokio::join!(
                        async {
                            let (name, org_id) = users.load(1).await.unwrap().unwrap();
                            let org = orgs.load(org_id).await.unwrap().unwrap();
                            (name, org)
                        },
                        async {
                            let (name, org_id) = users.load(2).await.unwrap().unwrap();
                            let org = orgs.load(org_id).await.unwrap().unwrap();
                            (name, org)
                        }
                    );
                    (r1, r2)
                })
                .await
        }
    });

    let ((u1, o1), (u2, o2)) = handle.await.unwrap();
    assert_eq!((u1, o1), ("user-1".to_owned(), "org-101".to_owned()));
    assert_eq!((u2, o2), ("user-2".to_owned(), "org-102".to_owned()));
    let mut ub = user_batches.lock().unwrap().clone();
    assert_eq!(ub.len(), 1);
    ub[0].sort_unstable();
    assert_eq!(ub[0], vec![1, 2]);
    let mut ob = org_batches.lock().unwrap().clone();
    assert_eq!(ob.len(), 1);
    ob[0].sort_unstable();
    assert_eq!(ob[0], vec![101, 102]);
}

#[tokio::test]
async fn run_with_dispatch_polls_fut_concurrently_with_in_flight_wave() {
    struct GatedPositionalLoader {
        gate: Arc<Notify>,
    }

    impl PositionalBatchLoader for GatedPositionalLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let gate = Arc::clone(&self.gate);
            let keys_owned = keys.to_vec();
            async move {
                gate.notified().await;
                Ok(keys_owned.into_iter().map(|k| Some(k + 1)).collect())
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let loader = DataLoader::from_positional(GatedPositionalLoader {
        gate: Arc::clone(&gate),
    });

    // Branch 2 unblocks the in-flight `load_batch_positional` after a yield.
    // If `fut` were not polled concurrently alongside the active dispatch wave,
    // this would deadlock.
    let (result, ()) = loader
        .run_with_dispatch(async {
            tokio::join!(loader.load(41), async {
                tokio::task::yield_now().await;
                gate.notify_one();
            })
        })
        .await;

    assert_eq!(result.unwrap(), Some(42));
}

#[tokio::test]
async fn run_with_dispatch_drop_mid_flight_cleans_up_pending_state() {
    struct GatedLoader {
        started: Arc<Notify>,
        gate: Arc<Notify>,
        fail_if_blocked: Arc<AtomicBool>,
    }

    impl PositionalBatchLoader for GatedLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let started = Arc::clone(&self.started);
            let gate = Arc::clone(&self.gate);
            let block = self.fail_if_blocked.load(Ordering::SeqCst);
            let keys_owned = keys.to_vec();
            async move {
                started.notify_one();
                if block {
                    gate.notified().await;
                }
                Ok(keys_owned.into_iter().map(|k| Some(k * 5)).collect())
            }
        }
    }

    // Test both DataLoader::run_with_dispatch and LoaderRegistry::run_with_dispatch.
    for via_registry in [false, true] {
        let started = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let block = Arc::new(AtomicBool::new(true));
        let loader = DataLoader::from_positional(GatedLoader {
            started: Arc::clone(&started),
            gate: Arc::clone(&gate),
            fail_if_blocked: Arc::clone(&block),
        });
        let registry = LoaderRegistry::new().loader(loader.clone());

        // External waiter on the same key must be aborted (not hang) when the
        // run_with_dispatch future is dropped mid-flight.
        let external_waiter = loader.load(7);

        let driver_fut = async {
            if via_registry {
                registry
                    .run_with_dispatch(async {
                        let l = registry.get::<Positional<GatedLoader>>().unwrap();
                        l.load(7).await
                    })
                    .await
            } else {
                loader.run_with_dispatch(loader.load(7)).await
            }
        };

        // Drive until the batch loader has started and parked on `gate`, then drop.
        {
            let mut pinned = pin!(driver_fut);
            let started_fut = started.notified();
            tokio::select! {
                _ = &mut pinned => panic!("gated batch should not finish"),
                () = started_fut => {}
            }
            // `pinned` drops here mid-flight!
        }

        // Cache entry for key 7 must have been evicted by DispatchGuard.
        assert_eq!(
            loader.cache_len(),
            0,
            "dropped run_with_dispatch must evict pending cache entries (via_registry={via_registry})"
        );
        assert!(!loader.has_pending());

        // External waiter observes abort rather than hanging.
        let aborted = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let mut pinned = pin!(external_waiter);
            pinned.as_mut().poll(&mut cx)
        }));
        assert!(
            aborted.is_err(),
            "external waiter must be aborted on mid-flight drop (via_registry={via_registry})"
        );

        // Subsequent run_with_dispatch succeeds cleanly with no poisoned state.
        block.store(false, Ordering::SeqCst);
        let recovered = if via_registry {
            registry
                .run_with_dispatch(async {
                    let l = registry.get::<Positional<GatedLoader>>().unwrap();
                    l.load(7).await
                })
                .await
        } else {
            loader.run_with_dispatch(loader.load(7)).await
        };
        assert_eq!(recovered.unwrap(), Some(35));
    }
}

#[tokio::test]
async fn positional_reentrant_self_loading() {
    struct SelfChainingPositional {
        self_ref: OnceLock<Weak<DataLoader<Positional<Self>>>>,
        batches: Arc<Mutex<Vec<Vec<u64>>>>,
    }

    impl PositionalBatchLoader for SelfChainingPositional {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, String>> + Send {
            let keys_owned = keys.to_vec();
            self.batches.lock().unwrap().push(keys_owned.clone());
            let loader = self
                .self_ref
                .get()
                .expect("self_ref initialized")
                .upgrade()
                .expect("loader alive");
            async move {
                let mut out = Vec::with_capacity(keys_owned.len());
                for k in keys_owned {
                    if k == 1 {
                        let dep = loader.load(2).await?.unwrap_or(0);
                        out.push(Some(dep + 1));
                    } else {
                        out.push(Some(k * 10));
                    }
                }
                Ok(out)
            }
        }
    }

    let batches = Arc::new(Mutex::new(Vec::new()));
    let loader = Arc::new(DataLoader::from_positional(SelfChainingPositional {
        self_ref: OnceLock::new(),
        batches: Arc::clone(&batches),
    }));
    loader
        .batch_loader()
        .inner()
        .self_ref
        .set(Arc::downgrade(&loader))
        .ok();

    let val = loader.run_with_dispatch(loader.load(1)).await.unwrap();
    assert_eq!(val, Some(21));
    assert_eq!(*batches.lock().unwrap(), vec![vec![1], vec![2]]);
}

#[tokio::test]
async fn registry_run_with_dispatch_fast_branch_advances_while_slow_in_flight() {
    // Fast branch completes Wave 1 (FastLoader) and triggers Wave 2 (UnblockLoader)
    // which releases the slow loader's gate. If the fast branch had to wait for
    // the slow loader before advancing to Wave 2, this would deadlock.
    struct SlowLoader {
        gate: Arc<Notify>,
    }

    impl PositionalBatchLoader for SlowLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let gate = Arc::clone(&self.gate);
            let keys_owned = keys.to_vec();
            async move {
                gate.notified().await;
                Ok(keys_owned.into_iter().map(|k| Some(k + 100)).collect())
            }
        }
    }

    struct FastLoader;

    impl PositionalBatchLoader for FastLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let keys_owned = keys.to_vec();
            async move {
                tokio::task::yield_now().await;
                Ok(keys_owned.into_iter().map(|k| Some(k * 2)).collect())
            }
        }
    }

    struct UnblockLoader {
        gate: Arc<Notify>,
    }

    impl PositionalBatchLoader for UnblockLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let gate = Arc::clone(&self.gate);
            let keys_owned = keys.to_vec();
            async move {
                gate.notify_one();
                Ok(keys_owned.into_iter().map(|k| Some(k + 1)).collect())
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let reg = LoaderRegistry::new()
        .loader(DataLoader::from_positional(SlowLoader {
            gate: Arc::clone(&gate),
        }))
        .loader(DataLoader::from_positional(FastLoader))
        .loader(DataLoader::from_positional(UnblockLoader {
            gate: Arc::clone(&gate),
        }));

    let (slow_res, fast_chain_res) = reg
        .run_with_dispatch(async {
            let slow = reg.get::<Positional<SlowLoader>>().unwrap();
            let fast = reg.get::<Positional<FastLoader>>().unwrap();
            let unblock = reg.get::<Positional<UnblockLoader>>().unwrap();
            tokio::join!(slow.load(5), async {
                let mid = fast.load(10).await.unwrap().unwrap();
                unblock.load(mid).await.unwrap().unwrap()
            })
        })
        .await;

    assert_eq!(slow_res.unwrap(), Some(105));
    assert_eq!(fast_chain_res, 21);
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn positional_short_overlong_and_empty_vec_in_async_chunked_mode() {
    #[derive(Clone, Debug)]
    struct Tracked {
        val: u64,
        drops: Option<Arc<AtomicUsize>>,
    }

    impl PartialEq for Tracked {
        fn eq(&self, other: &Self) -> bool {
            self.val == other.val
        }
    }

    impl Eq for Tracked {}

    impl Drop for Tracked {
        fn drop(&mut self) {
            if let Some(counter) = &self.drops {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    struct AsyncVariedChunkLoader {
        gate: Arc<Notify>,
        extra_drops: Arc<AtomicUsize>,
    }

    impl PositionalBatchLoader for AsyncVariedChunkLoader {
        type Key = u64;
        type Value = Tracked;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<Tracked>>, Self::Error>> + Send {
            let keys_owned = keys.to_vec();
            let first = keys_owned[0];
            let gate = Arc::clone(&self.gate);
            let extra_drops = Arc::clone(&self.extra_drops);
            async move {
                // Group 0 (chunks 0..4, keys 0..8) settles synchronously into
                // Unified prefix buffer; Group 1 chunk 4 (keys [8, 9]) settles
                // sync into outputs[0], then chunk 5 (keys [10, 11]) parks on
                // `gate` so `transition_to_chunked` exercises BOTH
                // `flush_unified_prefix` AND `flush_group_outputs`, and chunk 5
                // exercises async `resolve_chunk`.
                if first == 10 {
                    gate.notified().await;
                }
                let out = match first {
                    // Empty vec -> all None
                    0 => Vec::new(),
                    // Short vec (len 1 for 2 keys) -> trailing None
                    2 | 8 => vec![Some(Tracked {
                        val: first * 10,
                        drops: None,
                    })],
                    // Over-long vec (len 4 for 2 keys) -> 2 extra elements dropped
                    4 | 10 => {
                        let mut v: Vec<Option<Tracked>> = keys_owned
                            .iter()
                            .map(|&k| {
                                Some(Tracked {
                                    val: k * 10,
                                    drops: None,
                                })
                            })
                            .collect();
                        for extra in [998, 999] {
                            v.push(Some(Tracked {
                                val: extra,
                                drops: Some(Arc::clone(&extra_drops)),
                            }));
                        }
                        v
                    }
                    // Exact vec
                    _ => keys_owned
                        .iter()
                        .map(|&k| {
                            Some(Tracked {
                                val: k * 10,
                                drops: None,
                            })
                        })
                        .collect(),
                };
                Ok(out)
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let extra_drops = Arc::new(AtomicUsize::new(0));
    let loader = DataLoader::from_positional_with_config(
        AsyncVariedChunkLoader {
            gate: Arc::clone(&gate),
            extra_drops: Arc::clone(&extra_drops),
        },
        LoaderConfig::new().max_batch_size(2),
    );

    let (res, ()) = loader
        .run_with_dispatch(async {
            tokio::join!(loader.load_many_ordered(0..12), async {
                tokio::task::yield_now().await;
                gate.notify_one();
            })
        })
        .await;

    let got: Vec<Option<u64>> = res
        .unwrap()
        .into_iter()
        .map(|opt| opt.map(|t| t.val))
        .collect();
    assert_eq!(
        got,
        vec![
            None,
            None, // chunk 0 (empty vec)
            Some(20),
            None, // chunk 1 (short vec in unified prefix)
            Some(40),
            Some(50), // chunk 2 (over-long vec in unified prefix)
            Some(60),
            Some(70), // chunk 3 (exact vec in unified prefix)
            Some(80),
            None, // chunk 4 (short vec via flush_group_outputs)
            Some(100),
            Some(110), // chunk 5 (over-long vec via async resolve_chunk)
        ]
    );
    assert_eq!(
        extra_drops.load(Ordering::SeqCst),
        4,
        "over-long trailing elements must be dropped in both Unified prefix and async Chunked paths"
    );
}

#[tokio::test]
async fn positional_zero_hashing_in_async_chunked_mode() {
    #[derive(Clone)]
    struct CountingKey {
        id: u64,
        hashes: Arc<AtomicUsize>,
    }

    impl PartialEq for CountingKey {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }

    impl Eq for CountingKey {}

    impl Hash for CountingKey {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.hashes.fetch_add(1, Ordering::SeqCst);
            self.id.hash(state);
        }
    }

    struct AsyncEchoPositional;

    impl PositionalBatchLoader for AsyncEchoPositional {
        type Key = CountingKey;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[CountingKey],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let ids: Vec<u64> = keys.iter().map(|k| k.id).collect();
            let delay = ids.contains(&4);
            async move {
                if delay {
                    tokio::task::yield_now().await;
                }
                Ok(ids.into_iter().map(|id| Some(id * 7)).collect())
            }
        }
    }

    let hashes = Arc::new(AtomicUsize::new(0));
    let loader = DataLoader::from_positional_with_config(
        AsyncEchoPositional,
        LoaderConfig::new().max_batch_size(2),
    );
    let keys: Vec<CountingKey> = (0..10)
        .map(|id| CountingKey {
            id,
            hashes: Arc::clone(&hashes),
        })
        .collect();
    let fut = loader.load_many_ordered(keys);

    let hashes_before_dispatch = hashes.load(Ordering::SeqCst);
    assert_eq!(loader.dispatch().await, 10);
    let hashes_after_dispatch = hashes.load(Ordering::SeqCst);

    assert_eq!(
        hashes_after_dispatch, hashes_before_dispatch,
        "async Chunked PositionalBatchLoader dispatch must perform ZERO key hashes"
    );
    assert_eq!(
        fut.await.unwrap(),
        (0..10).map(|id| Some(id * 7)).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn positional_chunked_cache_errors_and_panic_cleanup() {
    struct ChunkErrorAndPanicLoader {
        panic_key: Arc<AtomicUsize>,
    }

    impl PositionalBatchLoader for ChunkErrorAndPanicLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, String>> + Send {
            let panic_target = self.panic_key.load(Ordering::SeqCst) as u64;
            let keys_owned = keys.to_vec();
            async move {
                assert!(
                    panic_target == u64::MAX || !keys_owned.contains(&panic_target),
                    "chunk positional panic"
                );
                if keys_owned.contains(&2) {
                    return Err("chunk-1-err".to_owned());
                }
                Ok(keys_owned.into_iter().map(|k| Some(k * 10)).collect())
            }
        }
    }

    // 1. Chunked cache_errors = true caches error for failed chunk only.
    let loader = DataLoader::from_positional_with_config(
        ChunkErrorAndPanicLoader {
            panic_key: Arc::new(AtomicUsize::new(usize::MAX)),
        },
        LoaderConfig::new().max_batch_size(2).cache_errors(true),
    );
    let (f0, f1, f2, f3, f4) = (
        loader.load(0),
        loader.load(1),
        loader.load(2),
        loader.load(3),
        loader.load(4),
    );
    assert_eq!(loader.dispatch().await, 5);
    assert_eq!(f0.await.unwrap(), Some(0));
    assert_eq!(f1.await.unwrap(), Some(10));
    assert_eq!(f2.await, Err("chunk-1-err".to_owned()));
    assert_eq!(f3.await, Err("chunk-1-err".to_owned()));
    assert_eq!(f4.await.unwrap(), Some(40));
    // Re-loading failed keys hits cached error immediately without queueing.
    assert_eq!(loader.load(2).await, Err("chunk-1-err".to_owned()));
    assert_eq!(loader.load(3).await, Err("chunk-1-err".to_owned()));
    assert!(!loader.has_pending());

    // 2. Panic on chunk 1 after chunk 0 completed in Unified mode inside
    // run_with_dispatch cleans up cache and aborts external waiters on both chunks.
    let panic_key = Arc::new(AtomicUsize::new(2));
    let panic_loader = DataLoader::from_positional_with_config(
        ChunkErrorAndPanicLoader {
            panic_key: Arc::clone(&panic_key),
        },
        LoaderConfig::new().max_batch_size(2),
    );
    let external_chunk0 = panic_loader.load(0);
    let external_chunk1_a = panic_loader.load(1);
    let external_chunk1 = panic_loader.load(2);
    let res = tokio::spawn({
        let l = panic_loader.clone();
        async move {
            l.run_with_dispatch(async { tokio::join!(l.load(0), l.load(1), l.load(2), l.load(3)) })
                .await
        }
    })
    .await;
    assert!(res.is_err(), "panic in batch loader must propagate");
    assert_eq!(
        panic_loader.cache_len(),
        0,
        "chunked panic inside run_with_dispatch must clean up cache"
    );
    for waiter in [external_chunk0, external_chunk1_a, external_chunk1] {
        let aborted = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let mut pinned = pin!(waiter);
            pinned.as_mut().poll(&mut cx)
        }));
        assert!(aborted.is_err());
    }

    // Recovery after panic succeeds cleanly.
    panic_key.store(usize::MAX, Ordering::SeqCst);
    let ok = panic_loader
        .run_with_dispatch(panic_loader.load(0))
        .await
        .unwrap();
    assert_eq!(ok, Some(0));
}

#[tokio::test]
async fn run_with_dispatch_early_select_completion_cancels_in_flight_wave() {
    struct GatedLoader {
        started: Arc<Notify>,
        gate: Arc<Notify>,
    }

    impl PositionalBatchLoader for GatedLoader {
        type Key = u64;
        type Value = u64;
        type Error = std::convert::Infallible;

        fn load_batch_positional(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
            let started = Arc::clone(&self.started);
            let gate = Arc::clone(&self.gate);
            let keys_owned = keys.to_vec();
            async move {
                started.notify_one();
                gate.notified().await;
                Ok(keys_owned.into_iter().map(|k| Some(k + 1)).collect())
            }
        }
    }

    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let loader = DataLoader::from_positional(GatedLoader {
        started: Arc::clone(&started),
        gate: Arc::clone(&gate),
    });

    let external_waiter = loader.load(9);
    let out = loader
        .run_with_dispatch(async {
            tokio::select! {
                _ = loader.load(9) => 0usize,
                () = started.notified() => 42usize,
            }
        })
        .await;

    assert_eq!(out, 42);
    assert_eq!(
        loader.cache_len(),
        0,
        "early inner-future completion must drop active wave and evict pending cache"
    );

    let aborted = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut pinned = pin!(external_waiter);
        pinned.as_mut().poll(&mut cx)
    }));
    assert!(
        aborted.is_err(),
        "external waiter must be aborted when active wave is dropped on early completion"
    );
}
