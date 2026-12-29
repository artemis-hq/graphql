//! Regression tests for the bugs found by model-checking the batch / waiter
//! lifecycle (`spec/BatchWaiters.tla`). Each test drives the real
//! loader through the shortest counterexample trace the checker printed.

use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker};

use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderRegistry};

/// A waker that counts its wakes. `Arc::strong_count` on it tells whether a
/// batch still holds a clone.
#[derive(Default)]
struct CountingWake {
    wakes: AtomicUsize,
}

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

fn poll_once<F: Future + Unpin>(fut: &mut F, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    Pin::new(fut).poll(&mut cx)
}

/// Returns `k * 10` for every key; key `1` blocks until `gate` opens, key `2`
/// fails. With `max_batch_size = 1` each key is its own chunk.
#[derive(Clone, Default)]
struct GatedLoader {
    gate: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

struct Gated {
    gate: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
    keys: Vec<u64>,
}

impl Future for Gated {
    type Output = Result<HashMap<u64, u64>, String>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.keys.contains(&2) {
            return Poll::Ready(Err("chunk with key 2 failed".to_string()));
        }
        if self.keys.contains(&1) && !self.gate.load(Ordering::SeqCst) {
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(self.keys.iter().map(|&k| (k, k * 10)).collect()))
    }
}

impl BatchLoader for GatedLoader {
    type Key = u64;
    type Value = u64;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
        Gated {
            gate: Arc::clone(&self.gate),
            waker: Arc::clone(&self.waker),
            keys: keys.to_vec(),
        }
    }
}

fn chunked_loader() -> (DataLoader<GatedLoader>, GatedLoader) {
    let backend = GatedLoader::default();
    let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().max_batch_size(1));
    // A non-empty cache sends `load_many` down the `SingleIndexed` path.
    loader.prime(99, 990);
    (loader, backend)
}

/// BW-2 (`NoWakerRetainedAfterFinish`), `load_many`.
///
/// Trace: `load_many([1, 2])` parks on slot 0 (key 1). Dispatch: chunk 1 (key 2)
/// fails, chunk 0 (key 1) stays in flight. A poll sees the failure and the
/// future returns `Err`. It must not leave its waker registered on the
/// still-unresolved slot 0.
#[test]
fn load_many_finishing_early_on_an_error_releases_its_waker() {
    let (loader, backend) = chunked_loader();
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let noop = Waker::noop();

    let mut fut = loader.load_many([1, 2]);
    assert!(poll_once(&mut fut, &waker).is_pending());

    let mut dispatch = std::pin::pin!(loader.dispatch());
    assert!(
        dispatch
            .as_mut()
            .poll(&mut Context::from_waker(noop))
            .is_pending()
    );

    // Woken or not, the next poll observes chunk 1's error.
    match poll_once(&mut fut, &waker) {
        Poll::Ready(Err(e)) => assert_eq!(e, "chunk with key 2 failed"),
        Poll::Ready(Ok(v)) => panic!("expected the chunk error, got {v:?}"),
        Poll::Pending => panic!("expected the chunk error, still pending"),
    }
    drop(fut);
    assert_eq!(
        Arc::strong_count(&wake),
        2, // `wake` + `waker`
        "a finished load_many still holds a waker clone inside the batch"
    );

    backend.gate.store(true, Ordering::SeqCst);
    assert_eq!(
        dispatch.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(2)
    );
    assert_eq!(
        wake.wakes.load(Ordering::SeqCst),
        0,
        "a finished future was woken"
    );
}

/// BW-2 (`NoWakerRetainedAfterFinish`), `load_many_ordered`.
#[test]
fn load_many_ordered_finishing_early_on_an_error_releases_its_waker() {
    let (loader, backend) = chunked_loader();
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let noop = Waker::noop();

    // The primed key mixed in sends it down the `SingleIndexed` path.
    let mut fut = loader.load_many_ordered([99, 1, 2]);
    assert!(poll_once(&mut fut, &waker).is_pending());

    let mut dispatch = std::pin::pin!(loader.dispatch());
    assert!(
        dispatch
            .as_mut()
            .poll(&mut Context::from_waker(noop))
            .is_pending()
    );

    assert!(matches!(poll_once(&mut fut, &waker), Poll::Ready(Err(_))));
    drop(fut);
    assert_eq!(
        Arc::strong_count(&wake),
        2,
        "a finished load_many_ordered still holds a waker clone inside the batch"
    );

    backend.gate.store(true, Ordering::SeqCst);
    assert_eq!(
        dispatch.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(2)
    );
    assert_eq!(wake.wakes.load(Ordering::SeqCst), 0);
}

#[derive(Clone, Copy)]
struct Identity;

impl BatchLoader for Identity {
    type Key = u64;
    type Value = u64;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
        std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
    }
}

fn expect_abort_panic<F: Future + Unpin>(fut: &mut F, waker: &Waker) {
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(fut, waker);
    }))
    .expect_err("a load whose DataLoader is gone must not stay pending forever");
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default();
    assert!(
        msg.contains("artemis-dataloader"),
        "unexpected panic: {msg}"
    );
}

/// BW-1 (`EveryFutureFinishes`).
///
/// Trace: `load(k)` parks; every handle to the loader is dropped while k is
/// still queued. Nothing can dispatch the batch any more, so the future must
/// be woken and abort (as for a cancelled dispatch) instead of hanging.
#[test]
fn dropping_a_loader_with_queued_keys_aborts_its_waiters() {
    for caching in [true, false] {
        let loader = DataLoader::with_config(Identity, LoaderConfig::new().caching(caching));
        let one_counter = Arc::new(CountingWake::default());
        let many_counter = Arc::new(CountingWake::default());
        let ordered_counter = Arc::new(CountingWake::default());
        let one_waker = Waker::from(Arc::clone(&one_counter));
        let many_waker = Waker::from(Arc::clone(&many_counter));
        let ordered_waker = Waker::from(Arc::clone(&ordered_counter));

        let mut parked = loader.load(1);
        let mut many = loader.load_many([2, 3]);
        let mut ordered = loader.load_many_ordered([3, 4]);
        let mut unpolled = loader.load(5);
        assert!(poll_once(&mut parked, &one_waker).is_pending());
        assert!(poll_once(&mut many, &many_waker).is_pending());
        assert!(poll_once(&mut ordered, &ordered_waker).is_pending());

        drop(loader);
        assert_eq!(
            one_counter.wakes.load(Ordering::SeqCst),
            1,
            "caching={caching}: parked LoadFuture was not woken when its loader was dropped"
        );
        assert_eq!(
            many_counter.wakes.load(Ordering::SeqCst),
            1,
            "caching={caching}: parked LoadManyFuture was not woken when its loader was dropped"
        );
        assert_eq!(
            ordered_counter.wakes.load(Ordering::SeqCst),
            1,
            "caching={caching}: parked LoadManyOrderedFuture was not woken when its loader was dropped"
        );
        expect_abort_panic(&mut parked, &one_waker);
        expect_abort_panic(&mut many, &many_waker);
        expect_abort_panic(&mut ordered, &ordered_waker);
        expect_abort_panic(&mut unpolled, &one_waker);
    }
}

#[test]
fn deduplicated_same_waker_wakes_once_and_survives_partial_drop() {
    for caching in [true, false] {
        let loader = DataLoader::with_config(Identity, LoaderConfig::new().caching(caching));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut a = loader.load(1);
        let mut b = loader.load(2);
        let mut c = loader.load(3);
        assert!(poll_once(&mut a, &waker).is_pending());
        assert!(poll_once(&mut b, &waker).is_pending());
        assert!(poll_once(&mut c, &waker).is_pending());

        // Dropping two of the three futures must keep the shared waker registered for `c`.
        drop(a);
        drop(b);
        drop(loader);
        assert_eq!(
            wake.wakes.load(Ordering::SeqCst),
            1,
            "caching={caching}: surviving waiter was not woken once"
        );
        expect_abort_panic(&mut c, &waker);
    }
}

/// Build a `Waker` whose `clone` panics, used to test unwind safety in
/// `Waiter::park`.
#[allow(unsafe_code)]
fn panicking_clone_waker() -> Waker {
    fn clone_panic(_: *const ()) -> RawWaker {
        panic!("boom in Waker::clone")
    }
    fn noop(_: *const ()) {}

    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_panic, noop, noop, noop);
    // SAFETY: `VTABLE` never dereferences the null data pointer; `wake`,
    // `wake_by_ref`, and `drop` are no-ops, and `clone` unwinds without
    // touching memory.
    unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
}

/// BW-3 (`CountMatchesHolders`, `ParkedWaiterPresent`, `EveryFutureFinishes`).
///
/// Trace (`spec/BatchWaiters.tla`): two futures park on the
/// same shared waiter entry (`count = 2`). One re-parks with a different waker
/// whose `Waker::clone` panics inside `insert_waiter`, then unwinds and drops.
/// The old entry's count must not have been decremented before `insert_waiter`
/// succeeded, or the drop decrements a second time, removes the shared entry,
/// and leaves the sibling future never woken.
#[test]
fn panicking_waker_clone_on_shared_entry_repark_still_wakes_sibling() {
    let bad_waker = panicking_clone_waker();

    // Case 1: dispatch resolves the batch normally; sibling must be woken and finish.
    {
        let loader = DataLoader::new(Identity);
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut sibling = loader.load(1);
        let mut unwinder = loader.load(2);
        assert!(poll_once(&mut sibling, &waker).is_pending());
        assert!(poll_once(&mut unwinder, &waker).is_pending());
        assert_eq!(
            Arc::strong_count(&wake),
            3, // `wake` + `waker` + 1 shared clone in batch
            "both futures should share one waiter entry"
        );

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = poll_once(&mut unwinder, &bad_waker);
        }));
        assert!(
            panicked.is_err(),
            "re-park with panicking waker must unwind"
        );
        drop(unwinder);

        assert_eq!(
            Arc::strong_count(&wake),
            3,
            "dropping the unwound future must leave the shared entry alive for its sibling"
        );

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(2)
        );
        assert_eq!(
            wake.wakes.load(Ordering::SeqCst),
            1,
            "sibling future must still be woken after another holder unwound during re-park"
        );
        assert_eq!(poll_once(&mut sibling, &waker), Poll::Ready(Ok(Some(1))));
    }

    // Case 2: loader drop aborts the queued batch; sibling must still be woken.
    {
        let loader = DataLoader::new(Identity);
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut sibling = loader.load(1);
        let mut unwinder = loader.load(2);
        assert!(poll_once(&mut sibling, &waker).is_pending());
        assert!(poll_once(&mut unwinder, &waker).is_pending());

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = poll_once(&mut unwinder, &bad_waker);
        }));
        assert!(panicked.is_err());
        drop(unwinder);
        drop(loader);

        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        expect_abort_panic(&mut sibling, &waker);
    }

    // Case 3: unshared (`count == 1`) refresh-in-place unwinds in `clone_from`;
    // the original waker and chunk remain intact and are still woken.
    {
        let loader = DataLoader::new(Identity);
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = loader.load(1);
        assert!(poll_once(&mut fut, &waker).is_pending());
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = poll_once(&mut fut, &bad_waker);
        }));
        assert!(panicked.is_err());

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(1)
        );
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(poll_once(&mut fut, &waker), Poll::Ready(Ok(Some(1))));
    }
}

/// Waker migration on a shared waiter entry: splitting when `count > 1` keeps
/// the original waker registered for the remaining sibling and registers the
/// new waker; refreshing in place when `count == 1` drops the old waker.
#[test]
fn waker_change_on_shared_entry_splits_and_wakes_both_tasks() {
    // Split on shared entry -> both tasks woken once.
    {
        let loader = DataLoader::new(Identity);
        let counter1 = Arc::new(CountingWake::default());
        let counter2 = Arc::new(CountingWake::default());
        let waker1 = Waker::from(Arc::clone(&counter1));
        let waker2 = Waker::from(Arc::clone(&counter2));

        let mut a = loader.load(1);
        let mut b = loader.load(2);
        assert!(poll_once(&mut a, &waker1).is_pending());
        assert!(poll_once(&mut b, &waker1).is_pending());
        assert_eq!(Arc::strong_count(&counter1), 3);

        // Re-poll `b` on a different task: splits out of the shared entry.
        assert!(poll_once(&mut b, &waker2).is_pending());
        assert_eq!(Arc::strong_count(&counter1), 3);
        assert_eq!(Arc::strong_count(&counter2), 3);

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(2)
        );
        assert_eq!(counter1.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(counter2.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(poll_once(&mut a, &waker1), Poll::Ready(Ok(Some(1))));
        assert_eq!(poll_once(&mut b, &waker2), Poll::Ready(Ok(Some(2))));
    }

    // After splitting (`a` now has `count == 1`), migrating `a` to `waker3`
    // refreshes in place and releases `waker1` immediately.
    {
        let loader = DataLoader::new(Identity);
        let counter1 = Arc::new(CountingWake::default());
        let counter2 = Arc::new(CountingWake::default());
        let counter3 = Arc::new(CountingWake::default());
        let waker1 = Waker::from(Arc::clone(&counter1));
        let waker2 = Waker::from(Arc::clone(&counter2));
        let waker3 = Waker::from(Arc::clone(&counter3));

        let mut a = loader.load(1);
        let mut b = loader.load(2);
        assert!(poll_once(&mut a, &waker1).is_pending());
        assert!(poll_once(&mut b, &waker1).is_pending());
        assert!(poll_once(&mut b, &waker2).is_pending());
        assert!(poll_once(&mut a, &waker3).is_pending());

        assert_eq!(
            Arc::strong_count(&counter1),
            2,
            "refreshing the sole remaining holder must release the old waker"
        );
        assert_eq!(Arc::strong_count(&counter2), 3);
        assert_eq!(Arc::strong_count(&counter3), 3);

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(2)
        );
        assert_eq!(counter1.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(counter2.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(counter3.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(poll_once(&mut a, &waker3), Poll::Ready(Ok(Some(1))));
        assert_eq!(poll_once(&mut b, &waker2), Poll::Ready(Ok(Some(2))));
    }
}

/// Per-chunk gated loader: chunk index `keys[0] / chunk_size` stays pending
/// until `gates[chunk_idx]` is opened.
#[derive(Clone)]
struct PerChunkGatedLoader {
    chunk_size: u64,
    gates: Arc<Vec<AtomicBool>>,
}

struct PerChunkGatedFuture {
    keys: Vec<u64>,
    gate: Arc<Vec<AtomicBool>>,
    chunk_idx: usize,
}

impl Future for PerChunkGatedFuture {
    type Output = Result<HashMap<u64, u64>, String>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.gate[self.chunk_idx].load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        Poll::Ready(Ok(self.keys.iter().map(|&k| (k, k * 10)).collect()))
    }
}

impl BatchLoader for PerChunkGatedLoader {
    type Key = u64;
    type Value = u64;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
        let chunk_idx = usize::try_from(keys[0] / self.chunk_size).unwrap();
        PerChunkGatedFuture {
            keys: keys.to_vec(),
            gate: Arc::clone(&self.gates),
            chunk_idx,
        }
    }
}

/// Deduplicated waiters across multiple chunks (both power-of-two and
/// non-power-of-two `max_batch_size`):
/// - futures in the same chunk sharing a waker collapse into one entry;
/// - the same waker in different chunks keeps separate per-chunk entries;
/// - resolving chunk 0 wakes only chunk 0's waiters and promotes `extra` into
///   the inline `first` slot.
#[test]
fn deduplicated_waiters_across_chunks_wake_independently() {
    let noop = Waker::noop();

    // Test both power-of-two (2) and non-power-of-two (3) ChunkLayout variants.
    for chunk_size in [2usize, 3usize] {
        let gates = Arc::new(vec![
            AtomicBool::new(false),
            AtomicBool::new(false),
            AtomicBool::new(false),
        ]);
        let backend = PerChunkGatedLoader {
            chunk_size: chunk_size as u64,
            gates: Arc::clone(&gates),
        };
        let loader =
            DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(chunk_size));

        // Enqueue 3 full chunks of keys: chunk 0, chunk 1, chunk 2.
        let total = chunk_size * 3;
        let mut futs: Vec<_> = (0..total as u64).map(|k| loader.load(k)).collect();

        let counter_a = Arc::new(CountingWake::default());
        let counter_b = Arc::new(CountingWake::default());
        let waker_a = Waker::from(Arc::clone(&counter_a));
        let waker_b = Waker::from(Arc::clone(&counter_b));

        // Park all chunk-0 futures on waker_a -> collapses into one inline entry.
        for fut in &mut futs[0..chunk_size] {
            assert!(poll_once(fut, &waker_a).is_pending());
        }
        assert_eq!(Arc::strong_count(&counter_a), 3);

        // Park all chunk-1 futures on waker_b -> collapses into one extra entry.
        for fut in &mut futs[chunk_size..chunk_size * 2] {
            assert!(poll_once(fut, &waker_b).is_pending());
        }
        assert_eq!(Arc::strong_count(&counter_b), 3);

        // Park chunk-2 futures on waker_a -> separate entry for chunk 2 (not merged with chunk 0).
        for fut in &mut futs[chunk_size * 2..total] {
            assert!(poll_once(fut, &waker_a).is_pending());
        }
        assert_eq!(Arc::strong_count(&counter_a), 4);

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        // Open chunk 0: wakes waker_a once, does not wake waker_b, promotes extra into first.
        gates[0].store(true, Ordering::SeqCst);
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );
        assert_eq!(counter_a.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(counter_b.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(Arc::strong_count(&counter_a), 3); // chunk 2 still registered
        for (i, fut) in futs[0..chunk_size].iter_mut().enumerate() {
            assert_eq!(
                poll_once(fut, &waker_a),
                Poll::Ready(Ok(Some(i as u64 * 10)))
            );
        }

        // Open chunk 1: wakes waker_b once, does not wake waker_a.
        gates[1].store(true, Ordering::SeqCst);
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );
        assert_eq!(counter_a.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(counter_b.wakes.load(Ordering::SeqCst), 1);
        for (i, fut) in futs[chunk_size..chunk_size * 2].iter_mut().enumerate() {
            let key = (chunk_size + i) as u64;
            assert_eq!(poll_once(fut, &waker_b), Poll::Ready(Ok(Some(key * 10))));
        }

        // Open chunk 2: wakes waker_a a second time and finishes dispatch.
        gates[2].store(true, Ordering::SeqCst);
        assert_eq!(
            dispatch.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(total)
        );
        assert_eq!(counter_a.wakes.load(Ordering::SeqCst), 2);
        assert_eq!(counter_b.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&counter_a), 2);
        assert_eq!(Arc::strong_count(&counter_b), 2);
        for (i, fut) in futs[chunk_size * 2..total].iter_mut().enumerate() {
            let key = (chunk_size * 2 + i) as u64;
            assert_eq!(poll_once(fut, &waker_a), Poll::Ready(Ok(Some(key * 10))));
        }
    }
}

/// Removing the inline `first` entry via `Drop` while `extra` is non-empty
/// promotes `extra` into `first`, and a subsequent park deduplicates onto it.
#[test]
fn dropping_inline_first_waiter_promotes_extra_and_preserves_dedup() {
    let noop = Waker::noop();
    let loader = DataLoader::with_config(Identity, LoaderConfig::new().max_batch_size(2));
    let counter_a = Arc::new(CountingWake::default());
    let counter_b = Arc::new(CountingWake::default());
    let waker_a = Waker::from(Arc::clone(&counter_a));
    let waker_b = Waker::from(Arc::clone(&counter_b));

    let mut c0 = loader.load(0);
    let _c0_pad = loader.load(1);
    let mut c1_a = loader.load(2);
    let mut c1_b = loader.load(3);

    assert!(poll_once(&mut c0, &waker_a).is_pending()); // occupies `first`
    assert!(poll_once(&mut c1_a, &waker_b).is_pending()); // goes to `extra`
    drop(c0); // unregisters `first` -> promotes `c1_a` from `extra` to `first`
    assert_eq!(Arc::strong_count(&counter_a), 2);
    assert_eq!(Arc::strong_count(&counter_b), 3);

    // `c1_b` joins the promoted `first` entry without cloning `waker_b` again.
    assert!(poll_once(&mut c1_b, &waker_b).is_pending());
    assert_eq!(Arc::strong_count(&counter_b), 3);

    let mut dispatch = std::pin::pin!(loader.dispatch());
    assert_eq!(
        dispatch.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(4)
    );
    assert_eq!(counter_a.wakes.load(Ordering::SeqCst), 0);
    assert_eq!(counter_b.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(poll_once(&mut c1_a, &waker_b), Poll::Ready(Ok(Some(2))));
    assert_eq!(poll_once(&mut c1_b, &waker_b), Poll::Ready(Ok(Some(3))));
}

/// BW-1 through the registry: replacing a registered loader that still has
/// queued keys drops it.
#[test]
fn replacing_a_registered_loader_with_queued_keys_aborts_its_waiters() {
    let mut registry = LoaderRegistry::new();
    registry.register(DataLoader::new(Identity));
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));

    let mut fut = registry.get::<Identity>().unwrap().load(7);
    assert!(poll_once(&mut fut, &waker).is_pending());

    registry.register(DataLoader::new(Identity));
    assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
    expect_abort_panic(&mut fut, &waker);
}

/// Dropping a loader whose queue is empty, or whose last batch was already
/// dispatched, changes nothing for futures that already have their value.
#[test]
fn dropping_a_loader_after_dispatch_keeps_results() {
    let loader = DataLoader::new(Identity);
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let mut fut = loader.load(3);
    assert!(poll_once(&mut fut, &waker).is_pending());
    let mut dispatch = Box::pin(loader.dispatch());
    assert_eq!(
        dispatch
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(1)
    );
    drop(dispatch);
    drop(loader);
    assert_eq!(poll_once(&mut fut, &waker), Poll::Ready(Ok(Some(3))));
}

// ---------------------------------------------------------------------------
// Regression tests for chunked dispatch coordination (`spec/ChunkedDispatch.tla`)
// and multi-field future states (`spec/LoadManyFuture.tla`).
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum ScriptedOutcome {
    Ok,
    Err,
    Pending,
    Panic,
}

/// Returns scripted per-key outcomes. With `max_batch_size = 1`, each key is
/// its own chunk in `dispatch_chunked`.
#[derive(Clone)]
struct ScriptedChunkLoader {
    outcomes: Arc<Vec<ScriptedOutcome>>,
}

struct ScriptedChunkFuture {
    key: u64,
    outcome: ScriptedOutcome,
}

impl Future for ScriptedChunkFuture {
    type Output = Result<HashMap<u64, u64>, String>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.outcome {
            ScriptedOutcome::Ok => Poll::Ready(Ok(HashMap::from([(self.key, self.key * 10)]))),
            ScriptedOutcome::Err => Poll::Ready(Err(format!("chunk {} err", self.key))),
            ScriptedOutcome::Pending => Poll::Pending,
            ScriptedOutcome::Panic => panic!("scripted panic in chunk {}", self.key),
        }
    }
}

impl BatchLoader for ScriptedChunkLoader {
    type Key = u64;
    type Value = u64;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
        let key = keys[0];
        let outcome = self.outcomes[usize::try_from(key).unwrap()];
        ScriptedChunkFuture { key, outcome }
    }
}

/// CD-2 / CD-3 (`PrefixFlushedBeforeLaterChunkPublished`,
/// `NoSucceededPrefixAbortedAfterLaterChunkPublished`):
///
/// With `num_chunks = 7` (`max_batch_size = 1`, group 0 = chunks 0..4,
/// group 1 = chunks 4..7):
/// - Group 0 (chunks 0..4) succeeds synchronously (`AllOk` -> buffered in `unified`).
/// - Group 1 chunk 4 succeeds synchronously (buffered in `maps[0]`), chunk 5
///   returns `Poll::Pending` (switching to chunked mode and publishing chunk 4),
///   and chunk 6 panics inside `poll_group_slots`.
///
/// Chunks 0..4 succeeded before chunk 4 was published and must remain resolved
/// (`Ok(Some(k * 10))`), not be aborted by `DispatchGuard::drop`.
#[test]
fn chunked_dispatch_group1_pending_then_panic_preserves_succeeded_group0() {
    use ScriptedOutcome::{Ok as SOk, Panic, Pending};

    let backend = ScriptedChunkLoader {
        outcomes: Arc::new(vec![SOk, SOk, SOk, SOk, SOk, Pending, Panic]),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let noop = Waker::noop();

    let mut futs: Vec<_> = (0..7).map(|k| loader.load(k)).collect();
    let mut dispatch = Box::pin(loader.dispatch());

    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _ = dispatch.as_mut().poll(&mut Context::from_waker(noop));
    }));
    assert!(panicked.is_err(), "chunk 6 should panic");
    drop(dispatch);

    // Chunk 4 was flushed before chunk 6 panicked.
    assert_eq!(poll_once(&mut futs[4], noop), Poll::Ready(Ok(Some(40))));
    // Group 0 (chunks 0..4) succeeded BEFORE group 1 started and must also be
    // resolved, not aborted.
    for (k, fut) in futs[0..4].iter_mut().enumerate() {
        assert_eq!(
            poll_once(fut, noop),
            Poll::Ready(Ok(Some(k as u64 * 10))),
            "chunk {k} succeeded in group 0 and must not be aborted"
        );
    }
    // Unresolved chunks 5 and 6 were aborted.
    expect_abort_panic(&mut futs[5], noop);
    expect_abort_panic(&mut futs[6], noop);
}

/// CD-2 / CD-3 shortest counterexample trace (`spec/ChunkedDispatch.tla`, 9 states):
///
/// Group 0 (chunks 0..4) succeeds synchronously; group 1 chunk 4 returns `Err`
/// (publishing chunk 4), then chunk 5 panics inside `poll_group_slots`.
/// Chunks 0..4 must remain resolved (`Ok(Some(k * 10))`), not aborted.
#[test]
fn chunked_dispatch_group1_err_then_panic_preserves_succeeded_group0() {
    use ScriptedOutcome::{Err as SErr, Ok as SOk, Panic};

    let backend = ScriptedChunkLoader {
        outcomes: Arc::new(vec![SOk, SOk, SOk, SOk, SErr, Panic]),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let noop = Waker::noop();

    let mut futs: Vec<_> = (0..6).map(|k| loader.load(k)).collect();
    let mut dispatch = Box::pin(loader.dispatch());

    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _ = dispatch.as_mut().poll(&mut Context::from_waker(noop));
    }));
    assert!(panicked.is_err(), "chunk 5 should panic");
    drop(dispatch);

    assert_eq!(
        poll_once(&mut futs[4], noop),
        Poll::Ready(Err("chunk 4 err".to_string()))
    );
    for (k, fut) in futs[0..4].iter_mut().enumerate() {
        assert_eq!(
            poll_once(fut, noop),
            Poll::Ready(Ok(Some(k as u64 * 10))),
            "chunk {k} succeeded in group 0 and must not be aborted"
        );
    }
    expect_abort_panic(&mut futs[5], noop);
}

/// CD-1 (`InitChunksAtMostOnce`):
///
/// With 3 groups (`num_chunks = 9`, `max_batch_size = 1`): group 0 returns
/// `AllOk`, group 1 hits `Err` on chunk 4 (transitioning `Unified -> Chunked`),
/// and group 2 runs directly in `Chunked` mode. `Batch::init_chunks` must be
/// called exactly once (asserted in debug builds) and every chunk must resolve
/// with its expected outcome.
#[test]
fn chunked_dispatch_three_groups_transitions_once_without_reinit() {
    use ScriptedOutcome::{Err as SErr, Ok as SOk};

    let backend = ScriptedChunkLoader {
        outcomes: Arc::new(vec![SOk, SOk, SOk, SOk, SErr, SOk, SOk, SOk, SOk]),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let noop = Waker::noop();

    let mut futs: Vec<_> = (0..9).map(|k| loader.load(k)).collect();
    let mut dispatch = std::pin::pin!(loader.dispatch());
    assert_eq!(
        dispatch.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(9)
    );

    for (k, fut) in futs.iter_mut().enumerate() {
        if k == 4 {
            assert_eq!(
                poll_once(fut, noop),
                Poll::Ready(Err("chunk 4 err".to_string()))
            );
        } else {
            assert_eq!(poll_once(fut, noop), Poll::Ready(Ok(Some(k as u64 * 10))));
        }
    }
}

/// Loader whose value type is `Arc<()>` so tests can check `Arc::strong_count`
/// to verify futures do not retain cached values alongside an immediate error
/// or after an aborted poll unwinds.
#[derive(Clone, Default)]
struct TrackedLoader {
    fail_key: u64,
    gate: Arc<AtomicBool>,
}

struct TrackedFuture {
    keys: Vec<u64>,
    fail_key: u64,
    gate: Arc<AtomicBool>,
}

impl Future for TrackedFuture {
    type Output = Result<HashMap<u64, Arc<()>>, String>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.keys.contains(&self.fail_key) {
            return Poll::Ready(Err("cached failure".to_string()));
        }
        if !self.gate.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        Poll::Ready(Ok(self.keys.iter().map(|&k| (k, Arc::new(()))).collect()))
    }
}

impl BatchLoader for TrackedLoader {
    type Key = u64;
    type Value = Arc<()>;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, Arc<()>>, String>> + Send {
        TrackedFuture {
            keys: keys.to_vec(),
            fail_key: self.fail_key,
            gate: Arc::clone(&self.gate),
        }
    }
}

/// LM-1 (`ImmediateErrorExclusive`), `LoadManyFuture` and `LoadManyOrderedFuture`:
///
/// When `load_many` / `load_many_ordered` sees a primed/cached value (key 10),
/// a cache miss (key 11), and then a cached error (key 20), the constructed
/// future must collapse immediately into its ready-error state instead of
/// retaining `results` and `pending` alongside `immediate_error`.
#[test]
fn load_many_and_ordered_cached_error_drops_prior_hits_immediately() {
    let backend = TrackedLoader {
        fail_key: 20,
        gate: Arc::new(AtomicBool::new(true)),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().cache_errors(true));
    let noop = Waker::noop();

    // Populate a cached error for key 20.
    let mut err_fut = loader.load(20);
    let mut d = std::pin::pin!(loader.dispatch());
    assert_eq!(
        d.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(1)
    );
    assert_eq!(
        poll_once(&mut err_fut, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );

    // 1. LoadManyFuture: primed value (10), cache miss (11), cached error (20).
    let val_many = Arc::new(());
    loader.prime(10, Arc::clone(&val_many));
    let mut fut_many = loader.load_many([10, 11, 20]);
    loader.clear(&10);
    assert_eq!(
        Arc::strong_count(&val_many),
        1,
        "LoadManyFuture must not retain cached results alongside an immediate error"
    );
    assert_eq!(
        poll_once(&mut fut_many, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );

    // 2. LoadManyOrderedFuture: primed value (10), cache miss (12), cached error (20).
    let val_ord = Arc::new(());
    loader.prime(10, Arc::clone(&val_ord));
    let mut fut_ord = loader.load_many_ordered([10, 12, 20]);
    loader.clear(&10);
    assert_eq!(
        Arc::strong_count(&val_ord),
        1,
        "LoadManyOrderedFuture must not retain cached results alongside an immediate error"
    );
    assert_eq!(
        poll_once(&mut fut_ord, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );
}

fn expect_polled_after_completion_panic<F: Future + Unpin>(fut: &mut F, waker: &Waker) {
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(fut, waker);
    }))
    .expect_err("re-polling a completed future must panic");
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default();
    assert!(
        msg.contains("polled after completion"),
        "expected 'polled after completion' panic, got: {msg}"
    );
}

/// LM-2 (`AbortedUnwindMarksCompleted`):
///
/// When `LoadFuture`, `LoadManyFuture`, or `LoadManyOrderedFuture` unwinds via
/// `aborted()`, it must transition to `Completed` and release any held cached
/// values and pending batch wakers BEFORE panicking.
#[test]
fn aborted_poll_unwind_completes_futures_and_releases_values_and_wakers() {
    let noop = Waker::noop();

    // 1. Single-batch LoadFuture, LoadManyFuture, LoadManyOrderedFuture.
    {
        let backend = TrackedLoader {
            fail_key: 999,
            gate: Arc::new(AtomicBool::new(false)),
        };
        let loader = DataLoader::new(backend);
        let val_many = Arc::new(());
        let val_ord = Arc::new(());
        loader.prime(10, Arc::clone(&val_many));
        loader.prime(11, Arc::clone(&val_ord));

        let mut single = loader.load(1);
        let mut many = loader.load_many([10, 2]);
        let mut ordered = loader.load_many_ordered([11, 3]);
        loader.clear(&10);
        loader.clear(&11);

        // Drop loader while keys 1..3 are queued -> batch is aborted.
        drop(loader);

        expect_abort_panic(&mut single, noop);
        expect_abort_panic(&mut many, noop);
        expect_abort_panic(&mut ordered, noop);

        // Without dropping the futures: cached values must already be released,
        // and re-polling must report "polled after completion".
        assert_eq!(
            Arc::strong_count(&val_many),
            1,
            "LoadManyFuture must release cached results before abort unwind"
        );
        assert_eq!(
            Arc::strong_count(&val_ord),
            1,
            "LoadManyOrderedFuture must release cached results before abort unwind"
        );
        expect_polled_after_completion_panic(&mut single, noop);
        expect_polled_after_completion_panic(&mut many, noop);
        expect_polled_after_completion_panic(&mut ordered, noop);
    }

    // 2. Multi-batch LoadManyFuture and LoadManyOrderedFuture:
    // Batch A stays pending (in flight), Batch B is aborted (loader dropped).
    // Polling hits A (parks waker) then B (panics via aborted()).
    // Without dropping the future, Batch A must NOT retain the waker.
    {
        let backend = TrackedLoader {
            fail_key: 999,
            gate: Arc::new(AtomicBool::new(false)),
        };
        let loader = DataLoader::new(backend);

        // Enqueue key 1 in Batch A and start dispatching it (stays Pending).
        let _keep_a = loader.load(1);
        let mut dispatch_a = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch_a
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        // Now load_many([1, 2]) and load_many_ordered([1, 3]) span Batch A
        // (in-flight) and Batch B (queued).
        let mut many_multi = loader.load_many([1, 2]);
        let mut ord_multi = loader.load_many_ordered([1, 3]);

        // Cancel Batch B by starting dispatch_b and dropping it before completion.
        let mut dispatch_b = Box::pin(loader.dispatch());
        assert!(
            dispatch_b
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );
        drop(dispatch_b);

        let many_counter = Arc::new(CountingWake::default());
        let many_waker = Waker::from(Arc::clone(&many_counter));
        expect_abort_panic(&mut many_multi, &many_waker);
        assert_eq!(
            Arc::strong_count(&many_counter),
            2,
            "LoadManyFuture::Multi must drop pending sibling LoadFutures before abort unwind"
        );
        expect_polled_after_completion_panic(&mut many_multi, &many_waker);

        let ord_counter = Arc::new(CountingWake::default());
        let ord_waker = Waker::from(Arc::clone(&ord_counter));
        expect_abort_panic(&mut ord_multi, &ord_waker);
        assert_eq!(
            Arc::strong_count(&ord_counter),
            2,
            "LoadManyOrderedFuture::Multi must drop pending sibling LoadFutures before abort unwind"
        );
        expect_polled_after_completion_panic(&mut ord_multi, &ord_waker);
    }
}

/// LM-2 (`AbortedUnwindMarksCompleted`), `LoadManyOrderedState::SingleSlots`:
///
/// Cold-cache duplicate keys, warm-cache non-contiguous slots, and chunked
/// mid-flight dispatch aborts must transition `SingleSlots -> Completed` and
/// release their waiter before panicking via `aborted()`.
#[test]
fn load_many_ordered_single_slots_abort_unwind_completes_and_releases_waker() {
    let noop = Waker::noop();

    // 1. Cold cache + duplicate key `[1, 2, 1]` -> `SingleSlots`.
    {
        let loader = DataLoader::new(Identity);
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cold_slots = loader.load_many_ordered([1, 2, 1]);
        assert!(poll_once(&mut cold_slots, &waker).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3);

        drop(loader);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&wake), 2);
        expect_abort_panic(&mut cold_slots, &waker);
        expect_polled_after_completion_panic(&mut cold_slots, &waker);
    }

    // 2. Warm cache (key 1 already queued at slot 0) + `[2, 1]` -> `SingleSlots([1, 0])`.
    {
        let loader = DataLoader::new(Identity);
        let _first = loader.load(1);
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut warm_slots = loader.load_many_ordered([2, 1]);
        assert!(poll_once(&mut warm_slots, &waker).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3);

        drop(loader);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&wake), 2);
        expect_abort_panic(&mut warm_slots, &waker);
        expect_polled_after_completion_panic(&mut warm_slots, &waker);
    }

    // 3. Chunked dispatch cancelled mid-flight -> `poll_single_batch_slow`
    // observes `Outcome::Aborted`, transitions `SingleSlots -> Completed`,
    // settles its waiter, and panics.
    {
        let gates = Arc::new(vec![AtomicBool::new(false), AtomicBool::new(false)]);
        let backend = PerChunkGatedLoader {
            chunk_size: 1,
            gates: Arc::clone(&gates),
        };
        let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut chunked_slots = loader.load_many_ordered([0, 1, 0]);
        assert!(poll_once(&mut chunked_slots, &waker).is_pending());

        let mut dispatch = Box::pin(loader.dispatch());
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );
        // Open chunk 0 so chunk 0 succeeds while chunk 1 remains pending,
        // then cancel dispatch so chunk 1 becomes Aborted.
        gates[0].store(true, Ordering::SeqCst);
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );
        drop(dispatch);

        assert_eq!(Arc::strong_count(&wake), 2);
        expect_abort_panic(&mut chunked_slots, &waker);
        expect_polled_after_completion_panic(&mut chunked_slots, &waker);
    }
}

/// WD-1 (`NoSpuriousYieldAfterProgress`): `DataLoader::dispatch` must reset
/// empty-wave tracking across `any_progressed` passes so newly queued re-entrant
/// keys dispatch in the same poll without a spurious `wake_by_ref()` yield.
#[test]
fn wd1_loader_dispatch_does_not_spuriously_yield_after_mixed_empty_and_progress_pass() {
    struct MixedReentrantLoader {
        self_handle: Arc<Mutex<Option<DataLoader<Self>>>>,
        k10_polls: Arc<AtomicUsize>,
        k20_dispatched: Arc<AtomicBool>,
    }

    impl BatchLoader for MixedReentrantLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let keys = keys.to_vec();
            let handle = self.self_handle.lock().unwrap().clone().unwrap();
            let k10_polls = Arc::clone(&self.k10_polls);
            let k20_dispatched = Arc::clone(&self.k20_dispatched);
            async move {
                if keys == [1] {
                    // Await k10 (chained wave 1), then await k20 (synchronous wave 2).
                    let v10 = handle.load(10).await?.unwrap();
                    let v20 = handle.load(20).await?.unwrap();
                    return Ok(HashMap::from([(1, v10 + v20)]));
                }
                if keys == [10] {
                    // Poll 1 (Poll 1 of dispatch): Pending.
                    // Poll 2 (Pass 1 of Poll 2 of dispatch): Pending, so the loop sees
                    //        `has_pending` (k99) and spawns `nested[1]`.
                    // Poll 3 (Pass 2 of Poll 2 of dispatch): drain k99 synchronously
                    //        (so `nested[1]` returns Ready(0) right after us in Pass 2!)
                    //        and resolve k10 with Ready(1) (`any_progressed = true`).
                    std::future::poll_fn(|_cx| {
                        let n = k10_polls.fetch_add(1, Ordering::SeqCst) + 1;
                        if n >= 3 {
                            let mut drain = std::pin::pin!(handle.dispatch());
                            let noop = Waker::noop();
                            let _ = drain.as_mut().poll(&mut Context::from_waker(noop));
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    return Ok(HashMap::from([(10, 100)]));
                }
                if keys == [20] {
                    k20_dispatched.store(true, Ordering::SeqCst);
                }
                // Keys 20 and 99 resolve synchronously.
                Ok(keys.into_iter().map(|k| (k, k * 10)).collect())
            }
        }
    }

    let self_handle = Arc::new(Mutex::new(None));
    let k10_polls = Arc::new(AtomicUsize::new(0));
    let k20_dispatched = Arc::new(AtomicBool::new(false));
    let loader = DataLoader::new(MixedReentrantLoader {
        self_handle: Arc::clone(&self_handle),
        k10_polls: Arc::clone(&k10_polls),
        k20_dispatched: Arc::clone(&k20_dispatched),
    });
    *self_handle.lock().unwrap() = Some(loader.clone());

    let f1 = loader.load(1);
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    let mut dispatch = std::pin::pin!(loader.dispatch());
    // Poll 1: `first` (k1) queues k10, spawns `nested[0]` (k10, poll #1 -> Pending).
    assert_eq!(dispatch.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(k10_polls.load(Ordering::SeqCst), 1);

    // Queue k99 externally.
    // On Poll 2:
    // - Pass 1: `first` Pending, `nested[0]` (poll #2 -> Pending). Loop sees
    //   `has_pending` (k99) and spawns `nested[1]`.
    // - Pass 2: `first` Pending, `nested[0]` (poll #3 -> drains k99 synchronously
    //   and returns Ready(1) -> `any_progressed = true`), `nested[1]` (queue now
    //   empty -> Ready(0) -> `saw_empty_wave = true`).
    // - Pass 3: `first` wakes with k10=100, queues k20, returns Pending.
    //   Must dispatch k20 immediately and finish Poll 2 with Ready(3)!
    let _f99 = loader.load(99);
    let poll2 = dispatch.as_mut().poll(&mut cx);
    assert_eq!(
        poll2,
        Poll::Ready(3),
        "WD-1: DataLoader::dispatch spuriously yielded Poll::Pending on stale saw_empty_wave"
    );
    assert!(
        k20_dispatched.load(Ordering::SeqCst),
        "WD-1: k20 must be dispatched in the same poll after Pass 2 progressed"
    );

    let mut f1 = std::pin::pin!(f1);
    assert_eq!(f1.as_mut().poll(&mut cx), Poll::Ready(Ok(Some(300))));
    *self_handle.lock().unwrap() = None;
}

/// WD-1 (`NoSpuriousYieldAfterProgress`): `LoaderRegistry::dispatch_all` must
/// reset empty-wave tracking across `any_progressed` passes so newly queued
/// chained keys dispatch in the same poll without a spurious `wake_by_ref()`.
#[test]
#[allow(clippy::too_many_lines)]
fn wd1_registry_dispatch_all_does_not_spuriously_yield_after_mixed_empty_and_progress_pass() {
    use artemis_dataloader::LoaderRegistry;

    struct SyncLeaf {
        dispatched: Arc<AtomicBool>,
    }
    impl BatchLoader for SyncLeaf {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            self.dispatched.store(true, Ordering::SeqCst);
            let map = keys.iter().map(|&k| (k, k * 10)).collect();
            async move { Ok(map) }
        }
    }

    struct DrainEmptyLoader;
    impl BatchLoader for DrainEmptyLoader {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let map = keys.iter().map(|&k| (k, k)).collect();
            async move { Ok(map) }
        }
    }

    struct GatedMid {
        polls: Arc<AtomicUsize>,
        drain_target: DataLoader<DrainEmptyLoader>,
    }
    impl BatchLoader for GatedMid {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let keys = keys.to_vec();
            let polls = Arc::clone(&self.polls);
            let drain_target = self.drain_target.clone();
            async move {
                std::future::poll_fn(|_cx| {
                    let n = polls.fetch_add(1, Ordering::SeqCst) + 1;
                    if n >= 3 {
                        let mut drain = std::pin::pin!(drain_target.dispatch());
                        let noop = Waker::noop();
                        let _ = drain.as_mut().poll(&mut Context::from_waker(noop));
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                Ok(keys.into_iter().map(|k| (k, k * 100)).collect())
            }
        }
    }

    struct ChainedTop {
        mid: DataLoader<GatedMid>,
        leaf: DataLoader<SyncLeaf>,
    }
    impl BatchLoader for ChainedTop {
        type Key = u64;
        type Value = u64;
        type Error = ();
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
            let keys = keys.to_vec();
            let mid = self.mid.clone();
            let leaf = self.leaf.clone();
            async move {
                let m = mid.load(keys[0]).await?.unwrap();
                let l = leaf.load(keys[0] + 1).await?.unwrap();
                Ok(HashMap::from([(keys[0], m + l)]))
            }
        }
    }

    let mid_polls = Arc::new(AtomicUsize::new(0));
    let leaf_dispatched = Arc::new(AtomicBool::new(false));
    let leaf = DataLoader::new(SyncLeaf {
        dispatched: Arc::clone(&leaf_dispatched),
    });
    let drain_loader = DataLoader::new(DrainEmptyLoader);
    let mid = DataLoader::new(GatedMid {
        polls: Arc::clone(&mid_polls),
        drain_target: drain_loader.clone(),
    });
    let top = DataLoader::new(ChainedTop {
        mid: mid.clone(),
        leaf: leaf.clone(),
    });

    let registry = LoaderRegistry::new()
        .loader(top)
        .loader(mid)
        .loader(drain_loader)
        .loader(leaf);

    let f_top = registry.get::<ChainedTop>().unwrap().load(1);
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    let mut dispatch = std::pin::pin!(registry.dispatch_all());
    // Poll 1: Top queues Mid(1), spawns Mid wave (poll #1 -> Pending).
    assert_eq!(dispatch.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(mid_polls.load(Ordering::SeqCst), 1);

    // Queue DrainEmptyLoader externally.
    // On Poll 2:
    // - Pass 1: Top Pending, Mid (poll #2 -> Pending). Loop spawns DrainEmptyLoader wave.
    // - Pass 2: Top Pending, Mid (poll #3 -> drains DrainEmptyLoader & finishes Ready(1)
    //   -> any_progressed = true), DrainEmptyLoader (empty -> Ready(0) -> saw_empty_wave = true).
    // - Pass 3: Top wakes, queues Leaf(2), Pending.
    //   Must dispatch Leaf(2) immediately and finish Poll 2 with Ready(3)!
    let _f_drain = registry.get::<DrainEmptyLoader>().unwrap().load(99);
    let poll2 = dispatch.as_mut().poll(&mut cx);
    assert_eq!(
        poll2,
        Poll::Ready(3),
        "WD-1: LoaderRegistry::dispatch_all spuriously yielded Poll::Pending on stale saw_empty_wave"
    );
    assert!(
        leaf_dispatched.load(Ordering::SeqCst),
        "WD-1: Leaf must be dispatched in the same poll after Pass 2 progressed"
    );

    let mut f_top = std::pin::pin!(f_top);
    assert_eq!(f_top.as_mut().poll(&mut cx), Poll::Ready(Ok(Some(120))));
}

// ---------------------------------------------------------------------------
// Regression tests for `LoaderState` pending-queue state machine
// (`spec/PendingQueue.tla`).
// ---------------------------------------------------------------------------

/// A key whose `Clone` panics when its shared countdown hits 0.
#[derive(Debug)]
struct PanicCloneKey {
    id: u64,
    /// `None` => never panics. `Some(c)` => decrements `c` on each `clone()`
    /// and panics when the previous value was 1 (i.e. on the N-th clone).
    fail_on_clone: Option<Arc<AtomicUsize>>,
}

impl PanicCloneKey {
    fn ok(id: u64) -> Self {
        Self {
            id,
            fail_on_clone: None,
        }
    }

    fn panic_on_clone(id: u64, nth: usize) -> Self {
        Self {
            id,
            fail_on_clone: Some(Arc::new(AtomicUsize::new(nth))),
        }
    }
}

impl PartialEq for PanicCloneKey {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for PanicCloneKey {}

impl std::hash::Hash for PanicCloneKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl Clone for PanicCloneKey {
    fn clone(&self) -> Self {
        if let Some(counter) = &self.fail_on_clone {
            let mut cur = counter.load(Ordering::SeqCst);
            let prev = loop {
                match counter.compare_exchange(
                    cur,
                    cur.saturating_sub(1),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(v) => break v,
                    Err(actual) => cur = actual,
                }
            };
            assert!(
                prev != 1,
                "boom in PanicCloneKey::clone for key {}",
                self.id
            );
        }
        Self {
            id: self.id,
            fail_on_clone: self.fail_on_clone.clone(),
        }
    }
}

#[derive(Clone, Default)]
struct RecordingPanicKeyLoader {
    batches: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl BatchLoader for RecordingPanicKeyLoader {
    type Key = PanicCloneKey;
    type Value = u64;
    type Error = String;

    #[allow(clippy::mutable_key_type)]
    fn load_batch(
        &self,
        keys: &[PanicCloneKey],
    ) -> impl Future<Output = Result<HashMap<PanicCloneKey, u64>, String>> + Send {
        self.batches
            .lock()
            .unwrap()
            .push(keys.iter().map(|k| k.id).collect());
        let map = keys
            .iter()
            .map(|k| (PanicCloneKey::ok(k.id), k.id * 10))
            .collect();
        std::future::ready(Ok(map))
    }
}

/// Iterator that yields `first` and panics on the second call to `next()`.
struct PanicOnSecondIter<T> {
    first: Option<T>,
    panicked: bool,
}

impl<T> PanicOnSecondIter<T> {
    fn new(first: T) -> Self {
        Self {
            first: Some(first),
            panicked: false,
        }
    }
}

impl<T> Iterator for PanicOnSecondIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.first.take() {
            return Some(item);
        }
        if !self.panicked {
            self.panicked = true;
            panic!("boom in iterator next() on element 2");
        }
        None
    }
}

/// PQ-1 (`PendingKeysImpliesBatch`, `NeverWedged`):
///
/// Trace (`spec/PendingQueue.tla`): in `uncached + no-dedup` mode,
/// `load_many` / `load_many_ordered` unwinds on element 2 (`iter.next()` or
/// `K::clone()`). The loader must roll back the partial enqueue so
/// `pending_keys` is empty, `has_pending()` is false, and a later `load(k2)`
/// dispatches ONLY `[k2]` (no orphaned `k1` leaked into `load_batch`).
#[test]
fn pq1_uncached_no_dedup_load_many_and_ordered_unwind_leaves_no_orphans() {
    let noop = Waker::noop();

    // Case 1: load_many panicking in iter.next() on element 2.
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::with_config(
            backend.clone(),
            LoaderConfig::new().caching(false).deduplication(false),
        );
        let res = catch_unwind(AssertUnwindSafe(|| {
            drop(loader.load_many(PanicOnSecondIter::new(PanicCloneKey::ok(1))));
        }));
        assert!(res.is_err());
        assert!(!loader.has_pending());
        assert_eq!(loader.pending_len(), 0);

        let mut f2 = loader.load(PanicCloneKey::ok(2));
        assert!(loader.has_pending());
        assert_eq!(
            loader.pending_len(),
            1,
            "PQ-1: orphaned key from panicked load_many remained in pending_keys"
        );
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![2]]);
        assert_eq!(poll_once(&mut f2, noop), Poll::Ready(Ok(Some(20))));
    }

    // Case 2: load_many_ordered panicking in iter.next() on element 2.
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::with_config(
            backend.clone(),
            LoaderConfig::new().caching(false).deduplication(false),
        );
        let res = catch_unwind(AssertUnwindSafe(|| {
            drop(loader.load_many_ordered(PanicOnSecondIter::new(PanicCloneKey::ok(1))));
        }));
        assert!(res.is_err());
        assert!(!loader.has_pending());
        assert_eq!(loader.pending_len(), 0);

        let mut f2 = loader.load(PanicCloneKey::ok(2));
        assert!(loader.has_pending());
        assert_eq!(
            loader.pending_len(),
            1,
            "PQ-1: orphaned key from panicked load_many_ordered remained in pending_keys"
        );
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![2]]);
        assert_eq!(poll_once(&mut f2, noop), Poll::Ready(Ok(Some(20))));
    }

    // Case 3: load_many panicking in K::clone() on element 2.
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::with_config(
            backend.clone(),
            LoaderConfig::new().caching(false).deduplication(false),
        );
        let res = catch_unwind(AssertUnwindSafe(|| {
            drop(loader.load_many([PanicCloneKey::ok(1), PanicCloneKey::panic_on_clone(2, 1)]));
        }));
        assert!(res.is_err());
        assert!(!loader.has_pending());
        assert_eq!(loader.pending_len(), 0);

        let mut f3 = loader.load(PanicCloneKey::ok(3));
        assert_eq!(loader.pending_len(), 1);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![3]]);
        assert_eq!(poll_once(&mut f3, noop), Poll::Ready(Ok(Some(30))));
    }
}

/// PQ-2 (`PendingBatchImpliesKeys`, `PendingKeysImpliesHasPending`, `NeverWedged`):
///
/// Trace (`spec/PendingQueue.tla`): `load(k1)` / `load_many([k1])` /
/// `load_many_ordered([k1])` panics in `K::clone()` on the first key when the
/// queue was empty. Previously `ensure_*_batch` had already set
/// `pending_batch = Some` and `has_pending = true`; then `dispatch()` cleared
/// `has_pending = false` while leaving `pending_batch = Some`, permanently
/// wedging every subsequent `load(k2)`!
#[test]
fn pq2_clone_panic_before_push_does_not_leave_stale_batch_or_wedge_loader() {
    let noop = Waker::noop();

    let configs = [
        ("cached", LoaderConfig::new().caching(true)),
        (
            "uncached_dedup",
            LoaderConfig::new().caching(false).deduplication(true),
        ),
    ];

    for (label, config) in configs {
        for entrypoint in [
            "load",
            "load_many_cold",
            "load_many_warm",
            "load_many_ordered_cold",
            "load_many_ordered_warm",
        ] {
            if !config.caching && entrypoint.ends_with("_warm") {
                continue;
            }
            let backend = RecordingPanicKeyLoader::default();
            let loader = DataLoader::with_config(backend.clone(), config.clone());
            if entrypoint.ends_with("_warm") {
                loader.prime(PanicCloneKey::ok(99), 990);
            }

            let res = catch_unwind(AssertUnwindSafe(|| match entrypoint {
                "load" => {
                    drop(loader.load(PanicCloneKey::panic_on_clone(1, 1)));
                }
                "load_many_cold" | "load_many_warm" => {
                    drop(loader.load_many([PanicCloneKey::panic_on_clone(1, 1)]));
                }
                "load_many_ordered_cold" | "load_many_ordered_warm" => {
                    drop(loader.load_many_ordered([PanicCloneKey::panic_on_clone(1, 1)]));
                }
                _ => unreachable!(),
            }));
            assert!(res.is_err(), "{label}/{entrypoint}: expected clone panic");
            assert!(
                !loader.has_pending(),
                "PQ-2 ({label}/{entrypoint}): has_pending must be false after 1st-key clone panic"
            );
            assert_eq!(loader.pending_len(), 0);

            // Empty dispatch must not leave any stale pending_batch behind.
            let mut d0 = std::pin::pin!(loader.dispatch());
            assert_eq!(
                d0.as_mut().poll(&mut Context::from_waker(noop)),
                Poll::Ready(0)
            );

            // Subsequent load MUST be visible and dispatchable (not wedged!).
            let mut f2 = loader.load(PanicCloneKey::ok(2));
            assert!(
                loader.has_pending(),
                "PQ-2 ({label}/{entrypoint}): loader wedged after empty dispatch following clone panic"
            );
            assert_eq!(loader.pending_len(), 1);
            let mut d1 = std::pin::pin!(loader.dispatch());
            assert_eq!(
                d1.as_mut().poll(&mut Context::from_waker(noop)),
                Poll::Ready(1),
                "PQ-2 ({label}/{entrypoint}): subsequent dispatch returned 0 (wedged!)"
            );
            assert_eq!(*backend.batches.lock().unwrap(), vec![vec![2]]);
            assert_eq!(poll_once(&mut f2, noop), Poll::Ready(Ok(Some(20))));
        }
    }
}

/// PQ-3 (`DupFlagCoversDuplicates`):
///
/// Trace (`spec/PendingQueue.tla`): in `load_many_cached_warm_miss`
/// and `load_many_uncached_dedup` (warm path), pushing `key.clone()` into
/// `pending_keys` before `cache.insert(key.clone(), ..)` /
/// `pending_index.insert(key.clone(), ..)` unwinds on the 2nd clone. Previously
/// this left `k1` in `pending_keys` absent from `index` with
/// `pending_may_have_dups == false`, so a subsequent `load(k1)` queued a second
/// `k1` and resolved to `Ok(None)`!
#[test]
fn pq3_warm_miss_second_clone_panic_does_not_corrupt_dup_flag_or_return_none() {
    let noop = Waker::noop();

    // Case 1: cached warm path (`load_many_cached_warm_miss`).
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::with_config(backend.clone(), LoaderConfig::new().caching(true));
        // Prime an unrelated key so `load_many` enters `load_many_cached_warm`.
        loader.prime(PanicCloneKey::ok(99), 990);

        let res = catch_unwind(AssertUnwindSafe(|| {
            // 1st clone succeeds (`pending_keys.push`), 2nd clone panics (`cache.insert`).
            drop(loader.load_many([PanicCloneKey::panic_on_clone(1, 2)]));
        }));
        assert!(res.is_err());
        assert!(!loader.has_pending());
        assert_eq!(loader.pending_len(), 0);

        let mut f1 = loader.load(PanicCloneKey::ok(1));
        assert_eq!(loader.pending_len(), 1);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![1]]);
        assert_eq!(
            poll_once(&mut f1, noop),
            Poll::Ready(Ok(Some(10))),
            "PQ-3 (cached): load(k1) must resolve to Ok(Some(10)), not Ok(None)"
        );
    }

    // Case 2: uncached_dedup warm path (`load_many_uncached_dedup` when pending_index non-empty).
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::with_config(
            backend.clone(),
            LoaderConfig::new().caching(false).deduplication(true),
        );
        // Seed one queued key so `pending_index` is non-empty (enters warm path).
        let mut f0 = loader.load(PanicCloneKey::ok(10));
        assert_eq!(loader.pending_len(), 1);

        let res = catch_unwind(AssertUnwindSafe(|| {
            // 1st clone succeeds (`pending_keys.push`), 2nd clone panics (`pending_index.insert`).
            drop(loader.load_many([PanicCloneKey::panic_on_clone(1, 2)]));
        }));
        assert!(res.is_err());
        assert_eq!(loader.pending_len(), 1);

        let mut f1 = loader.load(PanicCloneKey::ok(1));
        assert_eq!(loader.pending_len(), 2);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![10, 1]]);
        assert_eq!(poll_once(&mut f0, noop), Poll::Ready(Ok(Some(100))));
        assert_eq!(
            poll_once(&mut f1, noop),
            Poll::Ready(Ok(Some(10))),
            "PQ-3 (uncached_dedup): load(k1) must resolve to Ok(Some(10)), not Ok(None)"
        );
    }
}

/// PQ-4 (`CachedErrorNoPartialEnqueue`):
///
/// Trace (`spec/PendingQueue.tla`): when `cache_errors = true` and
/// key 20 already holds a cached error, calling `load_many([k_miss, 20])` or
/// `load_many_ordered([k_miss, 20])` returns an immediate `Err` and must roll
/// back `k_miss` from `pending_keys`, `cache`, and any newly-opened
/// `pending_batch`, while preserving any keys that were already queued prior
/// to the call.
#[test]
fn pq4_cached_error_early_return_rolls_back_earlier_misses() {
    let noop = Waker::noop();

    let backend = TrackedLoader {
        fail_key: 20,
        gate: Arc::new(AtomicBool::new(true)),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().cache_errors(true));

    // Populate a cached error for key 20.
    let mut err_fut = loader.load(20);
    let mut d = std::pin::pin!(loader.dispatch());
    assert_eq!(
        d.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(1)
    );
    assert_eq!(
        poll_once(&mut err_fut, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );
    assert!(!loader.has_pending());
    assert_eq!(loader.cache_len(), 1);

    // 1. load_many([11, 20]) on empty queue rolls back key 11 completely.
    let mut fut_many = loader.load_many([11, 20]);
    assert_eq!(
        poll_once(&mut fut_many, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );
    assert!(
        !loader.has_pending(),
        "PQ-4: load_many([miss, cached_err]) must not leave has_pending = true"
    );
    assert_eq!(loader.pending_len(), 0);
    assert_eq!(
        loader.cache_len(),
        1,
        "PQ-4: load_many([miss, cached_err]) must not leave miss in cache"
    );

    // 2. load_many_ordered([12, 20]) on empty queue rolls back key 12 completely.
    let mut fut_ord = loader.load_many_ordered([12, 20]);
    assert_eq!(
        poll_once(&mut fut_ord, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );
    assert!(
        !loader.has_pending(),
        "PQ-4: load_many_ordered([miss, cached_err]) must not leave has_pending = true"
    );
    assert_eq!(loader.pending_len(), 0);
    assert_eq!(loader.cache_len(), 1);

    // 3. When key 5 was ALREADY queued before the call, rolling back key 13
    //    must preserve key 5 and dispatch only key 5.
    let mut f5 = loader.load(5);
    assert_eq!(loader.pending_len(), 1);

    let mut fut_many2 = loader.load_many([13, 20]);
    assert_eq!(
        poll_once(&mut fut_many2, noop),
        Poll::Ready(Err("cached failure".to_string()))
    );
    assert!(loader.has_pending());
    assert_eq!(
        loader.pending_len(),
        1,
        "PQ-4: rollback must remove only key 13 and preserve prior queued key 5"
    );
    assert_eq!(loader.cache_len(), 2); // keys 20 and 5

    let mut d2 = std::pin::pin!(loader.dispatch());
    assert_eq!(
        d2.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(1)
    );
    assert!(matches!(poll_once(&mut f5, noop), Poll::Ready(Ok(Some(_)))));
}

/// `RollbackKeepOpen`: when keys are already queued, a panicking `load_many`
/// or `load_many_ordered` must roll back only the keys it added (keeping the
/// open batch and previously queued keys intact across all three `KeyIndex`
/// modes).
#[test]
fn pq_rollback_keep_open_preserves_prior_queued_keys_across_all_modes() {
    let noop = Waker::noop();
    let configs = [
        ("cached", LoaderConfig::new().caching(true)),
        (
            "uncached_dedup",
            LoaderConfig::new().caching(false).deduplication(true),
        ),
        (
            "uncached_no_dedup",
            LoaderConfig::new().caching(false).deduplication(false),
        ),
    ];

    for (label, config) in configs {
        for ordered in [false, true] {
            let backend = RecordingPanicKeyLoader::default();
            let loader = DataLoader::with_config(backend.clone(), config.clone());

            let mut f_prior = loader.load(PanicCloneKey::ok(10));
            assert!(loader.has_pending());
            assert_eq!(loader.pending_len(), 1);

            let res = catch_unwind(AssertUnwindSafe(|| {
                if ordered {
                    drop(loader.load_many_ordered(PanicOnSecondIter::new(PanicCloneKey::ok(20))));
                } else {
                    drop(loader.load_many(PanicOnSecondIter::new(PanicCloneKey::ok(20))));
                }
            }));
            assert!(res.is_err(), "{label}/ordered={ordered}: expected panic");

            assert!(loader.has_pending());
            assert_eq!(
                loader.pending_len(),
                1,
                "{label}/ordered={ordered}: rollback must keep only prior key 10"
            );
            if config.caching {
                assert_eq!(
                    loader.cache_len(),
                    1,
                    "{label}/ordered={ordered}: rolled-back key 20 must not remain in cache"
                );
            }

            let mut d = std::pin::pin!(loader.dispatch());
            assert_eq!(
                d.as_mut().poll(&mut Context::from_waker(noop)),
                Poll::Ready(1)
            );
            assert_eq!(*backend.batches.lock().unwrap(), vec![vec![10]]);
            assert_eq!(poll_once(&mut f_prior, noop), Poll::Ready(Ok(Some(100))));
            assert!(!loader.has_pending());
            assert_eq!(loader.pending_len(), 0);
        }
    }
}

/// Fast-path & fallback coverage for `LoadManyAcc::SingleContiguous` on warm
/// loaders: all-miss contiguous fast path, fallback to `SingleIndexed` on
/// duplicate or trailing cache hit, fallback to `Multi` across distinct
/// in-flight batches, and cancellation/abort safety.
#[test]
fn warm_load_many_single_contiguous_fast_path_and_fallbacks() {
    let noop = Waker::noop();

    // 1. All-miss contiguous fast path on a warm loader (exact batch order + cancel abort).
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::new(backend.clone());
        drop(loader.load_many([PanicCloneKey::ok(1), PanicCloneKey::ok(2)]));
        let mut d1 = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d1.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        let mut fut = loader.load_many([
            PanicCloneKey::ok(10),
            PanicCloneKey::ok(11),
            PanicCloneKey::ok(12),
        ]);
        let mut d2 = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d2.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(3)
        );
        let Poll::Ready(Ok(map)) = poll_once(&mut fut, noop) else {
            panic!("expected Ok map from warm SingleContiguous fast path");
        };
        assert_eq!(map.len(), 3);
        assert_eq!(map.get(&PanicCloneKey::ok(10)), Some(&100));
        assert_eq!(map.get(&PanicCloneKey::ok(11)), Some(&110));
        assert_eq!(map.get(&PanicCloneKey::ok(12)), Some(&120));
        assert_eq!(
            *backend.batches.lock().unwrap(),
            vec![vec![1, 2], vec![10, 11, 12]]
        );
    }

    // 2. Fallback: SingleContiguous -> SingleIndexed on duplicate key AND on trailing cache hit.
    {
        let backend = RecordingPanicKeyLoader::default();
        let loader = DataLoader::new(backend.clone());
        loader.prime(PanicCloneKey::ok(1), 999);

        // Trailing duplicate in same batch forces SingleContiguous -> SingleIndexed.
        let mut fut_dup = loader.load_many([
            PanicCloneKey::ok(10),
            PanicCloneKey::ok(11),
            PanicCloneKey::ok(10),
        ]);
        // Trailing primed hit after contiguous misses forces SingleContiguous -> SingleIndexed in into_state.
        let mut fut_hit = loader.load_many([
            PanicCloneKey::ok(20),
            PanicCloneKey::ok(21),
            PanicCloneKey::ok(1),
        ]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(4)
        );
        assert_eq!(*backend.batches.lock().unwrap(), vec![vec![10, 11, 20, 21]]);

        let Poll::Ready(Ok(m1)) = poll_once(&mut fut_dup, noop) else {
            panic!("expected Ok map from duplicate fallback");
        };
        assert_eq!(m1.len(), 2);
        assert_eq!(m1.get(&PanicCloneKey::ok(10)), Some(&100));
        assert_eq!(m1.get(&PanicCloneKey::ok(11)), Some(&110));

        let Poll::Ready(Ok(m2)) = poll_once(&mut fut_hit, noop) else {
            panic!("expected Ok map from trailing-hit fallback");
        };
        assert_eq!(m2.len(), 3);
        assert_eq!(m2.get(&PanicCloneKey::ok(20)), Some(&200));
        assert_eq!(m2.get(&PanicCloneKey::ok(21)), Some(&210));
        assert_eq!(m2.get(&PanicCloneKey::ok(1)), Some(&999));
    }

    // 3. Fallback: SingleContiguous -> Multi when spanning two distinct in-flight batches.
    {
        let backend = GatedLoader::default();
        let loader = DataLoader::new(backend.clone());
        // Start batch 1 (key 1) and leave it in flight.
        let _f1 = loader.load(1);
        let mut d1 = std::pin::pin!(loader.dispatch());
        assert!(
            d1.as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        // Queue misses in batch 2 (10, 11 -> SingleContiguous), then join in-flight key 1 (batch 1 -> Multi).
        let mut fut_multi = loader.load_many([10, 11, 1]);
        assert!(poll_once(&mut fut_multi, noop).is_pending());
        let mut d2 = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d2.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );
        // Batch 2 resolved, but key 1 from batch 1 is still in flight.
        assert!(poll_once(&mut fut_multi, noop).is_pending());

        backend.gate.store(true, Ordering::SeqCst);
        assert_eq!(
            d1.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        let Poll::Ready(Ok(map)) = poll_once(&mut fut_multi, noop) else {
            panic!("expected Ok map from SingleContiguous -> Multi fallback");
        };
        assert_eq!(map.get(&1), Some(&10));
        assert_eq!(map.get(&10), Some(&100));
        assert_eq!(map.get(&11), Some(&110));
    }
}

/// Fail-fast chunk error on `LoadManyOrderedState::SingleContiguous` and
/// `SingleSlots` when chunk 0 is still pending and chunk 1 fails: future must
/// return `Err` immediately and unregister its waker from chunk 0.
#[test]
fn load_many_ordered_single_contiguous_and_slots_fail_fast_and_release_waker() {
    let noop = Waker::noop();

    for (label, keys) in [
        ("SingleContiguous (cold)", vec![1u64, 2]),
        ("SingleSlots (cold dup)", vec![1u64, 1, 2]),
    ] {
        let backend = GatedLoader::default();
        let loader =
            DataLoader::with_config(backend.clone(), LoaderConfig::new().max_batch_size(1));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = loader.load_many_ordered(keys);
        assert!(poll_once(&mut fut, &waker).is_pending(), "{label}");

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending(),
            "{label}"
        );

        match poll_once(&mut fut, &waker) {
            Poll::Ready(Err(e)) => assert_eq!(e, "chunk with key 2 failed", "{label}"),
            other => panic!("{label}: expected chunk error, got {other:?}"),
        }
        drop(fut);
        assert_eq!(
            Arc::strong_count(&wake),
            2,
            "{label}: finished future must not retain a waker in batch"
        );

        backend.gate.store(true, Ordering::SeqCst);
        assert_eq!(
            dispatch.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2),
            "{label}"
        );
        assert_eq!(
            wake.wakes.load(Ordering::SeqCst),
            0,
            "{label}: finished future must not be woken"
        );
    }
}

/// Warm `load_many_ordered` single-`entry` path: mixed primed hits, dispatched
/// hits, misses, duplicate misses, and `PendingTx` rollback on mid-batch
/// `K::clone()` panic.
#[test]
fn warm_load_many_ordered_single_entry_and_clone_panic_rollback() {
    let noop = Waker::noop();
    let backend = RecordingPanicKeyLoader::default();
    let loader = DataLoader::new(backend.clone());

    loader.prime(PanicCloneKey::ok(1), 111);
    drop(loader.load(PanicCloneKey::ok(2)));
    let mut d1 = std::pin::pin!(loader.dispatch());
    assert_eq!(
        d1.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(1)
    );

    // Mid-batch clone panic on the 2nd miss must roll back the 1st miss cleanly.
    let res = catch_unwind(AssertUnwindSafe(|| {
        drop(loader.load_many_ordered([
            PanicCloneKey::ok(1),
            PanicCloneKey::ok(10),
            PanicCloneKey::panic_on_clone(11, 1),
        ]));
    }));
    assert!(res.is_err());
    assert!(!loader.has_pending());
    assert_eq!(loader.pending_len(), 0);
    assert_eq!(loader.cache_len(), 2); // only keys 1 and 2 remain

    // Subsequent warm call mixing primed (1), cached (2), new misses (10, 11), and duplicate (10).
    let mut fut = loader.load_many_ordered([
        PanicCloneKey::ok(1),
        PanicCloneKey::ok(2),
        PanicCloneKey::ok(10),
        PanicCloneKey::ok(11),
        PanicCloneKey::ok(10),
    ]);
    let mut d2 = std::pin::pin!(loader.dispatch());
    assert_eq!(
        d2.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(2)
    );
    assert_eq!(
        poll_once(&mut fut, noop),
        Poll::Ready(Ok(vec![
            Some(111),
            Some(20),
            Some(100),
            Some(110),
            Some(100)
        ]))
    );
    assert_eq!(
        *backend.batches.lock().unwrap(),
        vec![vec![2], vec![10, 11]]
    );
}

/// `LoaderRegistry::register_named` / `loader_named` accepts both `&'static str`
/// (`Cow::Borrowed`) and owned `String` (`Cow::Owned`), including replacing
/// across representations before and after `SMALL_REGISTRY_LIMIT` promotion.
#[test]
fn registry_named_cow_static_and_owned_replacement_across_promotion() {
    let mut reg = LoaderRegistry::new().loader_named("alpha", DataLoader::new(Identity));
    assert!(reg.get_named::<Identity>("alpha").is_some());

    // Replace static name with owned String while in Small storage.
    reg.register_named(String::from("alpha"), DataLoader::new(Identity));
    assert_eq!(reg.len(), 1);
    assert!(reg.get_named::<Identity>("alpha").is_some());

    // Cross SMALL_REGISTRY_LIMIT (8) with mixed owned & static names.
    for i in 0..9u64 {
        reg.register_named(format!("dyn-{i}"), DataLoader::new(Identity));
    }
    assert_eq!(reg.len(), 10);

    // Replace owned name with static str and vice versa in Indexed storage.
    reg.register_named("dyn-0", DataLoader::new(Identity));
    reg.register_named(String::from("alpha"), DataLoader::new(Identity));
    assert_eq!(reg.len(), 10);
    assert!(reg.get_named::<Identity>("dyn-0").is_some());
    assert!(reg.get_named::<Identity>("alpha").is_some());
}

/// A waker holding the last reference to a task that itself waits on the same
/// batch: dropping the waker drops that future, which locks the batch again.
struct OwnsFuture<F>(Mutex<F>);

#[expect(clippy::manual_noop_waker)] // must own data, unlike `Waker::noop()`
impl<F: Send + 'static> Wake for OwnsFuture<F> {
    fn wake(self: Arc<Self>) {}
}

fn owning_waker(loader: &DataLoader<GatedLoader>, key: u64) -> Waker {
    let mut inner = loader.load(key);
    assert!(poll_once(&mut inner, Waker::noop()).is_pending());
    Waker::from(Arc::new(OwnsFuture(Mutex::new(inner))))
}

/// Park the future `make` returns with owning wakers, replacing the first by a
/// re-poll and the second by a drop. Returns whether that finished: it runs on
/// a helper thread, so a deadlock fails the test instead of hanging it.
fn displaces_owning_wakers<F: Future + Unpin + 'static>(
    config: LoaderConfig,
    make: fn(&DataLoader<GatedLoader>) -> F,
) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let loader = DataLoader::with_config(GatedLoader::default(), config);
        let mut fut = make(&loader);
        for key in [100, 101] {
            let waker = owning_waker(&loader, key);
            assert!(poll_once(&mut fut, &waker).is_pending());
            // The batch now holds the only other reference.
            drop(waker);
        }
        drop(fut);
        let _ = tx.send(());
    });
    rx.recv_timeout(std::time::Duration::from_secs(5)).is_ok()
}

/// `spec/WakerDrop.tla`, `NoSelfDeadlock`: every future type that parks on a
/// batch, replacing and unregistering a waker that owns a sibling future.
#[test]
fn dropping_a_displaced_waker_may_reenter_the_batch() {
    let mut stuck = Vec::new();
    for max_batch_size in [None, Some(1)] {
        let config = || match max_batch_size {
            None => LoaderConfig::new(),
            Some(size) => LoaderConfig::new().max_batch_size(size),
        };
        let mut check = |name: &str, finished: bool| {
            if !finished {
                stuck.push(format!("{name}, max_batch_size = {max_batch_size:?}"));
            }
        };
        check("load", displaces_owning_wakers(config(), |l| l.load(3)));
        check(
            "load_many",
            displaces_owning_wakers(config(), |l| l.load_many([3, 4])),
        );
        check(
            "load_many_ordered",
            displaces_owning_wakers(config(), |l| l.load_many_ordered([3, 4])),
        );
        // Keys queued earlier or repeated make the slots non-contiguous.
        check(
            "load_many, indexed",
            displaces_owning_wakers(config(), |l| {
                drop((l.load(4), l.load(5)));
                l.load_many([3, 4])
            }),
        );
        check(
            "load_many_ordered, repeated key",
            displaces_owning_wakers(config(), |l| {
                drop((l.load(4), l.load(5)));
                l.load_many_ordered([3, 4, 3])
            }),
        );
        check(
            "load_many_ordered with a cache hit",
            displaces_owning_wakers(config(), |l| {
                l.prime(9, 90);
                l.load_many_ordered([3, 9, 4])
            }),
        );
    }
    assert!(
        stuck.is_empty(),
        "a displaced waker must be dropped outside the batch lock: {stuck:#?}"
    );
}

// ---------------------------------------------------------------------------
// Hostile-sequence tests for `run_with_dispatch` (`spec/RunDriver.tla`).
// ---------------------------------------------------------------------------

/// Drives a future to completion using a deterministic manual poll loop that
/// only re-polls when `wake` is incremented, asserting no lost wakeups and a
/// strict upper bound on poll iterations (no spin).
fn drive_to_ready_with_wake_check<F: Future>(fut: F, max_polls: usize) -> (F::Output, usize) {
    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let mut pinned = std::pin::pin!(fut);
    let mut last_wakes = 0usize;

    for poll_idx in 1..=max_polls {
        let mut cx = Context::from_waker(&waker);
        if let Poll::Ready(out) = pinned.as_mut().poll(&mut cx) {
            return (out, poll_idx);
        }
        let current_wakes = wake.wakes.load(Ordering::SeqCst);
        assert!(
            current_wakes > last_wakes,
            "lost wakeup after poll #{poll_idx}: future returned Pending without arming waker"
        );
        last_wakes = current_wakes;
    }
    panic!("run_with_dispatch did not complete within {max_polls} polls");
}

/// RD (`spec/RunDriver.tla`): chunked partial-publish wake inside
/// `run_with_dispatch`.
///
/// With `max_batch_size = 1`:
/// - Key 1 (chunk 0) resolves synchronously during `StartWaves -> PollWaves`.
/// - Key 2 (chunk 1) stays `Poll::Pending` until key 10 (chained Wave 2) runs!
/// - `PollWaves` returns `WavePass::PendingQuiet` while `phase` is
///   `DispatchingFutPolled`, relying on chunk 0's partial-publish wakeup to
///   schedule the next poll where Branch 1 queues key 10 (`SpawnWaves`),
///   unblocking chunk 1.
#[test]
fn rd_run_with_dispatch_chunked_partial_publish_wakes_and_chains_wave() {
    #[derive(Clone)]
    struct ChunkedUnblockLoader {
        gate: Arc<AtomicBool>,
        gate_waker: Arc<Mutex<Option<Waker>>>,
    }

    struct ChunkedUnblockFut {
        keys: Vec<u64>,
        gate: Arc<AtomicBool>,
        gate_waker: Arc<Mutex<Option<Waker>>>,
    }

    impl Future for ChunkedUnblockFut {
        type Output = Result<HashMap<u64, u64>, String>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.keys.contains(&2) && !self.gate.load(Ordering::SeqCst) {
                *self.gate_waker.lock().unwrap() = Some(cx.waker().clone());
                return Poll::Pending;
            }
            if self.keys.contains(&10) {
                self.gate.store(true, Ordering::SeqCst);
                if let Some(w) = self.gate_waker.lock().unwrap().take() {
                    w.wake();
                }
            }
            Poll::Ready(Ok(self.keys.iter().map(|&k| (k, k * 10)).collect()))
        }
    }

    impl BatchLoader for ChunkedUnblockLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            ChunkedUnblockFut {
                keys: keys.to_vec(),
                gate: Arc::clone(&self.gate),
                gate_waker: Arc::clone(&self.gate_waker),
            }
        }
    }

    let backend = ChunkedUnblockLoader {
        gate: Arc::new(AtomicBool::new(false)),
        gate_waker: Arc::new(Mutex::new(None)),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));

    let ((chained, slow), polls) = drive_to_ready_with_wake_check(
        loader.run_with_dispatch(async {
            let f1 = async {
                let first = loader.load(1).await.unwrap().unwrap();
                loader.load(first).await.unwrap().unwrap()
            };
            let f2 = loader.load(2);
            let mut f1 = std::pin::pin!(f1);
            let mut f2 = std::pin::pin!(f2);
            let mut out1 = None;
            let mut out2 = None;
            std::future::poll_fn(|cx| {
                if out1.is_none()
                    && let Poll::Ready(v) = f1.as_mut().poll(cx)
                {
                    out1 = Some(v);
                }
                if out2.is_none()
                    && let Poll::Ready(v) = f2.as_mut().poll(cx)
                {
                    out2 = Some(v);
                }
                match (out1, &out2) {
                    (Some(a), Some(_)) => Poll::Ready((a, out2.take().unwrap())),
                    _ => Poll::Pending,
                }
            })
            .await
        }),
        10,
    );

    assert_eq!(chained, 100);
    assert_eq!(slow, Ok(Some(20)));
    assert!(
        polls <= 4,
        "expected deterministic completion without spin, took {polls} polls"
    );
    assert!(!loader.has_pending());
}

/// RD (`spec/RunDriver.tla`): an external `dispatch()` takes a key queued by the
/// inner future of `LoaderRegistry::run_with_dispatch` before the driver checks
/// `has_pending()`, settles it asynchronously, and wakes the parked driver with
/// no lost wakeup.
///
/// The driver therefore sees `FutPendingIdle` here. The narrower race between
/// `has_pending()` and `collect_pending()` / `spawn_pending_into()`
/// (`WavesDrained`) is covered by the `*_concurrent_drain_completes_after_wake`
/// tests in `src/join.rs`.
#[test]
#[allow(clippy::too_many_lines)]
fn rd_run_with_dispatch_concurrent_external_drain_race_no_lost_wakeup() {
    type BoxDispatchFut = Pin<Box<dyn Future<Output = usize> + Send>>;

    #[derive(Clone, Default)]
    struct TaggedGateLoader<const TAG: u64> {
        open: Arc<AtomicBool>,
        waker: Arc<Mutex<Option<Waker>>>,
    }
    struct TaggedGateFut<const TAG: u64> {
        keys: Vec<u64>,
        open: Arc<AtomicBool>,
        waker: Arc<Mutex<Option<Waker>>>,
    }
    impl<const TAG: u64> Future for TaggedGateFut<TAG> {
        type Output = Result<HashMap<u64, u64>, String>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if !self.open.load(Ordering::SeqCst) {
                *self.waker.lock().unwrap() = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Poll::Ready(Ok(self.keys.iter().map(|&k| (k, k + TAG)).collect()))
        }
    }
    impl<const TAG: u64> BatchLoader for TaggedGateLoader<TAG> {
        type Key = u64;
        type Value = u64;
        type Error = String;
        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            TaggedGateFut::<TAG> {
                keys: keys.to_vec(),
                open: Arc::clone(&self.open),
                waker: Arc::clone(&self.waker),
            }
        }
    }

    let gate_a = TaggedGateLoader::<100>::default();
    let gate_b = TaggedGateLoader::<20>::default();
    let loader_a = DataLoader::new(gate_a.clone());
    let loader_b = DataLoader::new(gate_b.clone());
    let reg = LoaderRegistry::new()
        .loader(loader_a.clone())
        .loader(loader_b.clone());

    let wake = Arc::new(CountingWake::default());
    let waker = Waker::from(Arc::clone(&wake));
    let noop = Waker::noop();

    // Inner future queues key 1 on Loader A first; on poll 2 (while Wave A is still
    // active in flight), it queues key 2 on Loader B, and concurrently an external
    // `loader_b.dispatch()` drains key 2 before the driver sees it as pending.
    let external_b_dispatch: Arc<Mutex<Option<BoxDispatchFut>>> = Arc::new(Mutex::new(None));
    let ext_slot = Arc::clone(&external_b_dispatch);
    let loader_b_drain = loader_b.clone();

    let driver = reg.run_with_dispatch(async {
        let la = reg.get::<TaggedGateLoader<100>>().unwrap();
        let lb = reg.get::<TaggedGateLoader<20>>().unwrap();
        let mut fa = la.load(1);
        let mut fb: Option<artemis_dataloader::LoadFuture<u64, String>> = None;
        let mut a_val = None;
        let mut b_val = None;
        let mut polls = 0usize;

        std::future::poll_fn(|cx| {
            polls += 1;
            if a_val.is_none()
                && let Poll::Ready(v) = Pin::new(&mut fa).poll(cx)
            {
                a_val = Some(v);
            }
            if polls == 2 {
                // Queue key 2 on Loader B, park `fb` on it, then immediately have
                // an external task call `loader_b.dispatch()` to drain it before
                // `run_with_dispatch` checks `has_pending()`.
                let mut f = lb.load(2);
                assert!(Pin::new(&mut f).poll(cx).is_pending());
                fb = Some(f);

                let loader_owned = loader_b_drain.clone();
                let mut ext = Box::pin(async move { loader_owned.dispatch().await });
                assert!(
                    ext.as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                *ext_slot.lock().unwrap() = Some(ext);
            } else if let Some(ref mut f) = fb
                && b_val.is_none()
                && let Poll::Ready(v) = Pin::new(f).poll(cx)
            {
                b_val = Some(v);
            }
            match (&a_val, &b_val) {
                (Some(_), Some(_)) => Poll::Ready((a_val.take().unwrap(), b_val.take().unwrap())),
                _ => Poll::Pending,
            }
        })
        .await
    });
    let mut driver = std::pin::pin!(driver);

    // Poll 1: queues key 1 on Loader A, StartWaves starts Wave A (pending on gate_a).
    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(external_b_dispatch.lock().unwrap().is_none());

    // Poll 2: Wave A still pending -> PollFut queues key 2 on Loader B and external
    // task drains Loader B -> driver parks cleanly in DispatchingFresh!
    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(external_b_dispatch.lock().unwrap().is_some());
    let wakes_before = wake.wakes.load(Ordering::SeqCst);

    // External drainer settles Loader B -> wakes driver!
    gate_b.open.store(true, Ordering::SeqCst);
    let mut ext_b = external_b_dispatch.lock().unwrap().take().unwrap();
    assert_eq!(
        ext_b.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(1)
    );
    assert!(
        wake.wakes.load(Ordering::SeqCst) > wakes_before,
        "external drainer resolving Loader B must wake run_with_dispatch"
    );

    // Poll 3: driver observes B resolved, Wave A still pending.
    let wakes_before_a = wake.wakes.load(Ordering::SeqCst);
    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    // Open gate_a -> wakes driver -> Poll 4 completes with both results!
    gate_a.open.store(true, Ordering::SeqCst);
    gate_a.waker.lock().unwrap().take().unwrap().wake();
    assert!(
        wake.wakes.load(Ordering::SeqCst) > wakes_before_a,
        "Wave A resolving must wake run_with_dispatch"
    );
    let res = driver.as_mut().poll(&mut Context::from_waker(&waker));
    assert_eq!(res, Poll::Ready((Ok(Some(101)), Ok(Some(22)))));
    assert!(!reg.has_pending());
}

/// RD (`spec/RunDriver.tla`): re-entrant chained waves inside
/// `LoaderRegistry::run_with_dispatch`, plus mid-`.await` drop cleanup of
/// remaining active waves.
#[test]
fn rd_run_with_dispatch_chained_waves_and_mid_flight_drop_aborts_waiters() {
    #[derive(Clone)]
    struct ChainSourceLoader {
        downstream: DataLoader<GatedLoader>,
    }

    impl BatchLoader for ChainSourceLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            let downstream = self.downstream.clone();
            let keys_owned = keys.to_vec();
            async move {
                let mut out = HashMap::with_capacity(keys_owned.len());
                for k in keys_owned {
                    let v = downstream.load(k).await?.unwrap_or(0);
                    out.insert(k, v + 1);
                }
                Ok(out)
            }
        }
    }

    // 1. Normal completion through chained re-entrant wave (`CheckPending -> SpawnWaves`).
    {
        let gated_backend = GatedLoader::default();
        let downstream = DataLoader::new(gated_backend.clone());
        let upstream = DataLoader::new(ChainSourceLoader {
            downstream: downstream.clone(),
        });
        let reg = LoaderRegistry::new()
            .loader(upstream.clone())
            .loader(downstream.clone());

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut driver =
            std::pin::pin!(reg.run_with_dispatch(async {
                reg.get::<ChainSourceLoader>().unwrap().load(1).await
            }));

        // Poll 1: starts upstream wave -> upstream queues downstream key 1 ->
        // CheckPending -> SpawnWaves spawns downstream wave (parked on gate).
        assert!(
            driver
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(
            !reg.has_pending(),
            "chained downstream wave must already be spawned in Poll 1"
        );

        // Open downstream gate and wake -> Poll 2 finishes both waves and inner future!
        let wakes_before = wake.wakes.load(Ordering::SeqCst);
        gated_backend.gate.store(true, Ordering::SeqCst);
        gated_backend.waker.lock().unwrap().take().unwrap().wake();
        assert!(wake.wakes.load(Ordering::SeqCst) > wakes_before);
        assert_eq!(
            driver.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(Ok(Some(11)))
        );
    }

    // 2. Dropping `run_with_dispatch` mid-flight while chained wave is pending
    //    drops active waves, evicts pending cache entries, and aborts external waiters.
    {
        let gated_backend = GatedLoader::default();
        let downstream = DataLoader::new(gated_backend.clone());
        let upstream = DataLoader::new(ChainSourceLoader {
            downstream: downstream.clone(),
        });
        let reg = LoaderRegistry::new()
            .loader(upstream.clone())
            .loader(downstream.clone());

        let ext_wake = Arc::new(CountingWake::default());
        let ext_waker = Waker::from(Arc::clone(&ext_wake));
        let mut external_waiter = upstream.load(1);
        assert!(poll_once(&mut external_waiter, &ext_waker).is_pending());

        {
            let mut driver = std::pin::pin!(reg.run_with_dispatch(async {
                reg.get::<ChainSourceLoader>().unwrap().load(1).await
            }));
            assert!(
                driver
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            // `driver` drops here while both upstream and downstream waves are active!
        }

        assert_eq!(upstream.cache_len(), 0);
        assert_eq!(downstream.cache_len(), 0);
        assert!(!reg.has_pending());
        assert_eq!(
            ext_wake.wakes.load(Ordering::SeqCst),
            1,
            "external waiter must be woken when run_with_dispatch drops mid-flight"
        );
        expect_abort_panic(&mut external_waiter, &ext_waker);
    }
}

// ---------------------------------------------------------------------------
// Regression tests for caught user panics (`V::clone`, `E::clone`, `K::hash`,
// `K::eq`) during settlement of `LoadFuture`, `LoadManyFuture`, and
// `LoadManyOrderedFuture` (`spec/LoadManyFuture.tla`).
// ---------------------------------------------------------------------------

/// Value wrapper that panics when `panic_on` counts down to 0 on `Clone`
/// (panics once, then succeeds on subsequent clones), and holds an `Arc<()>`
/// token so tests can verify immediate release on unwind.
#[derive(Debug)]
struct PanicOnceVal {
    id: u64,
    token: Arc<()>,
    /// Counts down on each `clone()` when `Some`; panics on the call that
    /// decrements from 1 to 0, then all subsequent clones succeed.
    panic_on: Option<Arc<AtomicUsize>>,
}

impl PartialEq for PanicOnceVal {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for PanicOnceVal {}

/// Decrements `counter` if non-zero, returning `true` on the single call that
/// decrements it from `1` to `0`.
fn should_panic_once(counter: &AtomicUsize) -> bool {
    let mut cur = counter.load(Ordering::SeqCst);
    while cur > 0 {
        match counter.compare_exchange_weak(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return cur == 1,
            Err(next) => cur = next,
        }
    }
    false
}

impl Clone for PanicOnceVal {
    fn clone(&self) -> Self {
        if let Some(counter) = &self.panic_on {
            assert!(!should_panic_once(counter), "user V::clone panic");
        }
        Self {
            id: self.id,
            token: Arc::clone(&self.token),
            panic_on: self.panic_on.clone(),
        }
    }
}

/// Error wrapper that panics once when `panic_on` decrements from 1 to 0 on
/// `Clone`, then succeeds on subsequent clones.
#[derive(Debug)]
struct PanicOnceErr {
    msg: &'static str,
    panic_on: Option<Arc<AtomicUsize>>,
}

impl PartialEq for PanicOnceErr {
    fn eq(&self, other: &Self) -> bool {
        self.msg == other.msg
    }
}

impl Eq for PanicOnceErr {}

impl Clone for PanicOnceErr {
    fn clone(&self) -> Self {
        if let Some(counter) = &self.panic_on {
            assert!(!should_panic_once(counter), "user E::clone panic");
        }
        Self {
            msg: self.msg,
            panic_on: self.panic_on.clone(),
        }
    }
}

/// Key wrapper whose `Hash` or `Eq` panics once when its countdown hits 1,
/// then succeeds on subsequent calls.
#[derive(Clone, Debug)]
struct PanicOnceKey {
    id: u64,
    /// When `true`, forces a constant hash so two distinct keys collide
    /// and exercise `PartialEq::eq` inside `HashMap::insert`.
    collide_hash: bool,
    panic_hash_on: Option<Arc<AtomicUsize>>,
    panic_eq_on: Option<Arc<AtomicUsize>>,
}

impl PartialEq for PanicOnceKey {
    fn eq(&self, other: &Self) -> bool {
        for counter in [&self.panic_eq_on, &other.panic_eq_on]
            .into_iter()
            .flatten()
        {
            assert!(!should_panic_once(counter), "user K::eq panic");
        }
        self.id == other.id
    }
}

impl Eq for PanicOnceKey {}

impl std::hash::Hash for PanicOnceKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        if let Some(counter) = &self.panic_hash_on {
            assert!(!should_panic_once(counter), "user K::hash panic");
        }
        if self.collide_hash {
            0u64.hash(state);
        } else {
            self.id.hash(state);
        }
    }
}

/// Configurable loader for settlement-unwind tests across single-batch,
/// chunked, and multi-batch paths.
#[derive(Clone)]
struct SettlementTestLoader {
    val_panic: Option<Arc<AtomicUsize>>,
    err_panic: Option<Arc<AtomicUsize>>,
    fail_key: Option<u64>,
    pending_key: Option<u64>,
    gate: Arc<AtomicBool>,
}

impl Default for SettlementTestLoader {
    fn default() -> Self {
        Self {
            val_panic: None,
            err_panic: None,
            fail_key: None,
            pending_key: None,
            gate: Arc::new(AtomicBool::new(true)),
        }
    }
}

struct SettlementTestFuture {
    keys: Vec<PanicOnceKey>,
    cfg: SettlementTestLoader,
}

impl Future for SettlementTestFuture {
    type Output = Result<HashMap<PanicOnceKey, PanicOnceVal>, PanicOnceErr>;

    #[allow(clippy::mutable_key_type)]
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(fk) = self.cfg.fail_key
            && self.keys.iter().any(|k| k.id == fk)
        {
            return Poll::Ready(Err(PanicOnceErr {
                msg: "chunk err",
                panic_on: self.cfg.err_panic.clone(),
            }));
        }
        if let Some(pk) = self.cfg.pending_key
            && self.keys.iter().any(|k| k.id == pk)
            && !self.cfg.gate.load(Ordering::SeqCst)
        {
            return Poll::Pending;
        }
        let mut map = HashMap::with_capacity(self.keys.len());
        for k in &self.keys {
            map.insert(
                PanicOnceKey {
                    id: k.id,
                    collide_hash: k.collide_hash,
                    panic_hash_on: None,
                    panic_eq_on: None,
                },
                PanicOnceVal {
                    id: k.id * 10,
                    token: Arc::new(()),
                    panic_on: self.cfg.val_panic.clone(),
                },
            );
        }
        Poll::Ready(Ok(map))
    }
}

impl BatchLoader for SettlementTestLoader {
    type Key = PanicOnceKey;
    type Value = PanicOnceVal;
    type Error = PanicOnceErr;

    fn load_batch(
        &self,
        keys: &[PanicOnceKey],
    ) -> impl Future<Output = Result<HashMap<PanicOnceKey, PanicOnceVal>, PanicOnceErr>> + Send
    {
        SettlementTestFuture {
            keys: keys.to_vec(),
            cfg: self.clone(),
        }
    }
}

fn key(id: u64) -> PanicOnceKey {
    PanicOnceKey {
        id,
        collide_hash: false,
        panic_hash_on: None,
        panic_eq_on: None,
    }
}

fn panicking_key(id: u64, panic_on: Arc<AtomicUsize>) -> PanicOnceKey {
    PanicOnceKey {
        id,
        collide_hash: false,
        panic_hash_on: Some(panic_on),
        panic_eq_on: None,
    }
}

fn colliding_key(id: u64, panic_eq_on: Option<Arc<AtomicUsize>>) -> PanicOnceKey {
    PanicOnceKey {
        id,
        collide_hash: true,
        panic_hash_on: None,
        panic_eq_on,
    }
}

fn val(id: u64, token: Arc<()>) -> PanicOnceVal {
    PanicOnceVal {
        id,
        token,
        panic_on: None,
    }
}

fn expect_user_panic<F: Future + Unpin>(fut: &mut F, waker: &Waker, needle: &str) {
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(fut, waker);
    }))
    .expect_err("expected user panic during settlement");
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default();
    assert!(
        msg.contains(needle),
        "expected panic containing {needle:?}, got: {msg:?}"
    );
}

/// LM-3 (`UserPanicMarksCompleted`):
/// `LoadManyFuture::SingleContiguous` — fast path and chunked slow path.
///
/// If `V::clone`, `K::hash`, or `E::clone` panics during settlement and the
/// caller catches the unwind, the future must already be `Completed` (with any
/// parked waiter settled) so re-polling panics with "polled after completion"
/// instead of silently returning `Ok(HashMap::new())` or retrying `E::clone`.
#[test]
fn load_many_single_contiguous_user_panic_completes_and_settles_waiter() {
    let noop = Waker::noop();

    // 1. Fast path: `V::clone` panics on the 2nd key inside `settle_many_contiguous`.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let mut fut = loader.load_many([key(1), key(2)]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        // Arm panic on the 2nd `V::clone()` during `fut.poll`.
        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }

    // 2. Fast path: `K::hash` panics during `HashMap::insert` inside `settle_many_contiguous`.
    {
        let hash_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader::default());
        let mut fut = loader.load_many([key(1), panicking_key(2, Arc::clone(&hash_panic))]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        hash_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user K::hash panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }

    // 2b. Fast path: `K::eq` panics during `HashMap::insert` on hash collision
    // inside `settle_many_contiguous`.
    {
        let eq_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader::default());
        let mut fut = loader.load_many([
            colliding_key(1, None),
            colliding_key(2, Some(Arc::clone(&eq_panic))),
        ]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        eq_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user K::eq panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }

    // 3. Chunked slow path: chunk 0 stays pending (waiter parked on it),
    // chunk 1 fails and its `E::clone` panics once. Must settle waiter and
    // transition to `Completed` before panicking.
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::with_config(
            SettlementTestLoader {
                err_panic: Some(Arc::clone(&err_panic)),
                fail_key: Some(2),
                pending_key: Some(1),
                gate: Arc::clone(&gate),
                ..Default::default()
            },
            LoaderConfig::new().max_batch_size(1),
        );
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = loader.load_many([key(1), key(2)]);
        assert!(poll_once(&mut fut, &waker).is_pending());
        assert_eq!(Arc::strong_count(&wake), 3);

        let mut d = std::pin::pin!(loader.dispatch());
        assert!(d.as_mut().poll(&mut Context::from_waker(noop)).is_pending());

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user E::clone panic");
        assert_eq!(
            Arc::strong_count(&wake),
            2,
            "SingleContiguous chunked E::clone panic must settle parked waiter immediately"
        );
        expect_polled_after_completion_panic(&mut fut, &waker);
    }
}

/// LM-3 (`UserPanicMarksCompleted`):
/// `LoadManyFuture::SingleIndexed` — fast path and chunked slow path.
#[test]
fn load_many_single_indexed_user_panic_completes_and_releases_resources() {
    let noop = Waker::noop();

    // 1. Fast path: primed cached value + 2 pending misses; `V::clone` panics
    // on the 2nd miss inside `settle_many_indexed`.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let mut fut = loader.load_many([key(99), key(1), key(2)]);
        loader.clear(&key(99));
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        assert_eq!(
            Arc::strong_count(&cached_tok),
            1,
            "SingleIndexed must release cached results before panicking"
        );
        expect_polled_after_completion_panic(&mut fut, noop);
    }

    // 2. Chunked slow path: primed value + chunk 0 pending (waiter parked) +
    // chunk 1 fails with panicking `E::clone`.
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::with_config(
            SettlementTestLoader {
                err_panic: Some(Arc::clone(&err_panic)),
                fail_key: Some(2),
                pending_key: Some(1),
                gate: Arc::clone(&gate),
                ..Default::default()
            },
            LoaderConfig::new().max_batch_size(1),
        );
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut fut = loader.load_many([key(99), key(1), key(2)]);
        loader.clear(&key(99));
        assert!(poll_once(&mut fut, &waker).is_pending());

        let mut d = std::pin::pin!(loader.dispatch());
        assert!(d.as_mut().poll(&mut Context::from_waker(noop)).is_pending());

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user E::clone panic");
        assert_eq!(
            Arc::strong_count(&wake),
            2,
            "SingleIndexed chunked E::clone panic must settle parked waiter immediately"
        );
        assert_eq!(
            Arc::strong_count(&cached_tok),
            1,
            "SingleIndexed chunked E::clone panic must release cached results immediately"
        );
        expect_polled_after_completion_panic(&mut fut, &waker);
    }

    // 3. Chunked slow path: `K::hash` panics during `HashMap::insert` when all
    // chunks resolve.
    {
        let hash_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::with_config(
            SettlementTestLoader::default(),
            LoaderConfig::new().max_batch_size(1),
        );
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let mut fut =
            loader.load_many([key(99), key(1), panicking_key(2, Arc::clone(&hash_panic))]);
        loader.clear(&key(99));
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        hash_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user K::hash panic");
        assert_eq!(Arc::strong_count(&cached_tok), 1);
        expect_polled_after_completion_panic(&mut fut, noop);
    }
}

/// LM-3 (`UserPanicMarksCompleted`):
/// `LoadManyFuture::Multi` — `K::hash` panic after `swap_remove` and `V::clone`
/// panic with sibling pending batch waiter.
#[test]
fn load_many_multi_user_panic_completes_and_releases_sibling_waiters() {
    let noop = Waker::noop();

    // 1. Batch A stays pending (waiter parked), Batch B resolves and `K::hash`
    // panics on `results.insert` after `pending.swap_remove`.
    {
        let gate = Arc::new(AtomicBool::new(false));
        let hash_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            pending_key: Some(1),
            gate: Arc::clone(&gate),
            ..Default::default()
        });
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        // Put key 1 in Batch A and start dispatching (stays pending).
        let _keep_a = loader.load(key(1));
        let mut dispatch_a = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch_a
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        // `fut` spans cached 99, Batch A (key 1), and Batch B (key 2).
        let mut fut =
            loader.load_many([key(99), key(1), panicking_key(2, Arc::clone(&hash_panic))]);
        loader.clear(&key(99));

        // Dispatch Batch B to completion while Batch A stays pending.
        let mut dispatch_b = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch_b.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        // Poll: key 1 parks `waker` on Batch A, key 2 resolves and panics in `K::hash`.
        hash_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user K::hash panic");
        assert_eq!(
            Arc::strong_count(&wake),
            2,
            "Multi K::hash panic must drop sibling LoadFuture and unregister its waiter"
        );
        assert_eq!(
            Arc::strong_count(&cached_tok),
            1,
            "Multi K::hash panic must drop cached results immediately"
        );
        expect_polled_after_completion_panic(&mut fut, &waker);
    }

    // 2. Both batches resolved; `K::hash` panics on the last pending key.
    // Without move-out, `pending` becomes empty and re-poll silently returns partial `Ok`!
    {
        let hash_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::new(SettlementTestLoader {
            pending_key: Some(1),
            gate: Arc::clone(&gate),
            ..Default::default()
        });
        let _keep_a = loader.load(key(1));
        let mut dispatch_a = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch_a
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        let mut fut = loader.load_many([key(1), panicking_key(2, Arc::clone(&hash_panic))]);
        let mut dispatch_b = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch_b.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );
        gate.store(true, Ordering::SeqCst);
        assert_eq!(
            dispatch_a.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );

        hash_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user K::hash panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }
}

/// LM-3 (`UserPanicMarksCompleted`):
/// `LoadManyOrderedFuture` across `SingleContiguous`, `SingleSlots`,
/// `SingleIndexed`, and `Multi`.
#[test]
#[allow(clippy::too_many_lines)]
fn load_many_ordered_user_panic_completes_and_releases_resources() {
    let noop = Waker::noop();

    // 1. `SingleContiguous`: fast path `V::clone` panic + chunked slow path `E::clone` panic.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let mut fut = loader.load_many_ordered([key(1), key(2)]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::with_config(
            SettlementTestLoader {
                err_panic: Some(Arc::clone(&err_panic)),
                fail_key: Some(2),
                pending_key: Some(1),
                gate: Arc::clone(&gate),
                ..Default::default()
            },
            LoaderConfig::new().max_batch_size(1),
        );
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = loader.load_many_ordered([key(1), key(2)]);
        assert!(poll_once(&mut fut, &waker).is_pending());

        let mut d = std::pin::pin!(loader.dispatch());
        assert!(d.as_mut().poll(&mut Context::from_waker(noop)).is_pending());

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user E::clone panic");
        assert_eq!(Arc::strong_count(&wake), 2);
        expect_polled_after_completion_panic(&mut fut, &waker);
    }

    // 2. `SingleSlots` (duplicate keys `[1, 2, 1]`): fast path `V::clone` panic
    // + chunked slow path `E::clone` panic.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let mut fut = loader.load_many_ordered([key(1), key(2), key(1)]);
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::with_config(
            SettlementTestLoader {
                err_panic: Some(Arc::clone(&err_panic)),
                fail_key: Some(2),
                pending_key: Some(1),
                gate: Arc::clone(&gate),
                ..Default::default()
            },
            LoaderConfig::new().max_batch_size(1),
        );
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = loader.load_many_ordered([key(1), key(2), key(1)]);
        assert!(poll_once(&mut fut, &waker).is_pending());

        let mut d = std::pin::pin!(loader.dispatch());
        assert!(d.as_mut().poll(&mut Context::from_waker(noop)).is_pending());

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user E::clone panic");
        assert_eq!(Arc::strong_count(&wake), 2);
        expect_polled_after_completion_panic(&mut fut, &waker);
    }

    // 3. `SingleIndexed` (primed value + misses): fast path `V::clone` panic
    // mid-drain + chunked slow path `E::clone` panic.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let mut fut = loader.load_many_ordered([key(99), key(1), key(2)]);
        loader.clear(&key(99));
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2)
        );

        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        assert_eq!(
            Arc::strong_count(&cached_tok),
            1,
            "Ordered SingleIndexed must release cached values before panicking"
        );
        expect_polled_after_completion_panic(&mut fut, noop);
    }
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::with_config(
            SettlementTestLoader {
                err_panic: Some(Arc::clone(&err_panic)),
                fail_key: Some(2),
                pending_key: Some(1),
                gate: Arc::clone(&gate),
                ..Default::default()
            },
            LoaderConfig::new().max_batch_size(1),
        );
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut fut = loader.load_many_ordered([key(99), key(1), key(2)]);
        loader.clear(&key(99));
        assert!(poll_once(&mut fut, &waker).is_pending());

        let mut d = std::pin::pin!(loader.dispatch());
        assert!(d.as_mut().poll(&mut Context::from_waker(noop)).is_pending());

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user E::clone panic");
        assert_eq!(Arc::strong_count(&wake), 2);
        assert_eq!(Arc::strong_count(&cached_tok), 1);
        expect_polled_after_completion_panic(&mut fut, &waker);
    }

    // 4. `Multi`: Batch A pending (waiter parked), Batch B resolves with
    // panicking `V::clone`. Must drop sibling `LoadFuture` (unregistering
    // waiter on Batch A) and cached value, and transition to `Completed`.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            pending_key: Some(1),
            gate: Arc::clone(&gate),
            ..Default::default()
        });
        let cached_tok = Arc::new(());
        loader.prime(key(99), val(990, Arc::clone(&cached_tok)));

        let _keep_a = loader.load(key(1));
        let mut dispatch_a = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch_a
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending()
        );

        let mut fut = loader.load_many_ordered([key(99), key(1), key(2)]);
        loader.clear(&key(99));

        let mut dispatch_b = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch_b.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        val_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user V::clone panic");
        assert_eq!(
            Arc::strong_count(&wake),
            2,
            "Ordered Multi V::clone panic must unregister sibling batch waiter"
        );
        assert_eq!(
            Arc::strong_count(&cached_tok),
            1,
            "Ordered Multi V::clone panic must release cached values immediately"
        );
        expect_polled_after_completion_panic(&mut fut, &waker);
    }
}

/// LM-3 (`UserPanicMarksCompleted`):
/// `LoadFuture` — `V::clone` and `E::clone` panics on settlement must leave
/// the future `Completed` so re-polling traps instead of retrying `Clone`.
#[test]
fn load_future_user_panic_completes_future() {
    let noop = Waker::noop();

    // 1. `V::clone` panics once.
    {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let mut fut = loader.load(key(1));
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );

        val_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user V::clone panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }

    // 2. `E::clone` panics once.
    {
        let err_panic = Arc::new(AtomicUsize::new(0));
        let loader = DataLoader::new(SettlementTestLoader {
            err_panic: Some(Arc::clone(&err_panic)),
            fail_key: Some(1),
            ..Default::default()
        });
        let mut fut = loader.load(key(1));
        let mut d = std::pin::pin!(loader.dispatch());
        assert_eq!(
            d.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(1)
        );

        err_panic.store(1, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user E::clone panic");
        expect_polled_after_completion_panic(&mut fut, noop);
    }
}

/// Drive `make` through every single-batch multi-key state: `load_many` as
/// `SingleContiguous` / `SingleIndexed`, then `load_many_ordered` as
/// `SingleContiguous` / `SingleSlots` / `SingleIndexed`. Key 99 is primed.
macro_rules! for_each_single_batch_future {
    ($check:ident) => {
        $check("many contiguous", |l| l.load_many([key(1), key(2)]));
        $check("many indexed", |l| l.load_many([key(99), key(1), key(2)]));
        $check("ordered contiguous", |l| {
            l.load_many_ordered([key(1), key(2)])
        });
        $check("ordered slots", |l| {
            l.load_many_ordered([key(1), key(2), key(1)])
        });
        $check("ordered indexed", |l| {
            l.load_many_ordered([key(99), key(1), key(2)])
        });
    };
}

/// One key per chunk, with key 99 primed. `clear(&key(99))` before counting
/// references to the returned token.
fn chunked_settlement_loader(
    backend: SettlementTestLoader,
) -> (DataLoader<SettlementTestLoader>, Arc<()>) {
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let token = Arc::new(());
    loader.prime(key(99), val(990, Arc::clone(&token)));
    (loader, token)
}

/// LM-3 (`UserPanicMarksCompleted`): `V::clone` panics on the 2nd chunk once
/// every chunk has resolved (`SingleBatchReady::ChunkedResolved`).
#[test]
fn chunked_resolved_user_panic_completes_every_single_batch_state() {
    fn check<F: Future + Unpin>(
        name: &str,
        make: impl FnOnce(&DataLoader<SettlementTestLoader>) -> F,
    ) {
        let val_panic = Arc::new(AtomicUsize::new(0));
        let (loader, token) = chunked_settlement_loader(SettlementTestLoader {
            val_panic: Some(Arc::clone(&val_panic)),
            ..Default::default()
        });
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = make(&loader);
        loader.clear(&key(99));
        assert!(poll_once(&mut fut, &waker).is_pending(), "{name}");
        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(2),
            "{name}"
        );

        val_panic.store(2, Ordering::SeqCst);
        expect_user_panic(&mut fut, &waker, "user V::clone panic");
        assert_eq!(Arc::strong_count(&wake), 2, "{name}: waker retained");
        assert_eq!(Arc::strong_count(&token), 1, "{name}: cached hit retained");
        expect_polled_after_completion_panic(&mut fut, &waker);
    }
    for_each_single_batch_future!(check);
}

/// LM-2 (`AbortedUnwindMarksCompleted`): dispatch is cancelled after chunk 1
/// (key 2) published but while chunk 0 (key 1) is in flight, so the future
/// reads a mix of `Resolved` and `Aborted` chunks.
#[test]
fn chunked_partial_publish_abort_completes_every_single_batch_state() {
    fn check<F: Future + Unpin>(
        name: &str,
        make: impl FnOnce(&DataLoader<SettlementTestLoader>) -> F,
    ) {
        let (loader, token) = chunked_settlement_loader(SettlementTestLoader {
            pending_key: Some(1),
            gate: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        });
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = make(&loader);
        loader.clear(&key(99));
        assert!(poll_once(&mut fut, &waker).is_pending(), "{name}");
        let mut dispatch = Box::pin(loader.dispatch());
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "{name}"
        );
        assert!(poll_once(&mut fut, &waker).is_pending(), "{name}");
        drop(dispatch);

        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1, "{name}");
        expect_abort_panic(&mut fut, &waker);
        assert_eq!(Arc::strong_count(&wake), 2, "{name}: waker retained");
        assert_eq!(Arc::strong_count(&token), 1, "{name}: cached hit retained");
        expect_polled_after_completion_panic(&mut fut, &waker);
    }
    for_each_single_batch_future!(check);
}

/// A task whose last waker panics when dropped, once armed.
struct PanicOnDropWake {
    armed: Arc<AtomicBool>,
}

impl Wake for PanicOnDropWake {
    fn wake(self: Arc<Self>) {
        unreachable!("the entry leaves the batch before its chunk publishes");
    }
}

impl Drop for PanicOnDropWake {
    fn drop(&mut self) {
        assert!(
            !self.armed.swap(false, Ordering::SeqCst),
            "user Waker::drop panic"
        );
    }
}

/// LM-3 (`UserPanicMarksCompleted`): chunk 1 fails while the future's waiter is
/// parked on in-flight chunk 0, and dropping that waker during
/// `WaiterEvent::Finish` panics. The future must already be `Completed`, the
/// entry must be gone, and the batch must still be usable by its publisher.
#[test]
fn waker_drop_panic_during_finish_completes_every_single_batch_state() {
    fn check<F: Future + Unpin>(
        name: &str,
        make: impl FnOnce(&DataLoader<SettlementTestLoader>) -> F,
    ) {
        let noop = Waker::noop();
        let gate = Arc::new(AtomicBool::new(false));
        let (loader, token) = chunked_settlement_loader(SettlementTestLoader {
            fail_key: Some(2),
            pending_key: Some(1),
            gate: Arc::clone(&gate),
            ..Default::default()
        });
        let armed = Arc::new(AtomicBool::new(false));

        let mut fut = make(&loader);
        loader.clear(&key(99));
        {
            // The batch keeps the only reference to this waker's task.
            let bomb = Waker::from(Arc::new(PanicOnDropWake {
                armed: Arc::clone(&armed),
            }));
            assert!(poll_once(&mut fut, &bomb).is_pending(), "{name}");
        }
        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(noop))
                .is_pending(),
            "{name}"
        );

        armed.store(true, Ordering::SeqCst);
        expect_user_panic(&mut fut, noop, "user Waker::drop panic");
        assert_eq!(Arc::strong_count(&token), 1, "{name}: cached hit retained");
        expect_polled_after_completion_panic(&mut fut, noop);

        gate.store(true, Ordering::SeqCst);
        assert_eq!(
            dispatch.as_mut().poll(&mut Context::from_waker(noop)),
            Poll::Ready(2),
            "{name}"
        );
    }
    for_each_single_batch_future!(check);
}

/// `Waker::clone` panics while re-parking.
///
/// A single-batch future parks in place, so it stays pending with its original
/// waiter and can still finish. A `Multi` future is moved out while it polls
/// its `LoadFuture`s, so it completes and unregisters every sibling waiter.
#[test]
fn waker_clone_panic_while_parking_never_strands_a_waiter() {
    fn check_single<F: Future + Unpin>(
        name: &str,
        make: impl FnOnce(&DataLoader<SettlementTestLoader>) -> F,
    ) {
        let (loader, _token) = chunked_settlement_loader(SettlementTestLoader::default());
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = make(&loader);
        assert!(poll_once(&mut fut, &waker).is_pending(), "{name}");
        expect_user_panic(&mut fut, &panicking_clone_waker(), "boom in Waker::clone");
        assert_eq!(Arc::strong_count(&wake), 3, "{name}: original waker lost");

        let mut dispatch = std::pin::pin!(loader.dispatch());
        assert_eq!(
            dispatch
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(2),
            "{name}"
        );
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1, "{name}");
        assert!(poll_once(&mut fut, &waker).is_ready(), "{name}");
    }
    fn check_multi<F: Future + Unpin>(
        name: &str,
        make: impl FnOnce(&DataLoader<SettlementTestLoader>) -> F,
    ) {
        let loader = DataLoader::new(SettlementTestLoader {
            pending_key: Some(1),
            gate: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        });
        // Key 1 is in flight in batch A; key 2 is queued in batch B.
        let _keep_a = loader.load(key(1));
        let mut dispatch_a = std::pin::pin!(loader.dispatch());
        assert!(
            dispatch_a
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));

        let mut fut = make(&loader);
        assert!(poll_once(&mut fut, &waker).is_pending(), "{name}");
        assert_eq!(Arc::strong_count(&wake), 4, "{name}: one entry per batch");
        expect_user_panic(&mut fut, &panicking_clone_waker(), "boom in Waker::clone");
        assert_eq!(Arc::strong_count(&wake), 2, "{name}: sibling waiter kept");
        expect_polled_after_completion_panic(&mut fut, &waker);
    }
    for_each_single_batch_future!(check_single);
    check_multi("many multi", |l| l.load_many([key(1), key(2)]));
    check_multi("ordered multi", |l| l.load_many_ordered([key(1), key(2)]));
}

// ---------------------------------------------------------------------------
// End-to-end tests for `MultiGroupState` (`dispatch_chunked` poll_fn driver,
// `spec/ChunkedDispatch.tla`).
//
// These pin what a caller of `dispatch()` observes. The enclosing `async fn`
// frames also drop their locals on unwind, so the move-out-before-poll order
// itself is pinned by the `multi_group_state_*` unit tests in `src/loader.rs`.
// ---------------------------------------------------------------------------

/// Re-polling a `dispatch()` future after a caught panic must hit the re-poll
/// trap, not run the scripted loader panic a second time.
fn expect_repoll_trap<F: Future>(dispatch: Pin<&mut F>, waker: &Waker) {
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = dispatch.poll(&mut Context::from_waker(waker));
    }))
    .expect_err("re-polling after a caught panic must trap");
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default();
    assert!(!msg.contains("scripted panic"), "unexpected panic: {msg}");
    assert!(
        msg.contains("polled after") || msg.contains("resumed after"),
        "unexpected panic: {msg}"
    );
}

/// MG-1 (`MultiGroupStorageConsistency`):
///
/// With 2 chunk groups (`num_chunks = 6`, `max_batch_size = 1`, group 0 =
/// chunks `0..4`, group 1 = chunks `4..6`):
/// - Poll 1: group 0 chunk 0 stays `Pending` (holding `group0_token`), chunks
///   1..4 succeed; group 1 chunk 4 returns `Pending` on poll 1 and panics on
///   poll 2, chunk 5 stays `Pending` (holding `group1_token`).
/// - Poll 2 (wrapped in `catch_unwind`, WITHOUT dropping `dispatch` yet):
///   chunk 4 panics while `MultiGroupState` is in `Polling`.
///
/// The unwind must immediately drop EVERY remaining group future (only the
/// test's and the loader's handles on `group0_token` and `group1_token` are
/// left, `strong_count == 2`) before `dispatch` itself is dropped, and
/// re-polling `dispatch` must trap.
#[test]
fn chunked_dispatch_multi_group_polling_panic_drops_remaining_groups_immediately() {
    #[derive(Clone)]
    struct MultiGroupPanicLoader {
        group0_token: Arc<()>,
        group1_token: Arc<()>,
        chunk4_polls: Arc<AtomicUsize>,
    }

    struct MultiGroupChunkFut {
        key: u64,
        _token: Option<Arc<()>>,
        chunk4_polls: Arc<AtomicUsize>,
    }

    impl Future for MultiGroupChunkFut {
        type Output = Result<HashMap<u64, u64>, String>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            match self.key {
                0 | 5 => Poll::Pending,
                4 => {
                    let poll_num = self.chunk4_polls.fetch_add(1, Ordering::SeqCst);
                    if poll_num == 0 {
                        Poll::Pending
                    } else {
                        panic!("scripted panic in chunk 4 on poll 2");
                    }
                }
                k => Poll::Ready(Ok(HashMap::from([(k, k * 10)]))),
            }
        }
    }

    impl BatchLoader for MultiGroupPanicLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            let key = keys[0];
            let token = match key {
                0 => Some(Arc::clone(&self.group0_token)),
                5 => Some(Arc::clone(&self.group1_token)),
                _ => None,
            };
            MultiGroupChunkFut {
                key,
                _token: token,
                chunk4_polls: Arc::clone(&self.chunk4_polls),
            }
        }
    }

    let group0_token = Arc::new(());
    let group1_token = Arc::new(());
    let backend = MultiGroupPanicLoader {
        group0_token: Arc::clone(&group0_token),
        group1_token: Arc::clone(&group1_token),
        chunk4_polls: Arc::new(AtomicUsize::new(0)),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let noop = Waker::noop();

    let mut futs: Vec<_> = (0..6).map(|k| loader.load(k)).collect();
    let mut dispatch = Box::pin(loader.dispatch());

    // Poll 1: both groups stay pending; tokens held inside MultiGroupState::Polling.
    assert!(
        dispatch
            .as_mut()
            .poll(&mut Context::from_waker(noop))
            .is_pending()
    );
    assert_eq!(Arc::strong_count(&group0_token), 3); // local + loader + future
    assert_eq!(Arc::strong_count(&group1_token), 3);

    // Poll 2: chunk 4 panics inside MultiGroupState::Polling.
    // Do NOT drop `dispatch` yet — remaining group futures must already be dropped.
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _ = dispatch.as_mut().poll(&mut Context::from_waker(noop));
    }));
    assert!(panicked.is_err(), "chunk 4 must panic on poll 2");

    assert_eq!(
        Arc::strong_count(&group0_token),
        2,
        "group 0 future must be dropped immediately during MultiGroupState::Polling unwind"
    );
    assert_eq!(
        Arc::strong_count(&group1_token),
        2,
        "group 1 future must be dropped immediately during MultiGroupState::Polling unwind"
    );

    // Re-polling `dispatch` after the caught panic must trap.
    expect_repoll_trap(dispatch.as_mut(), noop);

    // Dropping `dispatch` triggers `DispatchGuard::drop` to abort unresolved chunks.
    drop(dispatch);
    for (k, fut) in futs.iter_mut().enumerate() {
        match k {
            1..=3 => assert_eq!(poll_once(fut, noop), Poll::Ready(Ok(Some(k as u64 * 10)))),
            0 | 4 | 5 => expect_abort_panic(fut, noop),
            _ => unreachable!(),
        }
    }
}

/// MG-1 (`MultiGroupStorageConsistency`) during `Init`:
///
/// Group 0 stays `Pending` (holding `group0_token`), group 1 panics on Poll 1.
/// Unwinding must drop group 0's future immediately before `dispatch` is dropped.
#[test]
fn chunked_dispatch_multi_group_init_panic_drops_earlier_pending_group_immediately() {
    #[derive(Clone)]
    struct InitPanicLoader {
        group0_token: Arc<()>,
    }

    struct InitPanicFut {
        key: u64,
        _token: Option<Arc<()>>,
    }

    impl Future for InitPanicFut {
        type Output = Result<HashMap<u64, u64>, String>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            match self.key {
                0 => Poll::Pending,
                4 => panic!("scripted panic in chunk 4 during Init"),
                k => Poll::Ready(Ok(HashMap::from([(k, k * 10)]))),
            }
        }
    }

    impl BatchLoader for InitPanicLoader {
        type Key = u64;
        type Value = u64;
        type Error = String;

        fn load_batch(
            &self,
            keys: &[u64],
        ) -> impl Future<Output = Result<HashMap<u64, u64>, String>> + Send {
            let key = keys[0];
            let token = (key == 0).then(|| Arc::clone(&self.group0_token));
            InitPanicFut { key, _token: token }
        }
    }

    let group0_token = Arc::new(());
    let backend = InitPanicLoader {
        group0_token: Arc::clone(&group0_token),
    };
    let loader = DataLoader::with_config(backend, LoaderConfig::new().max_batch_size(1));
    let noop = Waker::noop();

    let mut futs: Vec<_> = (0..5).map(|k| loader.load(k)).collect();
    let mut dispatch = Box::pin(loader.dispatch());

    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _ = dispatch.as_mut().poll(&mut Context::from_waker(noop));
    }));
    assert!(panicked.is_err(), "chunk 4 must panic during Init");

    assert_eq!(
        Arc::strong_count(&group0_token),
        2,
        "group 0 future must be dropped immediately during Init unwind"
    );
    expect_repoll_trap(dispatch.as_mut(), noop);

    drop(dispatch);
    for (k, fut) in futs.iter_mut().enumerate() {
        match k {
            1..=3 => assert_eq!(poll_once(fut, noop), Poll::Ready(Ok(Some(k as u64 * 10)))),
            0 | 4 => expect_abort_panic(fut, noop),
            _ => unreachable!(),
        }
    }
}
