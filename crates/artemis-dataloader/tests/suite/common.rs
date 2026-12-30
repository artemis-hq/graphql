//! Shared helpers for the `artemis-dataloader` integration test suite.

use std::collections::HashMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use artemis_dataloader::BatchLoader;

/// Minimal `std`-only `block_on` executor proving `artemis-dataloader` is
/// genuinely runtime-agnostic.
pub(crate) fn std_block_on<F: Future>(future: F) -> F::Output {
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

/// A waker that counts its wakes. `Arc::strong_count` on it tells whether a
/// batch still holds a clone.
#[derive(Default)]
pub(crate) struct CountingWake {
    pub(crate) wakes: AtomicUsize,
}

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

/// Poll an `Unpin` future once with `waker`.
pub(crate) fn poll_once<F: Future + Unpin>(fut: &mut F, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    Pin::new(fut).poll(&mut cx)
}

/// Recording batch loader returning `"val-{k}"` for keys (optionally skipping odd keys
/// or failing on demand).
#[derive(Clone, Default)]
pub(crate) struct RecordingLoader {
    pub(crate) batches: Arc<Mutex<Vec<Vec<u64>>>>,
    pub(crate) skip_odd: bool,
    pub(crate) fail_next: Arc<AtomicBool>,
    pub(crate) fail_always: Arc<AtomicBool>,
}

impl RecordingLoader {
    pub(crate) fn batches(&self) -> Vec<Vec<u64>> {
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
