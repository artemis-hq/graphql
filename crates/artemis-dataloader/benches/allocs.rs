//! Deterministic allocation-counting harness for `artemis-dataloader`.
//!
//! Run with:
//! `cargo bench -p artemis-dataloader --bench allocs`

use std::collections::HashMap;
use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_bench::corpora::dataloader::{duplicated_keys, unique_keys, zipf_keys};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderRegistry};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

fn block_on<F: Future>(future: F) -> F::Output {
    struct ThreadWaker(thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    thread_local! {
        static WAKER: Waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    }

    WAKER.with(|waker| {
        let mut cx = Context::from_waker(waker);
        let mut fut = pin!(future);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => thread::park(),
            }
        }
    })
}

#[derive(Clone, Copy, Default)]
struct IdentityLoader;

impl BatchLoader for IdentityLoader {
    type Key = u64;
    type Value = u64;
    type Error = ();

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
        let mut map = HashMap::with_capacity(keys.len());
        for &k in keys {
            map.insert(k, k.wrapping_mul(31));
        }
        std::future::ready(Ok(map))
    }
}

#[derive(Clone, Copy, Default)]
struct StringIdentityLoader;

impl BatchLoader for StringIdentityLoader {
    type Key = String;
    type Value = u64;
    type Error = ();

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, u64>, ()>> + Send {
        let mut map = HashMap::with_capacity(keys.len());
        for k in keys {
            map.insert(k.clone(), k.len() as u64);
        }
        std::future::ready(Ok(map))
    }
}

fn measure_load_dispatch(keys: &[u64], config: LoaderConfig) -> artemis_bench::alloc::AllocReport {
    let (_, report) = measure_allocs(|| {
        let loader = DataLoader::with_config(IdentityLoader, config);
        let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
        let n = block_on(loader.dispatch());
        let mut sum = 0u64;
        for fut in futs {
            sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
        }
        black_box((n, sum))
    });
    report
}

#[allow(clippy::too_many_lines)]
fn main() {
    let small_keys = unique_keys(100);
    let medium_keys = unique_keys(1_000);
    let large_keys = unique_keys(10_000);
    let dup_keys = duplicated_keys(1_000, 50, 42);
    let zipf = zipf_keys(1_000, 200, 1.1, 42);

    let warm = DataLoader::new(IdentityLoader);
    warm.prime_many(medium_keys.iter().map(|&k| (k, k * 31)));

    let mut rows = vec![
        (
            "load+dispatch unique (100)",
            small_keys.len() as u64,
            measure_load_dispatch(&small_keys, LoaderConfig::new()),
        ),
        (
            "load+dispatch unique (1k)",
            medium_keys.len() as u64,
            measure_load_dispatch(&medium_keys, LoaderConfig::new()),
        ),
        (
            "load+dispatch unique (10k)",
            large_keys.len() as u64,
            measure_load_dispatch(&large_keys, LoaderConfig::new()),
        ),
    ];

    let (_, report) = measure_allocs(|| {
        let loader = DataLoader::new(IdentityLoader);
        let fut = loader.load_many(medium_keys.iter().copied());
        let n = block_on(loader.dispatch());
        let map = block_on(fut).unwrap();
        black_box((n, map.len()))
    });
    rows.push(("load_many+dispatch unique (1k)", 1_000, report));

    rows.push((
        "load+dispatch 95%-dup (1k)",
        1_000,
        measure_load_dispatch(&dup_keys, LoaderConfig::new()),
    ));
    rows.push((
        "load+dispatch zipf (1k)",
        1_000,
        measure_load_dispatch(&zipf, LoaderConfig::new()),
    ));

    let (_, report) = measure_allocs(|| {
        let mut sum = 0u64;
        for &k in &medium_keys {
            sum = sum.wrapping_add(block_on(warm.load(k)).unwrap().unwrap_or(0));
        }
        black_box(sum)
    });
    rows.push(("warm cache hit load (1k)", 1_000, report));

    rows.push((
        "max_batch_size=100 split (1k)",
        1_000,
        measure_load_dispatch(&medium_keys, LoaderConfig::new().max_batch_size(100)),
    ));

    let (_, report) = measure_allocs(|| {
        let registry = LoaderRegistry::new()
            .loader_named("a", DataLoader::new(IdentityLoader))
            .loader_named("b", DataLoader::new(IdentityLoader))
            .loader_named("c", DataLoader::new(IdentityLoader));
        let la = registry.get_named::<IdentityLoader>("a").unwrap();
        let lb = registry.get_named::<IdentityLoader>("b").unwrap();
        let lc = registry.get_named::<IdentityLoader>("c").unwrap();

        let mut futs = Vec::with_capacity(1_000);
        for (i, &k) in medium_keys.iter().enumerate() {
            match i % 3 {
                0 => futs.push(la.load(k)),
                1 => futs.push(lb.load(k)),
                _ => futs.push(lc.load(k)),
            }
        }
        let n = block_on(registry.dispatch_all());
        let mut sum = 0u64;
        for fut in futs {
            sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
        }
        black_box((n, sum))
    });
    rows.push(("registry dispatch_all 3 loaders (1k)", 1_000, report));

    // Wave 2 on a warm loader: Wave 1 populates cache, then Wave 2 loads disjoint keys.
    let wave2_keys: Vec<u64> = (10_000..10_100).collect();
    let warm_wave = DataLoader::new(IdentityLoader);
    drop(warm_wave.load_many(small_keys.iter().copied()));
    let _ = block_on(warm_wave.dispatch());
    let (_, report) = measure_allocs(|| {
        let futs: Vec<_> = wave2_keys.iter().map(|&k| warm_wave.load(k)).collect();
        let n = block_on(warm_wave.dispatch());
        let mut sum = 0u64;
        for fut in futs {
            sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
        }
        black_box((n, sum))
    });
    rows.push(("wave2 warm load+dispatch (100)", 100, report));

    let warm_many = DataLoader::new(IdentityLoader);
    drop(warm_many.load_many(small_keys.iter().copied()));
    let _ = block_on(warm_many.dispatch());
    let (_, report) = measure_allocs(|| {
        let fut = warm_many.load_many(wave2_keys.iter().copied());
        let n = block_on(warm_many.dispatch());
        let map = block_on(fut).unwrap();
        black_box((n, map.len()))
    });
    rows.push(("wave2 warm load_many+dispatch (100)", 100, report));

    let warm_ordered = DataLoader::new(IdentityLoader);
    drop(warm_ordered.load_many_ordered(small_keys.iter().copied()));
    let _ = block_on(warm_ordered.dispatch());
    let (_, report) = measure_allocs(|| {
        let fut = warm_ordered.load_many_ordered(wave2_keys.iter().copied());
        let n = block_on(warm_ordered.dispatch());
        let vals = block_on(fut).unwrap();
        black_box((n, vals.len()))
    });
    rows.push(("wave2 warm load_many_ordered (100)", 100, report));

    let string_keys: Vec<String> = (0..100u64).map(|k| format!("user-id-{k:06}")).collect();
    let (_, report) = measure_allocs(|| {
        let loader = DataLoader::new(StringIdentityLoader);
        let futs: Vec<_> = string_keys
            .iter()
            .cloned()
            .map(|k| loader.load(k))
            .collect();
        let n = block_on(loader.dispatch());
        let mut sum = 0u64;
        for fut in futs {
            sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
        }
        black_box((n, sum))
    });
    rows.push(("string keys load+dispatch (100)", 100, report));

    println!("\n=== artemis-dataloader deterministic allocation report ===");
    print_alloc_table(&rows);
}
