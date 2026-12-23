//! Criterion latency benchmarks for `artemis-dataloader`.
#![allow(missing_docs)]

use std::collections::HashMap;
use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use artemis_bench::corpora::dataloader::{duplicated_keys, unique_keys, zipf_keys};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderRegistry};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

/// Zero-overhead `std`-only `block_on` so Criterion measures pure dataloader
/// overhead without async runtime scheduling noise.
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
struct ModLoader(u64);

impl BatchLoader for ModLoader {
    type Key = u64;
    type Value = u64;
    type Error = ();

    fn load_batch(
        &self,
        keys: &[u64],
    ) -> impl Future<Output = Result<HashMap<u64, u64>, ()>> + Send {
        let mut map = HashMap::with_capacity(keys.len());
        for &k in keys {
            map.insert(k, k % self.0);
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

fn bench_enqueue_load_vs_load_many(c: &mut Criterion) {
    let mut group = c.benchmark_group("enqueue");
    for &size in &[100usize, 1_000] {
        let uniq = unique_keys(size);
        let dups = duplicated_keys(size, (size / 20).max(1), 42);
        group.throughput(Throughput::Elements(size as u64));

        group.bench_with_input(BenchmarkId::new("load_unique", size), &uniq, |b, keys| {
            b.iter(|| {
                let loader = DataLoader::new(IdentityLoader);
                let mut futs = Vec::with_capacity(keys.len());
                for &k in keys {
                    futs.push(loader.load(k));
                }
                black_box((loader, futs))
            });
        });

        group.bench_with_input(
            BenchmarkId::new("load_many_unique", size),
            &uniq,
            |b, keys| {
                b.iter(|| {
                    let loader = DataLoader::new(IdentityLoader);
                    let fut = loader.load_many(keys.iter().copied());
                    black_box((loader, fut))
                });
            },
        );

        group.bench_with_input(BenchmarkId::new("load_high_dup", size), &dups, |b, keys| {
            b.iter(|| {
                let loader = DataLoader::new(IdentityLoader);
                let mut futs = Vec::with_capacity(keys.len());
                for &k in keys {
                    futs.push(loader.load(k));
                }
                black_box((loader, futs))
            });
        });

        group.bench_with_input(
            BenchmarkId::new("load_many_high_dup", size),
            &dups,
            |b, keys| {
                b.iter(|| {
                    let loader = DataLoader::new(IdentityLoader);
                    let fut = loader.load_many(keys.iter().copied());
                    black_box((loader, fut))
                });
            },
        );
    }
    group.finish();
}

fn bench_cache_hit_vs_miss(c: &mut Criterion) {
    let mut group = c.benchmark_group("cache");
    let keys = unique_keys(1_000);
    group.throughput(Throughput::Elements(keys.len() as u64));

    let warm_loader = DataLoader::new(IdentityLoader);
    warm_loader.prime_many(keys.iter().map(|&k| (k, k * 31)));

    group.bench_function("hit_load_1000", |b| {
        b.iter(|| {
            let mut sum = 0u64;
            for &k in &keys {
                if let Ok(Some(v)) = block_on(warm_loader.load(k)) {
                    sum = sum.wrapping_add(v);
                }
            }
            black_box(sum)
        });
    });

    group.bench_function("hit_load_many_1000", |b| {
        b.iter(|| {
            let map = block_on(warm_loader.load_many(keys.iter().copied())).unwrap();
            black_box(map.len())
        });
    });

    group.bench_function("miss_load_and_dispatch_1000", |b| {
        b.iter(|| {
            let loader = DataLoader::new(IdentityLoader);
            let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
            let dispatched = block_on(loader.dispatch());
            let mut sum = 0u64;
            for fut in futs {
                if let Ok(Some(v)) = block_on(fut) {
                    sum = sum.wrapping_add(v);
                }
            }
            black_box((dispatched, sum))
        });
    });

    group.finish();
}

fn bench_duplication_and_batch_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("batching");
    let count = 1_000usize;
    let uniq = unique_keys(count);
    let high_dup = duplicated_keys(count, 50, 7);
    let zipf = zipf_keys(count, 200, 1.1, 7);
    group.throughput(Throughput::Elements(count as u64));

    for (label, keys) in [
        ("unique_1000", &uniq),
        ("dup_95pct_1000", &high_dup),
        ("zipf_1000", &zipf),
    ] {
        group.bench_with_input(BenchmarkId::new("cached", label), keys, |b, keys| {
            b.iter(|| {
                let loader = DataLoader::new(IdentityLoader);
                let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
                let n = block_on(loader.dispatch());
                let mut sum = 0u64;
                for fut in futs {
                    sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
                }
                black_box((n, sum))
            });
        });

        group.bench_with_input(
            BenchmarkId::new("uncached_dedup", label),
            keys,
            |b, keys| {
                b.iter(|| {
                    let loader = DataLoader::with_config(
                        IdentityLoader,
                        LoaderConfig::new().caching(false).deduplication(true),
                    );
                    let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
                    let n = block_on(loader.dispatch());
                    let mut sum = 0u64;
                    for fut in futs {
                        sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
                    }
                    black_box((n, sum))
                });
            },
        );
    }

    for &max_batch in &[1_000usize, 250, 100, 32] {
        group.bench_with_input(
            BenchmarkId::new("max_batch_size", max_batch),
            &uniq,
            |b, keys| {
                b.iter(|| {
                    let loader = DataLoader::with_config(
                        IdentityLoader,
                        LoaderConfig::new().max_batch_size(max_batch),
                    );
                    let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
                    let n = block_on(loader.dispatch());
                    let mut sum = 0u64;
                    for fut in futs {
                        sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
                    }
                    black_box((n, sum))
                });
            },
        );
    }

    group.finish();
}

fn bench_dispatch_scaling(c: &mut Criterion) {
    let mut group = c.benchmark_group("dispatch_scaling");
    for &size in &[10usize, 100, 1_000, 10_000] {
        let keys = unique_keys(size);
        group.throughput(Throughput::Elements(size as u64));

        group.bench_with_input(BenchmarkId::new("single_loader", size), &keys, |b, keys| {
            b.iter(|| {
                let loader = DataLoader::new(IdentityLoader);
                let futs: Vec<_> = keys.iter().map(|&k| loader.load(k)).collect();
                let n = block_on(loader.dispatch());
                let mut sum = 0u64;
                for fut in futs {
                    sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
                }
                black_box((n, sum))
            });
        });
    }
    group.finish();
}

fn bench_nested_registry_levels(c: &mut Criterion) {
    let mut group = c.benchmark_group("nested_levels");
    for &fanout in &[100usize, 1_000] {
        let keys = unique_keys(fanout);
        // 3 levels of loads per root key
        group.throughput(Throughput::Elements((fanout * 3) as u64));

        group.bench_with_input(
            BenchmarkId::new("registry_3_levels", fanout),
            &keys,
            |b, root_keys| {
                b.iter(|| {
                    let registry = LoaderRegistry::new()
                        .loader_named("posts", DataLoader::new(ModLoader(128)))
                        .loader_named("authors", DataLoader::new(ModLoader(32)))
                        .loader_named("orgs", DataLoader::new(IdentityLoader));

                    let posts = registry.get_named::<ModLoader>("posts").unwrap();
                    let authors = registry.get_named::<ModLoader>("authors").unwrap();
                    let orgs = registry.get_named::<IdentityLoader>("orgs").unwrap();

                    // Level 1: posts -> author_ids
                    let l1: Vec<_> = root_keys.iter().map(|&k| posts.load(k)).collect();
                    let d1 = block_on(registry.dispatch_all());
                    let author_ids: Vec<_> = l1
                        .into_iter()
                        .map(|f| block_on(f).unwrap().unwrap())
                        .collect();

                    // Level 2: authors -> org_ids
                    let l2: Vec<_> = author_ids.iter().map(|&k| authors.load(k)).collect();
                    let d2 = block_on(registry.dispatch_all());
                    let org_ids: Vec<_> = l2
                        .into_iter()
                        .map(|f| block_on(f).unwrap().unwrap())
                        .collect();

                    // Level 3: orgs -> values
                    let l3: Vec<_> = org_ids.iter().map(|&k| orgs.load(k)).collect();
                    let d3 = block_on(registry.dispatch_all());
                    let sum: u64 = l3
                        .into_iter()
                        .map(|f| block_on(f).unwrap().unwrap())
                        .fold(0u64, u64::wrapping_add);

                    black_box((d1 + d2 + d3, sum))
                });
            },
        );
    }
    group.finish();
}

fn bench_warm_wave_and_string_keys(c: &mut Criterion) {
    let mut group = c.benchmark_group("warm_wave_and_strings");
    let wave1 = unique_keys(100);
    let wave2: Vec<u64> = (10_000..10_100).collect();
    let wave1_1k = unique_keys(1_000);
    let wave2_1k: Vec<u64> = (10_000..11_000).collect();
    let str_keys: Vec<String> = (0..1_000u64).map(|k| format!("user-id-{k:06}")).collect();

    // Post-dispatch cache hits (entries from dispatch(), not prime_many()).
    let dispatched_warm = DataLoader::new(IdentityLoader);
    drop(dispatched_warm.load_many(wave1_1k.iter().copied()));
    let _ = block_on(dispatched_warm.dispatch());

    group.throughput(Throughput::Elements(1_000));
    group.bench_function("post_dispatch_hit_load_1000", |b| {
        b.iter(|| {
            let mut sum = 0u64;
            for &k in &wave1_1k {
                if let Ok(Some(v)) = block_on(dispatched_warm.load(k)) {
                    sum = sum.wrapping_add(v);
                }
            }
            black_box(sum)
        });
    });

    group.bench_function("post_dispatch_hit_load_many_ordered_1000", |b| {
        b.iter(|| {
            let vals =
                block_on(dispatched_warm.load_many_ordered(wave1_1k.iter().copied())).unwrap();
            black_box(vals.len())
        });
    });

    group.throughput(Throughput::Elements(100));
    group.bench_function("wave2_warm_load_100", |b| {
        b.iter(|| {
            let loader = DataLoader::new(IdentityLoader);
            drop(loader.load_many(wave1.iter().copied()));
            let _ = block_on(loader.dispatch());
            let futs: Vec<_> = wave2.iter().map(|&k| loader.load(k)).collect();
            let n = block_on(loader.dispatch());
            let mut sum = 0u64;
            for fut in futs {
                sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
            }
            black_box((n, sum))
        });
    });

    group.throughput(Throughput::Elements(1_000));
    group.bench_function("wave2_warm_load_many_1000", |b| {
        b.iter(|| {
            let loader = DataLoader::new(IdentityLoader);
            drop(loader.load_many(wave1.iter().copied()));
            let _ = block_on(loader.dispatch());
            let fut = loader.load_many(wave2_1k.iter().copied());
            let n = block_on(loader.dispatch());
            let map = block_on(fut).unwrap();
            black_box((n, map.len()))
        });
    });

    group.bench_function("wave2_warm_load_many_ordered_1000", |b| {
        b.iter(|| {
            let loader = DataLoader::new(IdentityLoader);
            drop(loader.load_many_ordered(wave1.iter().copied()));
            let _ = block_on(loader.dispatch());
            let fut = loader.load_many_ordered(wave2_1k.iter().copied());
            let n = block_on(loader.dispatch());
            let vals = block_on(fut).unwrap();
            black_box((n, vals.len()))
        });
    });

    group.bench_function("string_keys_load_dispatch_1000", |b| {
        b.iter(|| {
            let loader = DataLoader::new(StringIdentityLoader);
            let futs: Vec<_> = str_keys.iter().cloned().map(|k| loader.load(k)).collect();
            let n = block_on(loader.dispatch());
            let mut sum = 0u64;
            for fut in futs {
                sum = sum.wrapping_add(block_on(fut).unwrap().unwrap_or(0));
            }
            black_box((n, sum))
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_enqueue_load_vs_load_many,
    bench_cache_hit_vs_miss,
    bench_duplication_and_batch_size,
    bench_dispatch_scaling,
    bench_nested_registry_levels,
    bench_warm_wave_and_string_keys,
);
criterion_main!(benches);
