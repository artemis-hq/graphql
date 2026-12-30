//! A standalone, runtime-agnostic `DataLoader` implementation for Rust.
//!
//! `artemis-dataloader` provides per-request batching, deduplication, caching,
//! priming/clearing, and an explicit `dispatch()` / `dispatch_all()` execution model
//! (no hidden background timers or runtime coupling).
//!
//! # Core concepts
//!
//! - [`BatchLoader`]: trait implemented by data sources to fetch a batch of keys at once,
//!   returning a `HashMap<Self::Key, Self::Value>`. May override
//!   [`BatchLoader::default_config`] so [`DataLoader::new`] applies per-loader
//!   defaults automatically.
//! - [`PositionalBatchLoader`]: zero-`HashMap` variant for backends that return a
//!   `Vec<Option<Self::Value>>` aligned 1:1 with the input `keys` slice, wrapped in
//!   [`Positional`] via [`DataLoader::from_positional`].
//! - [`TryBatchLoader`] and [`TryPositionalBatchLoader`]: per-key partial failure
//!   variants (analogous to `DataLoader<K, Try<V>>`) wrapped in [`TryLoader`] /
//!   [`TryPositional`] via [`DataLoader::from_try`] and
//!   [`DataLoader::from_try_positional`], allowing sibling keys to succeed while
//!   failed keys respect [`LoaderConfig::cache_errors`] individually.
//! - [`LoaderObserver`]: zero-overhead batch lifecycle observer receiving
//!   [`BatchStartEvent`] and [`BatchEndEvent`] per dispatched chunk (skips clock
//!   reads and count computation completely when no observer is attached).
//! - [`DataLoader`]: per-request loader handle with [`DataLoader::load`],
//!   [`DataLoader::load_many`], [`DataLoader::prime`], [`DataLoader::clear`],
//!   [`DataLoader::dispatch`], and [`DataLoader::run_with_dispatch`].
//! - [`LoaderConfig`]: configures caching, in-batch deduplication, error caching, and
//!   maximum batch size splitting.
//! - [`LoaderRegistry`]: standalone request-scoped registry holding heterogeneous
//!   [`DataLoader`]s and driving concurrent [`LoaderRegistry::dispatch_all`] waves
//!   (or standalone futures via [`LoaderRegistry::run_with_dispatch`]).
//!
//! # Explicit dispatch
//!
//! Calling [`DataLoader::load`] enqueues the key immediately (synchronously) and returns
//! a [`LoadFuture`] that resolves once [`DataLoader::dispatch`] (or
//! [`LoaderRegistry::dispatch_all`]) executes the queued batch. Cache hits resolve
//! immediately on the first poll without touching the queue.
//!
//! # Chained dispatch
//!
//! A [`BatchLoader::load_batch`] implementation may itself enqueue and `.await` loads on
//! another registered [`DataLoader`] (cross-loader chaining, e.g. `LoaderA -> LoaderB -> LoaderC`)
//! or on an uncached key of the *same* [`DataLoader`] (re-entrant self-loading):
//!
//! - **Cross-loader and multi-level chains**: When [`LoaderRegistry::dispatch_all`] (or an
//!   external driver such as `artemis-core`'s `DispatchDriver`) sees active wave futures
//!   yield `Pending` while any loader has queued keys (`has_pending() == true`), it spawns
//!   and polls the downstream wave concurrently until all active waves settle.
//! - **Re-entrant self-loads**: [`DataLoader::dispatch`] drives re-entrant waves on the
//!   same loader automatically. [`Dispatchable::dispatch_boxed`] dispatches a single wave at
//!   a time so registry and executor drivers finish polling all sibling loaders and chunks in
//!   the current wave before launching Wave 2, coalescing re-entrant keys with sibling keys.
//! - **Coalescing across chunks and siblings**: All sibling loaders in a wave and all
//!   [`LoaderConfig::max_batch_size`] chunks of a loader are polled before any downstream
//!   chained wave is started, so keys queued *synchronously within the same poll* across
//!   chunks or sibling loaders collapse into a single downstream `load_batch` call. A
//!   downstream wave starts as soon as every active wave is suspended with keys queued, so
//!   if sibling `load_batch` futures first await independent I/O and only then enqueue
//!   downstream keys, each one that wakes separately may trigger its own downstream wave.
//! - **Cancellation and panic safety**: If an outer dispatch future is dropped mid-chain (or
//!   any `load_batch` panics), every active wave's guard cleans up uncached pending cache
//!   entries and aborts unresolved slots so waiters never hang or leave poisoned cache state.
//!
//! Caller invariants for chained dispatch:
//!
//! 1. **Shared registry / dispatcher**: Every loader awaited inside `load_batch` must live
//!    in the same [`LoaderRegistry`] (or `BatchDispatcher`) driving the wave, unless it is
//!    the same [`DataLoader`] dispatched via [`DataLoader::dispatch`].
//! 2. **Acyclic key dependencies**: Dependencies across or within loaders must form a DAG.
//!    Awaiting a key that is already in flight in the same batch (or a cycle `k1 -> k2 -> k1`)
//!    cannot resolve and will deadlock.
//! 3. **Avoid strong `Arc` cycles**: When a [`BatchLoader`] needs a handle to itself or its
//!    registry, store a `Weak` reference (or break references after request completion) to
//!    prevent memory leaks.
//! 4. **Awaited vs. non-awaited secondary loads**: Loads `.await`ed inside `load_batch`
//!    complete within the same [`LoaderRegistry::dispatch_all`] call and are included in its
//!    returned count. Non-awaited ("fire-and-forget") loads are only guaranteed to be
//!    dispatched by a later wave or [`LoaderRegistry::dispatch_until_empty`]; they may be
//!    swept into a chained wave of the current call if another active wave is still
//!    suspended when they are queued.
//!
//! # Example
//!
//! ```
//! use std::collections::HashMap;
//! use std::future::Future;
//!
//! use artemis_dataloader::{BatchLoader, DataLoader};
//!
//! struct Squares;
//!
//! impl BatchLoader for Squares {
//!     type Key = u64;
//!     type Value = u64;
//!     type Error = std::convert::Infallible;
//!
//!     fn load_batch(&self, keys: &[u64]) -> impl Future<Output = Result<HashMap<u64, u64>, Self::Error>> + Send {
//!         std::future::ready(Ok(keys.iter().map(|&k| (k, k * k)).collect()))
//!     }
//! }
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let loader = DataLoader::new(Squares);
//! // Loading only queues the keys (deduplicated)...
//! let (a, b, again) = (loader.load(3), loader.load(4), loader.load(3));
//! assert_eq!(loader.pending_len(), 2);
//! // ...one dispatch sends them in one batch...
//! assert_eq!(rt.block_on(loader.dispatch()), 2);
//! // ...and every future is then ready.
//! assert_eq!(rt.block_on(a).unwrap(), Some(9));
//! assert_eq!(rt.block_on(b).unwrap(), Some(16));
//! assert_eq!(rt.block_on(again).unwrap(), Some(9));
//! ```
//!
//! # Positional batch loading and `run_with_dispatch`
//!
//! Backends that already return values aligned 1:1 with `keys` can implement
//! [`PositionalBatchLoader`] to skip intermediate `HashMap` allocation and key
//! re-hashing, and standalone callers can use [`DataLoader::run_with_dispatch`]
//! or [`LoaderRegistry::run_with_dispatch`] to drive waves automatically:
//!
//! ```
//! use std::future::Future;
//!
//! use artemis_dataloader::{DataLoader, PositionalBatchLoader};
//!
//! struct Doubles;
//!
//! impl PositionalBatchLoader for Doubles {
//!     type Key = u64;
//!     type Value = u64;
//!     type Error = std::convert::Infallible;
//!
//!     fn load_batch_positional(
//!         &self,
//!         keys: &[u64],
//!     ) -> impl Future<Output = Result<Vec<Option<u64>>, Self::Error>> + Send {
//!         std::future::ready(Ok(keys.iter().map(|&k| Some(k * 2)).collect()))
//!     }
//! }
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let loader = DataLoader::from_positional(Doubles);
//! let (a, b) = rt.block_on(loader.run_with_dispatch(async {
//!     tokio::join!(loader.load(10), loader.load(21))
//! }));
//! assert_eq!(a.unwrap(), Some(20));
//! assert_eq!(b.unwrap(), Some(42));
//! ```

mod hash;
mod join;
mod lifecycle;
mod loader;
mod observer;
mod registry;
mod slot;

#[doc(hidden)]
pub mod __private {
    pub use crate::loader::BatchOutput;
}

pub use loader::{
    BatchLoader, DataLoader, DispatchFuture, Dispatchable, LoaderConfig, Positional,
    PositionalBatchLoader, TryBatchLoader, TryLoader, TryPositional, TryPositionalBatchLoader,
};
pub use observer::{BatchEndEvent, BatchStartEvent, LoaderObserver};
pub use registry::LoaderRegistry;
pub use slot::{LoadFuture, LoadManyFuture, LoadManyOrderedFuture};
