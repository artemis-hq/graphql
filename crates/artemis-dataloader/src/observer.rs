//! Zero-overhead batch lifecycle observation for [`DataLoader`](crate::DataLoader)
//! and [`LoaderRegistry`](crate::LoaderRegistry).

use std::any::TypeId;
use std::borrow::Cow;
use std::ops::Deref;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Event emitted immediately before a batch (or chunk) is dispatched to its
/// underlying loader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchStartEvent<'a> {
    /// Human-readable loader name (defaults to `std::any::type_name::<L>()`
    /// unless overridden via [`DataLoader::with_name`](crate::DataLoader::with_name)
    /// or a registry/server registration name).
    pub loader_name: &'a str,
    /// `TypeId::of::<L>()` for the concrete `DataLoader<L>` batch loader type.
    pub loader_type_id: TypeId,
    /// Number of keys passed to this dispatch chunk.
    pub key_count: usize,
    /// Zero-based index of this chunk within the parent batch (`0` when unchunked).
    pub chunk_index: usize,
    /// Total number of chunks in the parent batch (`1` when unchunked).
    pub chunk_count: usize,
}

/// Event emitted immediately after a batch (or chunk) resolves and its outcome
/// has been published to waiting futures.
///
/// Invariant: `ok_count + missing_count + err_count == key_count`.
///
/// `loader_type_id` is `TypeId::of::<L>()` for `DataLoader<L>`, and
/// `loader_name` defaults to `std::any::type_name::<L>()` unless overridden.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchEndEvent<'a> {
    /// Human-readable loader name (defaults to `std::any::type_name::<L>()`
    /// unless overridden via [`DataLoader::with_name`](crate::DataLoader::with_name)
    /// or a registry/server registration name).
    pub loader_name: &'a str,
    /// `TypeId::of::<L>()` for the concrete `DataLoader<L>` batch loader type.
    pub loader_type_id: TypeId,
    /// Number of keys passed to this dispatch chunk.
    pub key_count: usize,
    /// Zero-based index of this chunk within the parent batch (`0` when unchunked).
    pub chunk_index: usize,
    /// Total number of chunks in the parent batch (`1` when unchunked).
    pub chunk_count: usize,
    /// Wall-clock duration between [`LoaderObserver::on_batch_start`] and
    /// completion of this chunk's load future.
    pub elapsed: Duration,
    /// Number of keys in this chunk that resolved to `Ok(Some(_))`.
    pub ok_count: usize,
    /// Number of keys in this chunk that resolved to `Ok(None)`.
    pub missing_count: usize,
    /// Number of keys in this chunk that resolved to `Err(_)`.
    pub err_count: usize,
    /// `true` when the entire batch/chunk failed with an outer `Err(_)`.
    pub batch_failed: bool,
}

/// Observer notified around every dispatched batch or chunk.
///
/// When no observer is attached to a [`DataLoader`](crate::DataLoader),
/// dispatch performs zero clock reads and zero allocations.
///
/// Callbacks always run outside all internal loader locks, so observers may
/// safely inspect [`DataLoader::cache_len`](crate::DataLoader::cache_len) or
/// [`DataLoader::pending_len`](crate::DataLoader::pending_len) without
/// deadlocking. On single-chunk batches, [`Self::on_batch_end`] runs after the
/// batch outcome is published and the dispatch guard is settled, so a panic in
/// `on_batch_end` never rolls back already-published results.
///
/// All methods default to no-ops; implement only the hooks you need.
pub trait LoaderObserver: Send + Sync + 'static {
    /// Called immediately before a batch or chunk future is created and polled.
    fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {}

    /// Called after a batch or chunk finishes and its results are published.
    fn on_batch_end(&self, _event: &BatchEndEvent<'_>) {}

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn LoaderObserver>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

macro_rules! forward_loader_observer_arc {
    () => {
        #[inline]
        fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
            (**self).on_batch_start(event);
        }

        #[inline]
        fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
            (**self).on_batch_end(event);
        }

        #[inline]
        fn into_shared(self) -> Arc<dyn LoaderObserver>
        where
            Self: Sized + 'static,
        {
            self
        }
    };
}

impl<T: LoaderObserver> LoaderObserver for Arc<T> {
    forward_loader_observer_arc!();
}

impl LoaderObserver for Arc<dyn LoaderObserver> {
    forward_loader_observer_arc!();
}

/// Attached [`LoaderObserver`] handle.
///
/// `dyn LoaderObserver` is not [`RefUnwindSafe`], which would otherwise strip
/// [`UnwindSafe`] / [`RefUnwindSafe`] from [`DataLoader`](crate::DataLoader).
/// Asserting unwind safety here is sound because callbacks only ever run
/// outside every internal lock and at coherent lifecycle boundaries, and the
/// loader never hands the observer back out.
#[derive(Clone)]
pub(crate) struct SharedObserver(Arc<dyn LoaderObserver>);

impl UnwindSafe for SharedObserver {}
impl RefUnwindSafe for SharedObserver {}

impl SharedObserver {
    #[inline]
    pub(crate) const fn new(observer: Arc<dyn LoaderObserver>) -> Self {
        Self(observer)
    }

    #[inline]
    pub(crate) fn ptr_eq(&self, other: &Arc<dyn LoaderObserver>) -> bool {
        Arc::ptr_eq(&self.0, other)
    }

    #[inline]
    pub(crate) fn clone_arc(&self) -> Arc<dyn LoaderObserver> {
        Arc::clone(&self.0)
    }
}

impl Deref for SharedObserver {
    type Target = dyn LoaderObserver;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

/// Pre-bound observer metadata stored inside `LoaderInner`.
pub(crate) struct ActiveObserver {
    pub(crate) observer: SharedObserver,
    pub(crate) loader_name: Cow<'static, str>,
    pub(crate) loader_type_id: TypeId,
}

struct CompositeObserver {
    observers: Box<[Arc<dyn LoaderObserver>]>,
}

impl LoaderObserver for CompositeObserver {
    fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
        for observer in &self.observers {
            observer.on_batch_start(event);
        }
    }

    fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
        for observer in &self.observers {
            observer.on_batch_end(event);
        }
    }
}

/// Combine two observers in order, deduplicating when both handles point to the
/// exact same allocation via [`Arc::ptr_eq`].
pub(crate) fn combine_observers(
    first: Arc<dyn LoaderObserver>,
    second: Arc<dyn LoaderObserver>,
) -> Arc<dyn LoaderObserver> {
    if Arc::ptr_eq(&first, &second) {
        return first;
    }
    Arc::new(CompositeObserver {
        observers: Box::new([first, second]),
    })
}

/// Outcome counters computed for [`BatchEndEvent`] only when an observer is
/// attached.
#[derive(Clone, Copy, Default)]
pub(crate) struct BatchCounts {
    pub(crate) ok_count: usize,
    pub(crate) missing_count: usize,
    pub(crate) err_count: usize,
    pub(crate) batch_failed: bool,
}

impl BatchCounts {
    #[inline]
    pub(crate) fn from_resolved<V>(values: &[Option<V>]) -> Self {
        let mut ok_count = 0usize;
        let mut missing_count = 0usize;
        for value in values {
            if value.is_some() {
                ok_count += 1;
            } else {
                missing_count += 1;
            }
        }
        Self {
            ok_count,
            missing_count,
            err_count: 0,
            batch_failed: false,
        }
    }

    #[inline]
    pub(crate) fn from_partial<V, E>(results: &[Result<Option<V>, E>]) -> Self {
        let mut ok_count = 0usize;
        let mut missing_count = 0usize;
        let mut err_count = 0usize;
        for result in results {
            match result {
                Ok(Some(_)) => ok_count += 1,
                Ok(None) => missing_count += 1,
                Err(_) => err_count += 1,
            }
        }
        Self {
            ok_count,
            missing_count,
            err_count,
            batch_failed: false,
        }
    }

    #[inline]
    pub(crate) const fn batch_failed(key_count: usize) -> Self {
        Self {
            ok_count: 0,
            missing_count: 0,
            err_count: key_count,
            batch_failed: true,
        }
    }
}

/// Explicit per-chunk timing state machine for observed chunked dispatches.
pub(crate) enum ChunkTiming {
    Running(Instant),
    Finished(Duration),
}

impl ChunkTiming {
    #[inline]
    pub(crate) fn start() -> Self {
        Self::Running(Instant::now())
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn finish(&mut self) {
        match *self {
            Self::Running(started) => {
                *self = Self::Finished(started.elapsed());
            }
            Self::Finished(_) => {}
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn elapsed(&self) -> Duration {
        match *self {
            Self::Running(started) => started.elapsed(),
            Self::Finished(elapsed) => elapsed,
        }
    }
}

#[inline]
pub(crate) fn fire_batch_start(
    active: &ActiveObserver,
    chunk_index: usize,
    chunk_count: usize,
    key_count: usize,
) {
    let event = BatchStartEvent {
        loader_name: active.loader_name.as_ref(),
        loader_type_id: active.loader_type_id,
        key_count,
        chunk_index,
        chunk_count,
    };
    active.observer.on_batch_start(&event);
}

#[inline]
pub(crate) fn fire_batch_end(
    active: &ActiveObserver,
    chunk_index: usize,
    chunk_count: usize,
    key_count: usize,
    elapsed: Duration,
    counts: BatchCounts,
) {
    debug_assert_eq!(
        counts.ok_count + counts.missing_count + counts.err_count,
        key_count,
        "BatchEndEvent counts must sum to key_count"
    );
    let event = BatchEndEvent {
        loader_name: active.loader_name.as_ref(),
        loader_type_id: active.loader_type_id,
        key_count,
        chunk_index,
        chunk_count,
        elapsed,
        ok_count: counts.ok_count,
        missing_count: counts.missing_count,
        err_count: counts.err_count,
        batch_failed: counts.batch_failed,
    };
    active.observer.on_batch_end(&event);
}
