//! Zero-overhead batch lifecycle observation for [`DataLoader`](crate::DataLoader)
//! and [`LoaderRegistry`](crate::LoaderRegistry).

use std::any::TypeId;
use std::borrow::Cow;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;
use std::time::Duration;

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
    /// completion of this chunk's load future (publishing its results and
    /// waking waiters is not included).
    ///
    /// The chunks of a batch are polled in turn on one task, so a chunk's time
    /// includes any synchronous work its siblings do before it completes.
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
/// # Scope
///
/// Observers belong to the [`DataLoader`](crate::DataLoader) handle they were
/// attached to (and to handles later cloned from it), and see the batches that
/// handle dispatches, whichever handle queued the keys. Attaching one to a
/// registry's or a server request's handle therefore never affects other
/// handles that share the same queue and cache.
///
/// # Ordering, cancellation, and panics
///
/// Callbacks always run outside all internal loader locks, so observers may
/// safely inspect [`DataLoader::cache_len`](crate::DataLoader::cache_len) or
/// [`DataLoader::pending_len`](crate::DataLoader::pending_len) without
/// deadlocking.
///
/// [`Self::on_batch_end`] runs once its batch or chunk is published, so results
/// it reports stay readable even if a callback or a later chunk panics. A panic
/// in a callback propagates out of `dispatch()` and aborts the chunks of that
/// batch that are still unpublished.
///
/// A start is **not** always followed by an end: if the dispatch is cancelled
/// (dropped mid-flight) or panics, unfinished chunks never report
/// [`Self::on_batch_end`]. Do not rely on pairing for in-flight gauges or spans.
///
/// All methods default to no-ops; implement only the hooks you need.
pub trait LoaderObserver: Send + Sync + 'static {
    /// Called immediately before a batch or chunk future is created and polled.
    fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {}

    /// Called after a batch or chunk finishes and its results are published.
    fn on_batch_end(&self, _event: &BatchEndEvent<'_>) {}

    /// The observers a pure fan-out observer forwards every event to, or empty
    /// for an ordinary observer.
    ///
    /// Attaching a fan-out attaches its members instead, so one that is also
    /// attached by itself is still recognised and fires once.
    #[doc(hidden)]
    #[inline]
    fn fan_out(&self) -> &[Arc<dyn LoaderObserver>] {
        &[]
    }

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
        fn fan_out(&self) -> &[Arc<dyn LoaderObserver>] {
            (**self).fan_out()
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
struct SharedObserver(Arc<dyn LoaderObserver>);

impl UnwindSafe for SharedObserver {}
impl RefUnwindSafe for SharedObserver {}

/// Observers attached to one `DataLoader` handle, in attachment order.
///
/// Kept flat (a [`LoaderObserver::fan_out`] is replaced by its members) so
/// [`Self::insert`] recognises every observer that is already attached. Never
/// empty.
#[derive(Clone)]
pub(crate) struct ObserverSet {
    loader_type_id: TypeId,
    observers: Vec<SharedObserver>,
}

impl ObserverSet {
    pub(crate) fn new(loader_type_id: TypeId, observer: Arc<dyn LoaderObserver>) -> Self {
        let mut set = Self {
            loader_type_id,
            observers: Vec::with_capacity(1),
        };
        set.insert(observer);
        set
    }

    /// Append `observer` (or the members of a fan-out) unless the exact same
    /// allocation is already attached.
    pub(crate) fn insert(&mut self, observer: Arc<dyn LoaderObserver>) {
        let members = observer.fan_out();
        if !members.is_empty() {
            for member in members {
                self.insert(Arc::clone(member));
            }
            return;
        }
        if !self.observers.iter().any(|o| Arc::ptr_eq(&o.0, &observer)) {
            self.observers.push(SharedObserver(observer));
        }
    }
}

/// Name and observers of one `DataLoader` handle, shared by its clones.
#[derive(Clone, Default)]
pub(crate) struct HandleMeta {
    pub(crate) name: Option<Cow<'static, str>>,
    pub(crate) observers: Option<ObserverSet>,
}

/// Borrowed view of a handle's observers for one dispatch.
#[derive(Clone, Copy)]
pub(crate) struct ActiveObserver<'a> {
    set: &'a ObserverSet,
    loader_name: &'a str,
}

impl<'a> ActiveObserver<'a> {
    #[inline]
    pub(crate) const fn new(set: &'a ObserverSet, loader_name: &'a str) -> Self {
        Self { set, loader_name }
    }

    pub(crate) fn batch_start(self, chunk_index: usize, chunk_count: usize, key_count: usize) {
        let event = BatchStartEvent {
            loader_name: self.loader_name,
            loader_type_id: self.set.loader_type_id,
            key_count,
            chunk_index,
            chunk_count,
        };
        for observer in &self.set.observers {
            observer.0.on_batch_start(&event);
        }
    }

    pub(crate) fn batch_end(
        self,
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
            loader_name: self.loader_name,
            loader_type_id: self.set.loader_type_id,
            key_count,
            chunk_index,
            chunk_count,
            elapsed,
            ok_count: counts.ok_count,
            missing_count: counts.missing_count,
            err_count: counts.err_count,
            batch_failed: counts.batch_failed,
        };
        for observer in &self.set.observers {
            observer.0.on_batch_end(&event);
        }
    }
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
