//! Batch-scoped result storage and future types for [`DataLoader`](crate::DataLoader).

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll, Waker};

use crate::lifecycle::{WaiterEffect, WaiterEvent, WaiterPhase, waiter_transition};

/// How a [`Batch`]'s slots map onto dispatch chunks.
///
/// Computed once from `LoaderConfig::max_batch_size` when a [`Batch`] is
/// created and stored on the batch itself so park-time chunk computation,
/// dispatch-time chunking decisions, and chunked outcome reads share a single
/// source of truth without a `0` sentinel or duplicated layout fields.
///
/// `None` means unchunked (no `max_batch_size`, or `max_batch_size > u32::MAX`,
/// which can never split a batch): every slot resolves together in chunk `0`.
/// Niche-optimized to 4 bytes so `Batch` does not grow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChunkLayout(Option<NonZeroU32>);

const _: () = assert!(std::mem::size_of::<ChunkLayout>() == 4);

impl ChunkLayout {
    /// Build a chunk layout from `LoaderConfig::max_batch_size` (clamping `0` to `1`).
    #[inline]
    pub(crate) fn from_max_batch_size(max_batch_size: Option<usize>) -> Self {
        let Some(size) = max_batch_size else {
            return Self(None);
        };
        let clamped = size.max(1);
        // Batches panic past `u32::MAX` slots, so any larger `max_batch_size`
        // can never split a batch into multiple chunks.
        let Ok(size) = u32::try_from(clamped) else {
            return Self(None);
        };
        Self(NonZeroU32::new(size))
    }

    #[inline]
    pub(crate) const fn is_chunked(self) -> bool {
        self.0.is_some()
    }

    #[inline]
    pub(crate) const fn chunk_size(self) -> Option<usize> {
        match self.0 {
            None => None,
            Some(size) => Some(size.get() as usize),
        }
    }

    #[inline]
    const fn chunk_of(self, slot_idx: u32) -> u32 {
        match self.0 {
            None => 0,
            Some(size) => {
                let n = size.get();
                if n.is_power_of_two() {
                    slot_idx >> n.trailing_zeros()
                } else {
                    slot_idx / n
                }
            }
        }
    }

    #[inline]
    const fn split_index(self, slot_idx: u32) -> (usize, u32) {
        match self.0 {
            None => (0, slot_idx),
            Some(size) => {
                let n = size.get();
                if n.is_power_of_two() {
                    let shift = n.trailing_zeros();
                    ((slot_idx >> shift) as usize, slot_idx & (n - 1))
                } else {
                    ((slot_idx / n) as usize, slot_idx % n)
                }
            }
        }
    }

    #[inline]
    fn first_slot_of_chunk(self, chunk_idx: usize) -> u32 {
        match self.0 {
            None => 0,
            Some(size) => u32::try_from(chunk_idx)
                .expect("chunk index exceeds u32::MAX")
                .saturating_mul(size.get()),
        }
    }
}

/// Shared resolution container for all keys queued in a single [`DataLoader`](crate::DataLoader)
/// batch.
///
/// Instead of allocating one `Arc` and one `Mutex` per key, all keys in a pending batch share
/// a single `Arc<Batch<V, E>>` and index into it by `slot_idx`.
///
/// Both single-chunk batches (`fast_outcome`) and `max_batch_size`-split multi-chunk batches
/// (`chunked`) publish results through `OnceLock` so reads are completely lock-free. When no
/// waiters yielded before completion, `has_waiters` skips locking the internal [`Mutex`]
/// altogether.
pub(crate) struct Batch<V, E> {
    fast_outcome: OnceLock<FastOutcome<V, E>>,
    chunked: OnceLock<Box<ChunkedOutcome<V, E>>>,
    chunk_layout: ChunkLayout,
    has_waiters: AtomicBool,
    state: Mutex<BatchInner>,
}

struct ChunkedOutcome<V, E> {
    chunks: Box<[OnceLock<FastOutcome<V, E>>]>,
}

enum FastOutcome<V, E> {
    Resolved(Vec<Option<V>>),
    Partial(Vec<Result<Option<V>, E>>),
    Failed(E),
    Aborted,
}

/// Non-panicking outcome returned by internal slot/batch reads so futures can
/// transition to `Completed` and settle waiters before calling [`aborted`].
enum Outcome<T, E> {
    Ok(T),
    Err(E),
    Aborted,
}

struct WaiterEntry {
    id: NonZeroU32,
    chunk_idx: u32,
    count: u32,
    waker: Waker,
}

/// Inline-first waiter storage that makes `first = None, extra != []`
/// unrepresentable at zero memory cost (niche-optimized to the same size as
/// `Option<WaiterEntry> + Vec<WaiterEntry>`).
///
/// In the common single-task GraphQL execution case all futures in a wave share
/// one `Waker` and collapse into `NonEmpty::first` with zero heap allocations,
/// zero reallocs, one `Waker::clone`, and one `Waker::wake`.
enum Waiters {
    Empty,
    NonEmpty {
        first: WaiterEntry,
        extra: Vec<WaiterEntry>,
    },
}

const _: () = assert!(
    std::mem::size_of::<Waiters>()
        <= std::mem::size_of::<Option<WaiterEntry>>() + std::mem::size_of::<Vec<WaiterEntry>>()
);

struct BatchInner {
    waiters: Waiters,
    next_waiter_id: u32,
}

impl BatchInner {
    #[inline]
    fn alloc_id(&mut self) -> NonZeroU32 {
        let raw_id = self.next_waiter_id;
        self.next_waiter_id = raw_id
            .checked_add(1)
            .expect("waiter id overflow in single batch");
        NonZeroU32::new(raw_id).expect("waiter id starts at 1")
    }

    #[inline]
    fn find_by_id_mut(&mut self, id: NonZeroU32) -> Option<&mut WaiterEntry> {
        match &mut self.waiters {
            Waiters::Empty => None,
            Waiters::NonEmpty { first, extra } => {
                if first.id == id {
                    Some(first)
                } else {
                    extra.iter_mut().find(|e| e.id == id)
                }
            }
        }
    }

    fn insert_waiter(&mut self, chunk_idx: u32, waker: &Waker) -> NonZeroU32 {
        match &mut self.waiters {
            Waiters::Empty => {
                let waker = waker.clone();
                let id = self.alloc_id();
                self.waiters = Waiters::NonEmpty {
                    first: WaiterEntry {
                        id,
                        chunk_idx,
                        count: 1,
                        waker,
                    },
                    extra: Vec::new(),
                };
                id
            }
            Waiters::NonEmpty { first, extra } => {
                if first.chunk_idx == chunk_idx
                    && first.count < u32::MAX
                    && waker.will_wake(&first.waker)
                {
                    first.count += 1;
                    return first.id;
                }

                // O(1) tail check handles sequential chunks on one task without scanning
                // `extra` linearly when many distinct tasks park concurrently.
                if let Some(last) = extra.last_mut()
                    && last.chunk_idx == chunk_idx
                    && last.count < u32::MAX
                    && waker.will_wake(&last.waker)
                {
                    last.count += 1;
                    return last.id;
                }

                let waker = waker.clone();
                let raw_id = self.next_waiter_id;
                let next_id = raw_id
                    .checked_add(1)
                    .expect("waiter id overflow in single batch");
                let id = NonZeroU32::new(raw_id).expect("waiter id starts at 1");
                extra.push(WaiterEntry {
                    id,
                    chunk_idx,
                    count: 1,
                    waker,
                });
                self.next_waiter_id = next_id;
                id
            }
        }
    }

    /// Release one future's hold on `waiter_id`. Returns the entry's waker if
    /// that was the last hold; see [`Waiter::park`] for where to drop it.
    #[must_use = "drop the waker after releasing the batch lock"]
    fn unregister(&mut self, waiter_id: NonZeroU32) -> Option<Waker> {
        match &mut self.waiters {
            Waiters::Empty => return None,
            Waiters::NonEmpty { first, extra } => {
                if first.id == waiter_id {
                    first.count -= 1;
                    if first.count > 0 {
                        return None;
                    }
                    if let Some(replacement) = extra.pop() {
                        return Some(std::mem::replace(first, replacement).waker);
                    }
                } else {
                    let pos = extra.iter().position(|e| e.id == waiter_id)?;
                    extra[pos].count -= 1;
                    if extra[pos].count > 0 {
                        return None;
                    }
                    return Some(extra.swap_remove(pos).waker);
                }
            }
        }
        // `first` was the only entry and nobody holds it any more.
        match self.take_all() {
            Waiters::Empty => None,
            Waiters::NonEmpty { first, .. } => Some(first.waker),
        }
    }

    fn take_all(&mut self) -> Waiters {
        std::mem::replace(&mut self.waiters, Waiters::Empty)
    }

    fn take_chunk(&mut self, chunk_idx: u32) -> (Option<Waker>, Vec<Waker>) {
        let (first_matches, extra_ready, promote_from_extra) = match &mut self.waiters {
            Waiters::Empty => return (None, Vec::new()),
            Waiters::NonEmpty { first, extra } => {
                let extra_ready = extract_chunk_waiters(extra, chunk_idx);
                if first.chunk_idx == chunk_idx {
                    (true, extra_ready, extra.pop())
                } else {
                    return (None, extra_ready);
                }
            }
        };
        debug_assert!(first_matches);
        let first_waker = if let Some(replacement) = promote_from_extra {
            let Waiters::NonEmpty { first, .. } = &mut self.waiters else {
                unreachable!("matched NonEmpty above");
            };
            std::mem::replace(first, replacement).waker
        } else {
            let Waiters::NonEmpty { first, .. } =
                std::mem::replace(&mut self.waiters, Waiters::Empty)
            else {
                unreachable!("matched NonEmpty above");
            };
            first.waker
        };
        (Some(first_waker), extra_ready)
    }
}

impl<V, E> Batch<V, E> {
    pub(crate) fn new(chunk_layout: ChunkLayout) -> Self {
        Self {
            fast_outcome: OnceLock::new(),
            chunked: OnceLock::new(),
            chunk_layout,
            has_waiters: AtomicBool::new(false),
            state: Mutex::new(BatchInner {
                waiters: Waiters::Empty,
                next_waiter_id: 1,
            }),
        }
    }

    #[inline]
    pub(crate) const fn chunk_size(&self) -> Option<usize> {
        self.chunk_layout.chunk_size()
    }

    #[inline]
    const fn chunk_of(&self, slot_idx: u32) -> u32 {
        self.chunk_layout.chunk_of(slot_idx)
    }

    /// Resolve the entire single-chunk batch with `values` (indexed 1:1 with queued keys)
    /// and wake any registered waiters.
    pub(crate) fn resolve_all_ok(&self, values: Vec<Option<V>>) {
        self.set_fast_outcome(FastOutcome::Resolved(values));
    }

    /// Resolve the entire single-chunk batch with per-key outcomes (indexed 1:1
    /// with queued keys) and wake any registered waiters.
    pub(crate) fn resolve_all_partial(&self, results: Vec<Result<Option<V>, E>>) {
        self.set_fast_outcome(FastOutcome::Partial(results));
    }

    /// Fail the entire single-chunk batch with `err` and wake any registered waiters.
    pub(crate) fn resolve_all_err(&self, err: E) {
        self.set_fast_outcome(FastOutcome::Failed(err));
    }

    /// Lock-free read of a single-chunk or chunked batch outcome if it has already resolved.
    #[inline]
    pub(crate) fn try_read_fast(&self, slot_idx: u32) -> Option<Result<Option<V>, E>>
    where
        V: Clone,
        E: Clone,
    {
        self.try_read_outcome(slot_idx).map(|out| match out {
            Outcome::Ok(val) => Ok(val),
            Outcome::Err(err) => Err(err),
            Outcome::Aborted => aborted(),
        })
    }

    /// Non-panicking lock-free read of a single-chunk or chunked batch outcome.
    #[inline]
    fn try_read_outcome(&self, slot_idx: u32) -> Option<Outcome<Option<V>, E>>
    where
        V: Clone,
        E: Clone,
    {
        if let Some(outcome) = self.fast_outcome.get() {
            return Some(read_fast_outcome(outcome, slot_idx));
        }
        if let Some(chunked) = self.chunked.get() {
            return read_chunked_outcome(self.chunk_layout, chunked, slot_idx);
        }
        None
    }
}

#[cold]
#[inline(never)]
fn read_chunked_outcome<V: Clone, E: Clone>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    slot_idx: u32,
) -> Option<Outcome<Option<V>, E>> {
    let (chunk_idx, offset) = chunk_layout.split_index(slot_idx);
    let outcome = chunked.chunks[chunk_idx].get()?;
    Some(read_fast_outcome(outcome, offset))
}

impl<V, E> Batch<V, E> {
    /// Lock-free: whether `slot_idx` already has an outcome (value, error or
    /// abort), so its publisher owns any waiter entry registered on it.
    #[inline]
    fn is_published(&self, slot_idx: u32) -> bool {
        if self.fast_outcome.get().is_some() {
            return true;
        }
        self.chunked.get().is_some_and(|chunked| {
            let (chunk_idx, _) = self.chunk_layout.split_index(slot_idx);
            chunked.chunks[chunk_idx].get().is_some()
        })
    }

    /// Acquire `self.state` and publish that a waiter is about to re-check
    /// outcomes and register under the lock.
    ///
    /// Once `has_waiters` is `true`, an earlier waiter already executed the
    /// `SeqCst` fence + `Acquire` outcome check before releasing `self.state`;
    /// because `self.state` synchronizes subsequent waiters with that earlier
    /// release, subsequent waiters can skip the redundant `SeqCst` fence.
    #[inline]
    fn lock_and_mark_waiters(&self) -> MutexGuard<'_, BatchInner> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.mark_has_waiters_locked(&guard);
        guard
    }

    /// Publish `has_waiters = true` with a `SeqCst` fence on the first waiter.
    ///
    /// Taking `_guard` enforces at the type level that `self.state` is held.
    #[inline]
    fn mark_has_waiters_locked(&self, _guard: &MutexGuard<'_, BatchInner>) {
        if !self.has_waiters.load(Ordering::Relaxed) {
            self.has_waiters.store(true, Ordering::Relaxed);
            fence(Ordering::SeqCst);
        }
    }

    /// Check whether any waiter may have registered after publishing an outcome
    /// via `OnceLock::set` (`Release`).
    #[inline]
    fn has_waiters_after_publish(&self) -> bool {
        fence(Ordering::SeqCst);
        self.has_waiters.load(Ordering::Relaxed)
    }

    fn wake_all_waiters(&self) {
        let waiters = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take_all()
        };
        if let Waiters::NonEmpty { first, extra } = waiters {
            first.waker.wake();
            for entry in extra {
                entry.waker.wake();
            }
        }
    }

    fn set_fast_outcome(&self, outcome: FastOutcome<V, E>) {
        if self.fast_outcome.set(outcome).is_err() {
            return;
        }
        if self.has_waiters_after_publish() {
            self.wake_all_waiters();
        }
    }

    /// Prepare lock-free per-chunk storage for a batch split across multiple
    /// `max_batch_size` chunks.
    pub(crate) fn init_chunks(&self, num_chunks: usize) {
        debug_assert!(
            self.chunk_layout.is_chunked(),
            "Batch::init_chunks called on an unchunked batch"
        );
        let mut chunks = Vec::with_capacity(num_chunks);
        chunks.resize_with(num_chunks, OnceLock::new);
        let was_unset = self
            .chunked
            .set(Box::new(ChunkedOutcome {
                chunks: chunks.into_boxed_slice(),
            }))
            .is_ok();
        debug_assert!(was_unset, "Batch::init_chunks called more than once");
    }

    /// Resolve a contiguous chunk in a multi-chunk batch lock-free and wake
    /// only the waiters attached to `chunk_idx`.
    pub(crate) fn resolve_chunk_ok(&self, chunk_idx: usize, values: Vec<Option<V>>) {
        self.set_chunk_outcome(chunk_idx, FastOutcome::Resolved(values));
    }

    /// Resolve a contiguous chunk in a multi-chunk batch with per-key outcomes
    /// lock-free and wake waiters attached to `chunk_idx`.
    pub(crate) fn resolve_chunk_partial(
        &self,
        chunk_idx: usize,
        results: Vec<Result<Option<V>, E>>,
    ) {
        self.set_chunk_outcome(chunk_idx, FastOutcome::Partial(results));
    }

    /// Fail a contiguous chunk in a multi-chunk batch lock-free and wake
    /// waiters attached to `chunk_idx`.
    pub(crate) fn resolve_chunk_err(&self, chunk_idx: usize, err: E) {
        self.set_chunk_outcome(chunk_idx, FastOutcome::Failed(err));
    }

    fn set_chunk_outcome(&self, chunk_idx: usize, outcome: FastOutcome<V, E>) {
        let Some(chunked) = self.chunked.get() else {
            return;
        };
        if chunked.chunks[chunk_idx].set(outcome).is_err() {
            return;
        }
        if self.has_waiters_after_publish() {
            let chunk_u32 = u32::try_from(chunk_idx).expect("chunk index exceeds u32::MAX");
            let (first, extra) = {
                let mut guard = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.take_chunk(chunk_u32)
            };
            if let Some(waker) = first {
                waker.wake();
            }
            for waker in extra {
                waker.wake();
            }
        }
    }

    /// Mark any still-pending slots as aborted (if `dispatch()` was cancelled or panicked)
    /// and wake all remaining waiters.
    pub(crate) fn abort_unresolved(&self) {
        if self.fast_outcome.get().is_some() {
            return;
        }
        if let Some(chunked) = self.chunked.get() {
            for slot in &chunked.chunks {
                let _ = slot.set(FastOutcome::Aborted);
            }
            if self.has_waiters_after_publish() {
                self.wake_all_waiters();
            }
            return;
        }
        self.set_fast_outcome(FastOutcome::Aborted);
    }

    fn unregister(&self, waiter_id: NonZeroU32) {
        if self.fast_outcome.get().is_some() {
            return;
        }
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let displaced = guard.unregister(waiter_id);
        // Unlock before dropping the waker (see `Waiter::park`).
        drop(guard);
        drop(displaced);
    }
}

fn extract_chunk_waiters(waiters: &mut Vec<WaiterEntry>, chunk_idx: u32) -> Vec<Waker> {
    let mut ready = Vec::new();
    let mut i = 0;
    while i < waiters.len() {
        if waiters[i].chunk_idx == chunk_idx {
            let entry = waiters.swap_remove(i);
            ready.push(entry.waker);
        } else {
            i += 1;
        }
    }
    ready
}

/// Reading a slot whose batch was aborted: its `dispatch()` was cancelled or
/// panicked, or its `DataLoader` was dropped with the key still queued.
#[cold]
#[inline(never)]
#[track_caller]
fn aborted() -> ! {
    panic!(
        "artemis-dataloader: dispatch was cancelled or panicked, or the DataLoader was dropped, \
         before resolving key"
    )
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn read_fast_outcome<V: Clone, E: Clone>(
    outcome: &FastOutcome<V, E>,
    slot_idx: u32,
) -> Outcome<Option<V>, E> {
    match outcome {
        FastOutcome::Resolved(values) => Outcome::Ok(values[slot_idx as usize].clone()),
        FastOutcome::Partial(results) => match &results[slot_idx as usize] {
            Ok(val) => Outcome::Ok(val.clone()),
            Err(err) => Outcome::Err(err.clone()),
        },
        FastOutcome::Failed(err) => Outcome::Err(err.clone()),
        FastOutcome::Aborted => Outcome::Aborted,
    }
}

/// Future returned by [`DataLoader::load`](crate::DataLoader::load).
///
/// Resolves to:
/// - `Ok(Some(value))` when the batch loader returned a value for the key (or cache hit),
/// - `Ok(None)` when the batch loader succeeded without returning an entry for the key,
/// - `Err(error)` when the batch loader returned an error.
pub struct LoadFuture<V, E> {
    inner: LoadFutureInner<V, E>,
}

enum LoadFutureInner<V, E> {
    Ready(Result<Option<V>, E>),
    Pending {
        batch: Arc<Batch<V, E>>,
        slot_idx: u32,
        waiter: Waiter,
    },
    Completed,
}

impl<V, E> LoadFuture<V, E> {
    #[inline]
    pub(crate) fn ready(result: Result<Option<V>, E>) -> Self {
        Self {
            inner: LoadFutureInner::Ready(result),
        }
    }

    #[inline]
    pub(crate) fn pending(batch: Arc<Batch<V, E>>, slot_idx: u32) -> Self {
        Self {
            inner: LoadFutureInner::Pending {
                batch,
                slot_idx,
                waiter: Waiter::Unregistered,
            },
        }
    }
}

impl<V, E> Unpin for LoadFuture<V, E> {}

#[cold]
#[inline(never)]
#[track_caller]
fn polled_after_completion() -> ! {
    panic!("LoadFuture polled after completion")
}

#[cold]
#[inline(never)]
#[track_caller]
fn polled_many_after_completion() -> ! {
    panic!("LoadManyFuture polled after completion")
}

#[cold]
#[inline(never)]
#[track_caller]
fn polled_ordered_after_completion() -> ! {
    panic!("LoadManyOrderedFuture polled after completion")
}

#[inline(never)]
fn poll_pending_slow<V, E>(
    batch: &Batch<V, E>,
    slot_idx: u32,
    waiter: &mut Waiter,
    cx: &mut Context<'_>,
) -> bool {
    let guard = batch.lock_and_mark_waiters();

    if batch.is_published(slot_idx) {
        drop(guard);
        // `slot_idx` is published, so `Finish` is guaranteed a no-op by
        // `PUBLISHED_FINISH_IS_NOOP`.
        *waiter = Waiter::Unregistered;
        return true;
    }

    drop(waiter.park(guard, batch.chunk_of(slot_idx), cx.waker()));
    false
}

impl<V, E> LoadFuture<V, E>
where
    V: Clone,
    E: Clone,
{
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_outcome(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<Option<V>, E>> {
        match &mut self.inner {
            LoadFutureInner::Ready(_) => {
                let LoadFutureInner::Ready(res) =
                    std::mem::replace(&mut self.inner, LoadFutureInner::Completed)
                else {
                    unreachable!("matched Ready above");
                };
                match res {
                    Ok(v) => Poll::Ready(Outcome::Ok(v)),
                    Err(e) => Poll::Ready(Outcome::Err(e)),
                }
            }
            LoadFutureInner::Pending {
                batch,
                slot_idx,
                waiter,
            } => {
                // Lock-free fast path for resolved single-chunk or chunked batches,
                // falling back to locking and parking a waiter if not yet published.
                if batch.is_published(*slot_idx) || poll_pending_slow(batch, *slot_idx, waiter, cx)
                {
                    // `slot_idx` is published and a `LoadFuture` only ever parks
                    // on its own `slot_idx`, so `Finish` is guaranteed a no-op
                    // by `PUBLISHED_FINISH_IS_NOOP`.
                    // Move out to `Completed` before cloning `V`/`E` so a caught
                    // user panic in `Clone` cannot leave the future `Pending`.
                    let LoadFutureInner::Pending {
                        batch, slot_idx, ..
                    } = std::mem::replace(&mut self.inner, LoadFutureInner::Completed)
                    else {
                        unreachable!("matched Pending above");
                    };
                    return Poll::Ready(
                        batch
                            .try_read_outcome(slot_idx)
                            .expect("published slot must have an outcome"),
                    );
                }

                Poll::Pending
            }
            LoadFutureInner::Completed => polled_after_completion(),
        }
    }
}

impl<V, E> Future for LoadFuture<V, E>
where
    V: Clone,
    E: Clone,
{
    type Output = Result<Option<V>, E>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut().poll_outcome(cx) {
            Poll::Ready(Outcome::Ok(val)) => Poll::Ready(Ok(val)),
            Poll::Ready(Outcome::Err(err)) => Poll::Ready(Err(err)),
            Poll::Ready(Outcome::Aborted) => aborted(),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// One future's entry in a batch's waiter list: the explicit form of the
/// [`WaiterPhase`] machine in `src/lifecycle.rs`. Every future that can wait
/// on a batch keeps exactly one of these and changes it only through
/// [`Waiter::park`] and [`Waiter::settle`].
///
/// It is as small as the `Option<NonZeroU32>` it replaces: the slot it waits
/// on is passed in by the owner (a `LoadFuture` always waits on its own slot;
/// the multi-key futures keep theirs in [`SlotWaiter`]).
#[derive(Clone, Copy)]
pub(crate) enum Waiter {
    Unregistered,
    /// `id` names the entry in `BatchInner::waiters`.
    Registered(NonZeroU32),
}

impl Waiter {
    #[inline]
    fn phase<V, E>(self, batch: &Batch<V, E>, slot_idx: u32) -> WaiterPhase {
        match self {
            Self::Unregistered => WaiterPhase::Unregistered,
            Self::Registered(_) if batch.is_published(slot_idx) => {
                WaiterPhase::RegisteredOnPublished
            }
            Self::Registered(_) => WaiterPhase::Registered,
        }
    }

    /// `WaiterEvent::Park`: the poll returns `Pending` and waits on
    /// `chunk_idx`. Refreshes this future's entry if the publisher has not
    /// taken it, else joins or inserts one.
    ///
    /// Consumes the batch lock and returns the waker this displaced, so it can
    /// only be dropped after unlocking: it may be the last reference to a task
    /// that owns another future on this batch, whose `Drop` locks it again.
    ///
    /// Panic-safe: any potentially unwinding operation (`Waker::clone`, waiter
    /// id allocation, or `Vec::push`) runs before
    /// modifying `existing.chunk_idx`, decrementing a shared entry's `count`,
    /// or updating `*self`, so a subsequent `Drop` never double-decrements a
    /// shared entry or sees a mismatched chunk.
    #[must_use = "drop the displaced waker once this future's state is updated"]
    fn park(
        &mut self,
        mut guard: MutexGuard<'_, BatchInner>,
        chunk_idx: u32,
        waker: &Waker,
    ) -> Option<Waker> {
        // Every phase parks the same way (verified at compile time below),
        // so the phase is not computed at runtime here.
        const {
            let phases = [
                WaiterPhase::Unregistered,
                WaiterPhase::Registered,
                WaiterPhase::RegisteredOnPublished,
            ];
            let mut i = 0;
            while i < phases.len() {
                let (next, effect) = waiter_transition(phases[i], WaiterEvent::Park);
                assert!(matches!(next, WaiterPhase::Registered));
                assert!(matches!(effect, WaiterEffect::Register));
                i += 1;
            }
        };
        let old_id = if let Self::Registered(id) = *self
            && let Some(existing) = guard.find_by_id_mut(id)
        {
            let same_waker = waker.will_wake(&existing.waker);
            if existing.chunk_idx == chunk_idx && same_waker {
                return None;
            }
            if existing.count == 1 {
                let displaced =
                    (!same_waker).then(|| std::mem::replace(&mut existing.waker, waker.clone()));
                existing.chunk_idx = chunk_idx;
                return displaced;
            }
            Some(id)
        } else {
            None
        };

        let id = guard.insert_waiter(chunk_idx, waker);
        *self = Self::Registered(id);
        old_id.and_then(|old_id| guard.unregister(old_id))
    }

    /// `WaiterEvent::Finish` or `WaiterEvent::Drop`, for a future registered
    /// on `slot_idx`. Must be called without the batch lock held.
    #[inline]
    fn settle<V, E>(&mut self, batch: &Batch<V, E>, slot_idx: u32, event: WaiterEvent) {
        // Fast path: the compile-time assertion below checks that
        // `Unregistered` on `Finish` or `Drop` is always `(Unregistered, Nothing)`.
        if matches!(*self, Self::Unregistered) {
            return;
        }
        self.settle_registered(batch, slot_idx, event);
    }

    #[cold]
    #[inline(never)]
    fn settle_registered<V, E>(&mut self, batch: &Batch<V, E>, slot_idx: u32, event: WaiterEvent) {
        let (_, effect) = waiter_transition(self.phase(batch, slot_idx), event);
        match effect {
            WaiterEffect::Nothing => {}
            WaiterEffect::Unregister => {
                if let Self::Registered(id) = *self {
                    batch.unregister(id);
                }
            }
            WaiterEffect::Register => unreachable!("only Park registers"),
        }
        *self = Self::Unregistered;
    }
}

/// `waiter_transition(Unregistered, Finish | Drop)` is `(Unregistered, Nothing)`,
/// which is what lets [`Waiter::settle`] return immediately when unregistered.
const _: () = {
    let events = [WaiterEvent::Finish, WaiterEvent::Drop];
    let mut i = 0;
    while i < events.len() {
        let (next, effect) = waiter_transition(WaiterPhase::Unregistered, events[i]);
        assert!(matches!(next, WaiterPhase::Unregistered));
        assert!(matches!(effect, WaiterEffect::Nothing));
        i += 1;
    }
};

/// `waiter_transition(Unregistered | RegisteredOnPublished, Finish)` is
/// `(Unregistered, Nothing)`, which lets futures skip `Waiter::settle` once
/// their parked slot (or `fast_outcome`) is known to be published.
const PUBLISHED_FINISH_IS_NOOP: bool = {
    let phases = [
        WaiterPhase::Unregistered,
        WaiterPhase::RegisteredOnPublished,
    ];
    let mut i = 0;
    while i < phases.len() {
        let (next, effect) = waiter_transition(phases[i], WaiterEvent::Finish);
        assert!(matches!(next, WaiterPhase::Unregistered));
        assert!(matches!(effect, WaiterEffect::Nothing));
        i += 1;
    }
    true
};
const _: () = assert!(PUBLISHED_FINISH_IS_NOOP);

/// A [`Waiter`] together with the slot it last parked on, for the
/// single-batch multi-key futures, whose wait slot changes between polls.
#[derive(Clone, Copy)]
pub(crate) struct SlotWaiter {
    waiter: Waiter,
    slot: u32,
}

impl SlotWaiter {
    pub(crate) const UNREGISTERED: Self = Self {
        waiter: Waiter::Unregistered,
        slot: 0,
    };

    fn park<V, E>(
        &mut self,
        batch: &Batch<V, E>,
        guard: MutexGuard<'_, BatchInner>,
        slot_idx: u32,
        waker: &Waker,
    ) {
        let displaced = self.waiter.park(guard, batch.chunk_of(slot_idx), waker);
        self.slot = slot_idx;
        drop(displaced);
    }

    #[inline]
    fn settle<V, E>(&mut self, batch: &Batch<V, E>, event: WaiterEvent) {
        self.waiter.settle(batch, self.slot, event);
    }
}

impl<V, E> Drop for LoadFuture<V, E> {
    #[inline]
    fn drop(&mut self) {
        match &mut self.inner {
            LoadFutureInner::Pending {
                batch,
                slot_idx,
                waiter,
            } => waiter.settle(batch, *slot_idx, WaiterEvent::Drop),
            LoadFutureInner::Ready(_) | LoadFutureInner::Completed => {}
        }
    }
}

pub(crate) enum LoadManyState<K, V, E> {
    /// Already resolved during construction (all cache hits, empty input, or a cached error).
    Ready(Result<HashMap<K, V>, E>),
    /// All pending keys are contiguous slots `[start_slot .. start_slot + keys.len()]`
    /// in a single [`Batch`], with no pre-populated cache hits.
    SingleContiguous {
        batch: Arc<Batch<V, E>>,
        start_slot: u32,
        keys: Vec<K>,
        waiter: SlotWaiter,
    },
    /// All pending keys belong to a single [`Batch`] at arbitrary `slot_idx` offsets,
    /// possibly alongside already-resolved cache hits in `results`.
    SingleIndexed {
        batch: Arc<Batch<V, E>>,
        entries: Vec<(K, u32)>,
        waiter: SlotWaiter,
        results: HashMap<K, V>,
    },
    /// Fallback when pending keys span multiple distinct batches.
    Multi {
        pending: Vec<(K, LoadFuture<V, E>)>,
        results: HashMap<K, V>,
    },
    /// Terminal state after returning `Poll::Ready` or aborting.
    Completed,
}

/// Future returned by [`DataLoader::load_many`](crate::DataLoader::load_many).
///
/// Resolves to a `HashMap<K, V>` containing all keys for which a value was found
/// (missing keys are omitted), or the first error encountered.
pub struct LoadManyFuture<K, V, E> {
    state: LoadManyState<K, V, E>,
}

impl<K, V, E> LoadManyFuture<K, V, E> {
    pub(crate) fn new(state: LoadManyState<K, V, E>) -> Self {
        Self { state }
    }
}

impl<K, V, E> Drop for LoadManyFuture<K, V, E> {
    #[inline]
    fn drop(&mut self) {
        match &mut self.state {
            LoadManyState::SingleContiguous { batch, waiter, .. }
            | LoadManyState::SingleIndexed { batch, waiter, .. } => {
                waiter.settle(batch, WaiterEvent::Drop);
            }
            LoadManyState::Ready(_) | LoadManyState::Multi { .. } | LoadManyState::Completed => {}
        }
    }
}

impl<K, V, E> Unpin for LoadManyFuture<K, V, E> {}

/// Readiness classification for a single-batch multi-key future.
///
/// Produced without running any user `Clone`/`Hash`/`Eq` code and without
/// holding `Batch::state`, so callers can move the future's state to
/// `Completed` and settle any registered waiter before cloning/inserting.
#[derive(Clone, Copy)]
enum SingleBatchReady {
    /// `batch.fast_outcome` is published (publisher owns all waiters, so
    /// `WaiterEvent::Finish` is a no-op by `PUBLISHED_FINISH_IS_NOOP`).
    Fast,
    /// Every requested slot in `batch.chunked` resolved to `Ok(_)`.
    ChunkedResolved,
    /// At least one requested chunk in `batch.chunked` is `FastOutcome::Failed`.
    ChunkedFailed(usize),
    /// At least one requested slot in a `FastOutcome::Partial` chunk is `Err(_)`.
    ChunkedSlotFailed { chunk_idx: usize, in_chunk: u32 },
    /// At least one requested chunk in `batch.chunked` is `FastOutcome::Aborted`.
    ChunkedAborted,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn check_contiguous_chunks<V, E>(
    batch: &Batch<V, E>,
    chunked: &ChunkedOutcome<V, E>,
    start_slot: u32,
    len: u32,
) -> Result<SingleBatchReady, u32> {
    if len == 0 {
        return Ok(SingleBatchReady::ChunkedResolved);
    }
    let last_slot = start_slot + (len - 1);
    let (start_chunk, start_in_chunk) = batch.chunk_layout.split_index(start_slot);
    let (end_chunk, end_in_chunk) = batch.chunk_layout.split_index(last_slot);
    let mut first_pending = None;
    for chunk_idx in start_chunk..=end_chunk {
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(_)) => {}
            Some(FastOutcome::Partial(results)) => {
                let range_start = if chunk_idx == start_chunk {
                    start_in_chunk as usize
                } else {
                    0
                };
                let range_end = if chunk_idx == end_chunk {
                    (end_in_chunk as usize + 1).min(results.len())
                } else {
                    results.len()
                };
                for (offset, res) in results[range_start..range_end].iter().enumerate() {
                    if res.is_err() {
                        let in_chunk = u32::try_from(range_start + offset)
                            .expect("chunk slot offset exceeds u32::MAX");
                        return Ok(SingleBatchReady::ChunkedSlotFailed {
                            chunk_idx,
                            in_chunk,
                        });
                    }
                }
            }
            Some(FastOutcome::Failed(_)) => return Ok(SingleBatchReady::ChunkedFailed(chunk_idx)),
            Some(FastOutcome::Aborted) => return Ok(SingleBatchReady::ChunkedAborted),
            None => {
                if first_pending.is_none() {
                    let wait_slot = if chunk_idx == start_chunk {
                        start_slot
                    } else {
                        batch.chunk_layout.first_slot_of_chunk(chunk_idx)
                    };
                    first_pending = Some(wait_slot);
                }
            }
        }
    }
    match first_pending {
        Some(wait_slot) => Err(wait_slot),
        None => Ok(SingleBatchReady::ChunkedResolved),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn check_entries_chunks<K, V, E>(
    batch: &Batch<V, E>,
    chunked: &ChunkedOutcome<V, E>,
    entries: &[(K, u32)],
) -> Result<SingleBatchReady, u32> {
    let mut first_pending = None;
    for &(_, slot_idx) in entries {
        let (chunk_idx, in_chunk) = batch.chunk_layout.split_index(slot_idx);
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(_)) => {}
            Some(FastOutcome::Partial(results)) => {
                if results[in_chunk as usize].is_err() {
                    return Ok(SingleBatchReady::ChunkedSlotFailed {
                        chunk_idx,
                        in_chunk,
                    });
                }
            }
            Some(FastOutcome::Failed(_)) => return Ok(SingleBatchReady::ChunkedFailed(chunk_idx)),
            Some(FastOutcome::Aborted) => return Ok(SingleBatchReady::ChunkedAborted),
            None => {
                if first_pending.is_none() {
                    first_pending = Some(slot_idx);
                }
            }
        }
    }
    match first_pending {
        Some(wait_slot) => Err(wait_slot),
        None => Ok(SingleBatchReady::ChunkedResolved),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn check_slots_chunks<V, E>(
    batch: &Batch<V, E>,
    chunked: &ChunkedOutcome<V, E>,
    slots: &[u32],
) -> Result<SingleBatchReady, u32> {
    let mut first_pending = None;
    for &slot_idx in slots {
        let (chunk_idx, in_chunk) = batch.chunk_layout.split_index(slot_idx);
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(_)) => {}
            Some(FastOutcome::Partial(results)) => {
                if results[in_chunk as usize].is_err() {
                    return Ok(SingleBatchReady::ChunkedSlotFailed {
                        chunk_idx,
                        in_chunk,
                    });
                }
            }
            Some(FastOutcome::Failed(_)) => return Ok(SingleBatchReady::ChunkedFailed(chunk_idx)),
            Some(FastOutcome::Aborted) => return Ok(SingleBatchReady::ChunkedAborted),
            None => {
                if first_pending.is_none() {
                    first_pending = Some(slot_idx);
                }
            }
        }
    }
    match first_pending {
        Some(wait_slot) => Err(wait_slot),
        None => Ok(SingleBatchReady::ChunkedResolved),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn check_ordered_entries_chunks<V, E>(
    batch: &Batch<V, E>,
    chunked: &ChunkedOutcome<V, E>,
    entries: &[OrderedSlot<V>],
) -> Result<SingleBatchReady, u32> {
    let mut first_pending = None;
    for entry in entries {
        if let OrderedSlot::Slot(slot_idx) = *entry {
            let (chunk_idx, in_chunk) = batch.chunk_layout.split_index(slot_idx);
            match chunked.chunks[chunk_idx].get() {
                Some(FastOutcome::Resolved(_)) => {}
                Some(FastOutcome::Partial(results)) => {
                    if results[in_chunk as usize].is_err() {
                        return Ok(SingleBatchReady::ChunkedSlotFailed {
                            chunk_idx,
                            in_chunk,
                        });
                    }
                }
                Some(FastOutcome::Failed(_)) => {
                    return Ok(SingleBatchReady::ChunkedFailed(chunk_idx));
                }
                Some(FastOutcome::Aborted) => return Ok(SingleBatchReady::ChunkedAborted),
                None => {
                    if first_pending.is_none() {
                        first_pending = Some(slot_idx);
                    }
                }
            }
        }
    }
    match first_pending {
        Some(wait_slot) => Err(wait_slot),
        None => Ok(SingleBatchReady::ChunkedResolved),
    }
}

/// Slow-path readiness check and waiter parking for any single-batch multi-key
/// future (`LoadManyFuture` or `LoadManyOrderedFuture`).
///
/// Runs zero user `Clone`/`Hash`/`Eq` code, drops `Batch::state` before
/// returning `Poll::Ready`, and leaves `waiter` intact if `Waker::clone`
/// panics inside `waiter.park`.
#[cold]
fn poll_single_batch_slow<V, E>(
    batch: &Batch<V, E>,
    waiter: &mut SlotWaiter,
    cx: &mut Context<'_>,
    mut check_chunks: impl FnMut(&ChunkedOutcome<V, E>) -> Result<SingleBatchReady, u32>,
    first_slot: impl FnOnce() -> Option<u32>,
) -> Poll<SingleBatchReady> {
    if let Some(chunked) = batch.chunked.get()
        && let Ok(ready) = check_chunks(chunked)
    {
        return Poll::Ready(ready);
    }

    let guard = batch.lock_and_mark_waiters();

    if batch.fast_outcome.get().is_some() {
        drop(guard);
        return Poll::Ready(SingleBatchReady::Fast);
    }

    let wait_slot = if let Some(chunked) = batch.chunked.get() {
        match check_chunks(chunked) {
            Ok(ready) => {
                drop(guard);
                return Poll::Ready(ready);
            }
            Err(slot) => slot,
        }
    } else {
        first_slot().expect("single-batch pending future must contain at least one pending slot")
    };

    waiter.park(batch, guard, wait_slot, cx.waker());
    Poll::Pending
}

#[cold]
fn read_chunked_error<V, E: Clone>(batch: &Batch<V, E>, chunk_idx: usize) -> E {
    let chunked = batch.chunked.get().expect("chunked outcome initialized");
    let Some(FastOutcome::Failed(err)) = chunked.chunks[chunk_idx].get() else {
        unreachable!("ChunkedFailed chunk must hold FastOutcome::Failed");
    };
    err.clone()
}

#[cold]
fn read_chunked_slot_error<V, E: Clone>(batch: &Batch<V, E>, chunk_idx: usize, in_chunk: u32) -> E {
    let chunked = batch.chunked.get().expect("chunked outcome initialized");
    let Some(FastOutcome::Partial(results)) = chunked.chunks[chunk_idx].get() else {
        unreachable!("ChunkedSlotFailed chunk must hold FastOutcome::Partial");
    };
    let Err(err) = &results[in_chunk as usize] else {
        unreachable!("ChunkedSlotFailed slot must hold Err");
    };
    err.clone()
}

#[deny(clippy::wildcard_enum_match_arm)]
fn collect_many_contiguous_chunked<K, V, E>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    start_slot: u32,
    keys: Vec<K>,
) -> HashMap<K, V>
where
    K: Eq + Hash,
    V: Clone,
{
    let mut results = HashMap::with_capacity(keys.len());
    let mut key_iter = keys.into_iter();
    let (mut chunk_idx, mut in_chunk) = chunk_layout.split_index(start_slot);
    while key_iter.len() > 0 {
        let start = in_chunk as usize;
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(vals)) => {
                let take = key_iter.len().min(vals.len() - start);
                for (key, maybe_val) in (&mut key_iter).take(take).zip(&vals[start..start + take]) {
                    if let Some(val) = maybe_val {
                        results.insert(key, val.clone());
                    }
                }
            }
            Some(FastOutcome::Partial(chunk_results)) => {
                let take = key_iter.len().min(chunk_results.len() - start);
                for (key, slot_res) in (&mut key_iter)
                    .take(take)
                    .zip(&chunk_results[start..start + take])
                {
                    match slot_res {
                        Ok(Some(val)) => {
                            results.insert(key, val.clone());
                        }
                        Ok(None) => {}
                        Err(_) => {
                            unreachable!("ChunkedResolved verified requested slots are Ok")
                        }
                    }
                }
            }
            Some(FastOutcome::Failed(_) | FastOutcome::Aborted) | None => {
                unreachable!("ChunkedResolved chunk must hold Resolved or Partial");
            }
        }
        chunk_idx += 1;
        in_chunk = 0;
    }
    results
}

#[deny(clippy::wildcard_enum_match_arm)]
fn collect_many_indexed_chunked<K, V, E>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    entries: Vec<(K, u32)>,
    mut results: HashMap<K, V>,
) -> HashMap<K, V>
where
    K: Eq + Hash,
    V: Clone,
{
    if results.capacity() == 0 && !entries.is_empty() {
        results.reserve(entries.len());
    }
    for (key, slot_idx) in entries {
        let (chunk_idx, in_chunk) = chunk_layout.split_index(slot_idx);
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(vals)) => {
                if let Some(val) = &vals[in_chunk as usize] {
                    results.insert(key, val.clone());
                }
            }
            Some(FastOutcome::Partial(chunk_results)) => match &chunk_results[in_chunk as usize] {
                Ok(Some(val)) => {
                    results.insert(key, val.clone());
                }
                Ok(None) => {}
                Err(_) => unreachable!("ChunkedResolved verified requested slots are Ok"),
            },
            Some(FastOutcome::Failed(_) | FastOutcome::Aborted) | None => {
                unreachable!("ChunkedResolved chunk must hold Resolved or Partial");
            }
        }
    }
    results
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn settle_many_contiguous<K, V, E>(
    batch: &Batch<V, E>,
    start_slot: u32,
    keys: Vec<K>,
    ready: SingleBatchReady,
) -> Poll<Result<HashMap<K, V>, E>>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    match ready {
        SingleBatchReady::Fast => {
            let outcome = batch
                .fast_outcome
                .get()
                .expect("Fast readiness requires fast_outcome");
            match outcome {
                FastOutcome::Resolved(values) => {
                    let start = start_slot as usize;
                    let slice = &values[start..start + keys.len()];
                    let mut results = HashMap::with_capacity(keys.len());
                    for (key, maybe_val) in keys.into_iter().zip(slice.iter()) {
                        if let Some(val) = maybe_val {
                            results.insert(key, val.clone());
                        }
                    }
                    Poll::Ready(Ok(results))
                }
                FastOutcome::Partial(slot_results) => {
                    let start = start_slot as usize;
                    let slice = &slot_results[start..start + keys.len()];
                    let mut results = HashMap::with_capacity(keys.len());
                    for (key, slot_res) in keys.into_iter().zip(slice.iter()) {
                        match slot_res {
                            Ok(Some(val)) => {
                                results.insert(key, val.clone());
                            }
                            Ok(None) => {}
                            Err(err) => {
                                drop(results);
                                return Poll::Ready(Err(err.clone()));
                            }
                        }
                    }
                    Poll::Ready(Ok(results))
                }
                FastOutcome::Failed(err) => {
                    drop(keys);
                    Poll::Ready(Err(err.clone()))
                }
                FastOutcome::Aborted => {
                    drop(keys);
                    aborted()
                }
            }
        }
        SingleBatchReady::ChunkedResolved => {
            if keys.is_empty() {
                return Poll::Ready(Ok(HashMap::new()));
            }
            let chunked = batch.chunked.get().expect("chunked outcome initialized");
            Poll::Ready(Ok(collect_many_contiguous_chunked(
                batch.chunk_layout,
                chunked,
                start_slot,
                keys,
            )))
        }
        SingleBatchReady::ChunkedFailed(chunk_idx) => {
            drop(keys);
            Poll::Ready(Err(read_chunked_error(batch, chunk_idx)))
        }
        SingleBatchReady::ChunkedSlotFailed {
            chunk_idx,
            in_chunk,
        } => {
            drop(keys);
            Poll::Ready(Err(read_chunked_slot_error(batch, chunk_idx, in_chunk)))
        }
        SingleBatchReady::ChunkedAborted => {
            drop(keys);
            aborted()
        }
    }
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn settle_many_indexed<K, V, E>(
    batch: &Batch<V, E>,
    entries: Vec<(K, u32)>,
    mut results: HashMap<K, V>,
    ready: SingleBatchReady,
) -> Poll<Result<HashMap<K, V>, E>>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    match ready {
        SingleBatchReady::Fast => {
            let outcome = batch
                .fast_outcome
                .get()
                .expect("Fast readiness requires fast_outcome");
            match outcome {
                FastOutcome::Resolved(values) => {
                    if results.capacity() == 0 && !entries.is_empty() {
                        results.reserve(entries.len());
                    }
                    for (key, slot_idx) in entries {
                        if let Some(val) = &values[slot_idx as usize] {
                            results.insert(key, val.clone());
                        }
                    }
                    Poll::Ready(Ok(results))
                }
                FastOutcome::Partial(slot_results) => {
                    if results.capacity() == 0 && !entries.is_empty() {
                        results.reserve(entries.len());
                    }
                    for (key, slot_idx) in entries {
                        match &slot_results[slot_idx as usize] {
                            Ok(Some(val)) => {
                                results.insert(key, val.clone());
                            }
                            Ok(None) => {}
                            Err(err) => {
                                drop(results);
                                return Poll::Ready(Err(err.clone()));
                            }
                        }
                    }
                    Poll::Ready(Ok(results))
                }
                FastOutcome::Failed(err) => {
                    drop(entries);
                    drop(results);
                    Poll::Ready(Err(err.clone()))
                }
                FastOutcome::Aborted => {
                    drop(entries);
                    drop(results);
                    aborted()
                }
            }
        }
        SingleBatchReady::ChunkedResolved => {
            if entries.is_empty() {
                return Poll::Ready(Ok(results));
            }
            let chunked = batch.chunked.get().expect("chunked outcome initialized");
            Poll::Ready(Ok(collect_many_indexed_chunked(
                batch.chunk_layout,
                chunked,
                entries,
                results,
            )))
        }
        SingleBatchReady::ChunkedFailed(chunk_idx) => {
            drop(entries);
            drop(results);
            Poll::Ready(Err(read_chunked_error(batch, chunk_idx)))
        }
        SingleBatchReady::ChunkedSlotFailed {
            chunk_idx,
            in_chunk,
        } => {
            drop(entries);
            drop(results);
            Poll::Ready(Err(read_chunked_slot_error(batch, chunk_idx, in_chunk)))
        }
        SingleBatchReady::ChunkedAborted => {
            drop(entries);
            drop(results);
            aborted()
        }
    }
}

#[cold]
fn poll_many_multi<K, V, E>(
    pending: &mut Vec<(K, LoadFuture<V, E>)>,
    results: &mut HashMap<K, V>,
    cx: &mut Context<'_>,
) -> Poll<Outcome<(), E>>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    let mut i = 0;
    while i < pending.len() {
        match pending[i].1.poll_outcome(cx) {
            Poll::Ready(Outcome::Ok(Some(val))) => {
                if results.capacity() == 0 {
                    results.reserve(pending.len());
                }
                let (key, _) = pending.swap_remove(i);
                results.insert(key, val);
            }
            Poll::Ready(Outcome::Ok(None)) => {
                pending.swap_remove(i);
            }
            Poll::Ready(Outcome::Err(err)) => {
                return Poll::Ready(Outcome::Err(err));
            }
            Poll::Ready(Outcome::Aborted) => {
                return Poll::Ready(Outcome::Aborted);
            }
            Poll::Pending => {
                i += 1;
            }
        }
    }

    if pending.is_empty() {
        Poll::Ready(Outcome::Ok(()))
    } else {
        Poll::Pending
    }
}

impl<K, V, E> Future for LoadManyFuture<K, V, E>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    type Output = Result<HashMap<K, V>, E>;

    #[allow(clippy::too_many_lines)]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            LoadManyState::Ready(_) => {
                let LoadManyState::Ready(res) =
                    std::mem::replace(&mut this.state, LoadManyState::Completed)
                else {
                    unreachable!("matched Ready above");
                };
                Poll::Ready(res)
            }
            LoadManyState::SingleContiguous {
                batch,
                start_slot,
                keys,
                waiter,
            } => {
                let ready = if batch.fast_outcome.get().is_some() {
                    SingleBatchReady::Fast
                } else {
                    let start = *start_slot;
                    let len = u32::try_from(keys.len()).expect("batch exceeds u32::MAX");
                    match poll_single_batch_slow(
                        batch,
                        waiter,
                        cx,
                        |chunked| check_contiguous_chunks(batch, chunked, start, len),
                        || (len > 0).then_some(start),
                    ) {
                        Poll::Ready(ready) => ready,
                        Poll::Pending => return Poll::Pending,
                    }
                };
                let LoadManyState::SingleContiguous {
                    batch,
                    start_slot,
                    keys,
                    mut waiter,
                } = std::mem::replace(&mut this.state, LoadManyState::Completed)
                else {
                    unreachable!("matched SingleContiguous above");
                };
                if !matches!(ready, SingleBatchReady::Fast) {
                    waiter.settle(&batch, WaiterEvent::Finish);
                }
                settle_many_contiguous(&batch, start_slot, keys, ready)
            }
            LoadManyState::SingleIndexed {
                batch,
                entries,
                waiter,
                ..
            } => {
                let ready = if batch.fast_outcome.get().is_some() {
                    SingleBatchReady::Fast
                } else {
                    match poll_single_batch_slow(
                        batch,
                        waiter,
                        cx,
                        |chunked| check_entries_chunks(batch, chunked, entries),
                        || entries.first().map(|&(_, slot_idx)| slot_idx),
                    ) {
                        Poll::Ready(ready) => ready,
                        Poll::Pending => return Poll::Pending,
                    }
                };
                let LoadManyState::SingleIndexed {
                    batch,
                    entries,
                    mut waiter,
                    results,
                } = std::mem::replace(&mut this.state, LoadManyState::Completed)
                else {
                    unreachable!("matched SingleIndexed above");
                };
                if !matches!(ready, SingleBatchReady::Fast) {
                    waiter.settle(&batch, WaiterEvent::Finish);
                }
                settle_many_indexed(&batch, entries, results, ready)
            }
            LoadManyState::Multi { .. } => {
                // Moved out before polling: siblings run user `Clone`/`Hash`/`Eq`
                // code as they resolve. A `Waker::clone` panic while parking one
                // therefore also completes this future and unregisters the rest,
                // unlike the single-batch states, which park in place.
                let LoadManyState::Multi {
                    mut pending,
                    mut results,
                } = std::mem::replace(&mut this.state, LoadManyState::Completed)
                else {
                    unreachable!("matched Multi above");
                };
                match poll_many_multi(&mut pending, &mut results, cx) {
                    Poll::Ready(Outcome::Ok(())) => Poll::Ready(Ok(results)),
                    Poll::Ready(Outcome::Err(err)) => {
                        drop(pending);
                        drop(results);
                        Poll::Ready(Err(err))
                    }
                    Poll::Ready(Outcome::Aborted) => {
                        drop(pending);
                        drop(results);
                        aborted()
                    }
                    Poll::Pending => {
                        this.state = LoadManyState::Multi { pending, results };
                        Poll::Pending
                    }
                }
            }
            LoadManyState::Completed => polled_many_after_completion(),
        }
    }
}

pub(crate) enum OrderedSlot<V> {
    Ready(Option<V>),
    Slot(u32),
}

pub(crate) enum OrderedEntry<V, E> {
    Ready(Option<V>),
    Pending(LoadFuture<V, E>),
}

pub(crate) enum LoadManyOrderedState<V, E> {
    /// Already resolved during construction (all cache hits, empty input, or a cached error).
    Ready(Result<Vec<Option<V>>, E>),
    /// All entries are contiguous misses `[start_slot .. start_slot + len]` in a single [`Batch`].
    SingleContiguous {
        batch: Arc<Batch<V, E>>,
        start_slot: u32,
        len: u32,
        waiter: SlotWaiter,
    },
    /// All entries are pending slots (possibly non-contiguous or duplicated) in a single
    /// [`Batch`], with no pre-resolved cache hits. Stores compact 4-byte slot indices instead
    /// of `OrderedSlot<V>`.
    SingleSlots {
        batch: Arc<Batch<V, E>>,
        slots: Vec<u32>,
        waiter: SlotWaiter,
    },
    /// All pending entries belong to a single [`Batch`], mixed with ready cache hits.
    SingleIndexed {
        batch: Arc<Batch<V, E>>,
        entries: Vec<OrderedSlot<V>>,
        waiter: SlotWaiter,
    },
    /// Fallback when pending entries span multiple distinct batches.
    Multi { entries: Vec<OrderedEntry<V, E>> },
    /// Terminal state after returning `Poll::Ready` or aborting.
    Completed,
}

/// Future returned by [`DataLoader::load_many_ordered`](crate::DataLoader::load_many_ordered).
///
/// Resolves to a `Vec<Option<V>>` preserving the exact order and length of the input keys,
/// or the first error encountered.
pub struct LoadManyOrderedFuture<V, E> {
    state: LoadManyOrderedState<V, E>,
}

impl<V, E> LoadManyOrderedFuture<V, E> {
    pub(crate) fn new(state: LoadManyOrderedState<V, E>) -> Self {
        Self { state }
    }
}

impl<V, E> Drop for LoadManyOrderedFuture<V, E> {
    #[inline]
    fn drop(&mut self) {
        match &mut self.state {
            LoadManyOrderedState::SingleContiguous { batch, waiter, .. }
            | LoadManyOrderedState::SingleSlots { batch, waiter, .. }
            | LoadManyOrderedState::SingleIndexed { batch, waiter, .. } => {
                waiter.settle(batch, WaiterEvent::Drop);
            }
            LoadManyOrderedState::Ready(_)
            | LoadManyOrderedState::Multi { .. }
            | LoadManyOrderedState::Completed => {}
        }
    }
}

impl<V, E> Unpin for LoadManyOrderedFuture<V, E> {}

#[deny(clippy::wildcard_enum_match_arm)]
fn collect_ordered_contiguous_chunked<V: Clone, E>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    start_slot: u32,
    len: u32,
) -> Vec<Option<V>> {
    let mut remaining = len as usize;
    let mut out = Vec::with_capacity(remaining);
    let (mut chunk_idx, mut in_chunk) = chunk_layout.split_index(start_slot);
    while remaining > 0 {
        let start = in_chunk as usize;
        let take = match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(vals)) => {
                let take = remaining.min(vals.len() - start);
                out.extend_from_slice(&vals[start..start + take]);
                take
            }
            Some(FastOutcome::Partial(chunk_results)) => {
                let take = remaining.min(chunk_results.len() - start);
                for slot_res in &chunk_results[start..start + take] {
                    match slot_res {
                        Ok(val) => out.push(val.clone()),
                        Err(_) => {
                            unreachable!("ChunkedResolved verified requested slots are Ok")
                        }
                    }
                }
                take
            }
            Some(FastOutcome::Failed(_) | FastOutcome::Aborted) | None => {
                unreachable!("ChunkedResolved chunk must hold Resolved or Partial");
            }
        };
        remaining -= take;
        chunk_idx += 1;
        in_chunk = 0;
    }
    out
}

#[deny(clippy::wildcard_enum_match_arm)]
fn collect_ordered_slots_chunked<V: Clone, E>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    slots: &[u32],
) -> Vec<Option<V>> {
    let mut out = Vec::with_capacity(slots.len());
    for &slot_idx in slots {
        let (chunk_idx, in_chunk) = chunk_layout.split_index(slot_idx);
        match chunked.chunks[chunk_idx].get() {
            Some(FastOutcome::Resolved(vals)) => {
                out.push(vals[in_chunk as usize].clone());
            }
            Some(FastOutcome::Partial(chunk_results)) => match &chunk_results[in_chunk as usize] {
                Ok(val) => out.push(val.clone()),
                Err(_) => unreachable!("ChunkedResolved verified requested slots are Ok"),
            },
            Some(FastOutcome::Failed(_) | FastOutcome::Aborted) | None => {
                unreachable!("ChunkedResolved chunk must hold Resolved or Partial");
            }
        }
    }
    out
}

#[deny(clippy::wildcard_enum_match_arm)]
fn collect_ordered_indexed_chunked<V: Clone, E>(
    chunk_layout: ChunkLayout,
    chunked: &ChunkedOutcome<V, E>,
    entries: Vec<OrderedSlot<V>>,
) -> Vec<Option<V>> {
    entries
        .into_iter()
        .map(|entry| match entry {
            OrderedSlot::Ready(v) => v,
            OrderedSlot::Slot(slot_idx) => {
                let (chunk_idx, in_chunk) = chunk_layout.split_index(slot_idx);
                match chunked.chunks[chunk_idx].get() {
                    Some(FastOutcome::Resolved(vals)) => vals[in_chunk as usize].clone(),
                    Some(FastOutcome::Partial(chunk_results)) => {
                        match &chunk_results[in_chunk as usize] {
                            Ok(val) => val.clone(),
                            Err(_) => {
                                unreachable!("ChunkedResolved verified requested slots are Ok")
                            }
                        }
                    }
                    Some(FastOutcome::Failed(_) | FastOutcome::Aborted) | None => {
                        unreachable!("ChunkedResolved chunk must hold Resolved or Partial");
                    }
                }
            }
        })
        .collect()
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn settle_ordered_contiguous<V: Clone, E: Clone>(
    batch: &Batch<V, E>,
    start_slot: u32,
    len: u32,
    ready: SingleBatchReady,
) -> Poll<Result<Vec<Option<V>>, E>> {
    match ready {
        SingleBatchReady::Fast => {
            let outcome = batch
                .fast_outcome
                .get()
                .expect("Fast readiness requires fast_outcome");
            match outcome {
                FastOutcome::Resolved(values) => {
                    let start = start_slot as usize;
                    Poll::Ready(Ok(values[start..start + len as usize].to_vec()))
                }
                FastOutcome::Partial(slot_results) => {
                    let start = start_slot as usize;
                    let slice = &slot_results[start..start + len as usize];
                    let mut out = Vec::with_capacity(slice.len());
                    for slot_res in slice {
                        match slot_res {
                            Ok(val) => out.push(val.clone()),
                            Err(err) => return Poll::Ready(Err(err.clone())),
                        }
                    }
                    Poll::Ready(Ok(out))
                }
                FastOutcome::Failed(err) => Poll::Ready(Err(err.clone())),
                FastOutcome::Aborted => aborted(),
            }
        }
        SingleBatchReady::ChunkedResolved => {
            if len == 0 {
                return Poll::Ready(Ok(Vec::new()));
            }
            let chunked = batch.chunked.get().expect("chunked outcome initialized");
            Poll::Ready(Ok(collect_ordered_contiguous_chunked(
                batch.chunk_layout,
                chunked,
                start_slot,
                len,
            )))
        }
        SingleBatchReady::ChunkedFailed(chunk_idx) => {
            Poll::Ready(Err(read_chunked_error(batch, chunk_idx)))
        }
        SingleBatchReady::ChunkedSlotFailed {
            chunk_idx,
            in_chunk,
        } => Poll::Ready(Err(read_chunked_slot_error(batch, chunk_idx, in_chunk))),
        SingleBatchReady::ChunkedAborted => aborted(),
    }
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn settle_ordered_slots<V: Clone, E: Clone>(
    batch: &Batch<V, E>,
    slots: Vec<u32>,
    ready: SingleBatchReady,
) -> Poll<Result<Vec<Option<V>>, E>> {
    match ready {
        SingleBatchReady::Fast => {
            let outcome = batch
                .fast_outcome
                .get()
                .expect("Fast readiness requires fast_outcome");
            match outcome {
                FastOutcome::Resolved(values) => Poll::Ready(Ok(slots
                    .iter()
                    .map(|&idx| values[idx as usize].clone())
                    .collect())),
                FastOutcome::Partial(slot_results) => {
                    let mut out = Vec::with_capacity(slots.len());
                    for &idx in &slots {
                        match &slot_results[idx as usize] {
                            Ok(val) => out.push(val.clone()),
                            Err(err) => {
                                drop(slots);
                                return Poll::Ready(Err(err.clone()));
                            }
                        }
                    }
                    Poll::Ready(Ok(out))
                }
                FastOutcome::Failed(err) => {
                    drop(slots);
                    Poll::Ready(Err(err.clone()))
                }
                FastOutcome::Aborted => {
                    drop(slots);
                    aborted()
                }
            }
        }
        SingleBatchReady::ChunkedResolved => {
            if slots.is_empty() {
                return Poll::Ready(Ok(Vec::new()));
            }
            let chunked = batch.chunked.get().expect("chunked outcome initialized");
            Poll::Ready(Ok(collect_ordered_slots_chunked(
                batch.chunk_layout,
                chunked,
                &slots,
            )))
        }
        SingleBatchReady::ChunkedFailed(chunk_idx) => {
            drop(slots);
            Poll::Ready(Err(read_chunked_error(batch, chunk_idx)))
        }
        SingleBatchReady::ChunkedSlotFailed {
            chunk_idx,
            in_chunk,
        } => {
            drop(slots);
            Poll::Ready(Err(read_chunked_slot_error(batch, chunk_idx, in_chunk)))
        }
        SingleBatchReady::ChunkedAborted => {
            drop(slots);
            aborted()
        }
    }
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn settle_ordered_indexed<V: Clone, E: Clone>(
    batch: &Batch<V, E>,
    entries: Vec<OrderedSlot<V>>,
    ready: SingleBatchReady,
) -> Poll<Result<Vec<Option<V>>, E>> {
    match ready {
        SingleBatchReady::Fast => {
            let outcome = batch
                .fast_outcome
                .get()
                .expect("Fast readiness requires fast_outcome");
            match outcome {
                FastOutcome::Resolved(values) => {
                    let out = entries
                        .into_iter()
                        .map(|entry| match entry {
                            OrderedSlot::Ready(v) => v,
                            OrderedSlot::Slot(idx) => values[idx as usize].clone(),
                        })
                        .collect();
                    Poll::Ready(Ok(out))
                }
                FastOutcome::Partial(slot_results) => {
                    let mut out = Vec::with_capacity(entries.len());
                    for entry in entries {
                        match entry {
                            OrderedSlot::Ready(v) => out.push(v),
                            OrderedSlot::Slot(idx) => match &slot_results[idx as usize] {
                                Ok(val) => out.push(val.clone()),
                                Err(err) => return Poll::Ready(Err(err.clone())),
                            },
                        }
                    }
                    Poll::Ready(Ok(out))
                }
                FastOutcome::Failed(err) => {
                    drop(entries);
                    Poll::Ready(Err(err.clone()))
                }
                FastOutcome::Aborted => {
                    drop(entries);
                    aborted()
                }
            }
        }
        SingleBatchReady::ChunkedResolved => {
            let chunked = batch.chunked.get().expect("chunked outcome initialized");
            Poll::Ready(Ok(collect_ordered_indexed_chunked(
                batch.chunk_layout,
                chunked,
                entries,
            )))
        }
        SingleBatchReady::ChunkedFailed(chunk_idx) => {
            drop(entries);
            Poll::Ready(Err(read_chunked_error(batch, chunk_idx)))
        }
        SingleBatchReady::ChunkedSlotFailed {
            chunk_idx,
            in_chunk,
        } => {
            drop(entries);
            Poll::Ready(Err(read_chunked_slot_error(batch, chunk_idx, in_chunk)))
        }
        SingleBatchReady::ChunkedAborted => {
            drop(entries);
            aborted()
        }
    }
}

impl<V, E> Future for LoadManyOrderedFuture<V, E>
where
    V: Clone,
    E: Clone,
{
    type Output = Result<Vec<Option<V>>, E>;

    #[allow(clippy::too_many_lines)]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            LoadManyOrderedState::Ready(_) => {
                let LoadManyOrderedState::Ready(res) =
                    std::mem::replace(&mut this.state, LoadManyOrderedState::Completed)
                else {
                    unreachable!("matched Ready above");
                };
                Poll::Ready(res)
            }
            LoadManyOrderedState::SingleContiguous {
                batch,
                start_slot,
                len,
                waiter,
            } => {
                let ready = if batch.fast_outcome.get().is_some() {
                    SingleBatchReady::Fast
                } else {
                    let start = *start_slot;
                    let count = *len;
                    match poll_single_batch_slow(
                        batch,
                        waiter,
                        cx,
                        |chunked| check_contiguous_chunks(batch, chunked, start, count),
                        || (count > 0).then_some(start),
                    ) {
                        Poll::Ready(ready) => ready,
                        Poll::Pending => return Poll::Pending,
                    }
                };
                let LoadManyOrderedState::SingleContiguous {
                    batch,
                    start_slot,
                    len,
                    mut waiter,
                } = std::mem::replace(&mut this.state, LoadManyOrderedState::Completed)
                else {
                    unreachable!("matched SingleContiguous above");
                };
                if !matches!(ready, SingleBatchReady::Fast) {
                    waiter.settle(&batch, WaiterEvent::Finish);
                }
                settle_ordered_contiguous(&batch, start_slot, len, ready)
            }
            LoadManyOrderedState::SingleSlots {
                batch,
                slots,
                waiter,
            } => {
                let ready = if batch.fast_outcome.get().is_some() {
                    SingleBatchReady::Fast
                } else {
                    match poll_single_batch_slow(
                        batch,
                        waiter,
                        cx,
                        |chunked| check_slots_chunks(batch, chunked, slots),
                        || slots.first().copied(),
                    ) {
                        Poll::Ready(ready) => ready,
                        Poll::Pending => return Poll::Pending,
                    }
                };
                let LoadManyOrderedState::SingleSlots {
                    batch,
                    slots,
                    mut waiter,
                } = std::mem::replace(&mut this.state, LoadManyOrderedState::Completed)
                else {
                    unreachable!("matched SingleSlots above");
                };
                if !matches!(ready, SingleBatchReady::Fast) {
                    waiter.settle(&batch, WaiterEvent::Finish);
                }
                settle_ordered_slots(&batch, slots, ready)
            }
            LoadManyOrderedState::SingleIndexed {
                batch,
                entries,
                waiter,
            } => {
                let ready = if batch.fast_outcome.get().is_some() {
                    SingleBatchReady::Fast
                } else {
                    match poll_single_batch_slow(
                        batch,
                        waiter,
                        cx,
                        |chunked| check_ordered_entries_chunks(batch, chunked, entries),
                        || {
                            entries.iter().find_map(|entry| match entry {
                                OrderedSlot::Slot(idx) => Some(*idx),
                                OrderedSlot::Ready(_) => None,
                            })
                        },
                    ) {
                        Poll::Ready(ready) => ready,
                        Poll::Pending => return Poll::Pending,
                    }
                };
                let LoadManyOrderedState::SingleIndexed {
                    batch,
                    entries,
                    mut waiter,
                } = std::mem::replace(&mut this.state, LoadManyOrderedState::Completed)
                else {
                    unreachable!("matched SingleIndexed above");
                };
                if !matches!(ready, SingleBatchReady::Fast) {
                    waiter.settle(&batch, WaiterEvent::Finish);
                }
                settle_ordered_indexed(&batch, entries, ready)
            }
            LoadManyOrderedState::Multi { .. } => {
                // Moved out before polling: siblings run user `Clone`
                // code as they resolve. A `Waker::clone` panic while parking one
                // therefore also completes this future and unregisters the rest,
                // unlike the single-batch states, which park in place.
                let LoadManyOrderedState::Multi { mut entries } =
                    std::mem::replace(&mut this.state, LoadManyOrderedState::Completed)
                else {
                    unreachable!("matched Multi above");
                };
                let mut any_pending = false;
                for entry in &mut entries {
                    if let OrderedEntry::Pending(fut) = entry {
                        match fut.poll_outcome(cx) {
                            Poll::Ready(Outcome::Ok(val)) => {
                                *entry = OrderedEntry::Ready(val);
                            }
                            Poll::Ready(Outcome::Err(err)) => {
                                drop(entries);
                                return Poll::Ready(Err(err));
                            }
                            Poll::Ready(Outcome::Aborted) => {
                                drop(entries);
                                aborted();
                            }
                            Poll::Pending => {
                                any_pending = true;
                            }
                        }
                    }
                }

                if any_pending {
                    this.state = LoadManyOrderedState::Multi { entries };
                    Poll::Pending
                } else {
                    let values = entries
                        .into_iter()
                        .map(|entry| match entry {
                            OrderedEntry::Ready(v) => v,
                            OrderedEntry::Pending(_) => unreachable!("no pending entries remain"),
                        })
                        .collect();
                    Poll::Ready(Ok(values))
                }
            }
            LoadManyOrderedState::Completed => polled_ordered_after_completion(),
        }
    }
}
