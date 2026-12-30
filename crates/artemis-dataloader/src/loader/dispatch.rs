//! Single-batch and chunked dispatch execution, extraction, and wave polling.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use crate::hash::FastHashMap;
use crate::join::{WaveActive, WavePass};
use crate::lifecycle::{
    BatchEffect, BatchEvent, BatchPhase, ChunkDispatchEffect, ChunkDispatchEvent,
    ChunkDispatchPhase, batch_transition, chunk_dispatch_transition,
};
use crate::observer::{ActiveObserver, BatchCounts};
use crate::slot::Batch;

use super::state::{CacheEntry, LoaderInner, next_slot_idx};
use super::{BatchLoader, BatchOutput, DispatchFuture};

pub(super) type LoaderOutput<L> =
    BatchOutput<<L as BatchLoader>::Key, <L as BatchLoader>::Value, <L as BatchLoader>::Error>;
pub(super) type LoaderResult<L> = Result<LoaderOutput<L>, <L as BatchLoader>::Error>;

/// Shared context for resolving a drained batch (single-chunk or chunked).
pub(super) struct BatchDispatchCtx<'a, L: BatchLoader> {
    pub(super) inner: &'a LoaderInner<L>,
    pub(super) keys: &'a [L::Key],
    pub(super) batch_id: u32,
    pub(super) batch_epoch: u64,
    pub(super) batch: &'a Arc<Batch<L::Value, L::Error>>,
    pub(super) pending_index: Option<&'a FastHashMap<L::Key, u32>>,
    pub(super) may_have_dups: bool,
}

/// Additional chunking parameters for multi-chunk dispatch (`keys.len() > chunk_size`).
struct ChunkDispatchCtx<'a, L: BatchLoader> {
    batch_ctx: &'a BatchDispatchCtx<'a, L>,
    chunk_size: usize,
    num_chunks: usize,
}

impl<'a, L: BatchLoader> ChunkDispatchCtx<'a, L> {
    #[inline]
    fn chunk_range(&self, chunk_idx: usize) -> (usize, usize) {
        let start = chunk_idx * self.chunk_size;
        let end = (start + self.chunk_size).min(self.batch_ctx.keys.len());
        (start, end)
    }

    #[inline]
    fn chunk_keys(&self, chunk_idx: usize) -> &'a [L::Key] {
        let (start, end) = self.chunk_range(chunk_idx);
        &self.batch_ctx.keys[start..end]
    }
}

/// Target slot range for [`resolve_batch`], unifying whole-batch and per-chunk
/// publishing.
#[derive(Clone, Copy)]
pub(super) enum PublishTarget {
    Whole,
    Chunk {
        chunk_idx: usize,
        start: usize,
        end: usize,
    },
}

impl PublishTarget {
    #[inline]
    fn slice<K>(self, all_keys: &[K]) -> (&[K], usize) {
        match self {
            Self::Whole => (all_keys, 0),
            Self::Chunk { start, end, .. } => (&all_keys[start..end], start),
        }
    }

    #[inline]
    fn publish_ok<V, E>(self, batch: &Batch<V, E>, values: Vec<Option<V>>) {
        match self {
            Self::Whole => batch.resolve_all_ok(values),
            Self::Chunk { chunk_idx, .. } => batch.resolve_chunk_ok(chunk_idx, values),
        }
    }

    #[inline]
    fn publish_partial<V, E>(self, batch: &Batch<V, E>, results: Vec<Result<Option<V>, E>>) {
        match self {
            Self::Whole => batch.resolve_all_partial(results),
            Self::Chunk { chunk_idx, .. } => batch.resolve_chunk_partial(chunk_idx, results),
        }
    }

    #[inline]
    fn publish_err<V, E>(self, batch: &Batch<V, E>, err: E) {
        match self {
            Self::Whole => batch.resolve_all_err(err),
            Self::Chunk { chunk_idx, .. } => batch.resolve_chunk_err(chunk_idx, err),
        }
    }
}

fn extract_values<K, V>(keys: &[K], map: &mut HashMap<K, V>, may_have_dups: bool) -> Vec<Option<V>>
where
    K: Eq + Hash,
    V: Clone,
{
    let mut resolved_values = Vec::with_capacity(keys.len());
    if may_have_dups {
        for key in keys {
            resolved_values.push(map.get(key).cloned());
        }
    } else {
        for key in keys {
            resolved_values.push(map.remove(key));
        }
    }
    resolved_values
}

#[inline]
fn alloc_none_vec<V>(len: usize) -> Vec<Option<V>> {
    let mut resolved = Vec::with_capacity(len);
    resolved.resize_with(len, || None);
    resolved
}

/// Scatter `map` entries into `resolved` by looking up each key's slot in
/// `cache`, returning the drained iterator so the caller can drop `map`'s table
/// allocation outside `LoaderInner::state`'s lock.
///
/// Kept as a dedicated helper so `cache: &FastHashMap` and `resolved: &mut [_]`
/// carry distinct `noalias` parameters rather than sharing `UnsafeCell` provenance
/// from `MutexGuard`, allowing LLVM to hoist `cache`'s table pointer, mask, and
/// hasher state out of the inner loop.
#[inline(never)]
fn scatter_cache_entries<K, V>(
    cache: &FastHashMap<K, CacheEntry>,
    batch_id: u32,
    start_idx: usize,
    map: HashMap<K, V>,
    resolved: &mut [Option<V>],
) -> std::collections::hash_map::IntoIter<K, V>
where
    K: Eq + Hash,
{
    let mut iter = map.into_iter();
    if start_idx == 0 {
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
                && let Some(dst) = resolved.get_mut(entry.slot_idx as usize)
                && dst.is_none()
            {
                *dst = Some(value);
            }
        }
    } else {
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
                && let Some(rel) = (entry.slot_idx as usize).checked_sub(start_idx)
                && let Some(dst) = resolved.get_mut(rel)
                && dst.is_none()
            {
                *dst = Some(value);
            }
        }
    }
    iter
}

/// Explicit outcome of attempting a cache-guided scatter under `LoaderInner::state`.
enum CacheScatter<K, V> {
    Scattered(std::collections::hash_map::IntoIter<K, V>),
    EpochMismatch(HashMap<K, V>),
}

fn extract_batch_values<L>(
    ctx: &BatchDispatchCtx<'_, L>,
    keys: &[L::Key],
    start_idx: usize,
    mut map: HashMap<L::Key, L::Value>,
) -> Vec<Option<L::Value>>
where
    L: BatchLoader,
{
    if map.is_empty() {
        return alloc_none_vec(keys.len());
    }

    if keys.len() == 1 {
        if map.len() == 1 {
            let (k, v) = map.into_iter().next().expect("map.len() == 1");
            return vec![(k == keys[0]).then_some(v)];
        }
        return vec![map.remove(&keys[0])];
    }

    if !ctx.may_have_dups {
        if keys.len() <= 8 {
            let mut resolved = alloc_none_vec(keys.len());
            for (key, value) in map {
                if let Some(pos) = keys.iter().position(|k| *k == key) {
                    let dst = &mut resolved[pos];
                    if dst.is_none() {
                        *dst = Some(value);
                    }
                }
            }
            return resolved;
        }
        if ctx.inner.config.caching {
            let mut resolved = alloc_none_vec(keys.len());
            let scatter = {
                let state = ctx.inner.lock_state();
                if state.cache_mutation_epoch == ctx.batch_epoch
                    && let Some(cache) = state.index.cache()
                {
                    CacheScatter::Scattered(scatter_cache_entries(
                        cache,
                        ctx.batch_id,
                        start_idx,
                        map,
                        &mut resolved,
                    ))
                } else {
                    CacheScatter::EpochMismatch(map)
                }
            };
            match scatter {
                CacheScatter::Scattered(consumed_iter) => {
                    drop(consumed_iter);
                    return resolved;
                }
                CacheScatter::EpochMismatch(mut map) => {
                    for (dst, key) in resolved.iter_mut().zip(keys) {
                        *dst = map.remove(key);
                    }
                    return resolved;
                }
            }
        } else if let Some(pending_index) = ctx.pending_index {
            let mut resolved = alloc_none_vec(keys.len());
            if start_idx == 0 {
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key)
                        && let Some(dst) = resolved.get_mut(slot_idx as usize)
                        && dst.is_none()
                    {
                        *dst = Some(value);
                    }
                }
            } else {
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key)
                        && let Some(rel) = (slot_idx as usize).checked_sub(start_idx)
                        && let Some(dst) = resolved.get_mut(rel)
                        && dst.is_none()
                    {
                        *dst = Some(value);
                    }
                }
            }
            return resolved;
        }
    }

    extract_values(keys, &mut map, ctx.may_have_dups)
}

#[inline]
fn normalize_positional_values<V>(
    mut values: Vec<Option<V>>,
    expected_len: usize,
) -> Vec<Option<V>> {
    match values.len().cmp(&expected_len) {
        std::cmp::Ordering::Equal => values,
        std::cmp::Ordering::Less => {
            values.resize_with(expected_len, || None);
            values
        }
        std::cmp::Ordering::Greater => {
            values.truncate(expected_len);
            values
        }
    }
}

enum ExtractedTry<V, E> {
    AllOk(Vec<Option<V>>),
    Partial(Vec<Result<Option<V>, E>>),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn output_has_per_key_error<K, V, E>(output: &BatchOutput<K, V, E>, chunk_len: usize) -> bool {
    match output {
        BatchOutput::Map(_) | BatchOutput::Positional(_) => false,
        BatchOutput::TryMap(map) => map.values().any(Result::is_err),
        BatchOutput::TryPositional(values) => values
            .iter()
            .take(chunk_len)
            .any(|opt| matches!(opt, Some(Err(_)))),
    }
}

fn extract_try_batch_values<K, V, E>(
    keys: &[K],
    mut map: HashMap<K, Result<V, E>>,
    may_have_dups: bool,
) -> ExtractedTry<V, E>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    if map.is_empty() {
        return ExtractedTry::AllOk(alloc_none_vec(keys.len()));
    }

    if !map.values().any(Result::is_err) {
        if !may_have_dups && keys.len() <= 8 {
            let mut resolved = alloc_none_vec(keys.len());
            for (key, res) in map {
                if let Ok(value) = res
                    && let Some(pos) = keys.iter().position(|k| *k == key)
                {
                    let dst = &mut resolved[pos];
                    if dst.is_none() {
                        *dst = Some(value);
                    }
                }
            }
            return ExtractedTry::AllOk(resolved);
        }
        let mut resolved = Vec::with_capacity(keys.len());
        if may_have_dups {
            for key in keys {
                resolved.push(map.get(key).and_then(|res| res.as_ref().ok().cloned()));
            }
        } else {
            for key in keys {
                resolved.push(map.remove(key).and_then(Result::ok));
            }
        }
        return ExtractedTry::AllOk(resolved);
    }

    let mut results = Vec::with_capacity(keys.len());
    let mut any_slot_err = false;
    if may_have_dups {
        for key in keys {
            let slot = match map.get(key) {
                None => Ok(None),
                Some(Ok(v)) => Ok(Some(v.clone())),
                Some(Err(e)) => {
                    any_slot_err = true;
                    Err(e.clone())
                }
            };
            results.push(slot);
        }
    } else {
        for key in keys {
            let slot = match map.remove(key) {
                None => Ok(None),
                Some(Ok(v)) => Ok(Some(v)),
                Some(Err(e)) => {
                    any_slot_err = true;
                    Err(e)
                }
            };
            results.push(slot);
        }
    }

    if any_slot_err {
        ExtractedTry::Partial(results)
    } else {
        let resolved = results
            .into_iter()
            .map(|res| match res {
                Ok(val) => val,
                Err(_) => unreachable!("any_slot_err was false"),
            })
            .collect();
        ExtractedTry::AllOk(resolved)
    }
}

fn extract_try_positional_values<V, E>(
    mut values: Vec<Option<Result<V, E>>>,
    expected_len: usize,
) -> ExtractedTry<V, E> {
    if values.len() > expected_len {
        values.truncate(expected_len);
    }
    let has_err = values.iter().any(|opt| matches!(opt, Some(Err(_))));
    if !has_err {
        let mut resolved = Vec::with_capacity(expected_len);
        for opt in values {
            match opt {
                None => resolved.push(None),
                Some(Ok(v)) => resolved.push(Some(v)),
                Some(Err(_)) => unreachable!("has_err was false"),
            }
        }
        if resolved.len() < expected_len {
            resolved.resize_with(expected_len, || None);
        }
        return ExtractedTry::AllOk(resolved);
    }

    let mut results = Vec::with_capacity(expected_len);
    for opt in values {
        match opt {
            None => results.push(Ok(None)),
            Some(Ok(v)) => results.push(Ok(Some(v))),
            Some(Err(e)) => results.push(Err(e)),
        }
    }
    if results.len() < expected_len {
        results.resize_with(expected_len, || Ok(None));
    }
    ExtractedTry::Partial(results)
}

#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn resolve_batch<L>(
    ctx: &BatchDispatchCtx<'_, L>,
    target: PublishTarget,
    result: LoaderResult<L>,
    observe: bool,
) -> BatchCounts
where
    L: BatchLoader,
{
    let (keys, start) = target.slice(ctx.keys);
    let publish_try = |extracted: ExtractedTry<L::Value, L::Error>| match extracted {
        ExtractedTry::AllOk(resolved_values) => {
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            target.publish_ok(ctx.batch, resolved_values);
            counts
        }
        ExtractedTry::Partial(results) => {
            if ctx.inner.config.caching && !ctx.inner.config.cache_errors {
                remove_cache_entries(ctx.inner, keys, ctx.batch_id, start, |i| {
                    results[i].is_err()
                });
            }
            let counts = if observe {
                BatchCounts::from_partial(&results)
            } else {
                BatchCounts::default()
            };
            target.publish_partial(ctx.batch, results);
            counts
        }
    };

    match result {
        Ok(BatchOutput::Map(map)) => {
            let resolved_values = extract_batch_values(ctx, keys, start, map);
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            target.publish_ok(ctx.batch, resolved_values);
            counts
        }
        Ok(BatchOutput::Positional(values)) => {
            let resolved_values = normalize_positional_values(values, keys.len());
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            target.publish_ok(ctx.batch, resolved_values);
            counts
        }
        Ok(BatchOutput::TryMap(map)) => {
            publish_try(extract_try_batch_values(keys, map, ctx.may_have_dups))
        }
        Ok(BatchOutput::TryPositional(values)) => {
            publish_try(extract_try_positional_values(values, keys.len()))
        }
        Err(err) => {
            if ctx.inner.config.caching && !ctx.inner.config.cache_errors {
                remove_cache_entries(ctx.inner, keys, ctx.batch_id, start, |_| true);
            }
            let counts = if observe {
                BatchCounts::batch_failed(keys.len())
            } else {
                BatchCounts::default()
            };
            target.publish_err(ctx.batch, err);
            counts
        }
    }
}

pub(super) fn remove_cache_entries<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    start_idx: usize,
    mut should_remove: impl FnMut(usize) -> bool,
) where
    L: BatchLoader,
{
    let mut state = inner.lock_state();
    let Some(cache) = state.index.cache_mut() else {
        return;
    };
    for (offset, key) in keys.iter().enumerate() {
        if !should_remove(offset) {
            continue;
        }
        let slot_idx = next_slot_idx(start_idx + offset);
        let is_same_pending = matches!(
            cache.get(key),
            Some(&entry) if entry.batch_id == batch_id && entry.slot_idx == slot_idx
        );
        if is_same_pending {
            cache.remove(key);
        }
    }
}

const CHUNK_GROUP_SIZE: usize = 4;

/// Observer state of one chunk group: when each of its chunks started. Absent
/// for unobserved dispatches, which perform no clock reads or counting.
#[derive(Clone, Copy)]
struct GroupObserver<'a> {
    active: ActiveObserver<'a>,
    started: &'a [Instant],
}

/// Explicit storage state for an in-flight chunked dispatch, matching
/// [`ChunkDispatchPhase`] (`Unified` vs `Chunked`).
///
/// Ownership of the `Unified` prefix buffer moves into each `run_chunk_group`
/// call while in `Unified` mode and is returned intact on `GroupOutcome::AllOk`.
/// On the first `Err` or `Pending` chunk, [`transition_to_chunked`] atomically
/// initializes `Batch::chunked` once and flushes `unified` (`0..group_start_chunk`)
/// plus the current group's `outputs[..offset]` before publishing any chunk of the
/// current group.
///
/// An observed dispatch starts in `Chunked`: buffering would report chunks to
/// `on_batch_end` while no waiter can read them, and a later panic would abort
/// them after they were reported as loaded.
enum ChunkDispatchStorage<V> {
    Unified { unified: Option<Vec<Option<V>>> },
    Chunked,
}

impl<V> ChunkDispatchStorage<V> {
    /// Storage a chunked dispatch of `batch` starts with.
    #[inline]
    fn begin<E>(batch: &Batch<V, E>, num_chunks: usize, observed: bool) -> Self {
        if observed {
            batch.init_chunks(num_chunks);
            Self::Chunked
        } else {
            Self::Unified { unified: None }
        }
    }

    #[inline]
    const fn phase(&self) -> ChunkDispatchPhase {
        match self {
            Self::Unified { .. } => ChunkDispatchPhase::Unified,
            Self::Chunked => ChunkDispatchPhase::Chunked,
        }
    }
}

enum GroupOutcome<V> {
    /// Every chunk in the group returned `Poll::Ready(Ok(_))` with no per-key
    /// errors on its first poll while the batch was still in
    /// [`ChunkDispatchPhase::Unified`]; its values have been scattered into the
    /// flat prefix buffer.
    AllOk(Vec<Option<V>>),
    /// Every chunk in the group was published directly to per-chunk storage
    /// ([`ChunkDispatchPhase::Chunked`]).
    ChunkedDone,
}

#[cold]
#[inline(never)]
fn transition_to_chunked<L>(
    ctx: &ChunkDispatchCtx<'_, L>,
    storage: &mut ChunkDispatchStorage<L::Value>,
    group_start_chunk: usize,
    outputs: &mut [Option<LoaderOutput<L>>],
) where
    L: BatchLoader,
{
    let prev = std::mem::replace(storage, ChunkDispatchStorage::Chunked);
    debug_assert_eq!(ctx.batch_ctx.batch.chunk_size(), Some(ctx.chunk_size));
    ctx.batch_ctx.batch.init_chunks(ctx.num_chunks);
    if let ChunkDispatchStorage::Unified {
        unified: Some(resolved),
    } = prev
    {
        flush_unified_prefix(
            ctx.batch_ctx.batch,
            resolved,
            ctx.chunk_size,
            group_start_chunk,
        );
    }
    flush_group_outputs(ctx, group_start_chunk, outputs);
}

#[deny(clippy::wildcard_enum_match_arm)]
fn poll_group_slots<L, F>(
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    storage: &mut ChunkDispatchStorage<L::Value>,
    slots: &mut [Option<Pin<&mut F>>],
    observer: Option<GroupObserver<'_>>,
    cx: &mut Context<'_>,
) -> Poll<GroupOutcome<L::Value>>
where
    L: BatchLoader,
    F: Future<Output = LoaderResult<L>>,
{
    let count = slots.len();
    let mut outputs: [Option<LoaderOutput<L>>; CHUNK_GROUP_SIZE] =
        [const { None }; CHUNK_GROUP_SIZE];
    let mut remaining = 0usize;

    for (offset, slot) in slots.iter_mut().enumerate() {
        let Some(fut) = slot.as_mut() else {
            continue;
        };
        let chunk_idx = group_start_chunk + offset;
        let (start, end) = ctx.chunk_range(chunk_idx);
        match fut.as_mut().poll(cx) {
            Poll::Ready(result) => {
                *slot = None;
                let timed = observer.map(|obs| (obs.active, obs.started[offset].elapsed()));
                let event = match &result {
                    Ok(out) if !output_has_per_key_error(out, end - start) => {
                        ChunkDispatchEvent::ChunkOk
                    }
                    Ok(_) | Err(_) => ChunkDispatchEvent::ChunkErr,
                };
                match chunk_dispatch_transition(storage.phase(), event).1 {
                    ChunkDispatchEffect::BufferUnified => {
                        outputs[offset] = result.ok();
                    }
                    effect @ (ChunkDispatchEffect::InitFlushAndPublishChunk
                    | ChunkDispatchEffect::PublishChunk) => {
                        if effect == ChunkDispatchEffect::InitFlushAndPublishChunk {
                            transition_to_chunked(
                                ctx,
                                storage,
                                group_start_chunk,
                                &mut outputs[..offset],
                            );
                        }
                        let target = PublishTarget::Chunk {
                            chunk_idx,
                            start,
                            end,
                        };
                        let counts = resolve_batch(ctx.batch_ctx, target, result, timed.is_some());
                        if let Some((active, elapsed)) = timed {
                            active.batch_end(
                                chunk_idx,
                                ctx.num_chunks,
                                end - start,
                                elapsed,
                                counts,
                            );
                        }
                    }
                    ChunkDispatchEffect::InitAndFlush
                    | ChunkDispatchEffect::PublishAllUnified
                    | ChunkDispatchEffect::Nothing => {
                        unreachable!("ChunkOk/ChunkErr only buffers, transitions, or publishes")
                    }
                }
            }
            Poll::Pending => {
                match chunk_dispatch_transition(storage.phase(), ChunkDispatchEvent::ChunkPending).1
                {
                    ChunkDispatchEffect::InitAndFlush => {
                        transition_to_chunked(
                            ctx,
                            storage,
                            group_start_chunk,
                            &mut outputs[..offset],
                        );
                    }
                    ChunkDispatchEffect::Nothing => {}
                    ChunkDispatchEffect::BufferUnified
                    | ChunkDispatchEffect::PublishChunk
                    | ChunkDispatchEffect::InitFlushAndPublishChunk
                    | ChunkDispatchEffect::PublishAllUnified => {
                        unreachable!("ChunkPending only transitions or does nothing")
                    }
                }
                remaining += 1;
            }
        }
    }

    if remaining > 0 {
        return Poll::Pending;
    }
    match storage {
        ChunkDispatchStorage::Unified { unified } => {
            let mut resolved = unified
                .take()
                .unwrap_or_else(|| alloc_none_vec(ctx.batch_ctx.keys.len()));
            scatter_chunk_group_into(ctx, group_start_chunk, &mut outputs[..count], &mut resolved);
            Poll::Ready(GroupOutcome::AllOk(resolved))
        }
        ChunkDispatchStorage::Chunked => Poll::Ready(GroupOutcome::ChunkedDone),
    }
}

#[cold]
#[inline(never)]
fn flush_group_outputs<L>(
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    outputs: &mut [Option<LoaderOutput<L>>],
) where
    L: BatchLoader,
{
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        if let Some(output) = output_slot.take() {
            let chunk_idx = group_start_chunk + offset;
            let (start, end) = ctx.chunk_range(chunk_idx);
            // Unobserved: observed dispatches never buffer outputs.
            let _ = resolve_batch(
                ctx.batch_ctx,
                PublishTarget::Chunk {
                    chunk_idx,
                    start,
                    end,
                },
                Ok(output),
                false,
            );
        }
    }
}

async fn run_chunk_group<L>(
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    count: usize,
    mut storage: ChunkDispatchStorage<L::Value>,
    observer: Option<ActiveObserver<'_>>,
) -> GroupOutcome<L::Value>
where
    L: BatchLoader,
{
    macro_rules! run_n {
        ($($var:ident : $idx:expr),+ $(,)?) => {{
            let started = observer.map(|active| {
                (active, [$({
                    let chunk_idx = group_start_chunk + $idx;
                    active.batch_start(chunk_idx, ctx.num_chunks, ctx.chunk_keys(chunk_idx).len());
                    Instant::now()
                },)+])
            });
            $(let $var = std::pin::pin!(
                ctx.batch_ctx.inner.batch_loader.load_batch_output(ctx.chunk_keys(group_start_chunk + $idx))
            );)+
            let mut slots = [$(Some($var),)+];
            std::future::poll_fn(|cx| {
                poll_group_slots(
                    ctx,
                    group_start_chunk,
                    &mut storage,
                    &mut slots,
                    started
                        .as_ref()
                        .map(|(active, started)| GroupObserver { active: *active, started }),
                    cx,
                )
            })
            .await
        }};
    }

    match count {
        1 => run_n!(f0: 0),
        2 => run_n!(f0: 0, f1: 1),
        3 => run_n!(f0: 0, f1: 1, f2: 2),
        4 => run_n!(f0: 0, f1: 1, f2: 2, f3: 3),
        _ => unreachable!("chunk group count must be in 1..=CHUNK_GROUP_SIZE"),
    }
}

/// Explicit poll driver state for multi-group chunked dispatch
/// (`num_chunks > CHUNK_GROUP_SIZE`).
///
/// Moves out to [`Done`](Self::Done) via [`std::mem::replace`] BEFORE polling
/// any group future so a caught panic immediately drops all remaining group
/// futures during unwind and leaves the driver terminal, and traps on any
/// re-poll after completion.
///
/// Model-checked in `spec/ChunkedDispatch.tla`.
enum MultiGroupState<F> {
    Init,
    Polling(Vec<Pin<Box<F>>>),
    Done,
}

impl<F, T> MultiGroupState<F>
where
    F: Future<Output = T>,
{
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_with<I>(&mut self, cx: &mut Context<'_>, init: I) -> Poll<()>
    where
        I: FnOnce(&mut Context<'_>) -> Vec<Pin<Box<F>>>,
    {
        match std::mem::replace(self, Self::Done) {
            Self::Init => {
                let pending_groups = init(cx);
                if pending_groups.is_empty() {
                    Poll::Ready(())
                } else {
                    *self = Self::Polling(pending_groups);
                    Poll::Pending
                }
            }
            Self::Polling(mut pending_groups) => {
                let mut i = 0;
                while i < pending_groups.len() {
                    if pending_groups[i].as_mut().poll(cx).is_ready() {
                        drop(pending_groups.swap_remove(i));
                    } else {
                        i += 1;
                    }
                }
                if pending_groups.is_empty() {
                    let (_, effect) = chunk_dispatch_transition(
                        ChunkDispatchPhase::Chunked,
                        ChunkDispatchEvent::AllGroupsDone,
                    );
                    debug_assert_eq!(effect, ChunkDispatchEffect::Nothing);
                    Poll::Ready(())
                } else {
                    *self = Self::Polling(pending_groups);
                    Poll::Pending
                }
            }
            Self::Done => panic!("MultiGroupState polled after completion"),
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
pub(super) async fn dispatch_chunked<L>(
    batch_ctx: &BatchDispatchCtx<'_, L>,
    chunk_size: usize,
    observer: Option<ActiveObserver<'_>>,
) where
    L: BatchLoader,
{
    let num_chunks = batch_ctx.keys.len().div_ceil(chunk_size);
    let ctx = ChunkDispatchCtx {
        batch_ctx,
        chunk_size,
        num_chunks,
    };

    // Fast path for 2..=CHUNK_GROUP_SIZE chunks: pin all chunk futures directly
    // inside this single `dispatch_chunked` frame with zero per-chunk Box allocs.
    if num_chunks <= CHUNK_GROUP_SIZE {
        if let GroupOutcome::AllOk(resolved) = run_chunk_group(
            &ctx,
            0,
            num_chunks,
            ChunkDispatchStorage::begin(batch_ctx.batch, num_chunks, observer.is_some()),
            observer,
        )
        .await
        {
            let (_, effect) = chunk_dispatch_transition(
                ChunkDispatchPhase::Unified,
                ChunkDispatchEvent::AllGroupsDone,
            );
            debug_assert_eq!(effect, ChunkDispatchEffect::PublishAllUnified);
            batch_ctx.batch.resolve_all_ok(resolved);
        }
        return;
    }

    let num_groups = num_chunks.div_ceil(CHUNK_GROUP_SIZE);
    let mut state = MultiGroupState::Init;

    std::future::poll_fn(|cx| {
        state.poll_with(cx, |cx| {
            let mut storage =
                ChunkDispatchStorage::begin(batch_ctx.batch, num_chunks, observer.is_some());
            let mut pending_groups = Vec::new();

            for group_idx in 0..num_groups {
                let group_start_chunk = group_idx * CHUNK_GROUP_SIZE;
                let count = CHUNK_GROUP_SIZE.min(num_chunks - group_start_chunk);
                let group_storage = std::mem::replace(&mut storage, ChunkDispatchStorage::Chunked);
                let mut grp = Box::pin(run_chunk_group(
                    &ctx,
                    group_start_chunk,
                    count,
                    group_storage,
                    observer,
                ));
                match grp.as_mut().poll(cx) {
                    Poll::Ready(GroupOutcome::AllOk(resolved)) => {
                        drop(grp);
                        storage = ChunkDispatchStorage::Unified {
                            unified: Some(resolved),
                        };
                    }
                    Poll::Ready(GroupOutcome::ChunkedDone) => {
                        drop(grp);
                    }
                    Poll::Pending => {
                        if pending_groups.is_empty() {
                            pending_groups.reserve(num_groups - group_idx);
                        }
                        pending_groups.push(grp);
                    }
                }
            }

            if !pending_groups.is_empty() {
                debug_assert_eq!(storage.phase(), ChunkDispatchPhase::Chunked);
                return pending_groups;
            }

            let (_, effect) =
                chunk_dispatch_transition(storage.phase(), ChunkDispatchEvent::AllGroupsDone);
            match effect {
                ChunkDispatchEffect::PublishAllUnified => {
                    let ChunkDispatchStorage::Unified { unified } = storage else {
                        unreachable!("PublishAllUnified only occurs in Unified phase");
                    };
                    let resolved = unified.unwrap_or_else(|| alloc_none_vec(batch_ctx.keys.len()));
                    batch_ctx.batch.resolve_all_ok(resolved);
                }
                ChunkDispatchEffect::Nothing => {}
                ChunkDispatchEffect::BufferUnified
                | ChunkDispatchEffect::PublishChunk
                | ChunkDispatchEffect::InitFlushAndPublishChunk
                | ChunkDispatchEffect::InitAndFlush => {
                    unreachable!("AllGroupsDone only publishes unified or does nothing")
                }
            }
            pending_groups
        })
    })
    .await;
}

/// Flush already-extracted prefix chunks `0..completed_chunks` from `unified` into
/// per-chunk `OnceLock` slots when a later chunk yields `Poll::Pending` or `Err`.
#[cold]
#[inline(never)]
fn flush_unified_prefix<V, E>(
    batch: &Arc<Batch<V, E>>,
    mut unified: Vec<Option<V>>,
    chunk_size: usize,
    completed_chunks: usize,
) {
    let prefix_len = (completed_chunks * chunk_size).min(unified.len());
    unified.truncate(prefix_len);
    let mut iter = unified.into_iter();
    for chunk_idx in 0..completed_chunks {
        let start = chunk_idx * chunk_size;
        let len = chunk_size.min(prefix_len.saturating_sub(start));
        let chunk_vals: Vec<Option<V>> = iter.by_ref().take(len).collect();
        batch.resolve_chunk_ok(chunk_idx, chunk_vals);
    }
}

#[inline(never)]
fn scatter_cache_chunk_group<L>(
    cache: &FastHashMap<L::Key, CacheEntry>,
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    outputs: &mut [Option<LoaderOutput<L>>],
    resolved: &mut [Option<L::Value>],
    consumed: &mut [Option<std::collections::hash_map::IntoIter<L::Key, L::Value>>;
             CHUNK_GROUP_SIZE],
) where
    L: BatchLoader,
{
    let batch_id = ctx.batch_ctx.batch_id;
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let Some(BatchOutput::Map(map)) = output_slot.take() else {
            continue;
        };
        if map.is_empty() {
            continue;
        }
        let (start_idx, end_idx) = ctx.chunk_range(group_start_chunk + offset);
        let mut iter = map.into_iter();
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
            {
                let idx = entry.slot_idx as usize;
                if idx >= start_idx
                    && idx < end_idx
                    && let Some(dst) = resolved.get_mut(idx)
                    && dst.is_none()
                {
                    *dst = Some(value);
                }
            }
        }
        consumed[offset] = Some(iter);
    }
}

#[cold]
#[inline(never)]
fn scatter_try_ok_map_into<K, V, E>(
    chunk_keys: &[K],
    mut map: HashMap<K, Result<V, E>>,
    may_have_dups: bool,
    dst_slice: &mut [Option<V>],
) where
    K: Eq + Hash,
    V: Clone,
{
    if map.is_empty() {
        return;
    }
    if may_have_dups {
        for (dst, key) in dst_slice.iter_mut().zip(chunk_keys) {
            *dst = map.get(key).and_then(|res| res.as_ref().ok().cloned());
        }
    } else {
        for (dst, key) in dst_slice.iter_mut().zip(chunk_keys) {
            *dst = map.remove(key).and_then(Result::ok);
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn scatter_non_map_group_outputs<L>(
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    outputs: &mut [Option<LoaderOutput<L>>],
    resolved: &mut [Option<L::Value>],
) -> bool
where
    L: BatchLoader,
{
    let mut has_map = false;
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let (start_idx, end_idx) = ctx.chunk_range(group_start_chunk + offset);
        match output_slot {
            Some(BatchOutput::Positional(_)) => {
                let Some(BatchOutput::Positional(values)) = output_slot.take() else {
                    unreachable!("matched Positional above");
                };
                for (dst, val) in resolved[start_idx..end_idx].iter_mut().zip(values) {
                    *dst = val;
                }
            }
            Some(BatchOutput::TryPositional(_)) => {
                let Some(BatchOutput::TryPositional(values)) = output_slot.take() else {
                    unreachable!("matched TryPositional above");
                };
                for (dst, val) in resolved[start_idx..end_idx].iter_mut().zip(values) {
                    *dst = val.and_then(Result::ok);
                }
            }
            Some(BatchOutput::TryMap(_)) => {
                let Some(BatchOutput::TryMap(map)) = output_slot.take() else {
                    unreachable!("matched TryMap above");
                };
                scatter_try_ok_map_into(
                    &ctx.batch_ctx.keys[start_idx..end_idx],
                    map,
                    ctx.batch_ctx.may_have_dups,
                    &mut resolved[start_idx..end_idx],
                );
            }
            Some(BatchOutput::Map(_)) => {
                has_map = true;
            }
            None => {}
        }
    }
    has_map
}

fn scatter_chunk_group_into<L>(
    ctx: &ChunkDispatchCtx<'_, L>,
    group_start_chunk: usize,
    outputs: &mut [Option<LoaderOutput<L>>],
    resolved: &mut [Option<L::Value>],
) where
    L: BatchLoader,
{
    if !scatter_non_map_group_outputs(ctx, group_start_chunk, outputs, resolved) {
        return;
    }

    let bctx = ctx.batch_ctx;
    if !bctx.may_have_dups {
        if bctx.inner.config.caching {
            let mut consumed: [Option<std::collections::hash_map::IntoIter<L::Key, L::Value>>;
                CHUNK_GROUP_SIZE] = [const { None }; CHUNK_GROUP_SIZE];
            let epoch_matches = {
                let state = bctx.inner.lock_state();
                if state.cache_mutation_epoch == bctx.batch_epoch
                    && let Some(cache) = state.index.cache()
                {
                    scatter_cache_chunk_group(
                        cache,
                        ctx,
                        group_start_chunk,
                        outputs,
                        resolved,
                        &mut consumed,
                    );
                    true
                } else {
                    false
                }
            };
            drop(consumed);
            if epoch_matches {
                return;
            }
        } else if let Some(pending_index) = bctx.pending_index {
            for (offset, output_slot) in outputs.iter_mut().enumerate() {
                let Some(BatchOutput::Map(map)) = output_slot.take() else {
                    continue;
                };
                if map.is_empty() {
                    continue;
                }
                let (start_idx, end_idx) = ctx.chunk_range(group_start_chunk + offset);
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key) {
                        let idx = slot_idx as usize;
                        if idx >= start_idx
                            && idx < end_idx
                            && let Some(dst) = resolved.get_mut(idx)
                            && dst.is_none()
                        {
                            *dst = Some(value);
                        }
                    }
                }
            }
            return;
        }
    }

    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let Some(BatchOutput::Map(mut map)) = output_slot.take() else {
            continue;
        };
        if map.is_empty() {
            continue;
        }
        let (start_idx, end_idx) = ctx.chunk_range(group_start_chunk + offset);
        for (dst, key) in resolved[start_idx..end_idx]
            .iter_mut()
            .zip(&bctx.keys[start_idx..end_idx])
        {
            *dst = if bctx.may_have_dups {
                map.get(key).cloned()
            } else {
                map.remove(key)
            };
        }
    }
}

/// Ensures that if `dispatch()` is cancelled (dropped mid-flight) or its
/// [`BatchLoader::load_batch`] panics, any unresolved slots are aborted and stale
/// `Pending` cache entries are cleaned up rather than hanging waiters forever.
pub(super) struct DispatchGuard<'a, L>
where
    L: BatchLoader,
{
    pub(super) inner: &'a LoaderInner<L>,
    pub(super) keys: &'a [L::Key],
    pub(super) batch_id: u32,
    pub(super) batch: &'a Arc<Batch<L::Value, L::Error>>,
    /// `InFlight` until `dispatch()` returns; see [`batch_transition`].
    pub(super) phase: BatchPhase,
}

impl<L> Drop for DispatchGuard<'_, L>
where
    L: BatchLoader,
{
    fn drop(&mut self) {
        let (_, effect) = batch_transition(self.phase, BatchEvent::Cancel);
        if effect == BatchEffect::Nothing {
            return;
        }
        if self.inner.config.caching {
            remove_cache_entries(self.inner, self.keys, self.batch_id, 0, |_| true);
        }
        self.batch.abort_unresolved();
    }
}

/// Active wave storage for [`DataLoader::dispatch`](super::DataLoader::dispatch).
///
/// Mirrors `ChainedStorage` in `artemis-core`: keeps the common unchained path
/// on the stack-pinned `primary` future with zero `Vec` allocation, spills to
/// `Chained` only when a re-entrant wave is spawned (`!nested.is_empty()`), and
/// enters `Done` atomically on completion or unwind.
pub(super) enum LoaderWaves<'a, F: Future<Output = usize>> {
    Primary {
        primary: Pin<&'a mut F>,
        total: usize,
    },
    Chained {
        primary: Option<Pin<&'a mut F>>,
        nested: Vec<DispatchFuture<'a>>,
        total: usize,
    },
    Done,
}

impl<'a, F: Future<Output = usize>> LoaderWaves<'a, F> {
    pub(super) fn push_nested(&mut self, fut: DispatchFuture<'a>) {
        match std::mem::replace(self, Self::Done) {
            Self::Primary { primary, total } => {
                *self = Self::Chained {
                    primary: Some(primary),
                    nested: vec![fut],
                    total,
                };
            }
            Self::Chained {
                primary,
                mut nested,
                total,
            } => {
                nested.push(fut);
                *self = Self::Chained {
                    primary,
                    nested,
                    total,
                };
            }
            Self::Done => unreachable!("push_nested only valid while active"),
        }
    }
}

impl<F: Future<Output = usize>> WaveActive for LoaderWaves<'_, F> {
    fn poll_pass(&mut self, cx: &mut Context<'_>) -> WavePass {
        match self {
            Self::Primary { primary, total } => match primary.as_mut().poll(cx) {
                Poll::Ready(n) => {
                    let sum = total.saturating_add(n);
                    *self = Self::Done;
                    WavePass::AllDone(sum)
                }
                Poll::Pending => WavePass::PendingQuiet,
            },
            Self::Chained {
                primary,
                nested,
                total,
            } => {
                let mut any_pending = false;
                let mut any_progressed = false;
                let mut saw_empty_wave = false;

                if let Some(fut) = primary.as_mut() {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            *primary = None;
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => any_pending = true,
                    }
                }

                let mut i = 0;
                while i < nested.len() {
                    match nested[i].as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            drop(nested.swap_remove(i));
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => {
                            any_pending = true;
                            i += 1;
                        }
                    }
                }

                if !any_pending {
                    let sum = *total;
                    *self = Self::Done;
                    return WavePass::AllDone(sum);
                }

                if nested.is_empty() {
                    let Some(prim) = primary.take() else {
                        unreachable!("any_pending implies primary is Some when nested is empty");
                    };
                    let sum = *total;
                    *self = Self::Primary {
                        primary: prim,
                        total: sum,
                    };
                }

                if any_progressed {
                    WavePass::Progressed
                } else if saw_empty_wave {
                    WavePass::PendingAfterEmptyWave
                } else {
                    WavePass::PendingQuiet
                }
            }
            Self::Done => unreachable!("poll_pass only valid while active"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use super::*;

    fn panic_message(f: impl FnOnce()) -> String {
        let panic = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a panic");
        panic
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    }

    struct TestGroupFut {
        polls_left: usize,
        panic_on_poll: bool,
        _token: Arc<()>,
    }

    impl Future for TestGroupFut {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
            assert!(!self.panic_on_poll, "boom in TestGroupFut");
            if self.polls_left == 0 {
                Poll::Ready(())
            } else {
                self.polls_left -= 1;
                Poll::Pending
            }
        }
    }

    fn expect_mg_polled_after_completion(state: &mut MultiGroupState<TestGroupFut>) {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let msg = panic_message(|| {
            let _ = state.poll_with(&mut cx, |_| unreachable!("init must not run in Done"));
        });
        assert!(
            msg.contains("MultiGroupState polled after completion"),
            "unexpected panic message: {msg}"
        );
    }

    #[test]
    fn multi_group_state_init_all_ready_completes_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());

        assert_eq!(state.poll_with(&mut cx, |_| Vec::new()), Poll::Ready(()));
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_init_panic_leaves_done_drops_groups_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let token = Arc::new(());

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.poll_with(&mut cx, |_| {
                let _held = std::pin::pin!(TestGroupFut {
                    polls_left: 1,
                    panic_on_poll: false,
                    _token: Arc::clone(&token),
                });
                panic!("boom during MultiGroupState::Init");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(
            Arc::strong_count(&token),
            1,
            "pending group created during Init must be dropped on unwind"
        );
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_polling_progress_completes_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let t0 = Arc::new(());
        let t1 = Arc::new(());

        assert_eq!(
            state.poll_with(&mut cx, |_| vec![
                Box::pin(TestGroupFut {
                    polls_left: 0,
                    panic_on_poll: false,
                    _token: Arc::clone(&t0),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 1,
                    panic_on_poll: false,
                    _token: Arc::clone(&t1),
                }),
            ]),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t0), 2);
        assert_eq!(Arc::strong_count(&t1), 2);

        // Poll 2: group 0 finishes and drops immediately; group 1 stays pending.
        assert_eq!(
            state.poll_with(&mut cx, |_| unreachable!("init must not re-run")),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t0), 1);
        assert_eq!(Arc::strong_count(&t1), 2);

        // Poll 3: group 1 finishes -> Ready(()) and transitions to Done.
        assert_eq!(
            state.poll_with(&mut cx, |_| unreachable!("init must not re-run")),
            Poll::Ready(())
        );
        assert_eq!(Arc::strong_count(&t1), 1);
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_polling_panic_moves_out_drops_remaining_siblings_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let t_panicker = Arc::new(());
        let t_sibling_before = Arc::new(());
        let t_sibling_after = Arc::new(());

        assert_eq!(
            state.poll_with(&mut cx, |_| vec![
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: false,
                    _token: Arc::clone(&t_sibling_before),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: true,
                    _token: Arc::clone(&t_panicker),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: false,
                    _token: Arc::clone(&t_sibling_after),
                }),
            ]),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t_sibling_before), 2);
        assert_eq!(Arc::strong_count(&t_panicker), 2);
        assert_eq!(Arc::strong_count(&t_sibling_after), 2);

        // Caught panic while polling group 1 must immediately drop ALL group futures
        // (before and after the panicker) without dropping `state`, and leave `state` in `Done`.
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.poll_with(&mut cx, |_| unreachable!("init must not re-run"));
        }));
        assert!(panicked.is_err());
        assert_eq!(
            Arc::strong_count(&t_sibling_before),
            1,
            "sibling before panicker must be dropped immediately during unwind"
        );
        assert_eq!(
            Arc::strong_count(&t_panicker),
            1,
            "panicking group must be dropped immediately during unwind"
        );
        assert_eq!(
            Arc::strong_count(&t_sibling_after),
            1,
            "sibling after panicker must be dropped immediately during unwind"
        );
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }
}
