//! Entity resolver adapters that feed `artemis-federation`'s per-type
//! [`EntityResolver`] batches, including a dataloader-backed resolver.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::{BoxFuture, FieldError, ObjectField, ResolvedValue, Value};
use artemis_dataloader::BatchLoader;
use artemis_federation::{EntityBatchResult, EntityContext, EntityResolver, Representation};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, Stream};

use crate::context::{EntityCtx, Shared};
use crate::error::{Error, ErrorOrigin, ErrorPolicy, codes};
use crate::handler::{
    AsyncEntityBatchCtxFn, AsyncEntityCtxFn, AsyncTypedEntityBatchCtxFn, AsyncTypedEntityCtxFn,
};
use crate::join::{JoinAction, JoinEvent, JoinPhase, join_transition};
use crate::local::IntoResolvedValue;
use crate::representation::FromRepresentation;
use crate::value::FromValue;

#[cold]
#[inline(never)]
fn entity_timeout_error() -> FieldError {
    FieldError::new(artemis_core::timeout::REQUEST_TIMEOUT_MESSAGE)
        .with_extension("code", Value::from(artemis_core::codes::REQUEST_TIMEOUT))
}

/// One representation at a time, synchronously.
pub(crate) struct EntityFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, T> EntityFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<T, Error> + Send + Sync,
    T: IntoResolvedValue,
{
    fn resolve_batch_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> EntityBatchResult {
        let ctx = EntityCtx::new(ctx, &self.shared);
        let cancellation = ctx.cancellation();
        let mut out = Vec::with_capacity(representations.len());
        for r in representations {
            if cancellation.is_some_and(artemis_core::Cancellation::is_cancelled) {
                return Err(entity_timeout_error());
            }
            out.push(match (self.f)(ctx, r) {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(self.shared.policy.map(e)),
            });
        }
        Ok(out)
    }
}

impl<F, T> EntityResolver for EntityFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<T, Error> + Send + Sync,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        Box::pin(std::future::ready(
            self.resolve_batch_sync(ctx, representations),
        ))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Ok(self.resolve_batch_sync(ctx, representations))
    }
}

/// One representation at a time, asynchronously: the futures of a batch
/// run concurrently (so their dataloader loads share one dispatch).
pub(crate) struct EntityAsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityAsyncFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Fut + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            let fut = (self.f)(ctx, representations.pop().expect("len == 1"));
            return Box::pin(fut.map(move |res| {
                let item = match res {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                };
                Ok(vec![item])
            }));
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| Slot::Pending(Box::pin((self.f)(ctx, r))))
            .collect();
        Box::pin(JoinAll::new(futures, policy))
    }
}

/// One representation at a time, asynchronously, with fallible synchronous
/// setup (`Fn(EntityCtx, Representation) -> Result<Fut, Error>`): setup
/// errors resolve without boxing a future, and the remaining futures of
/// one batch run concurrently in one wave.
pub(crate) struct EntityTryAsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityTryAsyncFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<Fut, Error> + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            return match (self.f)(ctx, representations.pop().expect("len == 1")) {
                Ok(fut) => Box::pin(fut.map(move |res| {
                    let item = match res {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(policy.map(e)),
                    };
                    Ok(vec![item])
                })),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| match (self.f)(ctx, r) {
                Ok(fut) => Slot::Pending(Box::pin(fut)),
                Err(e) => Slot::Ready(Err(policy.map(e))),
            })
            .collect();
        Box::pin(JoinAll::new(futures, policy))
    }
}

/// Batch size above which [`JoinAll`] switches from a flat linear poll scan to
/// [`FuturesUnordered`] so staggered completions stay O(N) instead of O(N²).
const JOIN_ALL_UNORDERED_THRESHOLD: usize = 16;

enum Slot<Fut: Future> {
    Pending(Pin<Box<Fut>>),
    Ready(Result<ResolvedValue, FieldError>),
}

/// Associates a boxed child future with its output index inside
/// [`FuturesUnordered`] so completed results are stored in exact input order.
struct IndexedFuture<Fut> {
    index: usize,
    fut: Pin<Box<Fut>>,
}

impl<Fut: Future> Future for IndexedFuture<Fut> {
    type Output = (usize, Fut::Output);

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.fut.as_mut().poll(cx) {
            Poll::Ready(out) => Poll::Ready((self.index, out)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Polls every future of a batch until all are ready, mapping outputs directly
/// into `Result<ResolvedValue, FieldError>` without an intermediate `Vec`.
///
/// Small batches (`<= 16`) use a flat linear scan with zero waker-queue
/// overhead; larger batches use [`FuturesUnordered`] so staggered completions
/// poll in O(N) instead of O(N²) while preserving exact output order.
///
/// Governed by [`join_transition`](crate::join::join_transition) and
/// model-checked by `spec/JoinAllFutures.tla`. `Running*` is moved out via
/// `std::mem::replace(this, Self::Completed)` before polling so any panic
/// unwinds with `self` already `Completed` and immediately drops every sibling
/// future, any already-resolved value, and all backing allocations.
enum JoinAll<'a, Fut: Future> {
    RunningSmall {
        slots: Vec<Slot<Fut>>,
        policy: &'a ErrorPolicy,
    },
    RunningLarge {
        pending: FuturesUnordered<IndexedFuture<Fut>>,
        results: Vec<Option<Result<ResolvedValue, FieldError>>>,
        policy: &'a ErrorPolicy,
    },
    Completed,
}

impl<'a, Fut: Future> JoinAll<'a, Fut> {
    #[inline]
    fn new(slots: Vec<Slot<Fut>>, policy: &'a ErrorPolicy) -> Self {
        if slots.len() <= JOIN_ALL_UNORDERED_THRESHOLD {
            return Self::RunningSmall { slots, policy };
        }
        let mut results = Vec::with_capacity(slots.len());
        let pending = FuturesUnordered::new();
        for (index, slot) in slots.into_iter().enumerate() {
            match slot {
                Slot::Pending(fut) => {
                    results.push(None);
                    pending.push(IndexedFuture { index, fut });
                }
                Slot::Ready(res) => {
                    results.push(Some(res));
                }
            }
        }
        Self::RunningLarge {
            pending,
            results,
            policy,
        }
    }

    #[inline]
    const fn phase(&self) -> JoinPhase {
        match self {
            Self::RunningSmall { .. } | Self::RunningLarge { .. } => JoinPhase::Running,
            Self::Completed => JoinPhase::Completed,
        }
    }
}

impl<Fut: Future> Unpin for JoinAll<'_, Fut> {}

impl<Fut, T, E> JoinAll<'_, Fut>
where
    Fut: Future<Output = Result<T, E>>,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    fn poll_running(&mut self, cx: &mut Context<'_>) -> bool {
        match self {
            Self::RunningSmall { slots, policy } => {
                let policy = *policy;
                let mut pending = false;
                for slot in slots.iter_mut() {
                    if let Slot::Pending(fut) = slot {
                        match fut.as_mut().poll(cx) {
                            Poll::Ready(Ok(v)) => {
                                *slot = Slot::Ready(Ok(v.into_resolved_value()));
                            }
                            Poll::Ready(Err(e)) => {
                                *slot = Slot::Ready(Err(policy.map(e.into())));
                            }
                            Poll::Pending => pending = true,
                        }
                    }
                }
                pending
            }
            Self::RunningLarge {
                pending,
                results,
                policy,
            } => {
                let policy = *policy;
                loop {
                    match Pin::new(&mut *pending).poll_next(cx) {
                        Poll::Ready(Some((index, Ok(v)))) => {
                            results[index] = Some(Ok(v.into_resolved_value()));
                        }
                        Poll::Ready(Some((index, Err(e)))) => {
                            results[index] = Some(Err(policy.map(e.into())));
                        }
                        Poll::Ready(None) => return false,
                        Poll::Pending => return true,
                    }
                }
            }
            Self::Completed => unreachable!("PollSlots requires Running state"),
        }
    }

    fn into_ready_batch(self) -> Vec<Result<ResolvedValue, FieldError>> {
        match self {
            Self::RunningSmall { slots, .. } => slots
                .into_iter()
                .map(|slot| match slot {
                    Slot::Ready(v) => v,
                    Slot::Pending(_) => unreachable!("JoinAll FinishReady with pending slot"),
                })
                .collect(),
            Self::RunningLarge { results, .. } => results
                .into_iter()
                .map(|res| {
                    res.unwrap_or_else(|| unreachable!("JoinAll FinishReady with missing slot"))
                })
                .collect(),
            Self::Completed => unreachable!("FinishReady requires Running state"),
        }
    }
}

impl<Fut, T, E> Future for JoinAll<'_, Fut>
where
    Fut: Future<Output = Result<T, E>>,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    type Output = EntityBatchResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // Move `Running*` out before polling: if any representation future
        // panics and the caller catches the unwind, `this` is already
        // `Completed` and all sibling futures + ready values drop immediately.
        let mut prev = std::mem::replace(this, Self::Completed);
        let Some((phase, action)) = join_transition(prev.phase(), JoinEvent::PollEntered) else {
            unreachable!("JoinAll::poll invalid phase on PollEntered");
        };
        match action {
            JoinAction::Trap => panic!("JoinAll polled after completion"),
            JoinAction::PollSlots => {
                let event = if prev.poll_running(cx) {
                    JoinEvent::PassPending
                } else {
                    JoinEvent::PassAllReady
                };
                let Some((next_phase, next_action)) = join_transition(phase, event) else {
                    unreachable!("JoinAll::poll invalid pass outcome");
                };
                match next_action {
                    JoinAction::RestorePending => {
                        *this = prev;
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Pending
                    }
                    JoinAction::FinishReady => {
                        // `this` is already `Self::Completed`; consume `prev`
                        // by value so backing allocations are freed immediately.
                        let out = prev.into_ready_batch();
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Ready(Ok(out))
                    }
                    JoinAction::PollSlots
                    | JoinAction::UnwindCompleted
                    | JoinAction::Dispose
                    | JoinAction::Trap => unreachable!("unexpected action after PollSlots"),
                }
            }
            JoinAction::RestorePending
            | JoinAction::FinishReady
            | JoinAction::UnwindCompleted
            | JoinAction::Dispose => unreachable!("unexpected action on PollEntered"),
        }
    }
}

/// An async per-representation entity resolver whose future may borrow `&self`
/// and [`EntityCtx`].
///
/// Register with [`crate::ServerBuilder::entity_impl`]. All representations
/// in a batch run concurrently inside one batch wave so their dataloader loads
/// share a single dispatch, and implementations can be written as `async fn`
/// without boxing or hoisting context lookups.
pub trait AsyncEntityResolver: Send + Sync + 'static {
    /// The resolved entity value type.
    type Output: IntoResolvedValue + Send + 'static;

    /// Resolve one federation entity representation asynchronously.
    fn resolve(
        &self,
        ctx: &EntityCtx<'_>,
        representation: Representation,
    ) -> impl Future<Output = Result<Self::Output, Error>> + Send;
}

/// Adapter for [`AsyncEntityResolver`] whose per-representation futures borrow
/// `&self` and `&EntityCtx`.
pub(crate) struct BorrowingEntityAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

/// Zero-sized adapter turning a named
/// `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>` into an
/// [`AsyncEntityResolver`] without extra boxing or dynamic dispatch.
pub(crate) struct AsyncEntityFnAdapter<F, T> {
    pub(crate) f: F,
    pub(crate) _out: PhantomData<fn() -> T>,
}

impl<F, T> AsyncEntityResolver for AsyncEntityFnAdapter<F, T>
where
    F: for<'a> AsyncEntityCtxFn<'a>,
    for<'a> <F as AsyncEntityCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
    T: IntoResolvedValue + Send + 'static,
{
    type Output = T;

    #[inline]
    fn resolve(
        &self,
        ctx: &EntityCtx<'_>,
        representation: Representation,
    ) -> impl Future<Output = Result<Self::Output, Error>> + Send {
        (self.f)(ctx, representation)
    }
}

impl<R: AsyncEntityResolver> EntityResolver for BorrowingEntityAsyncFn<R> {
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        if representations.len() == 1 {
            let rep = representations.pop().expect("len == 1");
            return Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let item = match self.resolver.resolve(&ctx, rep).await {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(self.shared.policy.map(e)),
                };
                Ok(vec![item])
            });
        }
        Box::pin(async move {
            let ctx = EntityCtx::new(ctx, &self.shared);
            let slots: Vec<Slot<_>> = representations
                .into_iter()
                .map(|r| Slot::Pending(Box::pin(self.resolver.resolve(&ctx, r))))
                .collect();
            JoinAll::new(slots, &self.shared.policy).await
        })
    }
}

/// A whole batch at once, asynchronously.
pub(crate) struct EntityBatchFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityBatchFn<F>
where
    F: Fn(EntityCtx<'_>, Vec<Representation>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let fut = (self.f)(EntityCtx::new(ctx, &self.shared), representations);
        let policy = &self.shared.policy;
        Box::pin(fut.map(move |res| {
            let items = res.map_err(|e| policy.map(e))?;
            Ok(items
                .into_iter()
                .map(|r| match r {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                })
                .collect())
        }))
    }
}

/// A whole batch at once, asynchronously, with a named `async fn` whose
/// future may borrow `&EntityCtx<'_>` across `.await`.
pub(crate) struct BorrowingEntityBatchAsyncFn<F, T> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _out: PhantomData<fn() -> T>,
}

impl<F, T> EntityResolver for BorrowingEntityBatchAsyncFn<F, T>
where
    F: for<'a> AsyncEntityBatchCtxFn<'a>,
    for<'a> <F as AsyncEntityBatchCtxFn<'a>>::Fut:
        Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send,
    T: IntoResolvedValue + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        Box::pin(async move {
            let ctx = EntityCtx::new(ctx, &self.shared);
            let items = (self.f)(&ctx, representations)
                .await
                .map_err(|e| self.shared.policy.map(e))?;
            Ok(items
                .into_iter()
                .map(|r| match r {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(self.shared.policy.map(e)),
                })
                .collect())
        })
    }
}

/// A batch of federation representations parsed into typed keys, without
/// allocating per-slot bookkeeping while every representation is valid.
enum ParsedBatch<K> {
    /// Every representation parsed so far is valid (also the initial state).
    AllValid(Vec<K>),
    /// At least one representation was parsed and none is valid.
    AllInvalid(Vec<FieldError>),
    /// Both kinds occurred: `slots` has one entry per representation, `None`
    /// standing for the next key of `valid`.
    Partial {
        valid: Vec<K>,
        slots: Vec<Option<FieldError>>,
    },
}

impl<K> ParsedBatch<K> {
    /// Record the outcome of parsing the next of `len` representations.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn push(&mut self, len: usize, parsed: Result<K, FieldError>) {
        match self {
            Self::AllValid(valid) => match parsed {
                Ok(key) => valid.push(key),
                Err(err) if valid.is_empty() => {
                    let mut errors = Vec::with_capacity(len);
                    errors.push(err);
                    *self = Self::AllInvalid(errors);
                }
                Err(err) => {
                    let mut slots = Vec::with_capacity(len);
                    slots.resize_with(valid.len(), || None);
                    slots.push(Some(err));
                    *self = Self::Partial {
                        valid: std::mem::take(valid),
                        slots,
                    };
                }
            },
            Self::AllInvalid(errors) => match parsed {
                Ok(key) => {
                    let mut slots = Vec::with_capacity(len);
                    slots.extend(errors.drain(..).map(Some));
                    slots.push(None);
                    *self = Self::Partial {
                        valid: vec![key],
                        slots,
                    };
                }
                Err(err) => errors.push(err),
            },
            Self::Partial { valid, slots } => match parsed {
                Ok(key) => {
                    valid.push(key);
                    slots.push(None);
                }
                Err(err) => slots.push(Some(err)),
            },
        }
    }
}

fn parse_batch<K>(
    representations: Vec<Representation>,
    mut parse: impl FnMut(Representation) -> Result<K, FieldError>,
) -> ParsedBatch<K> {
    let len = representations.len();
    let mut batch = ParsedBatch::AllValid(Vec::with_capacity(len));
    for rep in representations {
        batch.push(len, parse(rep));
    }
    batch
}

fn parse_typed_batch<K: FromRepresentation>(
    representations: Vec<Representation>,
    policy: &ErrorPolicy,
) -> ParsedBatch<K> {
    parse_batch(representations, |r| {
        K::from_representation_owned(r).map_err(|e| policy.map(e))
    })
}

/// The result of a batch in which no representation parsed.
#[cold]
fn all_invalid(errors: Vec<FieldError>) -> BoxFuture<'static, EntityBatchResult> {
    Box::pin(std::future::ready(Ok(errors
        .into_iter()
        .map(Err)
        .collect())))
}

/// Fail the valid slots of a partially parsed batch with `err`, keeping the
/// parse error of every other slot.
#[cold]
fn fail_valid_slots(
    slots: Vec<Option<FieldError>>,
    err: &FieldError,
) -> Vec<Result<ResolvedValue, FieldError>> {
    slots
        .into_iter()
        .map(|slot| Err(slot.unwrap_or_else(|| err.clone())))
        .collect()
}

fn merge_typed_batch_result<T: IntoResolvedValue>(
    type_name: &str,
    slots: Vec<Option<FieldError>>,
    valid_count: usize,
    res: Result<Vec<Result<T, Error>>, Error>,
    policy: &ErrorPolicy,
) -> Vec<Result<ResolvedValue, FieldError>> {
    let items = match res {
        Ok(items) => items,
        Err(e) => return fail_valid_slots(slots, &policy.map(e)),
    };
    if items.len() != valid_count {
        // `artemis-federation` only sees the merged batch, so report a wrong
        // count here (in its wording) instead of misaligning slots.
        let err = FieldError::new(format!(
            "Entity resolver for \"{type_name}\" returned {} results for {valid_count} representations",
            items.len()
        ));
        return fail_valid_slots(slots, &err);
    }
    let mut items = items.into_iter();
    slots
        .into_iter()
        .filter_map(|slot| match slot {
            Some(err) => Some(Err(err)),
            None => items.next().map(|item| match item {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(policy.map(e)),
            }),
        })
        .collect()
}

/// One typed representation at a time, synchronously.
pub(crate) struct TypedEntityFn<F, K> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _key: PhantomData<fn() -> K>,
}

impl<F, K, T> TypedEntityFn<F, K>
where
    F: Fn(EntityCtx<'_>, K) -> Result<T, Error> + Send + Sync,
    K: FromRepresentation,
    T: IntoResolvedValue,
{
    fn resolve_batch_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> EntityBatchResult {
        let ctx = EntityCtx::new(ctx, &self.shared);
        let cancellation = ctx.cancellation();
        let mut out = Vec::with_capacity(representations.len());
        for r in representations {
            if cancellation.is_some_and(artemis_core::Cancellation::is_cancelled) {
                return Err(entity_timeout_error());
            }
            let res = K::from_representation_owned(r).and_then(|k| (self.f)(ctx, k));
            out.push(match res {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(self.shared.policy.map(e)),
            });
        }
        Ok(out)
    }
}

impl<F, K, T> EntityResolver for TypedEntityFn<F, K>
where
    F: Fn(EntityCtx<'_>, K) -> Result<T, Error> + Send + Sync,
    K: FromRepresentation,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        Box::pin(std::future::ready(
            self.resolve_batch_sync(ctx, representations),
        ))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Ok(self.resolve_batch_sync(ctx, representations))
    }
}

/// One typed representation at a time, asynchronously: the futures of a batch
/// run concurrently (so their dataloader loads share one dispatch).
pub(crate) struct TypedEntityAsyncFn<F, K> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _key: PhantomData<fn() -> K>,
}

impl<F, K, Fut, T> EntityResolver for TypedEntityAsyncFn<F, K>
where
    F: Fn(EntityCtx<'_>, K) -> Fut + Send + Sync,
    K: FromRepresentation,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            return match K::from_representation_owned(representations.pop().expect("len == 1")) {
                Ok(k) => {
                    let fut = (self.f)(ctx, k);
                    Box::pin(fut.map(move |res| {
                        let item = match res {
                            Ok(v) => Ok(v.into_resolved_value()),
                            Err(e) => Err(policy.map(e)),
                        };
                        Ok(vec![item])
                    }))
                }
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| match K::from_representation_owned(r) {
                Ok(k) => Slot::Pending(Box::pin((self.f)(ctx, k))),
                Err(e) => Slot::Ready(Err(policy.map(e))),
            })
            .collect();
        Box::pin(JoinAll::new(futures, policy))
    }
}

/// One typed representation at a time, asynchronously, with fallible
/// synchronous setup (`Fn(EntityCtx, K) -> Result<Fut, Error>`).
pub(crate) struct TypedEntityTryAsyncFn<F, K> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _key: PhantomData<fn() -> K>,
}

impl<F, K, Fut, T> EntityResolver for TypedEntityTryAsyncFn<F, K>
where
    F: Fn(EntityCtx<'_>, K) -> Result<Fut, Error> + Send + Sync,
    K: FromRepresentation,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            let res = K::from_representation_owned(representations.pop().expect("len == 1"))
                .and_then(|k| (self.f)(ctx, k));
            return match res {
                Ok(fut) => Box::pin(fut.map(move |res| {
                    let item = match res {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(policy.map(e)),
                    };
                    Ok(vec![item])
                })),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(
                |r| match K::from_representation_owned(r).and_then(|k| (self.f)(ctx, k)) {
                    Ok(fut) => Slot::Pending(Box::pin(fut)),
                    Err(e) => Slot::Ready(Err(policy.map(e))),
                },
            )
            .collect();
        Box::pin(JoinAll::new(futures, policy))
    }
}

/// One typed representation at a time, asynchronously, with a named `async fn`
/// whose future may borrow `&EntityCtx<'_>` across `.await`.
pub(crate) struct BorrowingTypedEntityAsyncFn<F, K, T> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _types: PhantomData<fn() -> (K, T)>,
}

impl<F, K, T> EntityResolver for BorrowingTypedEntityAsyncFn<F, K, T>
where
    F: for<'a> AsyncTypedEntityCtxFn<'a, K>,
    for<'a> <F as AsyncTypedEntityCtxFn<'a, K>>::Fut: Future<Output = Result<T, Error>> + Send,
    K: FromRepresentation + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        if representations.len() == 1 {
            let rep = representations.pop().expect("len == 1");
            return match K::from_representation_owned(rep) {
                Ok(k) => Box::pin(async move {
                    let ctx = EntityCtx::new(ctx, &self.shared);
                    let item = match (self.f)(&ctx, k).await {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(self.shared.policy.map(e)),
                    };
                    Ok(vec![item])
                }),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(self.shared.policy.map(e))]))),
            };
        }
        Box::pin(async move {
            let ctx = EntityCtx::new(ctx, &self.shared);
            let slots: Vec<Slot<_>> = representations
                .into_iter()
                .map(|r| match K::from_representation_owned(r) {
                    Ok(k) => Slot::Pending(Box::pin((self.f)(&ctx, k))),
                    Err(e) => Slot::Ready(Err(self.shared.policy.map(e))),
                })
                .collect();
            JoinAll::new(slots, &self.shared.policy).await
        })
    }
}

/// A whole batch of typed representations at once, asynchronously.
pub(crate) struct EntityBatchTypedFn<F, K> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _key: PhantomData<fn() -> K>,
}

impl<F, K, Fut, T> EntityResolver for EntityBatchTypedFn<F, K>
where
    F: Fn(EntityCtx<'_>, Vec<K>) -> Fut + Send + Sync,
    K: FromRepresentation,
    Fut: Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let policy = &self.shared.policy;
        match parse_typed_batch::<K>(representations, policy) {
            ParsedBatch::AllInvalid(errors) => all_invalid(errors),
            ParsedBatch::AllValid(keys) => {
                let fut = (self.f)(EntityCtx::new(ctx, &self.shared), keys);
                Box::pin(fut.map(move |res| {
                    let items = res.map_err(|e| policy.map(e))?;
                    Ok(items
                        .into_iter()
                        .map(|r| match r {
                            Ok(v) => Ok(v.into_resolved_value()),
                            Err(e) => Err(policy.map(e)),
                        })
                        .collect())
                }))
            }
            ParsedBatch::Partial { valid, slots } => {
                let type_name = ctx.type_name;
                let valid_count = valid.len();
                let fut = (self.f)(EntityCtx::new(ctx, &self.shared), valid);
                Box::pin(fut.map(move |res| {
                    Ok(merge_typed_batch_result(
                        type_name,
                        slots,
                        valid_count,
                        res,
                        policy,
                    ))
                }))
            }
        }
    }
}

/// A whole batch of typed representations at once, asynchronously, with a
/// named `async fn` whose future may borrow `&EntityCtx<'_>` across `.await`.
pub(crate) struct BorrowingEntityBatchTypedAsyncFn<F, K, T> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _types: PhantomData<fn() -> (K, T)>,
}

impl<F, K, T> EntityResolver for BorrowingEntityBatchTypedAsyncFn<F, K, T>
where
    F: for<'a> AsyncTypedEntityBatchCtxFn<'a, K>,
    for<'a> <F as AsyncTypedEntityBatchCtxFn<'a, K>>::Fut:
        Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send,
    K: FromRepresentation + Send + 'static,
    T: IntoResolvedValue + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let parsed = parse_typed_batch::<K>(representations, &self.shared.policy);
        match parsed {
            ParsedBatch::AllInvalid(errors) => all_invalid(errors),
            ParsedBatch::AllValid(keys) => Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let items = (self.f)(&ctx, keys)
                    .await
                    .map_err(|e| self.shared.policy.map(e))?;
                Ok(items
                    .into_iter()
                    .map(|r| match r {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(self.shared.policy.map(e)),
                    })
                    .collect())
            }),
            ParsedBatch::Partial { valid, slots } => Box::pin(async move {
                let valid_count = valid.len();
                let ctx = EntityCtx::new(ctx, &self.shared);
                let res = (self.f)(&ctx, valid).await;
                Ok(merge_typed_batch_result(
                    ctx.type_name(),
                    slots,
                    valid_count,
                    res,
                    &self.shared.policy,
                ))
            }),
        }
    }
}

/// Outcome of extracting a dataloader key from a federation representation.
pub(crate) enum KeyExtraction<K> {
    Key(K),
    Missing,
    Error(Error),
}

/// How [`LoaderEntity`] extracts a loader key from a federation representation.
pub(crate) trait EntityKey<K>: Send + Sync {
    fn extract(&self, rep: &Representation) -> KeyExtraction<K>;

    /// Extract a loader key from an owned [`Representation`], moving owned
    /// values (such as `String` / `Id` keys) out instead of cloning them when
    /// possible.
    #[inline]
    fn extract_owned(&self, rep: Representation) -> KeyExtraction<K> {
        self.extract(&rep)
    }

    /// The named `@key` field extracted by a by-name entity loader, if any.
    fn key_field(&self) -> Option<&str> {
        None
    }
}

/// Extracts a single named key field from a representation via [`FromValue`].
pub(crate) struct FieldKey {
    pub(crate) field: String,
}

impl<K: FromValue> EntityKey<K> for FieldKey {
    #[inline]
    fn extract(&self, rep: &Representation) -> KeyExtraction<K> {
        match rep.get(&self.field).and_then(|v| K::from_value(v).ok()) {
            Some(k) => KeyExtraction::Key(k),
            None => KeyExtraction::Missing,
        }
    }

    #[inline]
    fn extract_owned(&self, rep: Representation) -> KeyExtraction<K> {
        // `_Any` coercion shares representations copy-on-write: `get_mut` would
        // deep-copy every entry of a shared map only to move one of them out.
        if rep.fields().is_shared_or_projected() {
            return self.extract(&rep);
        }
        let mut fields = rep.into_fields();
        let Some(slot) = fields.get_mut(&self.field) else {
            return KeyExtraction::Missing;
        };
        let val = std::mem::replace(slot, Value::Null);
        match K::from_object_field(ObjectField::Owned(val)) {
            Ok(k) => KeyExtraction::Key(k),
            Err(_) => KeyExtraction::Missing,
        }
    }

    fn key_field(&self) -> Option<&str> {
        Some(&self.field)
    }
}

/// Extracts a loader key via [`FromRepresentation`].
pub(crate) struct TypedKey;

impl<K: FromRepresentation> EntityKey<K> for TypedKey {
    #[inline]
    fn extract(&self, rep: &Representation) -> KeyExtraction<K> {
        match K::from_representation(rep) {
            Ok(k) => KeyExtraction::Key(k),
            Err(e) => KeyExtraction::Error(e),
        }
    }

    #[inline]
    fn extract_owned(&self, rep: Representation) -> KeyExtraction<K> {
        match K::from_representation_owned(rep) {
            Ok(k) => KeyExtraction::Key(k),
            Err(e) => KeyExtraction::Error(e),
        }
    }
}

/// Extracts a loader key via a fallible projection closure returning `Result<K, Error>`.
pub(crate) struct TryKeyFn<F>(pub(crate) F);

impl<K, F> EntityKey<K> for TryKeyFn<F>
where
    F: Fn(&Representation) -> Result<K, Error> + Send + Sync,
{
    #[inline]
    fn extract(&self, rep: &Representation) -> KeyExtraction<K> {
        match (self.0)(rep) {
            Ok(k) => KeyExtraction::Key(k),
            Err(e) => KeyExtraction::Error(e),
        }
    }
}

impl<K, F> EntityKey<K> for F
where
    F: Fn(&Representation) -> Option<K> + Send + Sync,
{
    #[inline]
    fn extract(&self, rep: &Representation) -> KeyExtraction<K> {
        match self(rep) {
            Some(k) => KeyExtraction::Key(k),
            None => KeyExtraction::Missing,
        }
    }
}

/// Resolves a batch through this request's `DataLoader<L>`: each
/// representation is projected to a key with `key`, the keys go through
/// one `load_many_ordered`, and the values come back in representation
/// order. A key the loader does not return resolves to `null` (not found).
///
/// A loader with [`BatchLoader::PER_KEY_ERRORS`] is loaded key by key instead
/// (still one batch), so a failed key fails only its own representations.
///
/// The batch is dispatched by the executor together with any other loads of
/// the same level, and the loader's per-request cache is shared with field
/// resolvers using the same loader.
pub(crate) struct LoaderEntity<L, K> {
    pub(crate) key: K,
    pub(crate) name: Option<String>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _types: PhantomData<fn() -> L>,
}

/// A loaded entity, or `null` when the loader did not find its key.
#[inline]
fn entity_or_null<V: IntoResolvedValue>(value: Option<V>) -> ResolvedValue {
    value.map_or_else(
        || ResolvedValue::new(Value::Null),
        IntoResolvedValue::into_resolved_value,
    )
}

#[cold]
#[inline(never)]
fn missing_key_error(policy: &ErrorPolicy, type_name: &str) -> FieldError {
    policy.apply_transformers(
        FieldError::new(format!(
            "representation of {type_name} does not contain its key fields"
        ))
        .with_extension("code", Value::from(codes::BAD_USER_INPUT)),
        ErrorOrigin::Public,
    )
}

impl<L, K> EntityResolver for LoaderEntity<L, K>
where
    L: BatchLoader + 'static,
    L::Value: IntoResolvedValue,
    L::Error: Into<Error>,
    K: EntityKey<L::Key>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let ctx = EntityCtx::new(ctx, &self.shared);
        let loader = match &self.name {
            None => ctx.loader::<L>(),
            Some(name) => ctx.loader_named::<L>(name),
        };
        let loader = match loader {
            Ok(loader) => loader,
            Err(e) => return Box::pin(std::future::ready(Err(self.shared.policy.map(e)))),
        };
        let policy = &self.shared.policy;
        let type_name = ctx.type_name();
        if L::PER_KEY_ERRORS {
            // `load` enqueues right away, so all keys share one batch.
            let slots = representations
                .into_iter()
                .map(|r| match self.key.extract_owned(r) {
                    KeyExtraction::Key(k) => {
                        Slot::Pending(Box::pin(loader.load(k).map(|res| res.map(entity_or_null))))
                    }
                    KeyExtraction::Missing => {
                        Slot::Ready(Err(missing_key_error(policy, type_name)))
                    }
                    KeyExtraction::Error(e) => Slot::Ready(Err(policy.map(e))),
                })
                .collect();
            return Box::pin(JoinAll::new(slots, policy));
        }
        match parse_batch(representations, |r| match self.key.extract_owned(r) {
            KeyExtraction::Key(k) => Ok(k),
            KeyExtraction::Missing => Err(missing_key_error(policy, type_name)),
            KeyExtraction::Error(e) => Err(policy.map(e)),
        }) {
            ParsedBatch::AllInvalid(errors) => all_invalid(errors),
            ParsedBatch::AllValid(keys) => {
                let fut = loader.load_many_ordered(keys);
                Box::pin(fut.map(move |res| {
                    let values = res.map_err(|e| policy.map(e.into()))?;
                    Ok(values
                        .into_iter()
                        .map(|opt| Ok(entity_or_null(opt)))
                        .collect())
                }))
            }
            ParsedBatch::Partial { valid, slots } => {
                let fut = loader.load_many_ordered(valid);
                Box::pin(fut.map(move |res| match res {
                    Ok(values) => {
                        let mut values = values.into_iter();
                        Ok(slots
                            .into_iter()
                            .map(|err| match err {
                                Some(e) => Err(e),
                                None => Ok(entity_or_null(values.next().flatten())),
                            })
                            .collect())
                    }
                    Err(e) => Ok(fail_valid_slots(slots, &policy.map(e.into()))),
                }))
            }
        }
    }
}

#[cfg(test)]
mod join_all_tests {
    use std::any::Any;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Waker;

    use artemis_core::TypedObject;

    use super::*;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct TrackedObject {
        _drop_flag: DropFlag,
    }
    impl TypedObject for TrackedObject {
        fn type_name(&self) -> &'static str {
            "Tracked"
        }
        fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
            None
        }
        fn to_value_object(&self) -> artemis_core::OrderedMap<String, Value> {
            artemis_core::OrderedMap::new()
        }
        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    enum TestChild {
        Ready(Option<Result<ResolvedValue, Error>>),
        Delayed {
            ready: Arc<AtomicBool>,
            value: Option<Result<ResolvedValue, Error>>,
        },
        Pending {
            _drop_flag: DropFlag,
        },
        Panic(Arc<AtomicUsize>),
    }

    impl Future for TestChild {
        type Output = Result<ResolvedValue, Error>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            match this {
                Self::Ready(val) => Poll::Ready(val.take().expect("ready polled once")),
                Self::Delayed { ready, value } => {
                    if ready.load(Ordering::SeqCst) {
                        Poll::Ready(value.take().expect("delayed ready once"))
                    } else {
                        Poll::Pending
                    }
                }
                Self::Pending { .. } => Poll::Pending,
                Self::Panic(polls) => {
                    polls.fetch_add(1, Ordering::SeqCst);
                    panic!("boom in entity child");
                }
            }
        }
    }

    fn panic_message(payload: &(dyn Any + Send)) -> String {
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_owned()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            String::new()
        }
    }

    /// Bug 4a: A caught panic inside `JoinAll::poll` must immediately drop
    /// sibling pending futures during unwind and trap subsequent re-polls
    /// without re-polling the panicked child.
    #[test]
    fn join_all_caught_panic_drops_sibling_pending_future_and_traps_repoll() {
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let panicker_polls = Arc::new(AtomicUsize::new(0));
        let policy = ErrorPolicy::default();

        let mut fut = JoinAll::new(
            vec![
                Slot::Pending(Box::pin(TestChild::Panic(Arc::clone(&panicker_polls)))),
                Slot::Pending(Box::pin(TestChild::Pending {
                    _drop_flag: DropFlag(Arc::clone(&sibling_dropped)),
                })),
            ],
            &policy,
        );
        let mut cx = Context::from_waker(Waker::noop());

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "expected panic from slot 0");
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert!(
            sibling_dropped.load(Ordering::SeqCst),
            "sibling pending future must be dropped immediately during unwind while JoinAll is still alive"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after caught panic must panic");
        let msg = panic_message(payload.as_ref());
        assert!(
            msg.contains("JoinAll polled after completion"),
            "expected completed panic, got {msg:?}"
        );
        assert_eq!(
            panicker_polls.load(Ordering::SeqCst),
            1,
            "panicked child future must never be re-polled"
        );
    }

    /// Bug 4b: When slot 0 already resolved (`Slot::Ready`) and slot 1 panics
    /// during `JoinAll::poll`, slot 0's resolved value must also drop
    /// immediately during unwind while `JoinAll` is still alive.
    #[test]
    fn join_all_caught_panic_drops_already_resolved_values_immediately() {
        let ready_dropped = Arc::new(AtomicBool::new(false));
        let panicker_polls = Arc::new(AtomicUsize::new(0));
        let policy = ErrorPolicy::default();

        let tracked = ResolvedValue::new(Value::Typed(Arc::new(TrackedObject {
            _drop_flag: DropFlag(Arc::clone(&ready_dropped)),
        })));
        let mut fut = JoinAll::new(
            vec![
                Slot::Pending(Box::pin(TestChild::Ready(Some(Ok(tracked))))),
                Slot::Pending(Box::pin(TestChild::Panic(Arc::clone(&panicker_polls)))),
            ],
            &policy,
        );
        let mut cx = Context::from_waker(Waker::noop());

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "expected panic from slot 1");
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert!(
            ready_dropped.load(Ordering::SeqCst),
            "already-resolved Slot::Ready value must drop immediately during unwind"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after caught panic must panic");
        let msg = panic_message(payload.as_ref());
        assert!(
            msg.contains("JoinAll polled after completion"),
            "expected completed panic, got {msg:?}"
        );
        assert_eq!(
            panicker_polls.load(Ordering::SeqCst),
            1,
            "panicked child future must never be re-polled"
        );
    }

    /// Normal multi-poll completion, `EntityTryAsyncFn` pre-ready slots, and
    /// empty-batch completion all transition to `Completed` and trap re-polls.
    #[test]
    fn join_all_completion_pre_ready_and_repoll_trap() {
        let policy = ErrorPolicy::default();
        let ready = Arc::new(AtomicBool::new(false));
        let mut cx = Context::from_waker(Waker::noop());

        let mut fut = JoinAll::new(
            vec![
                Slot::Pending(Box::pin(TestChild::Delayed {
                    ready: Arc::clone(&ready),
                    value: Some(Ok(ResolvedValue::new(Value::Int(1)))),
                })),
                Slot::Ready(Err(FieldError::new("setup error"))),
            ],
            &policy,
        );

        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(fut.phase(), JoinPhase::Running);

        ready.store(true, Ordering::SeqCst);
        let Poll::Ready(Ok(items)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected Ready(Ok(_))");
        };
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert_eq!(items.len(), 2);
        assert!(items[0].is_ok());
        assert!(items[1].is_err());

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after completion must panic");
        assert!(panic_message(payload.as_ref()).contains("JoinAll polled after completion"));

        // All-pre-ready slots (e.g. EntityTryAsyncFn where all setup calls errored).
        let mut all_ready: JoinAll<'_, TestChild> = JoinAll::new(
            vec![
                Slot::Ready(Err(FieldError::new("e1"))),
                Slot::Ready(Err(FieldError::new("e2"))),
            ],
            &policy,
        );
        let Poll::Ready(Ok(items)) = Pin::new(&mut all_ready).poll(&mut cx) else {
            panic!("expected Ready(Ok(_)) for all-pre-ready slots");
        };
        assert_eq!(items.len(), 2);
        assert_eq!(all_ready.phase(), JoinPhase::Completed);
        assert!(catch_unwind(AssertUnwindSafe(|| Pin::new(&mut all_ready).poll(&mut cx))).is_err());

        // Empty batch also completes once and traps on re-poll.
        let mut empty: JoinAll<'_, TestChild> = JoinAll::new(Vec::new(), &policy);
        assert!(matches!(
            Pin::new(&mut empty).poll(&mut cx),
            Poll::Ready(Ok(ref v)) if v.is_empty()
        ));
        assert!(catch_unwind(AssertUnwindSafe(|| Pin::new(&mut empty).poll(&mut cx))).is_err());
    }

    #[test]
    fn entity_fn_sync_batch_fast_path_maps_errors_and_matches_fallback() {
        use std::collections::HashMap;
        use std::sync::atomic::AtomicUsize;

        use artemis_core::{
            LocalContext, OrderedMap, RequestData, ResponseHeaderSink, SchemaBuilder,
        };
        use artemis_parser as ast;

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: Boolean }")
            .build()
            .unwrap();
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            panic!("expected op");
        };
        let ast::Selection::Field(field) = &op.selection_set.selections[0] else {
            panic!("expected field");
        };
        let field_nodes = [field];
        let fragments = HashMap::new();
        let vars = OrderedMap::new();
        let exts = OrderedMap::new();
        let local = LocalContext::new();
        let headers = ResponseHeaderSink::new();

        let shared = Arc::new(Shared::new(
            crate::context::AppData::default(),
            ErrorPolicy::default(),
            Vec::new(),
            crate::context::LoaderObserverConfig::None,
        ));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&calls);
        let resolver = EntityFn {
            f: move |_ctx: EntityCtx<'_>, rep: Representation| {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                let id = rep.get("id").and_then(Value::as_i64).unwrap_or(-1);
                if id < 0 {
                    return Err(Error::new("bad id"));
                }
                Ok(Value::Int(id * 10))
            },
            shared,
        };

        let make_rep = |id: i64| {
            Representation::new(Value::object([
                ("__typename", Value::from("Item")),
                ("id", Value::Int(id)),
            ]))
            .expect("valid representation")
        };

        // 1. Happy path + per-item error mapping through `resolve_entities_sync`.
        let data = RequestData::new();
        let ectx = EntityContext {
            type_name: "Item",
            variables: &vars,
            extensions: &exts,
            data: &data,
            local_context: &local,
            field_node: field,
            field_nodes: &field_nodes,
            operation: op,
            fragments: &fragments,
            schema: &schema,
            response_headers: &headers,
        };
        let batch = resolver
            .resolve_entities_sync(ectx, vec![make_rep(2), make_rep(-1), make_rep(3)])
            .expect("EntityFn completes synchronously")
            .expect("batch succeeds");
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[0].as_ref().unwrap().value, Value::Int(20));
        assert_eq!(batch[1].as_ref().unwrap_err().message, "bad id");
        assert_eq!(batch[2].as_ref().unwrap().value, Value::Int(30));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // 2. `resolve_entities` fallback path matches `resolve_entities_sync`.
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(fallback_batch)) = resolver
            .resolve_entities(ectx, vec![make_rep(4), make_rep(-2)])
            .as_mut()
            .poll(&mut cx)
        else {
            panic!("expected ready batch");
        };
        assert_eq!(fallback_batch.len(), 2);
        assert_eq!(fallback_batch[0].as_ref().unwrap().value, Value::Int(40));
        assert_eq!(fallback_batch[1].as_ref().unwrap_err().message, "bad id");
    }

    /// Large batches (`> 16`) use `FuturesUnordered` so staggered out-of-order
    /// completions stay O(N) in poll count while preserving exact output order.
    #[test]
    fn join_all_large_batch_preserves_order_polls_linearly_and_traps_repoll() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            const N: usize = 24;
            let policy = ErrorPolicy::default();
            let poll_count = Arc::new(AtomicUsize::new(0));
            let mut senders = Vec::with_capacity(N);
            let mut slots: Vec<Slot<BoxFuture<'static, Result<ResolvedValue, Error>>>> =
                Vec::with_capacity(N);

            for i in 0..N {
                if i == 5 {
                    slots.push(Slot::Ready(Err(FieldError::new("pre-ready err"))));
                    senders.push(None);
                    continue;
                }
                let (tx, rx) = tokio::sync::oneshot::channel::<i64>();
                senders.push(Some(tx));
                let polls = Arc::clone(&poll_count);
                let fut: BoxFuture<'static, Result<ResolvedValue, Error>> = Box::pin(async move {
                    let mut rx = rx;
                    let v = std::future::poll_fn(|cx| {
                        polls.fetch_add(1, Ordering::SeqCst);
                        Pin::new(&mut rx).poll(cx)
                    })
                    .await
                    .expect("sender");
                    Ok(ResolvedValue::new(Value::Int(v)))
                });
                slots.push(Slot::Pending(Box::pin(fut)));
            }

            let mut join = JoinAll::new(slots, &policy);
            // Spawn a driver that resolves items in reverse order, yielding
            // between each send to create worst-case staggered wakeups.
            let feeder = tokio::spawn(async move {
                for (i, tx) in senders.into_iter().enumerate().rev() {
                    if let Some(tx) = tx {
                        let _ = tx.send(i64::try_from(i).expect("idx fits i64"));
                        tokio::task::yield_now().await;
                    }
                }
            });

            let items = (&mut join).await.expect("batch ok");
            feeder.await.expect("feeder ok");
            assert_eq!(join.phase(), JoinPhase::Completed);
            assert_eq!(items.len(), N);
            for (i, item) in items.iter().enumerate() {
                if i == 5 {
                    assert_eq!(item.as_ref().unwrap_err().message, "pre-ready err");
                } else {
                    assert_eq!(
                        item.as_ref().unwrap().value,
                        Value::Int(i64::try_from(i).expect("idx fits i64"))
                    );
                }
            }
            // O(N) polls (at most 2 polls per pending future: initial Pending + Ready),
            // far below O(N^2) = ~276 polls.
            assert!(
                poll_count.load(Ordering::SeqCst) <= 2 * N,
                "expected O(N) polls, got {}",
                poll_count.load(Ordering::SeqCst)
            );

            let mut cx = Context::from_waker(Waker::noop());
            let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut join).poll(&mut cx)));
            let payload = repoll.expect_err("re-poll after completion must panic");
            assert!(panic_message(payload.as_ref()).contains("JoinAll polled after completion"));
        });
    }

    /// Caught panic in a large batch (`> 16`) must drop sibling futures and
    /// already-resolved values immediately during unwind and trap re-poll.
    #[test]
    fn join_all_large_batch_caught_panic_drops_siblings_and_ready_values() {
        const N: usize = 20;
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let ready_dropped = Arc::new(AtomicBool::new(false));
        let panicker_polls = Arc::new(AtomicUsize::new(0));
        let policy = ErrorPolicy::default();

        let tracked = ResolvedValue::new(Value::Typed(Arc::new(TrackedObject {
            _drop_flag: DropFlag(Arc::clone(&ready_dropped)),
        })));
        let mut slots = Vec::with_capacity(N);
        slots.push(Slot::Ready(Ok(tracked)));
        slots.push(Slot::Pending(Box::pin(TestChild::Pending {
            _drop_flag: DropFlag(Arc::clone(&sibling_dropped)),
        })));
        slots.push(Slot::Pending(Box::pin(TestChild::Panic(Arc::clone(
            &panicker_polls,
        )))));
        for _ in 3..N {
            slots.push(Slot::Ready(Ok(ResolvedValue::new(Value::Null))));
        }

        let mut fut = JoinAll::new(slots, &policy);
        let mut cx = Context::from_waker(Waker::noop());

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "expected panic in large JoinAll");
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert!(
            sibling_dropped.load(Ordering::SeqCst),
            "sibling future must drop immediately on unwind"
        );
        assert!(
            ready_dropped.load(Ordering::SeqCst),
            "already-resolved value must drop immediately on unwind"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after panic must trap");
        assert!(panic_message(payload.as_ref()).contains("JoinAll polled after completion"));
        assert_eq!(panicker_polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn field_key_extract_owned_moves_key_values_and_handles_missing() {
        let key = FieldKey {
            field: "id".to_owned(),
        };
        let rep = Representation::new(Value::object([
            ("__typename", Value::from("User")),
            ("id", Value::from("u-42")),
        ]))
        .expect("valid representation");
        assert!(matches!(
            <FieldKey as EntityKey<String>>::extract_owned(&key, rep),
            KeyExtraction::Key(ref s) if s == "u-42"
        ));

        // A copy-on-write representation (what `_Any` coercion produces) is
        // read in place and leaves the other handle untouched.
        let map: artemis_core::OrderedMap<String, Value> = [
            ("__typename".to_owned(), Value::from("User")),
            ("id".to_owned(), Value::from("u-43")),
        ]
        .into_iter()
        .collect();
        let shared = Value::Object(map.into_shared());
        let rep = Representation::new(shared.clone()).expect("valid representation");
        assert!(rep.fields().is_shared_or_projected());
        assert!(matches!(
            <FieldKey as EntityKey<String>>::extract_owned(&key, rep),
            KeyExtraction::Key(ref s) if s == "u-43"
        ));
        assert_eq!(
            shared.as_object().and_then(|m| m.get("id")),
            Some(&Value::from("u-43"))
        );

        let missing = Representation::new(Value::object([("__typename", Value::from("User"))]))
            .expect("valid representation");
        assert!(matches!(
            <FieldKey as EntityKey<String>>::extract_owned(&key, missing),
            KeyExtraction::Missing
        ));
    }
}

#[cfg(test)]
mod parsed_batch_tests {
    use super::*;

    fn message(slot: &Result<ResolvedValue, FieldError>) -> &str {
        slot.as_ref().map_or_else(|e| e.message.as_str(), |_| "ok")
    }

    fn parse(pattern: &[bool]) -> ParsedBatch<usize> {
        let mut batch = ParsedBatch::AllValid(Vec::new());
        for (i, valid) in pattern.iter().enumerate() {
            let parsed = if *valid {
                Ok(i)
            } else {
                Err(FieldError::new(format!("bad {i}")))
            };
            batch.push(pattern.len(), parsed);
        }
        batch
    }

    /// Assert that valid slots hold `expected(i)` and the others their own
    /// parse error.
    fn assert_merged(
        pattern: &[bool],
        slots: &[Option<FieldError>],
        res: Result<Vec<Result<Value, Error>>, Error>,
        expected: impl Fn(usize) -> String,
    ) {
        let valid_count = pattern.iter().filter(|v| **v).count();
        let out = merge_typed_batch_result(
            "T",
            slots.to_vec(),
            valid_count,
            res,
            &ErrorPolicy::default(),
        );
        assert_eq!(out.len(), pattern.len());
        for (i, slot) in out.iter().enumerate() {
            let want = if pattern[i] {
                expected(i)
            } else {
                format!("bad {i}")
            };
            assert_eq!(message(slot), want, "{pattern:?}[{i}]");
        }
    }

    /// Every valid/invalid sequence up to length 4, against every resolver
    /// outcome: each slot keeps its own result whatever the order.
    #[test]
    fn every_parse_sequence_keeps_slots_aligned() {
        for len in 0..=4usize {
            for mask in 0..1u32 << len {
                let pattern: Vec<bool> = (0..len).map(|i| mask & (1 << i) != 0).collect();
                let keys: Vec<usize> = (0..len).filter(|i| pattern[*i]).collect();
                match parse(&pattern) {
                    ParsedBatch::AllValid(valid) => {
                        assert_eq!(valid.len(), len);
                        assert_eq!(valid, keys);
                    }
                    ParsedBatch::AllInvalid(errors) => {
                        assert_eq!(keys, [] as [usize; 0]);
                        assert_eq!(errors.len(), len);
                        assert_ne!(len, 0);
                    }
                    ParsedBatch::Partial { valid, slots } => {
                        assert!(!keys.is_empty() && keys.len() < len);
                        assert_eq!(valid, keys);
                        let items = keys
                            .iter()
                            .map(|k| Err(Error::new(format!("key {k}"))))
                            .collect();
                        assert_merged(&pattern, &slots, Ok(items), |i| format!("key {i}"));
                        assert_merged(&pattern, &slots, Err(Error::new("down")), |_| {
                            "down".to_owned()
                        });
                        assert_merged(&pattern, &slots, Ok(Vec::new()), |_| {
                            format!(
                                "Entity resolver for \"T\" returned 0 results for {} representations",
                                keys.len()
                            )
                        });
                    }
                }
            }
        }
    }
}
