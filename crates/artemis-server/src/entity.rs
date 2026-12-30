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
use crate::error::{Error, ErrorPolicy, codes};
use crate::handler::{
    AsyncEntityBatchCtxFn, AsyncEntityCtxFn, AsyncTypedEntityBatchCtxFn, AsyncTypedEntityCtxFn,
};
use crate::join::{JoinDriver, JoinSlots};
use crate::local::IntoResolvedValue;
use crate::representation::FromRepresentation;
use crate::value::{FromValue, input_field};

#[cold]
#[inline(never)]
fn entity_timeout_error() -> FieldError {
    FieldError::new(artemis_core::timeout::REQUEST_TIMEOUT_MESSAGE)
        .with_extension("code", Value::from(artemis_core::codes::REQUEST_TIMEOUT))
}

#[inline]
fn map_entity_item<T: IntoResolvedValue, E: Into<Error>>(
    res: Result<T, E>,
    policy: &ErrorPolicy,
) -> Result<ResolvedValue, FieldError> {
    match res {
        Ok(v) => Ok(v.into_resolved_value()),
        Err(e) => Err(policy.map(e.into())),
    }
}

#[inline]
fn map_batch_results<T: IntoResolvedValue>(
    res: Result<Vec<Result<T, Error>>, Error>,
    policy: &ErrorPolicy,
) -> EntityBatchResult {
    let items = res.map_err(|e| policy.map(e))?;
    Ok(items
        .into_iter()
        .map(|item| map_entity_item(item, policy))
        .collect())
}

#[inline]
fn single_item_future<Fut, T>(fut: Fut, policy: &ErrorPolicy) -> BoxFuture<'_, EntityBatchResult>
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    Box::pin(fut.map(move |res| Ok(vec![map_entity_item(res, policy)])))
}

#[inline]
fn ready_err(err: Error, policy: &ErrorPolicy) -> BoxFuture<'static, EntityBatchResult> {
    Box::pin(std::future::ready(Ok(vec![Err(policy.map(err))])))
}

enum BatchShape {
    Empty,
    One(Representation),
    Many(Vec<Representation>),
}

#[inline]
fn classify_batch(mut representations: Vec<Representation>) -> BatchShape {
    match representations.len() {
        0 => BatchShape::Empty,
        1 => match representations.pop() {
            Some(rep) => BatchShape::One(rep),
            None => BatchShape::Empty,
        },
        _ => BatchShape::Many(representations),
    }
}

fn resolve_sync_batch<T: IntoResolvedValue>(
    ctx: EntityContext<'_>,
    shared: &Shared,
    representations: Vec<Representation>,
    mut resolve_one: impl FnMut(EntityCtx<'_>, Representation) -> Result<T, Error>,
) -> EntityBatchResult {
    let ctx = EntityCtx::new(ctx, shared);
    let cancellation = ctx.cancellation();
    let mut out = Vec::with_capacity(representations.len());
    for rep in representations {
        if cancellation.is_some_and(artemis_core::Cancellation::is_cancelled) {
            return Err(entity_timeout_error());
        }
        out.push(map_entity_item(resolve_one(ctx, rep), &shared.policy));
    }
    Ok(out)
}

fn resolve_try_async_batch<'a, Fut, T>(
    ctx: EntityContext<'a>,
    shared: &'a Shared,
    representations: Vec<Representation>,
    mut start: impl FnMut(EntityCtx<'_>, Representation) -> Result<Fut, Error>,
) -> BoxFuture<'a, EntityBatchResult>
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    let policy = &shared.policy;
    match classify_batch(representations) {
        BatchShape::Empty => Box::pin(std::future::ready(Ok(Vec::new()))),
        BatchShape::One(rep) => {
            let ctx = EntityCtx::new(ctx, shared);
            match start(ctx, rep) {
                Ok(fut) => single_item_future(fut, policy),
                Err(e) => ready_err(e, policy),
            }
        }
        BatchShape::Many(reps) => {
            let ctx = EntityCtx::new(ctx, shared);
            let slots: Vec<Slot<Fut>> = reps
                .into_iter()
                .map(|r| match start(ctx, r) {
                    Ok(fut) => Slot::Pending(Box::pin(fut)),
                    Err(e) => Slot::Ready(Err(policy.map(e))),
                })
                .collect();
            Box::pin(JoinAll::from_slots(slots, policy))
        }
    }
}

/// One representation at a time, synchronously.
pub(crate) struct EntityFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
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
        Box::pin(std::future::ready(resolve_sync_batch(
            ctx,
            &self.shared,
            representations,
            &self.f,
        )))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Ok(resolve_sync_batch(
            ctx,
            &self.shared,
            representations,
            &self.f,
        ))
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        resolve_try_async_batch(ctx, &self.shared, representations, |ctx, r| {
            Ok((self.f)(ctx, r))
        })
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        resolve_try_async_batch(ctx, &self.shared, representations, &self.f)
    }
}

/// Batch size above which [`JoinAll`] switches from a flat linear poll scan to
/// [`FuturesUnordered`] so staggered completions stay O(N) instead of O(N²).
const JOIN_ALL_UNORDERED_THRESHOLD: usize = 16;

pub(crate) enum Slot<Fut: Future> {
    Pending(Pin<Box<Fut>>),
    Ready(Result<ResolvedValue, FieldError>),
}

/// Associates a boxed child future with its output index inside
/// [`FuturesUnordered`] so completed results are stored in exact input order.
pub(crate) struct IndexedFuture<Fut> {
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

/// Slot storage for [`JoinAll`]: small batches (`<= 16`) use a flat linear scan
/// with zero waker-queue overhead; larger batches use [`FuturesUnordered`] so
/// staggered completions stay O(N) while preserving exact input order.
pub(crate) enum EntityJoinSlots<'a, Fut: Future> {
    Small {
        slots: Vec<Slot<Fut>>,
        policy: &'a ErrorPolicy,
    },
    Large {
        pending: FuturesUnordered<IndexedFuture<Fut>>,
        results: Vec<Option<Result<ResolvedValue, FieldError>>>,
        policy: &'a ErrorPolicy,
    },
}

impl<Fut, T, E> JoinSlots for EntityJoinSlots<'_, Fut>
where
    Fut: Future<Output = Result<T, E>>,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    type Output = EntityBatchResult;
    const NAME: &'static str = "JoinAll";

    fn poll_slots(&mut self, cx: &mut Context<'_>) -> bool {
        match self {
            Self::Small { slots, policy } => {
                let policy = *policy;
                let mut pending = false;
                for slot in slots.iter_mut() {
                    if let Slot::Pending(fut) = slot {
                        match fut.as_mut().poll(cx) {
                            Poll::Ready(res) => *slot = Slot::Ready(map_entity_item(res, policy)),
                            Poll::Pending => pending = true,
                        }
                    }
                }
                pending
            }
            Self::Large {
                pending,
                results,
                policy,
            } => {
                let policy = *policy;
                loop {
                    match Pin::new(&mut *pending).poll_next(cx) {
                        Poll::Ready(Some((index, res))) => {
                            results[index] = Some(map_entity_item(res, policy));
                        }
                        Poll::Ready(None) => return false,
                        Poll::Pending => return true,
                    }
                }
            }
        }
    }

    fn finish(self) -> EntityBatchResult {
        match self {
            Self::Small { slots, .. } => Ok(slots
                .into_iter()
                .map(|slot| match slot {
                    Slot::Ready(v) => v,
                    Slot::Pending(_) => unreachable!("JoinAll FinishReady with pending slot"),
                })
                .collect()),
            Self::Large { results, .. } => Ok(results
                .into_iter()
                .map(|res| {
                    res.unwrap_or_else(|| unreachable!("JoinAll FinishReady with missing slot"))
                })
                .collect()),
        }
    }
}

/// Polls every future of a batch until all are ready, mapping outputs directly
/// into `Result<ResolvedValue, FieldError>` without an intermediate `Vec`.
pub(crate) type JoinAll<'a, Fut> = JoinDriver<EntityJoinSlots<'a, Fut>>;

impl<'a, Fut: Future> JoinAll<'a, Fut> {
    #[inline]
    pub(crate) fn from_slots(slots: Vec<Slot<Fut>>, policy: &'a ErrorPolicy) -> Self {
        if slots.len() <= JOIN_ALL_UNORDERED_THRESHOLD {
            return Self::new(EntityJoinSlots::Small { slots, policy });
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
        Self::new(EntityJoinSlots::Large {
            pending,
            results,
            policy,
        })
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        match classify_batch(representations) {
            BatchShape::Empty => Box::pin(std::future::ready(Ok(Vec::new()))),
            BatchShape::One(rep) => Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let item =
                    map_entity_item(self.resolver.resolve(&ctx, rep).await, &self.shared.policy);
                Ok(vec![item])
            }),
            BatchShape::Many(reps) => Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let slots: Vec<Slot<_>> = reps
                    .into_iter()
                    .map(|r| Slot::Pending(Box::pin(self.resolver.resolve(&ctx, r))))
                    .collect();
                JoinAll::from_slots(slots, &self.shared.policy).await
            }),
        }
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
        Box::pin(fut.map(move |res| map_batch_results(res, policy)))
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
            map_batch_results((self.f)(&ctx, representations).await, &self.shared.policy)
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
            None => items.next().map(|item| map_entity_item(item, policy)),
        })
        .collect()
}

/// One typed representation at a time, synchronously.
pub(crate) struct TypedEntityFn<F, K> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _key: PhantomData<fn() -> K>,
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
        Box::pin(std::future::ready(resolve_sync_batch(
            ctx,
            &self.shared,
            representations,
            |ctx, r| K::from_representation_owned(r).and_then(|k| (self.f)(ctx, k)),
        )))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Ok(resolve_sync_batch(
            ctx,
            &self.shared,
            representations,
            |ctx, r| K::from_representation_owned(r).and_then(|k| (self.f)(ctx, k)),
        ))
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        resolve_try_async_batch(ctx, &self.shared, representations, |ctx, r| {
            K::from_representation_owned(r).map(|k| (self.f)(ctx, k))
        })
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        resolve_try_async_batch(ctx, &self.shared, representations, |ctx, r| {
            K::from_representation_owned(r).and_then(|k| (self.f)(ctx, k))
        })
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
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        match classify_batch(representations) {
            BatchShape::Empty => Box::pin(std::future::ready(Ok(Vec::new()))),
            BatchShape::One(rep) => match K::from_representation_owned(rep) {
                Ok(k) => Box::pin(async move {
                    let ctx = EntityCtx::new(ctx, &self.shared);
                    let item = map_entity_item((self.f)(&ctx, k).await, &self.shared.policy);
                    Ok(vec![item])
                }),
                Err(e) => ready_err(e, &self.shared.policy),
            },
            BatchShape::Many(reps) => Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let slots: Vec<Slot<_>> = reps
                    .into_iter()
                    .map(|r| match K::from_representation_owned(r) {
                        Ok(k) => Slot::Pending(Box::pin((self.f)(&ctx, k))),
                        Err(e) => Slot::Ready(Err(self.shared.policy.map(e))),
                    })
                    .collect();
                JoinAll::from_slots(slots, &self.shared.policy).await
            }),
        }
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
                Box::pin(fut.map(move |res| map_batch_results(res, policy)))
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
        match parse_typed_batch::<K>(representations, &self.shared.policy) {
            ParsedBatch::AllInvalid(errors) => all_invalid(errors),
            ParsedBatch::AllValid(keys) => Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                map_batch_results((self.f)(&ctx, keys).await, &self.shared.policy)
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
        let Some(v) = rep.get(&self.field) else {
            return KeyExtraction::Missing;
        };
        match K::from_value(v) {
            Ok(k) => KeyExtraction::Key(k),
            Err(e) if e.is_internal() => KeyExtraction::Error(e),
            Err(_) => KeyExtraction::Missing,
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
            Err(e) if e.is_internal() => KeyExtraction::Error(e),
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

/// The public error for a representation without (valid) key fields.
#[cold]
#[inline(never)]
pub fn missing_entity_key(type_name: &str) -> Error {
    Error::new(format!(
        "representation of {type_name} does not contain its key fields"
    ))
    .with_code(codes::BAD_USER_INPUT)
}

/// Key field `field` for a loader key projection: a public conversion error
/// counts as a missing key, an internal one passes through unchanged.
#[inline]
pub fn entity_key_field<T: FromValue>(
    rep: &Representation,
    type_name: &str,
    field: &str,
) -> Result<T, Error> {
    input_field(rep.fields(), type_name, field).map_err(|e| {
        if e.is_internal() {
            e
        } else {
            missing_entity_key(type_name)
        }
    })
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
                        Slot::Ready(Err(policy.map(missing_entity_key(type_name))))
                    }
                    KeyExtraction::Error(e) => Slot::Ready(Err(policy.map(e))),
                })
                .collect();
            return Box::pin(JoinAll::from_slots(slots, policy));
        }
        match parse_batch(representations, |r| match self.key.extract_owned(r) {
            KeyExtraction::Key(k) => Ok(k),
            KeyExtraction::Missing => Err(policy.map(missing_entity_key(type_name))),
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
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Waker;

    use artemis_core::{LocalContext, OrderedMap, RequestData, ResponseHeaderSink, SchemaBuilder};
    use artemis_parser as ast;

    use super::*;

    #[test]
    fn entity_fn_sync_batch_fast_path_maps_errors_and_matches_fallback() {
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

        let map: OrderedMap<String, Value> = [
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
