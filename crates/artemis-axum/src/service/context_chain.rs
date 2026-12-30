//! Context hook execution and multi-hook async chain state machine
//! (`spec/ContextHookChain.tla`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::{TimeoutBudget, TimeoutFuture, Timer, resolve_timeout};
use artemis_server::{Request, request_timeout_response};
use axum::response::Response;
use http::HeaderMap;
use http::request::Parts;

use super::GraphQLConfig;
use super::hooks::{
    AsyncBorrowedContextFn, AsyncContextFn, BorrowedContextHook, BoxFuture, ContextHook,
    ContextHooks,
};
use crate::extract::federated_tracing_request;
use crate::lifecycle::{
    Delivery, Event, MethodKind, Reply, Stage, TimeoutPolicy, clamp_request_budget,
};
use crate::params;
use crate::response::reclaim_headers;

/// Request parts captured during `prepare_request`: full `Parts` when context
/// hooks are registered, or only recycled `HeaderMap` + parsed trace header
/// on the zero-hook fast path.
pub(crate) enum RequestParts {
    Full(Box<Parts>),
    RecycledHeaders {
        headers: HeaderMap,
        federated_trace: Option<artemis_server::FederatedTracingRequest>,
    },
}

impl RequestParts {
    #[inline]
    pub(crate) fn into_headers(self) -> HeaderMap {
        match self {
            Self::Full(parts) => reclaim_headers(parts.headers),
            Self::RecycledHeaders { headers, .. } => headers,
        }
    }
}

/// Shared request-level parameters threaded through context hook execution.
#[derive(Clone, Copy)]
pub(crate) struct HookContext {
    pub(crate) method: MethodKind,
    pub(crate) stage: Stage,
    pub(crate) budget: Option<TimeoutBudget>,
    pub(crate) policy: TimeoutPolicy,
}

impl HookContext {
    #[inline]
    pub(crate) fn new(
        config: &GraphQLConfig,
        method: MethodKind,
        delivery: Delivery,
        budget: Option<TimeoutBudget>,
    ) -> Self {
        Self {
            method,
            stage: Stage::Decoded(delivery),
            budget,
            policy: config.timeout_policy(),
        }
    }

    #[inline]
    fn with_budget(self, budget: Option<TimeoutBudget>) -> Self {
        Self { budget, ..self }
    }
}

/// Outcome of running the context hook (or its timeout guard).
pub(crate) enum ContextResult {
    Ok(Request),
    Rejected(Response),
    TimedOut,
}

impl From<Result<Request, Response>> for ContextResult {
    #[inline]
    fn from(res: Result<Request, Response>) -> Self {
        match res {
            Ok(req) => Self::Ok(req),
            Err(resp) => Self::Rejected(resp),
        }
    }
}

/// Async context hook future: untimed single hooks poll their future directly
/// without an extra wrapper; timed hooks and multi-hook async chains yield
/// [`ContextResult`]; [`Done`](Self::Done) is terminal so completed or unwound
/// inner futures are dropped immediately and can never be re-polled.
pub(crate) enum ContextAsyncFuture {
    Untimed(BoxFuture<Result<Request, Response>>),
    Timed(BoxFuture<ContextResult>),
    Done,
}

impl Future for ContextAsyncFuture {
    type Output = ContextResult;

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(this, Self::Done) {
            Self::Untimed(mut fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    *this = Self::Untimed(fut);
                    Poll::Pending
                }
                Poll::Ready(res) => Poll::Ready(ContextResult::from(res)),
            },
            Self::Timed(mut fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    *this = Self::Timed(fut);
                    Poll::Pending
                }
                Poll::Ready(res) => Poll::Ready(res),
            },
            Self::Done => unreachable!("ContextAsyncFuture polled after completion"),
        }
    }
}

// `Done` is the common synchronous path and is unpacked immediately before any
// `.await`, so boxing it would add an unnecessary allocation on every request.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ContextStep {
    Done(Result<(Stage, Request), Response>, HeaderMap),
    Async {
        ctx: HookContext,
        fut: ContextAsyncFuture,
    },
}

/// Run the synchronous context hook prefix (and, if an async hook is reached,
/// await it) to produce the `Executing` stage, normalized `Request`, and any
/// reclaimed `HeaderMap` for the outgoing response.
pub(crate) async fn resolve_context(
    config: &GraphQLConfig,
    method: MethodKind,
    delivery: Delivery,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
) -> Result<(Stage, Request, HeaderMap), Response> {
    let ctx = HookContext::new(config, method, delivery, budget);
    match apply_context_start(config, ctx, parts, params) {
        ContextStep::Done(res, headers) => res.map(|(stage, req)| (stage, req, headers)),
        ContextStep::Async { ctx, fut } => {
            let hooked = fut.await;
            finish_context(ctx, hooked, HeaderMap::new())
                .map(|(stage, req)| (stage, req, HeaderMap::new()))
        }
    }
}

/// Narrow `request.deadline` and `request.timeout` against the active request
/// budget and endpoint/server timeout policy via [`clamp_request_budget`].
/// Never widens or drops an active budget (including per-event timeouts for
/// live SSE subscriptions), while preserving a stricter deadline or timeout
/// set by the context hook.
#[inline]
fn apply_request_budget(
    request: &mut Request,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
) {
    let clamped = clamp_request_budget(
        policy,
        budget.map(|b| b.deadline),
        request.deadline,
        request.timeout,
    );
    request.deadline = clamped.deadline;
    request.timeout = clamped.timeout;
}

/// Enforce transport-level invariants on `request` between hooks so a hook
/// replacing `Request` never exposes loosened `GET`/`HEAD` operation types or
/// a dropped endpoint/server timeout budget to subsequent hooks.
#[inline]
fn normalize_mid_chain_request(request: &mut Request, ctx: HookContext) {
    ctx.method.restrict(request);
    apply_request_budget(request, ctx.budget, ctx.policy);
}

/// Resolve the effective [`TimeoutBudget`] governing an upcoming async context
/// hook, combining any endpoint/server budget with any stricter deadline or
/// timeout set by earlier hooks in the chain.
#[inline]
fn resolve_step_budget(request: &Request, ctx: HookContext) -> Option<TimeoutBudget> {
    let clamped = clamp_request_budget(
        ctx.policy,
        ctx.budget.map(|b| b.deadline),
        request.deadline,
        request.timeout,
    );
    resolve_timeout(clamped.deadline, clamped.timeout).or(ctx.budget)
}

pub(crate) fn resolve_timer(config: &GraphQLConfig) -> Arc<dyn Timer> {
    config
        .server
        .timer()
        .cloned()
        .unwrap_or_else(crate::timer::transport_timer)
}

/// Trailing owned-`Parts` hook (if any) to run after all borrowed hooks succeed.
pub(crate) enum TailHook {
    None,
    Owned(ContextHook),
}

#[derive(Clone, Copy)]
enum TailHookRef<'a> {
    None,
    Owned(&'a ContextHook),
}

impl TailHook {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn as_ref(&self) -> TailHookRef<'_> {
        match self {
            Self::None => TailHookRef::None,
            Self::Owned(owned) => TailHookRef::Owned(owned),
        }
    }
}

/// Bundled state when the synchronous hook prefix stops at a borrowed async hook.
struct PendingBorrowedAsync {
    parts: Box<Parts>,
    borrowed: Arc<[BorrowedContextHook]>,
    next_index: usize,
    hook: Arc<AsyncBorrowedContextFn>,
    tail: TailHook,
    request: Request,
}

/// Outcome of synchronously advancing through a borrowed hook prefix (and any
/// trailing synchronous owned hook) without boxing or invoking the next async
/// hook.
#[allow(clippy::large_enum_variant)]
enum ChainStep {
    /// All hooks ran synchronously without consuming `parts` (or a borrowed
    /// hook rejected), so `parts.headers` may still be reclaimed.
    DoneWithParts {
        result: Result<Request, Response>,
        parts: Box<Parts>,
    },
    /// A trailing synchronous owned hook ran and consumed `parts`.
    DoneConsumed(Result<Request, Response>),
    /// Reached an asynchronous borrowed hook (not yet invoked).
    ReadyBorrowedAsync(PendingBorrowedAsync),
    /// Reached a trailing asynchronous owned hook (not yet invoked).
    ReadyOwnedAsync {
        parts: Box<Parts>,
        hook: Arc<AsyncContextFn>,
        request: Request,
    },
}

/// Advance synchronously through `borrowed[start..]` and (if all succeed) any
/// synchronous `tail` hook, stopping at the first error or the first
/// asynchronous hook without invoking that async hook yet.
#[deny(clippy::wildcard_enum_match_arm)]
fn advance_sync_borrowed(
    ctx: HookContext,
    parts: Box<Parts>,
    borrowed: &Arc<[BorrowedContextHook]>,
    start: usize,
    tail: TailHookRef<'_>,
    mut request: Request,
) -> ChainStep {
    let mut index = start;
    while let Some(hook) = borrowed.get(index) {
        match hook {
            BorrowedContextHook::Sync(f) => match f(&parts, request) {
                Ok(mut next) => {
                    normalize_mid_chain_request(&mut next, ctx);
                    request = next;
                    index += 1;
                }
                Err(response) => {
                    return ChainStep::DoneWithParts {
                        result: Err(response),
                        parts,
                    };
                }
            },
            BorrowedContextHook::Async(hook) => {
                return ChainStep::ReadyBorrowedAsync(PendingBorrowedAsync {
                    parts,
                    borrowed: Arc::clone(borrowed),
                    next_index: index + 1,
                    hook: Arc::clone(hook),
                    tail: match tail {
                        TailHookRef::None => TailHook::None,
                        TailHookRef::Owned(owned) => TailHook::Owned(owned.clone()),
                    },
                    request,
                });
            }
        }
    }
    match tail {
        TailHookRef::None => ChainStep::DoneWithParts {
            result: Ok(request),
            parts,
        },
        TailHookRef::Owned(owned) => match owned {
            ContextHook::Sync(f) => ChainStep::DoneConsumed(f(*parts, request)),
            ContextHook::Async(hook) => ChainStep::ReadyOwnedAsync {
                parts,
                hook: Arc::clone(hook),
                request,
            },
        },
    }
}

/// Result of an async hook (or chain) that ran under the `enforced` budget.
///
/// Clamps the returned request to the enforced deadline, so execution keeps
/// consuming that budget instead of restarting a tightened `request.timeout`
/// (or losing it, if the hook replaced the request).
#[inline]
fn finish_enforced_hook(
    result: Result<Request, Response>,
    enforced: Option<TimeoutBudget>,
) -> ContextResult {
    match result {
        Ok(mut request) => {
            if let Some(TimeoutBudget { deadline, .. }) = enforced {
                request.deadline = Some(request.deadline.map_or(deadline, |d| d.min(deadline)));
            }
            ContextResult::Ok(request)
        }
        Err(response) => ContextResult::Rejected(response),
    }
}

/// Explicit inner timer state for mid-chain tightened deadlines inside
/// [`ContextChainFuture`] (strictly tighter than any outer `TimeoutFuture`).
pub(crate) enum ChainTimer {
    /// No mid-chain deadline strictly tighter than the outer timeout budget.
    None,
    /// A tighter deadline is active; sleep will be armed lazily on `Poll::Pending`.
    Unarmed { budget: TimeoutBudget },
    /// A sleep future is armed for the tightened deadline.
    Armed {
        budget: TimeoutBudget,
        sleep: BoxFuture<()>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChainTimerCheck {
    Active,
    Expired,
}

impl ChainTimer {
    /// The mid-chain budget this timer enforces, if any.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn budget(&self) -> Option<TimeoutBudget> {
        match self {
            Self::None => None,
            Self::Unarmed { budget } | Self::Armed { budget, .. } => Some(*budget),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_before_inner(&mut self, cx: &mut Context<'_>) -> ChainTimerCheck {
        match self {
            Self::None => ChainTimerCheck::Active,
            Self::Unarmed { budget } => {
                if budget.is_expired() {
                    ChainTimerCheck::Expired
                } else {
                    ChainTimerCheck::Active
                }
            }
            Self::Armed { budget, sleep } => {
                if budget.is_expired() || sleep.as_mut().poll(cx).is_ready() {
                    ChainTimerCheck::Expired
                } else {
                    ChainTimerCheck::Active
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn arm_on_pending(self, timer: &Arc<dyn Timer>, cx: &mut Context<'_>) -> Result<Self, ()> {
        match self {
            Self::None => Ok(Self::None),
            Self::Unarmed { budget } => {
                if budget.is_expired() {
                    return Err(());
                }
                let rem = budget.remaining().min(budget.duration);
                if rem.is_zero() {
                    return Err(());
                }
                let mut sleep = timer.sleep(rem);
                if sleep.as_mut().poll(cx).is_ready() {
                    return Err(());
                }
                Ok(Self::Armed { budget, sleep })
            }
            Self::Armed { budget, sleep } => {
                if budget.is_expired() {
                    Err(())
                } else {
                    Ok(Self::Armed { budget, sleep })
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn narrow(
        self,
        outer_deadline: Option<std::time::Instant>,
        step_budget: Option<TimeoutBudget>,
    ) -> Self {
        let Some(sb) = step_budget else {
            return self;
        };
        if outer_deadline.is_some_and(|outer| sb.deadline >= outer) {
            return self;
        }
        match self {
            Self::None => Self::Unarmed { budget: sb },
            Self::Unarmed { budget } => {
                if sb.deadline < budget.deadline {
                    Self::Unarmed { budget: sb }
                } else {
                    Self::Unarmed { budget }
                }
            }
            Self::Armed { budget, sleep } => {
                if sb.deadline < budget.deadline {
                    Self::Unarmed { budget: sb }
                } else {
                    Self::Armed { budget, sleep }
                }
            }
        }
    }
}

/// Explicit poll state machine for an in-flight asynchronous context hook chain.
pub(crate) enum ChainState {
    /// Polling a borrowed async hook with more hooks (borrowed or owned)
    /// remaining after it.
    PollingBorrowed {
        parts: Box<Parts>,
        borrowed: Arc<[BorrowedContextHook]>,
        next_index: usize,
        tail: TailHook,
        fut: BoxFuture<Result<Request, Response>>,
    },
    /// Polling the final async hook in the chain (either the last borrowed
    /// hook or the trailing owned-`Parts` hook); `parts` is no longer needed.
    PollingLast {
        fut: BoxFuture<Result<Request, Response>>,
    },
    /// Terminal state (completed, rejected, timed out, or moved out during a poll step).
    Done,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn start_borrowed_async_state(pending: PendingBorrowedAsync) -> ChainState {
    let PendingBorrowedAsync {
        parts,
        borrowed,
        next_index,
        hook,
        tail,
        request,
    } = pending;
    let fut = hook(&parts, request);
    match tail {
        TailHook::None if next_index >= borrowed.len() => ChainState::PollingLast { fut },
        TailHook::None | TailHook::Owned(_) => ChainState::PollingBorrowed {
            parts,
            borrowed,
            next_index,
            tail,
            fut,
        },
    }
}

/// Future driving a multi-hook context chain once an asynchronous hook is
/// reached, enforcing mid-chain tightened deadlines and endpoint invariants
/// across hook boundaries.
pub(crate) struct ContextChainFuture {
    pub(crate) ctx: HookContext,
    /// Budget of the `TimeoutFuture` wrapping the whole chain: the endpoint or
    /// server budget, or a stricter one set by the synchronous hook prefix.
    pub(crate) outer_budget: Option<TimeoutBudget>,
    pub(crate) timer: Arc<dyn Timer>,
    pub(crate) chain_timer: ChainTimer,
    pub(crate) state: ChainState,
}

impl ContextChainFuture {
    /// Advance the chain after a borrowed async hook resolved `Ok(request)`.
    /// Returns `Some(result)` if the chain completed, rejected, or timed out,
    /// or `None` after installing the next async hook state and narrowed timer.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn advance_after_borrowed_ok(
        &mut self,
        parts: Box<Parts>,
        borrowed: &Arc<[BorrowedContextHook]>,
        next_index: usize,
        tail: TailHookRef<'_>,
        mut request: Request,
        chain_timer: ChainTimer,
    ) -> Option<ContextResult> {
        // A `chain_timer` is always strictly tighter than `outer_budget`, which
        // is itself at least as tight as any endpoint budget.
        let enforced = chain_timer.budget().or(self.outer_budget);
        let step_ctx = self.ctx.with_budget(enforced);
        normalize_mid_chain_request(&mut request, step_ctx);
        match advance_sync_borrowed(step_ctx, parts, borrowed, next_index, tail, request) {
            ChainStep::DoneWithParts { result, parts: _ } | ChainStep::DoneConsumed(result) => {
                Some(finish_enforced_hook(result, enforced))
            }
            ChainStep::ReadyBorrowedAsync(pending) => {
                let step_budget = resolve_step_budget(&pending.request, step_ctx);
                if step_budget.is_some_and(TimeoutBudget::is_expired) {
                    return Some(ContextResult::TimedOut);
                }
                self.chain_timer =
                    chain_timer.narrow(self.outer_budget.map(|b| b.deadline), step_budget);
                self.state = start_borrowed_async_state(pending);
                None
            }
            ChainStep::ReadyOwnedAsync {
                parts,
                hook,
                request,
            } => {
                let step_budget = resolve_step_budget(&request, step_ctx);
                if step_budget.is_some_and(TimeoutBudget::is_expired) {
                    return Some(ContextResult::TimedOut);
                }
                self.chain_timer =
                    chain_timer.narrow(self.outer_budget.map(|b| b.deadline), step_budget);
                self.state = ChainState::PollingLast {
                    fut: hook(*parts, request),
                };
                None
            }
        }
    }
}

impl Future for ContextChainFuture {
    type Output = ContextResult;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let state = std::mem::replace(&mut this.state, ChainState::Done);
            let mut chain_timer = std::mem::replace(&mut this.chain_timer, ChainTimer::None);
            match state {
                ChainState::PollingBorrowed {
                    parts,
                    borrowed,
                    next_index,
                    tail,
                    mut fut,
                } => {
                    match chain_timer.poll_before_inner(cx) {
                        ChainTimerCheck::Expired => return Poll::Ready(ContextResult::TimedOut),
                        ChainTimerCheck::Active => {}
                    }
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => match chain_timer.arm_on_pending(&this.timer, cx) {
                            Ok(armed) => {
                                this.chain_timer = armed;
                                this.state = ChainState::PollingBorrowed {
                                    parts,
                                    borrowed,
                                    next_index,
                                    tail,
                                    fut,
                                };
                                return Poll::Pending;
                            }
                            Err(()) => return Poll::Ready(ContextResult::TimedOut),
                        },
                        Poll::Ready(Err(response)) => {
                            return Poll::Ready(ContextResult::Rejected(response));
                        }
                        Poll::Ready(Ok(request)) => {
                            // Release the completed hook before starting the next.
                            drop(fut);
                            if let Some(done) = this.advance_after_borrowed_ok(
                                parts,
                                &borrowed,
                                next_index,
                                tail.as_ref(),
                                request,
                                chain_timer,
                            ) {
                                return Poll::Ready(done);
                            }
                        }
                    }
                }
                ChainState::PollingLast { mut fut } => {
                    match chain_timer.poll_before_inner(cx) {
                        ChainTimerCheck::Expired => return Poll::Ready(ContextResult::TimedOut),
                        ChainTimerCheck::Active => {}
                    }
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => match chain_timer.arm_on_pending(&this.timer, cx) {
                            Ok(armed) => {
                                this.chain_timer = armed;
                                this.state = ChainState::PollingLast { fut };
                                return Poll::Pending;
                            }
                            Err(()) => return Poll::Ready(ContextResult::TimedOut),
                        },
                        Poll::Ready(result) => {
                            let enforced = chain_timer.budget().or(this.outer_budget);
                            return Poll::Ready(finish_enforced_hook(result, enforced));
                        }
                    }
                }
                ChainState::Done => {
                    unreachable!("ContextChainFuture polled after completion")
                }
            }
        }
    }
}

/// Outlined and boxed so multi-hook async chain state never bloats the common
/// zero-hook or sync-hook request futures.
#[cold]
fn context_chain_boxed(chain: ContextChainFuture) -> BoxFuture<ContextResult> {
    Box::pin(chain)
}

#[cold]
fn timeout_context_chain_boxed(
    chain: ContextChainFuture,
    budget: TimeoutBudget,
    timer: Option<Arc<dyn Timer>>,
) -> BoxFuture<ContextResult> {
    Box::pin(async move {
        match TimeoutFuture::new(chain, budget, timer).await {
            Ok(res) => res,
            Err(_) => ContextResult::TimedOut,
        }
    })
}

#[cold]
fn timeout_context_hook_boxed(
    inner: BoxFuture<Result<Request, Response>>,
    budget: TimeoutBudget,
    timer: Option<Arc<dyn Timer>>,
) -> BoxFuture<ContextResult> {
    Box::pin(async move {
        match TimeoutFuture::new(inner, budget, timer).await {
            Ok(res) => finish_enforced_hook(res, Some(budget)),
            Err(_) => ContextResult::TimedOut,
        }
    })
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn expect_full_parts(parts: RequestParts) -> Box<Parts> {
    match parts {
        RequestParts::Full(parts) => parts,
        RequestParts::RecycledHeaders { .. } => {
            unreachable!("parts retained whenever a context hook is set")
        }
    }
}

fn finish_async_context_step(
    config: &GraphQLConfig,
    ctx: HookContext,
    parts: Box<Parts>,
    request: Request,
    make_fut: impl FnOnce(Box<Parts>, Request) -> BoxFuture<Result<Request, Response>>,
) -> ContextStep {
    if let Some(rem) = resolve_step_budget(&request, ctx) {
        if rem.is_expired() {
            return ContextStep::Done(
                finish_context(ctx, ContextResult::TimedOut, reclaim_headers(parts.headers)),
                HeaderMap::new(),
            );
        }
        let timer = Some(resolve_timer(config));
        let inner = make_fut(parts, request);
        ContextStep::Async {
            ctx,
            fut: ContextAsyncFuture::Timed(timeout_context_hook_boxed(inner, rem, timer)),
        }
    } else {
        ContextStep::Async {
            ctx,
            fut: ContextAsyncFuture::Untimed(make_fut(parts, request)),
        }
    }
}

fn finish_async_chain_step(
    config: &GraphQLConfig,
    ctx: HookContext,
    pending: PendingBorrowedAsync,
) -> ContextStep {
    let step_budget = resolve_step_budget(&pending.request, ctx);
    if step_budget.is_some_and(TimeoutBudget::is_expired) {
        return ContextStep::Done(
            finish_context(
                ctx,
                ContextResult::TimedOut,
                reclaim_headers(pending.parts.headers),
            ),
            HeaderMap::new(),
        );
    }
    let timer = resolve_timer(config);
    let chain_state = start_borrowed_async_state(pending);
    let chain = ContextChainFuture {
        ctx,
        outer_budget: step_budget,
        timer: Arc::clone(&timer),
        chain_timer: ChainTimer::None,
        state: chain_state,
    };
    let fut = match step_budget {
        Some(rem) => {
            ContextAsyncFuture::Timed(timeout_context_chain_boxed(chain, rem, Some(timer)))
        }
        None => ContextAsyncFuture::Timed(context_chain_boxed(chain)),
    };
    ContextStep::Async { ctx, fut }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn run_borrowed_start(
    config: &GraphQLConfig,
    ctx: HookContext,
    parts: Box<Parts>,
    borrowed: &Arc<[BorrowedContextHook]>,
    tail: TailHookRef<'_>,
    request: Request,
) -> ContextStep {
    match advance_sync_borrowed(ctx, parts, borrowed, 0, tail, request) {
        ChainStep::DoneWithParts { result, parts } => {
            let headers = match &result {
                Ok(_) => reclaim_headers(parts.headers),
                Err(_) => HeaderMap::new(),
            };
            ContextStep::Done(
                finish_context(ctx, ContextResult::from(result), HeaderMap::new()),
                headers,
            )
        }
        ChainStep::DoneConsumed(result) => ContextStep::Done(
            finish_context(ctx, ContextResult::from(result), HeaderMap::new()),
            HeaderMap::new(),
        ),
        ChainStep::ReadyBorrowedAsync(pending) => match pending.tail {
            TailHook::None if pending.next_index >= pending.borrowed.len() => {
                let PendingBorrowedAsync {
                    parts,
                    hook,
                    request,
                    ..
                } = pending;
                finish_async_context_step(config, ctx, parts, request, move |parts, request| {
                    hook(&parts, request)
                })
            }
            TailHook::None | TailHook::Owned(_) => finish_async_chain_step(config, ctx, pending),
        },
        ChainStep::ReadyOwnedAsync {
            parts,
            hook,
            request,
        } => finish_async_context_step(config, ctx, parts, request, |parts, request| {
            hook(*parts, request)
        }),
    }
}

#[inline]
pub(crate) fn apply_context_start(
    config: &GraphQLConfig,
    ctx: HookContext,
    parts: RequestParts,
    params: params::Params,
) -> ContextStep {
    if matches!(config.context, ContextHooks::None) {
        let (headers, federated_trace) = match parts {
            RequestParts::RecycledHeaders {
                headers,
                federated_trace,
            } => (headers, federated_trace),
            RequestParts::Full(parts) => {
                let trace = config
                    .server
                    .has_federated_tracing()
                    .then(|| federated_tracing_request(&parts.headers))
                    .flatten();
                (reclaim_headers(parts.headers), trace)
            }
        };
        let mut request = params.into_request();
        if let Some(trace) = federated_trace {
            request.data.insert(trace);
        }
        let stage = ctx.stage.on(Event::Context(true));
        ctx.method.restrict(&mut request);
        apply_request_budget(&mut request, ctx.budget, ctx.policy);
        return ContextStep::Done(Ok((stage, request)), headers);
    }
    apply_context_hooks_start(config, ctx, parts, params)
}

#[inline(never)]
#[deny(clippy::wildcard_enum_match_arm)]
fn apply_context_hooks_start(
    config: &GraphQLConfig,
    ctx: HookContext,
    parts: RequestParts,
    params: params::Params,
) -> ContextStep {
    let parts = expect_full_parts(parts);
    let mut request = attach_federated_trace(config, &parts.headers, params.into_request());
    ctx.method.restrict(&mut request);
    apply_request_budget(&mut request, ctx.budget, ctx.policy);
    match &config.context {
        ContextHooks::None => unreachable!("handled inline in apply_context_start"),
        ContextHooks::Owned(owned) => match owned {
            ContextHook::Sync(hook) => {
                let hooked = hook(*parts, request);
                ContextStep::Done(
                    finish_context(ctx, ContextResult::from(hooked), HeaderMap::new()),
                    HeaderMap::new(),
                )
            }
            ContextHook::Async(hook) => {
                finish_async_context_step(config, ctx, parts, request, |p, req| hook(*p, req))
            }
        },
        ContextHooks::Borrowed(borrowed) => {
            run_borrowed_start(config, ctx, parts, borrowed, TailHookRef::None, request)
        }
        ContextHooks::BorrowedThenOwned { borrowed, owned } => run_borrowed_start(
            config,
            ctx,
            parts,
            borrowed,
            TailHookRef::Owned(owned),
            request,
        ),
    }
}

fn attach_federated_trace(
    config: &GraphQLConfig,
    headers: &http::HeaderMap,
    request: Request,
) -> Request {
    if config.server.has_federated_tracing()
        && let Some(trace) = federated_tracing_request(headers)
    {
        return request.data(trace);
    }
    request
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn finish_context(
    ctx: HookContext,
    hooked: ContextResult,
    headers: HeaderMap,
) -> Result<(Stage, Request), Response> {
    match hooked {
        ContextResult::Ok(mut request) => {
            let stage = ctx.stage.on(Event::Context(true));
            // Again after the hook, which may have replaced the request.
            ctx.method.restrict(&mut request);
            apply_request_budget(&mut request, ctx.budget, ctx.policy);
            Ok((stage, request))
        }
        ContextResult::Rejected(response) => {
            let _ = ctx.stage.on(Event::Context(false));
            Err(response)
        }
        ContextResult::TimedOut => {
            let Stage::Done(reply @ Reply::ContextTimeout) = ctx.stage.on(Event::ContextTimedOut)
            else {
                unreachable!("context timeout must end in Reply::ContextTimeout");
            };
            Err(crate::response::reply_response_with_headers(
                reply,
                &request_timeout_response(),
                headers,
            ))
        }
    }
}
