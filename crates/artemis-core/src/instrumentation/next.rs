//! Continuation (`Next*`) wrapper types driving instrumentation onion chains.

use std::cell::Cell;
use std::future::Future;
use std::sync::Arc;

use artemis_parser as ast;

use crate::error::{GraphQLError, SourceLocation};
use crate::executor::ExecutionResponse;
use crate::resolver::{BoxFuture, ResolveFuture};
use crate::subscription::EventStream;
use crate::validation::validate_with_source_flags;
use crate::value::Value;

#[cfg(doc)]
use super::FieldWrapper;
use super::{
    DocumentCacheEvent, DocumentCacheStatus, ExecuteAction, ExecuteContext, ExecuteHooksRange,
    FieldLayer, FieldWrapContext, Instrumentation, InstrumentationPhases, NextFieldDispatch,
    ParseContext, ParseResult, ParseValidationState, RequestStates, SubscribeContext,
    ValidateContext, ValidateResult, ValidationCacheability, document_cache_transition,
    field_depth_of_path, has_matching_inner_wrapper, next_field_dispatch, next_slot_with_phase,
    run_field_layer_async, run_field_layer_eager, slot_has_field_callbacks, slot_has_phase,
};

/// Continuation invoking the next [`Instrumentation::wrap_parse`] layer or the
/// default GraphQL parser.
pub struct NextParse<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) index: usize,
    pub(super) parse_mask: u64,
    pub(super) parse_options: &'a ast::ParseOptions,
    pub(super) validation: &'a Cell<ParseValidationState>,
    pub(super) document_cache: &'a Cell<DocumentCacheStatus>,
}

impl<'a> NextParse<'a> {
    #[inline]
    pub(crate) fn record_document_cache(&self, event: DocumentCacheEvent) {
        let next = document_cache_transition(self.document_cache.get(), event);
        self.document_cache.set(next);
    }

    /// Invoke the next parse wrapper or the default parser.
    pub fn run(self, mut ctx: ParseContext<'a>) -> ParseResult {
        let idx = next_slot_with_phase(
            self.instrumentations,
            self.states,
            self.parse_mask,
            self.index,
            InstrumentationPhases::PARSE,
        );
        if idx >= self.instrumentations.len() {
            let result =
                match ast::parse_with_options(ctx.source, *self.parse_options).into_result() {
                    Ok(doc) => ParseResult::Parsed(Arc::new(doc)),
                    Err(parse_errs) => ParseResult::Errors(
                        parse_errs
                            .iter()
                            .map(GraphQLError::from_parse_error)
                            .collect(),
                    ),
                };
            debug_assert!(
                result.is_ok() || !result.errors().is_empty(),
                "a failed default parse must report at least one error"
            );
            let mut state = self.validation.take();
            state.on_default_parse(result.is_ok());
            self.validation.set(state);
            return result;
        }
        let inst = &self.instrumentations[idx];
        inst.on_parse_start(ctx.source);
        ctx.request_state = self.states.get(idx);
        let mut result = inst.wrap_parse(
            ctx,
            NextParse {
                instrumentations: self.instrumentations,
                states: self.states,
                index: idx + 1,
                parse_mask: self.parse_mask,
                parse_options: self.parse_options,
                validation: self.validation,
                document_cache: self.document_cache,
            },
        );
        result.normalize_empty_errors();
        let mut state = self.validation.take();
        state.on_hook_return(idx, &result);
        self.validation.set(state);
        inst.on_parse_end(result.errors());
        result
    }
}

/// Whether instrumentation `index` must run during validation when an outer
/// parse hook at `validated_by` returned [`ParseResult::Validated`].
///
/// - The cache layer itself (`index == validated_by`) is skipped on its own hit.
/// - Layers without [`InstrumentationPhases::VALIDATE`] are always skipped.
/// - Any layer *outer* to the cache (`index < validated_by`) runs because the
///   cache could not observe its errors when storing the entry.
/// - Any layer *inner* to the cache (`index > validated_by`) runs iff it is
///   [`ValidationCacheability::PerRequest`]; [`ValidationCacheability::DocumentOnly`]
///   layers already passed before the entry was stored.
#[inline]
pub(crate) fn needs_cached_validate(
    index: usize,
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    validate_mask: u64,
    validated_by: usize,
) -> bool {
    if index == validated_by {
        return false;
    }
    if !slot_has_phase(
        instrumentations,
        states,
        validate_mask,
        index,
        InstrumentationPhases::VALIDATE,
    ) {
        return false;
    }
    index < validated_by
        || instrumentations[index].validation_cacheability() == ValidationCacheability::PerRequest
}

/// Continuation invoking the next [`Instrumentation::wrap_validate`] layer or
/// the built-in GraphQL validator.
pub struct NextValidate<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) index: usize,
    pub(super) validate_mask: u64,
    pub(super) validated_by: Option<usize>,
}

impl<'a> NextValidate<'a> {
    /// Invoke the next validation wrapper or the built-in validator.
    pub fn run(self, mut ctx: ValidateContext<'a>) -> ValidateResult {
        let mut idx = next_slot_with_phase(
            self.instrumentations,
            self.states,
            self.validate_mask,
            self.index,
            InstrumentationPhases::VALIDATE,
        );
        if let Some(cache_idx) = self.validated_by {
            while idx < self.instrumentations.len()
                && !needs_cached_validate(
                    idx,
                    self.instrumentations,
                    self.states,
                    self.validate_mask,
                    cache_idx,
                )
            {
                idx = next_slot_with_phase(
                    self.instrumentations,
                    self.states,
                    self.validate_mask,
                    idx + 1,
                    InstrumentationPhases::VALIDATE,
                );
            }
        }
        if idx >= self.instrumentations.len() {
            if self.validated_by.is_some() {
                return ValidateResult::ok();
            }
            let (errors, saw) = validate_with_source_flags(ctx.schema, ctx.document, ctx.source);
            return ValidateResult {
                errors,
                saw_incremental: Some(saw),
            };
        }
        let inst = &self.instrumentations[idx];
        let schema = ctx.schema;
        let document = ctx.document;
        inst.on_validate_start(schema, document);
        ctx.request_state = self.states.get(idx);
        let mut result = inst.wrap_validate(
            ctx,
            NextValidate {
                instrumentations: self.instrumentations,
                states: self.states,
                index: idx + 1,
                validate_mask: self.validate_mask,
                validated_by: self.validated_by,
            },
        );
        inst.on_validate_end(schema, document, &mut result.errors);
        result
    }
}

pub(crate) trait DynSubscribeBase<'a>: Send {
    fn call(
        &mut self,
        ctx: SubscribeContext<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>>;
}

pub(super) struct FnSubscribeBase<F>(pub(super) Option<F>);

impl<'a, F, Fut> DynSubscribeBase<'a> for FnSubscribeBase<F>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: Future<Output = Result<EventStream, ExecutionResponse>> + Send + 'a,
{
    fn call(
        &mut self,
        _ctx: SubscribeContext<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        let f = self.0.take().expect("NextSubscribe::run called once");
        Box::pin(f())
    }
}

/// Continuation invoking the next [`Instrumentation::wrap_subscribe`] layer or
/// the subscription resolver (`CreateSourceEventStream`).
pub struct NextSubscribe<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) index: usize,
    pub(super) subscribe_mask: u64,
    pub(super) base: &'a mut dyn DynSubscribeBase<'a>,
}

impl<'a> NextSubscribe<'a> {
    /// Invoke the next subscribe wrapper or the underlying subscribe resolver.
    pub fn run(
        self,
        mut ctx: SubscribeContext<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        let idx = next_slot_with_phase(
            self.instrumentations,
            self.states,
            self.subscribe_mask,
            self.index,
            InstrumentationPhases::SUBSCRIBE,
        );
        if idx >= self.instrumentations.len() {
            return self.base.call(ctx);
        }
        let inst = &self.instrumentations[idx];
        ctx.request_state = self.states.get(idx);
        inst.wrap_subscribe(
            ctx,
            NextSubscribe {
                instrumentations: self.instrumentations,
                states: self.states,
                index: idx + 1,
                subscribe_mask: self.subscribe_mask,
                base: self.base,
            },
        )
    }
}

pub(crate) trait DynExecuteBase<'a>: Send {
    fn call(&mut self, ctx: ExecuteContext<'a>) -> BoxFuture<'a, ExecutionResponse>;
}

pub(super) struct FnExecuteBase<F>(pub(super) Option<F>);

impl<'a, F, Fut> DynExecuteBase<'a> for FnExecuteBase<F>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: Future<Output = ExecutionResponse> + Send + 'a,
{
    fn call(&mut self, _ctx: ExecuteContext<'a>) -> BoxFuture<'a, ExecutionResponse> {
        let f = self.0.take().expect("NextExecute::run called once");
        Box::pin(f())
    }
}

/// Continuation invoking the next [`Instrumentation::wrap_execute`] layer or
/// the GraphQL operation executor.
pub struct NextExecute<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) index: usize,
    pub(super) execute_mask: u64,
    pub(super) base: &'a mut dyn DynExecuteBase<'a>,
    pub(super) commit: &'a crate::executor::ExecuteCommit,
}

impl<'a> NextExecute<'a> {
    pub(crate) fn new(
        instrumentations: &'a [Arc<dyn Instrumentation>],
        states: &'a RequestStates,
        index: usize,
        execute_mask: u64,
        base: &'a mut dyn DynExecuteBase<'a>,
        commit: &'a crate::executor::ExecuteCommit,
    ) -> Self {
        Self {
            instrumentations,
            states,
            index,
            execute_mask,
            base,
            commit,
        }
    }

    pub(crate) fn into_base(self) -> &'a mut dyn DynExecuteBase<'a> {
        self.base
    }

    /// Invoke the next execute wrapper or the underlying executor.
    pub fn run(self, mut ctx: ExecuteContext<'a>) -> BoxFuture<'a, ExecutionResponse> {
        let instrumentations = self.instrumentations;
        let states = self.states;
        let execute_mask = self.execute_mask;
        let commit = self.commit;
        let cancellation = ctx.info.data.get::<crate::timeout::Cancellation>();
        let first = next_slot_with_phase(
            instrumentations,
            states,
            execute_mask,
            self.index,
            InstrumentationPhases::EXECUTE,
        );
        if first >= instrumentations.len() {
            if commit.abort_if_cancelled(cancellation) {
                return Box::pin(std::future::ready(
                    crate::timeout::request_timeout_response(),
                ));
            }
            return self.base.call(ctx);
        }
        let mut base = self.base;
        Box::pin(async move {
            if commit.abort_if_cancelled(cancellation) {
                return crate::timeout::request_timeout_response();
            }
            let mut guard =
                ExecuteHooksRange::new(ctx.info, instrumentations, states, first, execute_mask);
            let mut i = first;
            while i < instrumentations.len() {
                guard.enter(i);
                ctx.info.request_state = states.get(i);
                let next = NextExecute {
                    instrumentations,
                    states,
                    index: i + 1,
                    execute_mask,
                    base,
                    commit,
                };
                match instrumentations[i].wrap_execute(ctx, next) {
                    ExecuteAction::Continue(returned_ctx, returned_next) => {
                        ctx = returned_ctx;
                        base = returned_next.base;
                    }
                    ExecuteAction::Respond(resp) => {
                        return commit.settle_nested_guard(cancellation, guard, resp);
                    }
                    ExecuteAction::Future(fut) => {
                        let resp = fut.await;
                        return commit.settle_nested_guard(cancellation, guard, resp);
                    }
                }
                // `wrap_execute` may have crossed the deadline: start neither
                // the next layer nor the base.
                if commit.abort_if_cancelled(cancellation) {
                    drop(guard);
                    return crate::timeout::request_timeout_response();
                }
                i = next_slot_with_phase(
                    instrumentations,
                    states,
                    execute_mask,
                    i + 1,
                    InstrumentationPhases::EXECUTE,
                );
            }
            let resp = base.call(ctx).await;
            commit.settle_nested_guard(cancellation, guard, resp)
        })
    }
}

pub(crate) trait DynFieldBase: Send {
    /// `true` when [`Self::resolve`] is guaranteed to return a ready
    /// [`ResolveFuture`] without suspending (e.g., default property
    /// lookup or built-in introspection).
    #[inline]
    fn is_always_sync(&self) -> bool {
        false
    }

    fn resolve<'b>(&'b mut self, ctx: FieldWrapContext<'b>) -> ResolveFuture<'b>;

    fn resolve_with_parent<'b>(
        &'b mut self,
        ctx: FieldWrapContext<'b>,
        parent: Value,
    ) -> ResolveFuture<'b> {
        let this = self;
        ResolveFuture::pending(async move {
            let parent = parent;
            let ctx = ctx.reborrow_with_parent(&parent);
            this.resolve(ctx).await
        })
    }
}

/// Continuation invoking the next [`FieldWrapper`] or the underlying field
/// resolver (custom resolver, introspection resolver, or default property
/// lookup).
pub struct NextField<'a> {
    pub(super) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(super) states: &'a RequestStates,
    pub(super) index: usize,
    pub(super) field_mask: u64,
    pub(super) field_cb_mask: u64,
    pub(super) location: Option<SourceLocation>,
    pub(super) base: &'a mut (dyn DynFieldBase + 'a),
}

impl<'a> NextField<'a> {
    /// Invoke the next field wrapper or the underlying field resolver.
    #[inline]
    pub fn resolve(self, ctx: FieldWrapContext<'a>) -> ResolveFuture<'a> {
        let total = self.instrumentations.len();
        let has_remaining_field = if total <= 64 {
            self.index < 64 && (self.field_mask & (!0u64 << self.index)) != 0
        } else {
            next_slot_with_phase(
                self.instrumentations,
                self.states,
                self.field_mask,
                self.index,
                InstrumentationPhases::FIELD,
            ) < total
        };
        if !has_remaining_field {
            debug_assert_eq!(
                next_field_dispatch(false, false, false),
                NextFieldDispatch::DirectBase
            );
            return self.base.resolve(ctx);
        }
        let has_inner_callbacks = if total <= 64 {
            self.index < 64 && (self.field_cb_mask & (!0u64 << self.index)) != 0
        } else {
            (self.index..total).any(|i| {
                slot_has_field_callbacks(self.instrumentations, self.states, self.field_cb_mask, i)
            })
        };
        let inner_may_suspend = has_inner_callbacks
            && (!self.base.is_always_sync()
                || has_matching_inner_wrapper(
                    self.instrumentations,
                    self.states,
                    self.field_mask,
                    self.index,
                    ctx.resolve.parent_type,
                    ctx.resolve.field_def,
                    ctx.has_custom_resolver,
                    field_depth_of_path(ctx.resolve.path),
                    ctx.resolve.parent,
                ));
        let layer = FieldLayer {
            instrumentations: self.instrumentations,
            states: self.states,
            start_index: self.index,
            field_mask: self.field_mask,
            field_cb_mask: self.field_cb_mask,
            location: self.location,
            base: self.base,
        };
        match next_field_dispatch(has_remaining_field, has_inner_callbacks, inner_may_suspend) {
            NextFieldDispatch::DirectBase => layer.base.resolve(ctx),
            NextFieldDispatch::EagerLayer | NextFieldDispatch::EagerSyncLayer => {
                run_field_layer_eager(layer, ctx)
            }
            NextFieldDispatch::LazyAsyncLayer => {
                ResolveFuture::pending(run_field_layer_async(layer, ctx))
            }
        }
    }

    /// Invoke the next field wrapper or the underlying field resolver using an
    /// owned `parent` [`Value`] in place of `ctx.resolve.parent`.
    ///
    /// This lets a [`FieldWrapper`] asynchronously load or construct a
    /// replacement parent (for example hydrating a lazy reference stub via a
    /// `DataLoader`) and delegate execution to all downstream [`FieldWrapper`]s,
    /// `on_field_start` / `on_field_end` hooks, and the underlying resolver
    /// (custom [`FieldResolver`](crate::FieldResolver), introspection, or
    /// default property lookup) with `ctx.resolve.parent` pointing at the
    /// replacement [`Value`].
    ///
    /// When no downstream `FIELD` instrumentations remain and the underlying
    /// resolver is synchronous (default property lookup, introspection, or a
    /// detached [`FieldResolver`](crate::FieldResolver)), resolution completes
    /// directly without boxing an extra wrapper future.
    #[inline]
    pub fn resolve_with_parent(
        self,
        ctx: FieldWrapContext<'a>,
        parent: Value,
    ) -> ResolveFuture<'a> {
        if self.instrumentations.len() <= 64
            && (self.index >= 64 || (self.field_mask & (!0u64 << self.index)) == 0)
        {
            return self.base.resolve_with_parent(ctx, parent);
        }
        let Self {
            instrumentations,
            states,
            index,
            field_mask,
            field_cb_mask,
            location,
            base,
        } = self;
        ResolveFuture::pending(async move {
            let parent = parent;
            let ctx = ctx.reborrow_with_parent(&parent);
            run_field_layer_async(
                FieldLayer {
                    instrumentations,
                    states,
                    start_index: index,
                    field_mask,
                    field_cb_mask,
                    location,
                    base: &mut *base,
                },
                ctx,
            )
            .await
        })
    }
}
