//! [`Instrumentation`] and [`FieldWrapper`] trait definitions plus [`Arc`]
//! forwarding implementations.

use std::any::Any;
use std::sync::Arc;

use artemis_parser as ast;

use crate::error::GraphQLError;
use crate::executor::ExecutionResponse;
#[cfg(doc)]
use crate::resolver::ResolveContext;
use crate::resolver::{BoxFuture, ResolveFuture};
use crate::subscription::EventStream;
use crate::types::{FieldDef, ObjectType, Schema};
use crate::value::Value;

use super::{
    ExecuteAction, ExecuteContext, ExecutionInfo, FieldInstrumentationContext, FieldWrapContext,
    InstrumentationPhases, NextExecute, NextField, NextParse, NextSubscribe, NextValidate,
    ParseContext, ParseResult, RequestAction, RequestContext, RequestEndContext, SubscribeContext,
    ValidateContext, ValidateResult, ValidationCacheability,
};
#[cfg(doc)]
use super::{MaxComplexityInstrumentation, MaxDepthInstrumentation, RequestOutcome};

/// Field-level resolver interceptor returned by [`Instrumentation::field_wrapper`].
///
/// Implementing this trait and returning `Some(self)` from
/// [`Instrumentation::field_wrapper`] lets an instrumentation run code before a field
/// resolves, short-circuit with a [`Value`] or [`FieldError`](crate::FieldError), replace the
/// resolver or its parent [`Value`] (via [`NextField::resolve_with_parent`]), or transform
/// its result synchronously or asynchronously.
///
/// Instrumentations that only observe fields (`on_field_start` / `on_field_end`) do
/// not implement `FieldWrapper` and keep the executor on its fast
/// observing-only path.
pub trait FieldWrapper: Send + Sync {
    /// Optional fast filter evaluated before constructing a [`ResolveContext`]
    /// and boxing a future for [`Self::wrap_field`].
    ///
    /// Returning `false` skips calling `wrap_field` for this field (for
    /// example when an instrumentation only wraps custom resolvers or fields
    /// within a depth cap). Defaults to `true`.
    #[inline]
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        _field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        true
    }

    /// Optional runtime filter evaluated against the concrete `parent` value
    /// before entering the wrapped field execution path.
    ///
    /// Called only when [`Self::wraps_field`] returned `true`. Returning `false`
    /// keeps the executor on its fast unwrapped path for this field evaluation
    /// (for example, skipping a lazy-hydration wrapper when `parent` is already
    /// hydrated rather than a lazy reference `Value::Typed`).
    ///
    /// When an outer wrapper replaces the parent via
    /// [`NextField::resolve_with_parent`], inner wrappers evaluate
    /// `wraps_parent` against the replacement parent value. Implementations
    /// should be pure and deterministic for a given `parent` value because the
    /// executor may evaluate the predicate during pre-checks and layer
    /// dispatch.
    ///
    /// Defaults to `true`.
    #[inline]
    fn wraps_parent(&self, _parent: &Value) -> bool {
        true
    }

    /// Wrap or replace field resolution for one field.
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a>;
}

/// Lifecycle and wrapping hooks for tracing, caching, persisted operations,
/// depth/complexity enforcement, response extensions, and resolver interception.
///
/// All methods have no-op or pass-through defaults so implementations only
/// override the hooks they care about. When no instrumentations are attached to
/// a request, the executor takes a zero-overhead fast path.
///
/// # Composition order
///
/// Multiple instrumentations compose as an **onion** in registration order: the
/// first registered instrumentation is outermost and the last is innermost
/// (closest to the parser, validator, subscribe resolver, executor, or field
/// resolver). Entering a phase (`on_*_start`, before calling `next`) runs
/// outer-to-inner; exiting a phase (`on_*_end`, `on_*_cancelled`, after `next`
/// returns) runs inner-to-outer.
///
/// # Guarantees
///
/// - For every instrumentation whose [`on_request_start`](Self::on_request_start)
///   returns [`RequestAction::Continue`], exactly one of
///   [`on_request_end`](Self::on_request_end) and
///   [`on_request_cancelled`](Self::on_request_cancelled) runs.
/// - For every instrumentation whose [`on_execute_start`](Self::on_execute_start)
///   runs, exactly one of [`on_execute_end`](Self::on_execute_end) and
///   [`on_execute_cancelled`](Self::on_execute_cancelled) runs.
pub trait Instrumentation: Send + Sync {
    /// Execution phases this instrumentation participates in.
    ///
    /// Defaults to [`InstrumentationPhases::ALL`]. Narrowing this to the phases
    /// actually overridden lets the executor stay on its zero-overhead fast
    /// paths for phases no installed instrumentation observes (for example,
    /// keeping compiled subscription plans and field-resolution fast paths
    /// active when only parse/validation hooks are attached).
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::ALL
    }

    /// Declares whether this instrumentation's validation hooks depend solely
    /// on `(schema, document)` or may depend on per-request inputs.
    ///
    /// Defaults to [`ValidationCacheability::PerRequest`] so that a parse &
    /// validation cache (such as [`crate::DocumentCache`]) can never silently
    /// bypass a request-dependent validation rule (for example rejecting
    /// introspection for unauthenticated callers). Override to
    /// [`ValidationCacheability::DocumentOnly`] if your validation rule is a
    /// pure function of `(schema, document)` and may be skipped on a validated
    /// cache hit.
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::PerRequest
    }

    /// Whether this instrumentation can supply the document of a request that
    /// arrives without `query` text (only a persisted-query hash in
    /// `extensions.persistedQuery` or a `documentId`), by substituting the
    /// query in [`Self::on_request_start`] or answering the request itself.
    ///
    /// `artemis-server`'s `Server::handles_persisted_requests` is `true`
    /// exactly when some installed instrumentation returns `true` here, and
    /// transports use that to decide whether such a request may proceed to
    /// execution or should be answered `PERSISTED_QUERY_NOT_SUPPORTED`, which
    /// clients such as Apollo Router need before they fall back to sending
    /// full queries. Defaults to `false`: most instrumentations, including
    /// ones with request hooks, only observe. An instrumentation that
    /// resolves requests without `query` text must override it, or such
    /// requests never reach it through a transport.
    /// [`crate::PersistedOperations`] returns `true` when it resolves hashes
    /// or ids (APQ or a trusted operation store).
    fn supplies_documents(&self) -> bool {
        false
    }

    /// Called at the start of a request, before parsing, validation,
    /// subscription setup, or execution.
    ///
    /// Instrumentations can inspect or mutate request fields (such as reading
    /// `extensions` and substituting `query` for persisted operations), attach
    /// per-request state via [`RequestContext::set_state`], or return
    /// [`RequestAction::Respond`] to short-circuit the request immediately.
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        RequestAction::Continue
    }

    /// Called when a request that entered [`Self::on_request_start`] finishes
    /// normally (including after parse, validation, or subscribe errors, or
    /// after an inner instrumentation short-circuited).
    ///
    /// For single-response requests and request-level errors, `response` is
    /// `Some(&mut response)` so instrumentations can attach response `extensions`.
    /// For completed streaming responses (subscriptions and incremental
    /// delivery), `response` is `None`.
    ///
    /// [`RequestEndContext::outcome`] reports the request's terminal phase
    /// ([`RequestOutcome`]): short-circuited, parse / validation / preparation
    /// failure, or the resolved operation it executed or subscribed to.
    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
    }

    /// Called instead of [`Self::on_request_end`] when a request that entered
    /// [`Self::on_request_start`] is cancelled before completing (future
    /// dropped, streaming response closed/dropped early, or panic unwind).
    ///
    /// [`RequestEndContext::outcome`] is always [`RequestOutcome::Cancelled`]
    /// here.
    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {}

    /// Called before parsing a GraphQL query string.
    fn on_parse_start(&self, _source: &str) {}

    /// Wrap, replace, or short-circuit the parse phase.
    ///
    /// Return [`ParseResult::Validated`] to supply a cached, already-validated
    /// `Arc<ast::Document>` and skip both parsing and built-in validation;
    /// return [`ParseResult::Parsed`] to skip parsing while still running
    /// validation; return [`ParseResult::Errors`] to abort the request; or call
    /// `next.run(ctx)` to delegate to inner layers and the parser.
    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        next.run(ctx)
    }

    /// Called after parsing completes (with any parse errors).
    fn on_parse_end(&self, _errors: &[GraphQLError]) {}

    /// Called before document validation runs.
    fn on_validate_start(&self, _schema: &Schema, _document: &ast::Document) {}

    /// Wrap, replace, or short-circuit the validation phase.
    ///
    /// Calling `next.run(ctx)` runs inner validation wrappers, built-in
    /// validation rules, and inner [`Self::on_validate_end`] hooks (such as
    /// depth/complexity limits), so the returned [`ValidateResult`] reflects
    /// all of them.
    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        next.run(ctx)
    }

    /// Called after built-in validation rules run.
    ///
    /// Instrumentations such as [`MaxDepthInstrumentation`] and
    /// [`MaxComplexityInstrumentation`] push errors into `errors` here to abort
    /// execution before any resolvers run.
    fn on_validate_end(
        &self,
        _schema: &Schema,
        _document: &ast::Document,
        _errors: &mut Vec<GraphQLError>,
    ) {
    }

    /// Wrap, replace, or short-circuit subscription setup
    /// (`CreateSourceEventStream`) for a subscription operation.
    ///
    /// Each event yielded by the resulting [`EventStream`] subsequently runs
    /// through [`Self::wrap_execute`] / [`Self::on_execute_start`].
    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        next.run(ctx)
    }

    /// Called immediately before executing the selected operation (or one
    /// subscription event, or one incremental delivery unit).
    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {}

    /// Wrap, short-circuit, or transform one operation execution.
    ///
    /// Return [`ExecuteAction::Continue`] to pass through with zero future
    /// allocation, [`ExecuteAction::Respond`] to short-circuit immediately,
    /// or [`ExecuteAction::future`] to run async code before and/or after
    /// `next.run(ctx).await`.
    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::Continue(ctx, next)
    }

    /// Called after operation execution completes, allowing extensions to be
    /// attached to the [`ExecutionResponse`].
    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {}

    /// Called instead of [`Instrumentation::on_execute_end`] when an execution
    /// that reached [`Instrumentation::on_execute_start`] is dropped before it
    /// completes (client disconnect, timeout, or a panicking resolver).
    ///
    /// Exactly one of `on_execute_end` and `on_execute_cancelled` follows every
    /// `on_execute_start`, so per-execution state can always be released.
    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {}

    /// Return a [`FieldWrapper`] if this instrumentation intercepts or replaces
    /// field resolvers.
    ///
    /// Returning `None` (the default) lets the executor stay on its fast
    /// observing-only path without building a full [`ResolveContext`] for
    /// default-resolved fields.
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        None
    }

    /// Whether this instrumentation observes fields through
    /// [`on_field_start`](Self::on_field_start) or
    /// [`on_field_end`](Self::on_field_end).
    ///
    /// Instrumentations that include [`InstrumentationPhases::FIELD`] solely
    /// to wrap selected fields via [`field_wrapper`](Self::field_wrapper) and
    /// [`FieldWrapper::wraps_field`] (without implementing `on_field_start` /
    /// `on_field_end`) can return `false` so unwrapped subtrees stay on the
    /// executor's zero-allocation in-place leaf fast paths. Defaults to `true`.
    #[inline]
    fn has_field_callbacks(&self) -> bool {
        true
    }

    /// Called before resolving a field. Optional opaque state returned here is
    /// handed back to [`Instrumentation::on_field_end`].
    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn Any + Send>> {
        None
    }

    /// Called after a field finishes resolving (with the resolver result).
    fn on_field_end(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
    }

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn Instrumentation>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

macro_rules! forward_instrumentation_arc {
    () => {
        #[inline]
        fn phases(&self) -> InstrumentationPhases {
            (**self).phases()
        }

        #[inline]
        fn validation_cacheability(&self) -> ValidationCacheability {
            (**self).validation_cacheability()
        }

        #[inline]
        fn supplies_documents(&self) -> bool {
            (**self).supplies_documents()
        }

        #[inline]
        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            (**self).on_request_start(ctx)
        }

        #[inline]
        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            response: Option<&mut ExecutionResponse>,
        ) {
            (**self).on_request_end(ctx, response);
        }

        #[inline]
        fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
            (**self).on_request_cancelled(ctx);
        }

        #[inline]
        fn on_parse_start(&self, source: &str) {
            (**self).on_parse_start(source);
        }

        #[inline]
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            (**self).wrap_parse(ctx, next)
        }

        #[inline]
        fn on_parse_end(&self, errors: &[GraphQLError]) {
            (**self).on_parse_end(errors);
        }

        #[inline]
        fn on_validate_start(&self, schema: &Schema, document: &ast::Document) {
            (**self).on_validate_start(schema, document);
        }

        #[inline]
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            (**self).wrap_validate(ctx, next)
        }

        #[inline]
        fn on_validate_end(
            &self,
            schema: &Schema,
            document: &ast::Document,
            errors: &mut Vec<GraphQLError>,
        ) {
            (**self).on_validate_end(schema, document, errors);
        }

        #[inline]
        fn wrap_subscribe<'a>(
            &'a self,
            ctx: SubscribeContext<'a>,
            next: NextSubscribe<'a>,
        ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
            (**self).wrap_subscribe(ctx, next)
        }

        #[inline]
        fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
            (**self).on_execute_start(info);
        }

        #[inline]
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            (**self).wrap_execute(ctx, next)
        }

        #[inline]
        fn on_execute_end(&self, info: &ExecutionInfo<'_>, response: &mut ExecutionResponse) {
            (**self).on_execute_end(info, response);
        }

        #[inline]
        fn on_execute_cancelled(&self, info: &ExecutionInfo<'_>) {
            (**self).on_execute_cancelled(info);
        }

        #[inline]
        fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
            (**self).field_wrapper()
        }

        #[inline]
        fn has_field_callbacks(&self) -> bool {
            (**self).has_field_callbacks()
        }

        #[inline]
        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn Any + Send>> {
            (**self).on_field_start(ctx)
        }

        #[inline]
        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            state: Option<Box<dyn Any + Send>>,
            result: Result<&Value, &GraphQLError>,
        ) {
            (**self).on_field_end(ctx, state, result);
        }

        #[inline]
        fn into_shared(self) -> Arc<dyn Instrumentation>
        where
            Self: Sized + 'static,
        {
            self
        }
    };
}

impl<T: Instrumentation> Instrumentation for Arc<T> {
    forward_instrumentation_arc!();
}

impl Instrumentation for Arc<dyn Instrumentation> {
    forward_instrumentation_arc!();
}

#[cfg(test)]
mod arc_unwrap_tests {
    use super::*;

    struct DummyInst;
    impl Instrumentation for DummyInst {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
    }

    #[test]
    fn instrumentation_into_shared_unwraps_arc_without_double_wrapping() {
        let concrete = Arc::new(DummyInst);
        let dyn_arc: Arc<dyn Instrumentation> = Arc::new(DummyInst);
        let concrete_ptr = Arc::as_ptr(&concrete).cast::<()>();
        let dyn_ptr = Arc::as_ptr(&dyn_arc).cast::<()>();

        let from_owned = DummyInst.into_shared();
        let from_concrete = Arc::clone(&concrete).into_shared();
        let from_dyn = Arc::clone(&dyn_arc).into_shared();

        assert_eq!(from_owned.phases(), InstrumentationPhases::PARSE);
        assert_eq!(Arc::as_ptr(&from_concrete).cast::<()>(), concrete_ptr);
        assert_eq!(Arc::as_ptr(&from_dyn).cast::<()>(), dyn_ptr);
        assert_eq!(Arc::strong_count(&concrete), 2);
        assert_eq!(Arc::strong_count(&dyn_arc), 2);
    }
}
