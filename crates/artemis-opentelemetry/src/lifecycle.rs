//! Explicit state machines of a request's trace (see `spec/README.md`).
//!
//! - [`select_parent_context`] and [`extract_decision`] decide where a
//!   request's parent [`Context`] comes from and when carrier extraction
//!   yields a [`crate::ParentTraceContext`] (`spec/ParentContext.tla`).
//! - [`request_mode`] decides, once per request, whether the request is
//!   traced, carries the caller's context through untouched, or skips the
//!   instrumentation (`spec/RequestTrace.tla`).
//! - [`span_transition`] is the lifecycle of every span this crate starts
//!   (including the request span); [`SpanGuard`] and [`SharedSpanGuard`] are
//!   its only writers, armed in the same step that starts the span
//!   (`spec/SpanLifecycle.tla`, `spec/ParentContext.tla`).

use std::sync::atomic::{AtomicU8, Ordering};

use opentelemetry::trace::{Span, Status, TraceContextExt};
use opentelemetry::{Context, KeyValue};

use crate::semconv;

/// Which source supplies the parent OpenTelemetry [`Context`] for a request
/// (`spec/ParentContext.tla`, `ResolveSource`), carrying the borrowed
/// [`Context`] on the variants that own one so callers never `.expect()` an
/// `Option` after checking a tag.
#[derive(Debug)]
pub(crate) enum ParentContextSource<'a> {
    /// Explicit [`crate::ParentTraceContext`] attached to `RequestData`.
    ParentTraceContext(&'a Context),
    /// Raw [`opentelemetry::Context`] attached to `RequestData`.
    RawContext(&'a Context),
    /// Ambient [`Context::current()`] (preserving active spans, telemetry
    /// suppression, and baggage/custom values; empty when nothing is attached).
    Ambient,
}

/// Pure decision table of `spec/ParentContext.tla` (`ResolveSource`),
/// consuming the optional lookups directly so callers never strip payloads
/// into booleans or `.expect()`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn select_parent_context<'a>(
    parent_trace: Option<&'a Context>,
    raw_cx: Option<&'a Context>,
) -> ParentContextSource<'a> {
    match parent_trace {
        Some(cx) => match raw_cx {
            Some(_) | None => ParentContextSource::ParentTraceContext(cx),
        },
        None => match raw_cx {
            Some(cx) => ParentContextSource::RawContext(cx),
            None => ParentContextSource::Ambient,
        },
    }
}

/// Decision of `ParentTraceContext::extract_from_ambient` after calling
/// `propagator.extract_with_context(ambient, extractor)`
/// (`spec/ParentContext.tla`, `ExtractDecision`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExtractDecision {
    /// Carrier yielded a valid span context: return `Some(Self(extracted))`.
    Accept,
    /// Carrier did not yield a valid span context: return `None`.
    Reject,
    /// `extracted` and `ambient` share the same valid `SpanContext`: probe
    /// `propagator.extract_with_context(&Context::new(), extractor)` to tell
    /// an empty carrier (ambient passed through) from a carrier repeating
    /// the ambient span context.
    ProbeEmpty,
}

/// Inputs to [`extract_decision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExtractFacts {
    /// `extracted.span().span_context().is_valid()`.
    pub(crate) extracted_valid: bool,
    /// `ambient.span().span_context().is_valid()`.
    pub(crate) ambient_valid: bool,
    /// `extracted.span().span_context() != ambient.span().span_context()`.
    pub(crate) differs_from_ambient: bool,
}

/// Pure decision table of `spec/ParentContext.tla` (`ExtractDecision`).
pub(crate) const fn extract_decision(facts: ExtractFacts) -> ExtractDecision {
    if !facts.extracted_valid {
        ExtractDecision::Reject
    } else if !facts.ambient_valid || facts.differs_from_ambient {
        ExtractDecision::Accept
    } else {
        ExtractDecision::ProbeEmpty
    }
}

/// What one request's instrumentation does, decided in `on_request_start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestMode {
    /// The request span is recording: emit the full span tree.
    Traced,
    /// The request span is not recording (sampled out or no-op tracer) but
    /// carries a valid `SpanContext`: start no child spans, and make the
    /// request span's context current while resolvers run (reusing the parent
    /// context directly when its `SpanContext` is identical).
    PropagateSpan,
    /// No span of ours can carry the trace (a shut-down tracer, suppressed
    /// telemetry, a tracer returning invalid spans), but the caller sent a
    /// valid trace context or suppression: start no spans, and make the
    /// caller's context current while resolvers run.
    PassThrough,
    /// Nothing to record and nothing to carry: opt out of every remaining
    /// hook (`RequestAction::Skip`), keeping core's uninstrumented path.
    Skip,
}

/// What `on_request_start` knows when it decides: four independent inputs
/// of one decision table (the state is [`RequestMode`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct RequestFacts {
    /// The request span has a valid `SpanContext`.
    pub(crate) span_valid: bool,
    /// The request span is recording.
    pub(crate) span_recording: bool,
    /// The parent context carries a valid span (the caller's trace).
    pub(crate) parent_valid: bool,
    /// The parent context suppresses telemetry.
    pub(crate) parent_suppressed: bool,
}

/// The decision table of `spec/RequestTrace.tla` (`Decide`).
pub(crate) const fn request_mode(facts: RequestFacts) -> RequestMode {
    if facts.span_recording {
        RequestMode::Traced
    } else if facts.span_valid {
        RequestMode::PropagateSpan
    } else if facts.parent_valid || facts.parent_suppressed {
        RequestMode::PassThrough
    } else {
        RequestMode::Skip
    }
}

/// Phase of a span managed by this crate.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpanPhase {
    /// Started; its guard will end it.
    Open = 0,
    /// `end()` has been called.
    Ended = 1,
}

impl SpanPhase {
    #[inline]
    const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    const fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Open,
            _ => Self::Ended,
        }
    }
}

/// What happened to the work a span covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpanEvent {
    /// The work finished without errors.
    Completed,
    /// The work finished with errors, already recorded on the span.
    Failed,
    /// The guard was dropped first: the future was dropped (before or after
    /// its first poll) or a panic unwound through it.
    Abandoned,
}

/// Side effect of a [`span_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpanAction {
    /// `end()`.
    End,
    /// Set `graphql.cancelled = true`, then `end()`.
    EndCancelled,
    /// Nothing: the span already ended.
    Ignore,
}

/// Transition function of a span's lifecycle: the exact table of
/// `spec/SpanLifecycle.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn span_transition(phase: SpanPhase, event: SpanEvent) -> (SpanPhase, SpanAction) {
    match phase {
        SpanPhase::Open => match event {
            SpanEvent::Completed | SpanEvent::Failed => (SpanPhase::Ended, SpanAction::End),
            SpanEvent::Abandoned => (SpanPhase::Ended, SpanAction::EndCancelled),
        },
        SpanPhase::Ended => match event {
            SpanEvent::Completed | SpanEvent::Failed | SpanEvent::Abandoned => {
                (SpanPhase::Ended, SpanAction::Ignore)
            }
        },
    }
}

/// Where a guarded span lives: anything that can annotate and end it.
pub(crate) trait SpanSlot {
    fn set_attribute(&mut self, attribute: KeyValue);
    fn set_status(&mut self, status: Status);
    fn add_event(&mut self, name: &'static str, attributes: Vec<KeyValue>);
    fn end(&mut self);
}

/// A span inside the [`Context`] that is attached while its work runs
/// (execute, subscribe, custom-resolver fields, the request span).
impl SpanSlot for Context {
    fn set_attribute(&mut self, attribute: KeyValue) {
        self.span().set_attribute(attribute);
    }

    fn set_status(&mut self, status: Status) {
        self.span().set_status(status);
    }

    fn add_event(&mut self, name: &'static str, attributes: Vec<KeyValue>) {
        self.span().add_event(name, attributes);
    }

    fn end(&mut self) {
        self.span().end();
    }
}

/// A span owned directly, with no context attach (parse / validate, and
/// default-field spans that resolve at once), or moved into a context when
/// a default field's resolution turns out to be pending.
pub(crate) enum SpanHandle<S> {
    Detached(S),
    Attached(Context),
}

impl<S: Span + Send + Sync + 'static> SpanSlot for SpanHandle<S> {
    fn set_attribute(&mut self, attribute: KeyValue) {
        match self {
            Self::Detached(span) => span.set_attribute(attribute),
            Self::Attached(cx) => cx.set_attribute(attribute),
        }
    }

    fn set_status(&mut self, status: Status) {
        match self {
            Self::Detached(span) => span.set_status(status),
            Self::Attached(cx) => cx.set_status(status),
        }
    }

    fn add_event(&mut self, name: &'static str, attributes: Vec<KeyValue>) {
        match self {
            Self::Detached(span) => span.add_event(name, attributes),
            Self::Attached(cx) => SpanSlot::add_event(cx, name, attributes),
        }
    }

    fn end(&mut self) {
        match self {
            Self::Detached(span) => span.end(),
            Self::Attached(cx) => SpanSlot::end(cx),
        }
    }
}

impl<S: Span + Send + Sync + 'static> SpanHandle<S> {
    /// Move a detached span into `parent.with_span(span)` and return that
    /// context.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn attach_to(&mut self, parent: &Context) -> Context {
        match std::mem::replace(self, Self::Attached(Context::new())) {
            Self::Detached(span) => {
                let cx = parent.with_span(span);
                *self = Self::Attached(cx.clone());
                cx
            }
            Self::Attached(cx) => {
                let ret = cx.clone();
                *self = Self::Attached(cx);
                ret
            }
        }
    }
}

/// The only writer of a span's [`SpanPhase`]. Created in the step that
/// starts the span, before any code that can unwind or be dropped runs, so
/// every started span ends exactly once: [`SpanGuard::complete`] or
/// [`SpanGuard::fail`], or `Drop` (abandoned: `graphql.cancelled`).
pub(crate) struct SpanGuard<H: SpanSlot> {
    slot: H,
    phase: SpanPhase,
}

impl<H: SpanSlot> SpanGuard<H> {
    pub(crate) const fn open(slot: H) -> Self {
        Self {
            slot,
            phase: SpanPhase::Open,
        }
    }

    pub(crate) const fn slot(&self) -> &H {
        &self.slot
    }

    pub(crate) const fn slot_mut(&mut self) -> &mut H {
        &mut self.slot
    }

    /// The work finished without errors.
    pub(crate) fn complete(mut self) {
        self.apply(SpanEvent::Completed);
    }

    /// The work finished with errors (record them on [`Self::slot_mut`]
    /// first).
    pub(crate) fn fail(mut self) {
        self.apply(SpanEvent::Failed);
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn apply(&mut self, event: SpanEvent) {
        let (phase, action) = span_transition(self.phase, event);
        self.phase = phase;
        match action {
            SpanAction::End => self.slot.end(),
            SpanAction::EndCancelled => {
                self.slot
                    .set_attribute(KeyValue::new(semconv::GRAPHQL_CANCELLED, true));
                self.slot.end();
            }
            SpanAction::Ignore => {}
        }
    }
}

impl<H: SpanSlot> Drop for SpanGuard<H> {
    fn drop(&mut self) {
        self.apply(SpanEvent::Abandoned);
    }
}

/// Shared (`Sync`) RAII owner of a span's [`SpanPhase`], used by
/// `TracedRequest` so the request span is driven through [`span_transition`]
/// even though request hooks receive `&RequestState`:
///
/// - Reading [`Self::context`] is lock-free and atomic-free on the hot path.
/// - [`Self::complete`], [`Self::fail_with`], and [`Self::cancel`] atomically
///   claim the `Open -> Ended` transition via [`span_transition`], so duplicate
///   or concurrent close hooks are no-ops (`SpanAction::Ignore`).
/// - [`Drop`] drives [`SpanEvent::Abandoned`] through [`span_transition`], so
///   dropping `TracedRequest` without a close hook still marks the span
///   `graphql.cancelled = true` and ends it exactly once.
pub(crate) struct SharedSpanGuard {
    cx: Context,
    phase: AtomicU8,
}

impl SharedSpanGuard {
    pub(crate) const fn open(cx: Context) -> Self {
        Self {
            cx,
            phase: AtomicU8::new(SpanPhase::Open.as_u8()),
        }
    }

    #[inline]
    pub(crate) const fn context(&self) -> &Context {
        &self.cx
    }

    fn apply_transition(&self, event: SpanEvent) -> SpanAction {
        let mut current = self.phase.load(Ordering::Acquire);
        loop {
            let phase = SpanPhase::from_u8(current);
            let (next_phase, action) = span_transition(phase, event);
            if next_phase == phase {
                return action;
            }
            match self.phase.compare_exchange_weak(
                current,
                next_phase.as_u8(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return action,
                Err(observed) => current = observed,
            }
        }
    }

    /// The work finished without errors.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn complete(&self) {
        match self.apply_transition(SpanEvent::Completed) {
            SpanAction::End => self.cx.span().end(),
            SpanAction::EndCancelled | SpanAction::Ignore => {}
        }
    }

    /// The work finished without errors; `annotate` runs only if this call won
    /// the `Open -> Ended` transition.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn complete_with(&self, annotate: impl FnOnce(&mut Context)) {
        match self.apply_transition(SpanEvent::Completed) {
            SpanAction::End => {
                // Stack-local `SpanGuard` ensures `end()` (with
                // `graphql.cancelled = true`) still runs if `annotate` unwinds.
                let mut guard = SpanGuard::open(self.cx.clone());
                annotate(guard.slot_mut());
                guard.complete();
            }
            SpanAction::EndCancelled | SpanAction::Ignore => {}
        }
    }

    /// The work finished with errors; `annotate` runs only if this call won
    /// the `Open -> Ended` transition.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn fail_with(&self, annotate: impl FnOnce(&mut Context)) {
        match self.apply_transition(SpanEvent::Failed) {
            SpanAction::End => {
                // Stack-local `SpanGuard` ensures `end()` (with
                // `graphql.cancelled = true`) still runs if `annotate` unwinds.
                let mut guard = SpanGuard::open(self.cx.clone());
                annotate(guard.slot_mut());
                guard.fail();
            }
            SpanAction::EndCancelled | SpanAction::Ignore => {}
        }
    }

    /// The work was cancelled before completing.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn cancel(&self) {
        match self.apply_transition(SpanEvent::Abandoned) {
            SpanAction::EndCancelled => {
                let span = self.cx.span();
                span.set_attribute(KeyValue::new(semconv::GRAPHQL_CANCELLED, true));
                span.end();
            }
            SpanAction::End | SpanAction::Ignore => {}
        }
    }
}

impl Drop for SharedSpanGuard {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn drop(&mut self) {
        let slot = self.phase.get_mut();
        let (next_phase, action) = span_transition(SpanPhase::from_u8(*slot), SpanEvent::Abandoned);
        *slot = next_phase.as_u8();
        match action {
            SpanAction::End => self.cx.end(),
            SpanAction::EndCancelled => {
                self.cx
                    .set_attribute(KeyValue::new(semconv::GRAPHQL_CANCELLED, true));
                self.cx.end();
            }
            SpanAction::Ignore => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Tag(&'static str);

    #[test]
    fn parent_trace_context_wins_over_a_raw_context() {
        let parent_cx = Context::new().with_value(Tag("parent"));
        let raw_cx = Context::new().with_value(Tag("raw"));

        match select_parent_context(Some(&parent_cx), Some(&raw_cx)) {
            ParentContextSource::ParentTraceContext(cx) => {
                assert!(std::ptr::eq(cx, &raw const parent_cx));
                assert_eq!(cx.get::<Tag>(), Some(&Tag("parent")));
            }
            other => panic!("expected ParentTraceContext, got {other:?}"),
        }
        match select_parent_context(Some(&parent_cx), None) {
            ParentContextSource::ParentTraceContext(cx) => {
                assert!(std::ptr::eq(cx, &raw const parent_cx));
            }
            other => panic!("expected ParentTraceContext, got {other:?}"),
        }
        match select_parent_context(None, Some(&raw_cx)) {
            ParentContextSource::RawContext(cx) => {
                assert!(std::ptr::eq(cx, &raw const raw_cx));
                assert_eq!(cx.get::<Tag>(), Some(&Tag("raw")));
            }
            other => panic!("expected RawContext, got {other:?}"),
        }
        assert!(matches!(
            select_parent_context(None, None),
            ParentContextSource::Ambient
        ));
    }

    /// Pins every `(SpanPhase, SpanEvent)` pair against `spec/SpanLifecycle.tla`.
    #[test]
    fn span_transition_matches_tla_table() {
        for (phase, event, expected) in [
            (
                SpanPhase::Open,
                SpanEvent::Completed,
                (SpanPhase::Ended, SpanAction::End),
            ),
            (
                SpanPhase::Open,
                SpanEvent::Failed,
                (SpanPhase::Ended, SpanAction::End),
            ),
            (
                SpanPhase::Open,
                SpanEvent::Abandoned,
                (SpanPhase::Ended, SpanAction::EndCancelled),
            ),
            (
                SpanPhase::Ended,
                SpanEvent::Completed,
                (SpanPhase::Ended, SpanAction::Ignore),
            ),
            (
                SpanPhase::Ended,
                SpanEvent::Failed,
                (SpanPhase::Ended, SpanAction::Ignore),
            ),
            (
                SpanPhase::Ended,
                SpanEvent::Abandoned,
                (SpanPhase::Ended, SpanAction::Ignore),
            ),
        ] {
            assert_eq!(span_transition(phase, event), expected);
        }
    }

    #[derive(Default)]
    struct MockSpanState {
        ends: AtomicUsize,
        cancelled: AtomicBool,
        annotated: AtomicUsize,
    }

    struct MockSpan {
        sc: SpanContext,
        state: Arc<MockSpanState>,
    }

    impl MockSpan {
        fn new(id: u64) -> (Self, Arc<MockSpanState>) {
            let state = Arc::new(MockSpanState::default());
            let sc = SpanContext::new(
                TraceId::from(u128::from(id)),
                SpanId::from(id),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            );
            (
                Self {
                    sc,
                    state: Arc::clone(&state),
                },
                state,
            )
        }
    }

    impl Span for MockSpan {
        fn add_event_with_timestamp<T>(
            &mut self,
            _name: T,
            _timestamp: std::time::SystemTime,
            _attributes: Vec<KeyValue>,
        ) where
            T: Into<std::borrow::Cow<'static, str>>,
        {
        }

        fn span_context(&self) -> &SpanContext {
            &self.sc
        }

        fn is_recording(&self) -> bool {
            self.state.ends.load(Ordering::SeqCst) == 0
        }

        fn set_attribute(&mut self, attribute: KeyValue) {
            if attribute.key.as_str() == semconv::GRAPHQL_CANCELLED
                && attribute.value == opentelemetry::Value::Bool(true)
            {
                self.state.cancelled.store(true, Ordering::SeqCst);
            } else {
                self.state.annotated.fetch_add(1, Ordering::SeqCst);
            }
        }

        fn set_status(&mut self, _status: Status) {}

        fn update_name<T>(&mut self, _new_name: T)
        where
            T: Into<std::borrow::Cow<'static, str>>,
        {
        }

        fn add_link(&mut self, _span_context: SpanContext, _attributes: Vec<KeyValue>) {}

        fn end_with_timestamp(&mut self, _timestamp: std::time::SystemTime) {
            self.state.ends.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn span_handle_attach_to_transitions_detached_and_is_idempotent() {
        let (span, state) = MockSpan::new(1);
        let expected_id = span.span_context().span_id();
        let mut handle = SpanHandle::Detached(span);
        let parent = Context::new().with_value(Tag("parent"));

        let cx1 = handle.attach_to(&parent);
        assert_eq!(cx1.span().span_context().span_id(), expected_id);
        assert_eq!(cx1.get::<Tag>(), Some(&Tag("parent")));

        // Calling attach_to again on an already-attached handle returns the
        // same context without panicking or losing the span.
        let cx2 = handle.attach_to(&Context::new());
        assert_eq!(cx2.span().span_context().span_id(), expected_id);
        assert_eq!(cx2.get::<Tag>(), Some(&Tag("parent")));

        handle.end();
        assert_eq!(state.ends.load(Ordering::SeqCst), 1);
    }

    /// Reproduces `SpanLifecycle.tla` `SharedBeginWith -> SharedLateOrConcurrentHook -> SharedAnnotatePanic -> DropAfterEnd`
    /// on both `complete_with` and `fail_with`.
    #[test]
    fn shared_span_guard_panicking_annotate_and_reentrant_hooks_end_once_as_cancelled() {
        for fail_path in [false, true] {
            let (span, state) = MockSpan::new(2);
            let guard = SharedSpanGuard::open(Context::new().with_span(span));
            let reentrant_calls = AtomicUsize::new(0);

            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let run_body = |slot: &mut Context| {
                    slot.set_attribute(KeyValue::new("before.panic", true));
                    // Hostile re-entrant close calls while `annotate` is in flight
                    // must all see `phase == Ended` and be ignored (neither
                    // double-ending nor re-entering `annotate`).
                    guard.cancel();
                    guard.complete();
                    guard.complete_with(|_| {
                        reentrant_calls.fetch_add(1, Ordering::SeqCst);
                    });
                    guard.fail_with(|_| {
                        reentrant_calls.fetch_add(1, Ordering::SeqCst);
                    });
                    assert_eq!(
                        state.ends.load(Ordering::SeqCst),
                        0,
                        "re-entrant hook ended span while annotate was running"
                    );
                    panic!("annotate panicked");
                };
                if fail_path {
                    guard.fail_with(run_body);
                } else {
                    guard.complete_with(run_body);
                }
            }));
            assert!(res.is_err());

            // Stack-local SpanGuard ended the span once as cancelled on unwind.
            assert_eq!(reentrant_calls.load(Ordering::SeqCst), 0);
            assert_eq!(state.annotated.load(Ordering::SeqCst), 1);
            assert_eq!(state.ends.load(Ordering::SeqCst), 1);
            assert!(state.cancelled.load(Ordering::SeqCst));

            // Subsequent late hooks and dropping `SharedSpanGuard` must be no-ops.
            guard.complete();
            guard.cancel();
            drop(guard);
            assert_eq!(state.ends.load(Ordering::SeqCst), 1);
            assert!(state.cancelled.load(Ordering::SeqCst));
        }
    }

    /// Reproduces `SpanLifecycle.tla` `SharedBeginWith -> SharedLateOrConcurrentHook -> SharedAnnotateFinish -> DropAfterEnd`.
    #[test]
    fn shared_span_guard_reentrant_cancel_during_annotate_does_not_corrupt_outcome() {
        for fail_path in [false, true] {
            let (span, state) = MockSpan::new(3);
            let guard = SharedSpanGuard::open(Context::new().with_span(span));
            let annotate_body = |slot: &mut Context| {
                guard.cancel();
                slot.set_attribute(KeyValue::new("after.reentrant.cancel", true));
                assert_eq!(state.ends.load(Ordering::SeqCst), 0);
                assert!(!state.cancelled.load(Ordering::SeqCst));
            };
            if fail_path {
                guard.fail_with(annotate_body);
            } else {
                guard.complete_with(annotate_body);
            }
            drop(guard);
            assert_eq!(state.annotated.load(Ordering::SeqCst), 1);
            assert_eq!(state.ends.load(Ordering::SeqCst), 1);
            assert!(!state.cancelled.load(Ordering::SeqCst));
        }
    }

    /// Each input alone decides the mode.
    #[test]
    fn request_mode_per_input() {
        const NOTHING: RequestFacts = RequestFacts {
            span_valid: false,
            span_recording: false,
            parent_valid: false,
            parent_suppressed: false,
        };
        for (facts, expected) in [
            (NOTHING, RequestMode::Skip),
            (
                RequestFacts {
                    span_valid: true,
                    ..NOTHING
                },
                RequestMode::PropagateSpan,
            ),
            (
                RequestFacts {
                    span_recording: true,
                    ..NOTHING
                },
                RequestMode::Traced,
            ),
            (
                RequestFacts {
                    span_valid: true,
                    span_recording: true,
                    ..NOTHING
                },
                RequestMode::Traced,
            ),
            (
                RequestFacts {
                    parent_valid: true,
                    ..NOTHING
                },
                RequestMode::PassThrough,
            ),
            (
                RequestFacts {
                    parent_suppressed: true,
                    ..NOTHING
                },
                RequestMode::PassThrough,
            ),
        ] {
            assert_eq!(request_mode(facts), expected, "{facts:?}");
        }
    }
}
