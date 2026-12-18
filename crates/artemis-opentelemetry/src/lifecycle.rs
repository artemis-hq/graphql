//! Explicit state machines of a request's trace (see `spec/README.md`).
//!
//! - [`parent_context_source`] and [`extract_decision`] decide where a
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
/// (`spec/ParentContext.tla`, `ResolveSource`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParentContextSource {
    /// Explicit [`crate::ParentTraceContext`] attached to `RequestData`.
    ParentTraceContext,
    /// Raw [`opentelemetry::Context`] attached to `RequestData`.
    RawContext,
    /// Ambient [`Context::current()`] (preserving active spans, telemetry
    /// suppression, and baggage/custom values; empty when nothing is attached).
    Ambient,
}

/// Inputs to [`parent_context_source`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ParentContextFacts {
    /// `RequestData` contains a [`crate::ParentTraceContext`].
    pub(crate) has_parent_trace_context: bool,
    /// `RequestData` contains a raw [`opentelemetry::Context`].
    pub(crate) has_raw_context: bool,
}

/// Pure decision table of `spec/ParentContext.tla` (`ResolveSource`), pinned
/// on all 4 inputs by `tests::parent_context_source_agrees_with_spec_on_every_input`.
pub(crate) const fn parent_context_source(facts: ParentContextFacts) -> ParentContextSource {
    if facts.has_parent_trace_context {
        ParentContextSource::ParentTraceContext
    } else if facts.has_raw_context {
        ParentContextSource::RawContext
    } else {
        ParentContextSource::Ambient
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

/// Pure decision table of `spec/ParentContext.tla` (`ExtractDecision`),
/// pinned on all 8 inputs by `tests::extract_decision_agrees_with_spec_on_every_input`.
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
    /// The request span is valid or recording: emit the span tree.
    Traced,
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

/// The decision table of `spec/RequestTrace.tla` (`Decide`), pinned on all
/// 16 inputs by `tests::request_mode_agrees_with_spec_on_every_input`.
pub(crate) const fn request_mode(facts: RequestFacts) -> RequestMode {
    if facts.span_valid || facts.span_recording {
        RequestMode::Traced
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
/// `spec/SpanLifecycle.tla`, pinned on all 6 pairs by
/// `tests::span_transition_agrees_with_spec_on_every_pair`.
pub(crate) const fn span_transition(phase: SpanPhase, event: SpanEvent) -> (SpanPhase, SpanAction) {
    match (phase, event) {
        (SpanPhase::Open, SpanEvent::Completed | SpanEvent::Failed) => {
            (SpanPhase::Ended, SpanAction::End)
        }
        (SpanPhase::Open, SpanEvent::Abandoned) => (SpanPhase::Ended, SpanAction::EndCancelled),
        (SpanPhase::Ended, _) => (SpanPhase::Ended, SpanAction::Ignore),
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
    pub(crate) fn attach_to(&mut self, parent: &Context) -> Context {
        if let Self::Attached(cx) = self {
            return cx.clone();
        }
        let Self::Detached(span) = std::mem::replace(self, Self::Attached(Context::new())) else {
            unreachable!("checked above")
        };
        let cx = parent.with_span(span);
        *self = Self::Attached(cx.clone());
        cx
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
    pub(crate) fn complete(&self) {
        if self.apply_transition(SpanEvent::Completed) == SpanAction::End {
            self.cx.span().end();
        }
    }

    /// The work finished with errors; `annotate` runs only if this call won
    /// the `Open -> Ended` transition.
    pub(crate) fn fail_with(&self, annotate: impl FnOnce(&mut Context)) {
        if self.apply_transition(SpanEvent::Failed) == SpanAction::End {
            // Stack-local `SpanGuard` ensures `end()` (with
            // `graphql.cancelled = true`) still runs if `annotate` unwinds.
            let mut guard = SpanGuard::open(self.cx.clone());
            annotate(guard.slot_mut());
            guard.fail();
        }
    }

    /// The work was cancelled before completing.
    pub(crate) fn cancel(&self) {
        if self.apply_transition(SpanEvent::Abandoned) == SpanAction::EndCancelled {
            let span = self.cx.span();
            span.set_attribute(KeyValue::new(semconv::GRAPHQL_CANCELLED, true));
            span.end();
        }
    }
}

impl Drop for SharedSpanGuard {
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
    use super::*;

    #[test]
    fn parent_context_source_agrees_with_spec_on_every_input() {
        let table = [
            // (has_parent_trace_context, has_raw_context) -> expected
            (true, true, ParentContextSource::ParentTraceContext),
            (true, false, ParentContextSource::ParentTraceContext),
            (false, true, ParentContextSource::RawContext),
            (false, false, ParentContextSource::Ambient),
        ];
        for (has_parent_trace_context, has_raw_context, expected) in table {
            let actual = parent_context_source(ParentContextFacts {
                has_parent_trace_context,
                has_raw_context,
            });
            assert_eq!(
                actual, expected,
                "parent_context_source mismatch for ({has_parent_trace_context}, {has_raw_context})"
            );
        }
    }

    #[test]
    fn extract_decision_agrees_with_spec_on_every_input() {
        let table = [
            // (extracted_valid, ambient_valid, differs_from_ambient) -> expected
            (false, false, false, ExtractDecision::Reject),
            (false, false, true, ExtractDecision::Reject),
            (false, true, false, ExtractDecision::Reject),
            (false, true, true, ExtractDecision::Reject),
            (true, false, false, ExtractDecision::Accept),
            (true, false, true, ExtractDecision::Accept),
            (true, true, false, ExtractDecision::ProbeEmpty),
            (true, true, true, ExtractDecision::Accept),
        ];
        for (extracted_valid, ambient_valid, differs_from_ambient, expected) in table {
            let actual = extract_decision(ExtractFacts {
                extracted_valid,
                ambient_valid,
                differs_from_ambient,
            });
            assert_eq!(
                actual, expected,
                "extract_decision mismatch for ({extracted_valid}, {ambient_valid}, {differs_from_ambient})"
            );
        }
    }

    #[test]
    fn request_mode_agrees_with_spec_on_every_input() {
        for span_valid in [false, true] {
            for span_recording in [false, true] {
                for parent_valid in [false, true] {
                    for parent_suppressed in [false, true] {
                        let expected = if span_valid || span_recording {
                            RequestMode::Traced
                        } else if parent_valid || parent_suppressed {
                            RequestMode::PassThrough
                        } else {
                            RequestMode::Skip
                        };
                        let actual = request_mode(RequestFacts {
                            span_valid,
                            span_recording,
                            parent_valid,
                            parent_suppressed,
                        });
                        assert_eq!(
                            actual, expected,
                            "request_mode mismatch for ({span_valid}, {span_recording}, {parent_valid}, {parent_suppressed})"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn span_transition_agrees_with_spec_on_every_pair() {
        let table = [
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
        ];
        for (phase, event, expected) in table {
            assert_eq!(span_transition(phase, event), expected);
            assert_eq!(SpanPhase::from_u8(phase.as_u8()), phase);
        }
    }
}
