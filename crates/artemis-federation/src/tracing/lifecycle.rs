//! The per-request `ftv1` trace lifecycle and selective field-filtering
//! decision tables as explicit, pure state machines.
//!
//! Every instrumentation hook that touches a [`super::TraceState`] classifies
//! its input through [`decide_field_start`] / [`classify_field_end`] and sends
//! one [`TraceEvent`] through [`transition`], then performs what the returned
//! [`TraceAction`] says. The tables are model-checked in
//! `spec/TraceLifecycle.tla` (`Step`, `DecideFieldStart`, `ClassifyFieldEnd`)
//! and pinned to it by the table-driven unit tests in this module.

/// Where one traced request is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum TracePhase {
    /// Recording field timings for a single response.
    Recording = 0,
    /// A subscription stream started: inline traces belong to single
    /// responses, so nothing more is recorded or emitted.
    Streaming = 1,
    /// `on_request_end`, `on_request_cancelled`, or mutex poison ran. Final.
    Finished = 2,
}

impl TracePhase {
    #[inline]
    pub(crate) const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Recording,
            1 => Self::Streaming,
            _ => Self::Finished,
        }
    }
}

/// Static selective-filtering mode derived from [`super::FederatedTracingOptions`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldFilterPolicy {
    /// `include_trivial_fields = true`, `should_trace_field = None`.
    All,
    /// `include_trivial_fields = false`, `should_trace_field = None`.
    CustomOnly,
    /// `include_trivial_fields = true`, `should_trace_field = Some(..)`.
    PredicateAll,
    /// `include_trivial_fields = false`, `should_trace_field = Some(..)`.
    PredicateCustomOnly,
}

impl FieldFilterPolicy {
    #[inline]
    pub(crate) const fn from_options(include_trivial_fields: bool, has_predicate: bool) -> Self {
        match (include_trivial_fields, has_predicate) {
            (true, false) => Self::All,
            (false, false) => Self::CustomOnly,
            (true, true) => Self::PredicateAll,
            (false, true) => Self::PredicateCustomOnly,
        }
    }
}

/// What `on_field_start` must do before touching the clock or tree lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldStartStep {
    /// Do nothing (request is `Streaming`/`Finished`, or a trivial field is
    /// skipped statically without invoking any custom predicate).
    Ignore,
    /// Step [`TraceEvent::SubscriptionField`] (`Recording -> Streaming`)
    /// without invoking `should_trace_field` and without recording a node.
    TransitionToStreaming,
    /// Admit the field statically (`should_trace_field` is `None`): step
    /// [`TraceEvent::FieldStart`] and return `None` from `on_field_start` to
    /// preserve the zero-allocation hot path.
    RecordWithoutToken,
    /// Invoke `should_trace_field(ctx)` once; if `true`, step
    /// [`TraceEvent::FieldStart`] and return `Some(Box::new(TracedField))`;
    /// otherwise skip the field (`TraceEvent::FieldSkipped`).
    EvaluatePredicate,
}

/// Pure decision table for `on_field_start` (`DecideFieldStart` in
/// `spec/TraceLifecycle.tla`).
///
/// Enforces in one table that:
/// - `Streaming` and `Finished` never invoke predicates or record fields;
/// - subscription root fields always transition `Recording -> Streaming` even
///   when `include_trivial_fields` is `false` or `should_trace_field` would
///   return `false`, and never invoke `should_trace_field`;
/// - trivial fields (`!has_custom_resolver`) are skipped before invoking
///   `should_trace_field` when `include_trivial_fields` is `false`.
#[inline]
pub(crate) const fn decide_field_start(
    phase: TracePhase,
    is_subscription_root: bool,
    policy: FieldFilterPolicy,
    has_custom_resolver: bool,
) -> FieldStartStep {
    use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};
    use FieldStartStep::{EvaluatePredicate, Ignore, RecordWithoutToken, TransitionToStreaming};
    match (phase, is_subscription_root, policy, has_custom_resolver) {
        (TracePhase::Streaming | TracePhase::Finished, _, _, _)
        | (TracePhase::Recording, false, CustomOnly | PredicateCustomOnly, false) => Ignore,
        (TracePhase::Recording, true, _, _) => TransitionToStreaming,
        (TracePhase::Recording, false, All, _)
        | (TracePhase::Recording, false, CustomOnly, true) => RecordWithoutToken,
        (TracePhase::Recording, false, PredicateAll, _)
        | (TracePhase::Recording, false, PredicateCustomOnly, true) => EvaluatePredicate,
    }
}

/// Pure classification for `on_field_end` (`ClassifyFieldEnd` in
/// `spec/TraceLifecycle.tla`).
///
/// When a custom `should_trace_field` predicate is configured, `on_field_end`
/// requires a valid [`super::TracedField`] token from `on_field_start`. When no
/// predicate is configured (`All` / `CustomOnly`), `on_field_start` returns
/// `None` for zero-allocation execution, and `TraceTree::end_field` enforces
/// node-level pairing via `SpanState::Started` (lookup-only, never creating or
/// mutating bare or already-ended nodes).
#[inline]
pub(crate) const fn classify_field_end(
    policy: FieldFilterPolicy,
    has_custom_resolver: bool,
    has_valid_token: bool,
) -> TraceEvent {
    use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};
    match (policy, has_custom_resolver, has_valid_token) {
        (All, _, _) | (CustomOnly, true, _) | (PredicateAll | PredicateCustomOnly, _, true) => {
            TraceEvent::FieldEnd
        }
        (CustomOnly, false, _) | (PredicateAll | PredicateCustomOnly, _, false) => {
            TraceEvent::FieldSkipped
        }
    }
}

/// What happened to the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TraceEvent {
    /// `on_field_start` for a selected (non-subscription-root) field.
    FieldStart,
    /// `on_field_end` for a selected field.
    FieldEnd,
    /// `on_field_start` or `on_field_end` for a field filtered out by
    /// selective tracing.
    FieldSkipped,
    /// `on_field_start` for a root field of the schema's subscription type:
    /// a subscription event is executing. This is how the trace learns that
    /// a stream started even when an outer instrumentation answered
    /// `wrap_subscribe` without calling ours.
    SubscriptionField,
    /// Our `wrap_subscribe` saw the stream start (`Ok`).
    Subscribed,
    /// `on_request_end(Some(response))`: a single response (or a request
    /// error, or a subscription's source error).
    Respond,
    /// `on_request_end(None)`: a streaming response finished.
    EndStream,
    /// `on_request_cancelled`.
    Cancel,
    /// The `TraceTree` mutex was poisoned by a panic while holding the lock;
    /// fail closed and discard the trace instead of exposing torn tree state.
    Poisoned,
}

/// What the hook must do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TraceAction {
    /// Record the field event in the trace tree.
    Record,
    /// Nothing.
    Ignore,
    /// Encode the trace and attach `extensions.ftv1` to the response.
    Emit,
    /// The request is over without a trace; the tree is dropped with the
    /// request state.
    Discard,
}

/// The lifecycle table (`Step` in `spec/TraceLifecycle.tla`).
#[inline]
pub(crate) const fn transition(phase: TracePhase, event: TraceEvent) -> (TracePhase, TraceAction) {
    use TraceAction::{Discard, Emit, Ignore, Record};
    use TraceEvent::{
        Cancel, EndStream, FieldEnd, FieldSkipped, FieldStart, Poisoned, Respond, Subscribed,
        SubscriptionField,
    };
    use TracePhase::{Finished, Recording, Streaming};
    match (phase, event) {
        (Recording, FieldStart | FieldEnd) => (Recording, Record),
        (Recording, FieldSkipped) => (Recording, Ignore),
        (Recording, SubscriptionField | Subscribed)
        | (Streaming, FieldStart | FieldEnd | FieldSkipped | SubscriptionField | Subscribed) => {
            (Streaming, Ignore)
        }
        (Recording, Respond) => (Finished, Emit),
        (Recording | Streaming, EndStream | Cancel | Poisoned) | (Streaming, Respond) => {
            (Finished, Discard)
        }
        (Finished, _) => (Finished, Ignore),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_PHASES: [TracePhase; 3] = [
        TracePhase::Recording,
        TracePhase::Streaming,
        TracePhase::Finished,
    ];

    const ALL_EVENTS: [TraceEvent; 9] = [
        TraceEvent::FieldStart,
        TraceEvent::FieldEnd,
        TraceEvent::FieldSkipped,
        TraceEvent::SubscriptionField,
        TraceEvent::Subscribed,
        TraceEvent::Respond,
        TraceEvent::EndStream,
        TraceEvent::Cancel,
        TraceEvent::Poisoned,
    ];

    const ALL_POLICIES: [FieldFilterPolicy; 4] = [
        FieldFilterPolicy::All,
        FieldFilterPolicy::CustomOnly,
        FieldFilterPolicy::PredicateAll,
        FieldFilterPolicy::PredicateCustomOnly,
    ];

    /// Pins every `(TracePhase, TraceEvent)` pair (3 x 9 = 27) to `Step` in
    /// `spec/TraceLifecycle.tla`.
    #[test]
    fn transition_agrees_with_the_model() {
        use TraceAction::{Discard, Emit, Ignore, Record};
        use TraceEvent::{
            Cancel, EndStream, FieldEnd, FieldSkipped, FieldStart, Poisoned, Respond, Subscribed,
            SubscriptionField,
        };
        use TracePhase::{Finished, Recording, Streaming};

        let expected = [
            // Recording
            ((Recording, FieldStart), (Recording, Record)),
            ((Recording, FieldEnd), (Recording, Record)),
            ((Recording, FieldSkipped), (Recording, Ignore)),
            ((Recording, SubscriptionField), (Streaming, Ignore)),
            ((Recording, Subscribed), (Streaming, Ignore)),
            ((Recording, Respond), (Finished, Emit)),
            ((Recording, EndStream), (Finished, Discard)),
            ((Recording, Cancel), (Finished, Discard)),
            ((Recording, Poisoned), (Finished, Discard)),
            // Streaming
            ((Streaming, FieldStart), (Streaming, Ignore)),
            ((Streaming, FieldEnd), (Streaming, Ignore)),
            ((Streaming, FieldSkipped), (Streaming, Ignore)),
            ((Streaming, SubscriptionField), (Streaming, Ignore)),
            ((Streaming, Subscribed), (Streaming, Ignore)),
            ((Streaming, Respond), (Finished, Discard)),
            ((Streaming, EndStream), (Finished, Discard)),
            ((Streaming, Cancel), (Finished, Discard)),
            ((Streaming, Poisoned), (Finished, Discard)),
            // Finished
            ((Finished, FieldStart), (Finished, Ignore)),
            ((Finished, FieldEnd), (Finished, Ignore)),
            ((Finished, FieldSkipped), (Finished, Ignore)),
            ((Finished, SubscriptionField), (Finished, Ignore)),
            ((Finished, Subscribed), (Finished, Ignore)),
            ((Finished, Respond), (Finished, Ignore)),
            ((Finished, EndStream), (Finished, Ignore)),
            ((Finished, Cancel), (Finished, Ignore)),
            ((Finished, Poisoned), (Finished, Ignore)),
        ];

        assert_eq!(expected.len(), ALL_PHASES.len() * ALL_EVENTS.len());
        for ((phase, event), want) in expected {
            assert_eq!(
                transition(phase, event),
                want,
                "mismatch for ({phase:?}, {event:?})"
            );
        }
    }

    /// Pins every `(TracePhase, is_subscription_root, FieldFilterPolicy,
    /// has_custom_resolver)` tuple (3 x 2 x 4 x 2 = 48 rows) to
    /// `DecideFieldStart` in `spec/TraceLifecycle.tla`.
    #[test]
    fn decide_field_start_agrees_with_the_model() {
        use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};
        use FieldStartStep::{
            EvaluatePredicate, Ignore, RecordWithoutToken, TransitionToStreaming,
        };

        let mut checked = 0usize;
        for phase in ALL_PHASES {
            for is_sub_root in [false, true] {
                for policy in ALL_POLICIES {
                    for is_custom in [false, true] {
                        let want = if phase != TracePhase::Recording {
                            Ignore
                        } else if is_sub_root {
                            TransitionToStreaming
                        } else {
                            match (policy, is_custom) {
                                (All, _) | (CustomOnly, true) => RecordWithoutToken,
                                (CustomOnly | PredicateCustomOnly, false) => Ignore,
                                (PredicateAll, _) | (PredicateCustomOnly, true) => {
                                    EvaluatePredicate
                                }
                            }
                        };
                        assert_eq!(
                            decide_field_start(phase, is_sub_root, policy, is_custom),
                            want,
                            "mismatch for ({phase:?}, is_sub_root={is_sub_root}, {policy:?}, is_custom={is_custom})"
                        );
                        checked += 1;
                    }
                }
            }
        }
        assert_eq!(checked, 48);
    }

    /// Pins every `(FieldFilterPolicy, has_custom_resolver, has_valid_token)`
    /// tuple (4 x 2 x 2 = 16 rows) to `ClassifyFieldEnd` in
    /// `spec/TraceLifecycle.tla`.
    #[test]
    fn classify_field_end_agrees_with_the_model() {
        use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};

        let mut checked = 0usize;
        for policy in ALL_POLICIES {
            for is_custom in [false, true] {
                for has_valid_token in [false, true] {
                    let want = match (policy, is_custom, has_valid_token) {
                        (All, _, _)
                        | (CustomOnly, true, _)
                        | (PredicateAll | PredicateCustomOnly, _, true) => TraceEvent::FieldEnd,
                        (CustomOnly, false, _) | (PredicateAll | PredicateCustomOnly, _, false) => {
                            TraceEvent::FieldSkipped
                        }
                    };
                    assert_eq!(
                        classify_field_end(policy, is_custom, has_valid_token),
                        want,
                        "mismatch for ({policy:?}, is_custom={is_custom}, has_valid_token={has_valid_token})"
                    );
                    checked += 1;
                }
            }
        }
        assert_eq!(checked, 16);
    }

    #[test]
    fn field_filter_policy_from_options_maps_all_four_modes() {
        assert_eq!(
            FieldFilterPolicy::from_options(true, false),
            FieldFilterPolicy::All
        );
        assert_eq!(
            FieldFilterPolicy::from_options(false, false),
            FieldFilterPolicy::CustomOnly
        );
        assert_eq!(
            FieldFilterPolicy::from_options(true, true),
            FieldFilterPolicy::PredicateAll
        );
        assert_eq!(
            FieldFilterPolicy::from_options(false, true),
            FieldFilterPolicy::PredicateCustomOnly
        );
    }
}
