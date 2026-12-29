//! The per-request `ftv1` trace lifecycle and selective field-filtering
//! decision tables as explicit, pure state machines.
//!
//! Every instrumentation hook that touches a [`super::TraceState`] classifies
//! its input through [`decide_field_start`] / [`classify_field_end`] and sends
//! one [`TraceEvent`] through [`transition`], then performs what the returned
//! [`TraceAction`] says. The tables are model-checked in
//! `spec/TraceLifecycle.tla` (`Step`, `DecideFieldStart`, `ClassifyFieldEnd`)
//! and pinned row-by-row by `lifecycle::tests::decision_and_transition_tables_match_spec`.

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
/// - for any observed `Streaming` or `Finished` phase, `on_field_start` returns
///   [`FieldStartStep::Ignore`], so once `Streaming` or `Finished` is published
///   (and observed via `Acquire` load) no newly started `on_field_start`
///   invokes `should_trace_field` or acquires the tree lock;
/// - subscription root fields always transition `Recording -> Streaming` even
///   when `include_trivial_fields` is `false` or `should_trace_field` would
///   return `false`, and never invoke `should_trace_field`;
/// - trivial fields (`!has_custom_resolver`) are skipped before invoking
///   `should_trace_field` when `include_trivial_fields` is `false`.
///
/// Note on concurrency: when [`FieldStartStep::EvaluatePredicate`] is returned
/// after observing `Recording`, `on_field_start` runs `should_trace_field`
/// *outside* `Mutex<TraceTree>` (so a predicate panic or re-entrant callback
/// cannot poison or deadlock the tree lock). If another thread transitions the
/// request to `Streaming` or `Finished` (or poisons the mutex) during that
/// window, `TraceState::step_locked(TraceEvent::FieldStart)` re-checks the
/// phase under the lock and discards the result so zero nodes are recorded and
/// no `TracedField` token is returned.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_field_start(
    phase: TracePhase,
    is_subscription_root: bool,
    policy: FieldFilterPolicy,
    has_custom_resolver: bool,
) -> FieldStartStep {
    use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};
    use FieldStartStep::{EvaluatePredicate, Ignore, RecordWithoutToken, TransitionToStreaming};
    match phase {
        TracePhase::Streaming | TracePhase::Finished => Ignore,
        TracePhase::Recording => {
            if is_subscription_root {
                TransitionToStreaming
            } else {
                match policy {
                    All => RecordWithoutToken,
                    CustomOnly => {
                        if has_custom_resolver {
                            RecordWithoutToken
                        } else {
                            Ignore
                        }
                    }
                    PredicateAll => EvaluatePredicate,
                    PredicateCustomOnly => {
                        if has_custom_resolver {
                            EvaluatePredicate
                        } else {
                            Ignore
                        }
                    }
                }
            }
        }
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn classify_field_end(
    policy: FieldFilterPolicy,
    has_custom_resolver: bool,
    has_valid_token: bool,
) -> TraceEvent {
    use FieldFilterPolicy::{All, CustomOnly, PredicateAll, PredicateCustomOnly};
    match policy {
        All => TraceEvent::FieldEnd,
        CustomOnly => {
            if has_custom_resolver {
                TraceEvent::FieldEnd
            } else {
                TraceEvent::FieldSkipped
            }
        }
        PredicateAll | PredicateCustomOnly => {
            if has_valid_token {
                TraceEvent::FieldEnd
            } else {
                TraceEvent::FieldSkipped
            }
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn transition(phase: TracePhase, event: TraceEvent) -> (TracePhase, TraceAction) {
    use TraceAction::{Discard, Emit, Ignore, Record};
    use TraceEvent::{
        Cancel, EndStream, FieldEnd, FieldSkipped, FieldStart, Poisoned, Respond, Subscribed,
        SubscriptionField,
    };
    use TracePhase::{Finished, Recording, Streaming};
    match phase {
        Recording => match event {
            FieldStart | FieldEnd => (Recording, Record),
            FieldSkipped => (Recording, Ignore),
            SubscriptionField | Subscribed => (Streaming, Ignore),
            Respond => (Finished, Emit),
            EndStream | Cancel | Poisoned => (Finished, Discard),
        },
        Streaming => match event {
            FieldStart | FieldEnd | FieldSkipped | SubscriptionField | Subscribed => {
                (Streaming, Ignore)
            }
            Respond | EndStream | Cancel | Poisoned => (Finished, Discard),
        },
        Finished => match event {
            FieldStart | FieldEnd | FieldSkipped | SubscriptionField | Subscribed | Respond
            | EndStream | Cancel | Poisoned => (Finished, Ignore),
        },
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
    const ALL_POLICIES: [FieldFilterPolicy; 4] = [
        FieldFilterPolicy::All,
        FieldFilterPolicy::CustomOnly,
        FieldFilterPolicy::PredicateAll,
        FieldFilterPolicy::PredicateCustomOnly,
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

    fn expected_decide_field_start(
        phase: TracePhase,
        is_sub_root: bool,
        policy: FieldFilterPolicy,
        is_custom: bool,
    ) -> FieldStartStep {
        if matches!(phase, TracePhase::Streaming | TracePhase::Finished) {
            FieldStartStep::Ignore
        } else if is_sub_root {
            FieldStartStep::TransitionToStreaming
        } else if policy == FieldFilterPolicy::All
            || (policy == FieldFilterPolicy::CustomOnly && is_custom)
        {
            FieldStartStep::RecordWithoutToken
        } else if matches!(
            policy,
            FieldFilterPolicy::CustomOnly | FieldFilterPolicy::PredicateCustomOnly
        ) && !is_custom
        {
            FieldStartStep::Ignore
        } else {
            FieldStartStep::EvaluatePredicate
        }
    }

    fn expected_classify_field_end(
        policy: FieldFilterPolicy,
        is_custom: bool,
        has_valid_token: bool,
    ) -> TraceEvent {
        if policy == FieldFilterPolicy::All
            || (policy == FieldFilterPolicy::CustomOnly && is_custom)
        {
            TraceEvent::FieldEnd
        } else if policy == FieldFilterPolicy::CustomOnly && !is_custom {
            TraceEvent::FieldSkipped
        } else if has_valid_token {
            TraceEvent::FieldEnd
        } else {
            TraceEvent::FieldSkipped
        }
    }

    fn expected_transition(phase: TracePhase, event: TraceEvent) -> (TracePhase, TraceAction) {
        match phase {
            TracePhase::Finished => (TracePhase::Finished, TraceAction::Ignore),
            TracePhase::Recording => match event {
                TraceEvent::FieldStart | TraceEvent::FieldEnd => {
                    (TracePhase::Recording, TraceAction::Record)
                }
                TraceEvent::FieldSkipped => (TracePhase::Recording, TraceAction::Ignore),
                TraceEvent::SubscriptionField | TraceEvent::Subscribed => {
                    (TracePhase::Streaming, TraceAction::Ignore)
                }
                TraceEvent::Respond => (TracePhase::Finished, TraceAction::Emit),
                TraceEvent::EndStream | TraceEvent::Cancel | TraceEvent::Poisoned => {
                    (TracePhase::Finished, TraceAction::Discard)
                }
            },
            TracePhase::Streaming => match event {
                TraceEvent::Respond
                | TraceEvent::EndStream
                | TraceEvent::Cancel
                | TraceEvent::Poisoned => (TracePhase::Finished, TraceAction::Discard),
                TraceEvent::FieldStart
                | TraceEvent::FieldEnd
                | TraceEvent::FieldSkipped
                | TraceEvent::SubscriptionField
                | TraceEvent::Subscribed => (TracePhase::Streaming, TraceAction::Ignore),
            },
        }
    }

    /// Pins every row of `decide_field_start` (48 rows), `classify_field_end`
    /// (16 rows), and `transition` (27 pairs) against `spec/TraceLifecycle.tla`,
    /// plus `TracePhase::from_u8` encoding round-trip and fail-closed poison.
    #[test]
    fn decision_and_transition_tables_match_spec() {
        for phase in ALL_PHASES {
            assert_eq!(TracePhase::from_u8(phase as u8), phase);
            let (next, action) = transition(phase, TraceEvent::Poisoned);
            assert_eq!(next, TracePhase::Finished);
            let want_poison_action = if phase == TracePhase::Finished {
                TraceAction::Ignore
            } else {
                TraceAction::Discard
            };
            assert_eq!(action, want_poison_action);
        }
        assert_eq!(TracePhase::from_u8(3), TracePhase::Finished);
        assert_eq!(TracePhase::from_u8(u8::MAX), TracePhase::Finished);

        let mut decide_rows = 0;
        for phase in ALL_PHASES {
            for is_sub_root in [false, true] {
                for policy in ALL_POLICIES {
                    for is_custom in [false, true] {
                        decide_rows += 1;
                        assert_eq!(
                            decide_field_start(phase, is_sub_root, policy, is_custom),
                            expected_decide_field_start(phase, is_sub_root, policy, is_custom),
                            "decide_field_start({phase:?}, {is_sub_root}, {policy:?}, {is_custom})"
                        );
                    }
                }
            }
        }
        assert_eq!(decide_rows, 48);

        let mut classify_rows = 0;
        for policy in ALL_POLICIES {
            for is_custom in [false, true] {
                for has_valid_token in [false, true] {
                    classify_rows += 1;
                    assert_eq!(
                        classify_field_end(policy, is_custom, has_valid_token),
                        expected_classify_field_end(policy, is_custom, has_valid_token),
                        "classify_field_end({policy:?}, {is_custom}, {has_valid_token})"
                    );
                }
            }
        }
        assert_eq!(classify_rows, 16);

        let mut transition_rows = 0;
        for phase in ALL_PHASES {
            for event in ALL_EVENTS {
                transition_rows += 1;
                assert_eq!(
                    transition(phase, event),
                    expected_transition(phase, event),
                    "transition({phase:?}, {event:?})"
                );
            }
        }
        assert_eq!(transition_rows, 27);
    }
}
