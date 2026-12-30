//! Execution & validation instrumentation hooks plus built-in depth, complexity,
//! and field timing instrumentations.

mod context;
mod field_timing;
mod max_complexity;
mod max_depth;
mod next;
mod runners;
mod trait_def;

pub(crate) use self::context::{
    DocumentCacheEvent, DocumentCacheStatus, OwnedInstrumentations, ParseValidationState,
    RequestRefOverrides, RequestStates, document_cache_transition, resolved_operation_name,
};
pub use self::context::{
    ExecuteAction, ExecuteContext, ExecutionId, ExecutionInfo, FieldInstrumentationContext,
    FieldWrapContext, ParseContext, ParseResult, RequestAction, RequestContext, RequestEndContext,
    RequestOutcome, SubscribeContext, ValidateContext, ValidateResult,
};
pub use self::field_timing::{FieldTiming, FieldTimingInstrumentation};
pub use self::max_complexity::{
    ComplexityConfig, MaxComplexityInstrumentation, compute_document_complexity,
    compute_query_complexity,
};
pub use self::max_depth::MaxDepthInstrumentation;
pub(crate) use self::next::{DynExecuteBase, DynFieldBase, needs_cached_validate};
use self::next::{FnExecuteBase, FnSubscribeBase};
pub use self::next::{NextExecute, NextField, NextParse, NextSubscribe, NextValidate};
pub(crate) use self::runners::{
    DeferredFieldEnds, ExecuteHooksRange, FieldLayerStep, HookOwnerAction, HookOwnerEvent,
    HookOwnerPhase, OwnedRequestHooks, OwnedRequestHooksParts, RequestClose, RequestHookHandoff,
    RequestHooks, close_request_hooks, field_depth_of_path, hook_owner_transition,
    narrow_started_masks, run_execute_chain, run_field_layer_root, run_parse_chain,
    run_subscribe_chain, run_validate_chain, start_request_mut, start_request_ref,
};
use self::runners::{
    FieldLayer, NextFieldDispatch, has_matching_inner_wrapper, next_field_dispatch,
    run_field_layer_async, run_field_layer_eager,
};
pub use self::trait_def::{FieldWrapper, Instrumentation};

use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign};
use std::sync::Arc;

/// Bitset of execution phases an [`Instrumentation`] participates in.
///
/// Returned by [`Instrumentation::phases`]. Defaults to
/// [`InstrumentationPhases::ALL`] so existing implementations keep working
/// unchanged; narrowing this bitset lets the executor keep its zero-overhead
/// fast paths for phases that no installed instrumentation observes (for
/// example, a parse/validation cache or depth/complexity guard that does not
/// touch execution, field resolution, or compiled subscription plans).
///
/// Phases can be combined with `|` / `|=` and intersected with `&` / `&=`
/// (or [`InstrumentationPhases::union`] / [`InstrumentationPhases::without`]
/// in `const` contexts):
///
/// ```
/// use artemis_core::InstrumentationPhases;
///
/// let phases = InstrumentationPhases::REQUEST
///     | InstrumentationPhases::EXECUTE
///     | InstrumentationPhases::FIELD;
/// assert!(phases.contains(InstrumentationPhases::EXECUTE));
/// assert_eq!(
///     phases & InstrumentationPhases::PARSE,
///     InstrumentationPhases::NONE,
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstrumentationPhases(u8);

impl InstrumentationPhases {
    /// No phases.
    pub const NONE: Self = Self(0);
    /// Request lifecycle hooks (`on_request_start`, `on_request_end`,
    /// `on_request_cancelled`).
    pub const REQUEST: Self = Self(1 << 0);
    /// Parse hooks (`on_parse_start`, `wrap_parse`, `on_parse_end`).
    pub const PARSE: Self = Self(1 << 1);
    /// Validation hooks (`on_validate_start`, `wrap_validate`, `on_validate_end`).
    pub const VALIDATE: Self = Self(1 << 2);
    /// Subscription setup hook (`wrap_subscribe`).
    pub const SUBSCRIBE: Self = Self(1 << 3);
    /// Operation execution hooks (`on_execute_start`, `wrap_execute`,
    /// `on_execute_end`, `on_execute_cancelled`).
    pub const EXECUTE: Self = Self(1 << 4);
    /// Per-field hooks (`on_field_start`, `on_field_end`, `field_wrapper`).
    pub const FIELD: Self = Self(1 << 5);
    /// All phases (the default for [`Instrumentation::phases`]).
    pub const ALL: Self = Self(
        Self::REQUEST.0
            | Self::PARSE.0
            | Self::VALIDATE.0
            | Self::SUBSCRIBE.0
            | Self::EXECUTE.0
            | Self::FIELD.0,
    );

    /// Combine two phase sets.
    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Remove `other` from this phase set.
    #[inline]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// `true` if every bit in `other` is set in `self`.
    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    /// `true` if any bit in `other` is set in `self`.
    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    /// `true` if no phases are enabled.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl BitOr for InstrumentationPhases {
    type Output = Self;

    #[inline]
    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

impl BitOrAssign for InstrumentationPhases {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for InstrumentationPhases {
    type Output = Self;

    #[inline]
    fn bitand(self, rhs: Self) -> Self::Output {
        Self(self.0 & rhs.0)
    }
}

impl BitAndAssign for InstrumentationPhases {
    #[inline]
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}

/// Declares whether an [`Instrumentation`]'s validation hooks depend solely on
/// `(schema, document)` or may depend on per-request inputs.
///
/// Returned by [`Instrumentation::validation_cacheability`]. Defaults to
/// [`ValidationCacheability::PerRequest`] so that a parse & validation cache
/// (such as [`crate::DocumentCache`]) can never accidentally bypass a custom
/// per-request authorization or policy rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValidationCacheability {
    /// Validation depends solely on `(schema, document)` and produces the same
    /// accept/reject result for every request against the same schema (for
    /// example [`MaxDepthInstrumentation`] and [`MaxComplexityInstrumentation`]).
    ///
    /// When an outer parse hook returns [`ParseResult::Validated`], inner
    /// `DocumentOnly` hooks are skipped because the cached document already
    /// passed them before being stored.
    DocumentOnly,
    /// Validation may depend on per-request inputs (`ValidateContext::data`,
    /// `extensions`, `operation_name`, per-request state, or dynamic policy).
    ///
    /// Even when a parse hook returns [`ParseResult::Validated`], `PerRequest`
    /// hooks still run during the validation phase (with the built-in GraphQL
    /// validator and inner `DocumentOnly` hooks skipped) so a cache hit cannot
    /// let a request through that these hooks would reject.
    #[default]
    PerRequest,
}

/// Precomputed per-phase slot bitmasks for an instrumentation slice, allowing
/// every phase chain and per-field hook to skip non-participating or
/// request-skipped instrumentations without calling `Instrumentation::phases()`
/// or `RequestStates::is_active()` again.
///
/// For slices of up to 64 instrumentations (effectively all real servers), each
/// `u64` mask is exact and already incorporates `states.is_active(i)`. Slices
/// longer than 64 fall back to scanning `states.is_active(i)` and
/// `inst.phases()` directly via [`slot_has_phase`] and [`next_slot_with_phase`].
#[derive(Clone, Copy)]
pub(crate) struct PhaseMasks {
    pub(crate) active: InstrumentationPhases,
    pub(crate) request: u64,
    pub(crate) parse: u64,
    pub(crate) validate: u64,
    pub(crate) execute: u64,
    pub(crate) field: u64,
    pub(crate) field_callbacks: u64,
    pub(crate) subscribe: u64,
}

impl PhaseMasks {
    pub(crate) const EMPTY: Self = Self {
        active: InstrumentationPhases::NONE,
        request: 0,
        parse: 0,
        validate: 0,
        execute: 0,
        field: 0,
        field_callbacks: 0,
        subscribe: 0,
    };

    #[inline]
    pub(crate) fn from_slice(instrumentations: &[Arc<dyn Instrumentation>]) -> Self {
        Self::from_slice_for(instrumentations, &RequestStates::EMPTY)
    }

    #[inline]
    pub(crate) fn from_slice_for(
        instrumentations: &[Arc<dyn Instrumentation>],
        states: &RequestStates,
    ) -> Self {
        if instrumentations.is_empty() {
            return Self::EMPTY;
        }
        let mut active = 0u8;
        let mut request = 0u64;
        let mut parse = 0u64;
        let mut validate = 0u64;
        let mut execute = 0u64;
        let mut field = 0u64;
        let mut field_callbacks = 0u64;
        let mut subscribe = 0u64;
        for (i, inst) in instrumentations.iter().enumerate() {
            if !states.is_active(i) {
                continue;
            }
            let p = inst.phases().0;
            active |= p;
            if i < 64 {
                let bit = 1u64 << i;
                if (p & InstrumentationPhases::REQUEST.0) != 0 {
                    request |= bit;
                }
                if (p & InstrumentationPhases::PARSE.0) != 0 {
                    parse |= bit;
                }
                if (p & InstrumentationPhases::VALIDATE.0) != 0 {
                    validate |= bit;
                }
                if (p & InstrumentationPhases::EXECUTE.0) != 0 {
                    execute |= bit;
                }
                if (p & InstrumentationPhases::FIELD.0) != 0 {
                    field |= bit;
                    if inst.has_field_callbacks() {
                        field_callbacks |= bit;
                    }
                }
                if (p & InstrumentationPhases::SUBSCRIBE.0) != 0 {
                    subscribe |= bit;
                }
            }
        }
        Self {
            active: InstrumentationPhases(active),
            request,
            parse,
            validate,
            execute,
            field,
            field_callbacks,
            subscribe,
        }
    }

    /// Narrow an already-computed `PhaseMasks` by the active bitset recorded
    /// during `on_request_start` without re-invoking `Instrumentation::phases()`
    /// when `instrumentations.len() <= 64`.
    #[inline]
    pub(crate) fn filter_by_states(
        mut self,
        instrumentations: &[Arc<dyn Instrumentation>],
        states: &RequestStates,
    ) -> Self {
        if instrumentations.len() <= 64
            && let Some(active_bits) = states.active_bits_u64()
        {
            self.request &= active_bits;
            self.parse &= active_bits;
            self.validate &= active_bits;
            self.execute &= active_bits;
            self.field &= active_bits;
            self.field_callbacks &= active_bits;
            self.subscribe &= active_bits;
            let mut active = 0u8;
            if self.request != 0 {
                active |= InstrumentationPhases::REQUEST.0;
            }
            if self.parse != 0 {
                active |= InstrumentationPhases::PARSE.0;
            }
            if self.validate != 0 {
                active |= InstrumentationPhases::VALIDATE.0;
            }
            if self.execute != 0 {
                active |= InstrumentationPhases::EXECUTE.0;
            }
            if self.field != 0 {
                active |= InstrumentationPhases::FIELD.0;
            }
            if self.subscribe != 0 {
                active |= InstrumentationPhases::SUBSCRIBE.0;
            }
            self.active = InstrumentationPhases(active);
            return self;
        }
        Self::from_slice_for(instrumentations, states)
    }
}

/// Test whether `instrumentations[idx]` is active for this request and
/// participates in `phase`, using the precomputed bitmask `mask` when
/// `instrumentations.len() <= 64`.
#[inline]
pub(crate) fn slot_has_phase(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    mask: u64,
    idx: usize,
    phase: InstrumentationPhases,
) -> bool {
    if instrumentations.len() <= 64 {
        (mask & (1u64 << idx)) != 0
    } else {
        states.is_active(idx) && instrumentations[idx].phases().contains(phase)
    }
}

/// Test whether `instrumentations[idx]` is active for this request, participates
/// in `FIELD`, and has `on_field_start` / `on_field_end` callbacks.
#[inline]
pub(crate) fn slot_has_field_callbacks(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_cb_mask: u64,
    idx: usize,
) -> bool {
    if instrumentations.len() <= 64 {
        (field_cb_mask & (1u64 << idx)) != 0
    } else {
        states.is_active(idx)
            && instrumentations[idx]
                .phases()
                .contains(InstrumentationPhases::FIELD)
            && instrumentations[idx].has_field_callbacks()
    }
}

/// Return the smallest slot index `>= start` that is active for this request
/// and participates in `phase`, or `instrumentations.len()` if none remain.
#[inline]
pub(crate) fn next_slot_with_phase(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    mask: u64,
    start: usize,
    phase: InstrumentationPhases,
) -> usize {
    let len = instrumentations.len();
    if len <= 64 {
        if start >= 64 {
            return len;
        }
        let rem = mask & (!0u64 << start);
        if rem == 0 {
            len
        } else {
            rem.trailing_zeros() as usize
        }
    } else {
        let mut idx = start;
        while idx < len
            && !(states.is_active(idx) && instrumentations[idx].phases().contains(phase))
        {
            idx += 1;
        }
        idx
    }
}
