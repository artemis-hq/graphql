//! Execution & validation instrumentation hooks plus built-in depth, complexity,
//! and field timing instrumentations.

mod field_timing;
mod max_complexity;
mod max_depth;
mod runners;

pub use self::field_timing::{FieldTiming, FieldTimingInstrumentation};
pub use self::max_complexity::{
    ComplexityConfig, MaxComplexityInstrumentation, compute_document_complexity,
    compute_query_complexity,
};
pub use self::max_depth::MaxDepthInstrumentation;
pub(crate) use self::runners::{
    CloseEvent, DeferredFieldEnds, ExecuteHooksRange, FieldLayerStep, OwnedRequestHooks,
    RequestHooks, close_request_hooks, field_depth_of_path, run_execute_chain,
    run_field_layer_root, run_parse_chain, run_subscribe_chain, run_validate_chain,
    start_request_mut, start_request_ref,
};
use self::runners::{
    FieldLayer, NextFieldDispatch, has_matching_inner_wrapper, next_field_dispatch,
    run_field_layer_async, run_field_layer_eager,
};

use std::any::Any;
use std::cell::Cell;
use std::future::Future;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use artemis_parser as ast;

use crate::error::{GraphQLError, PathSegment, SourceLocation};
use crate::executor::{ExecutionRequest, ExecutionResponse};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolveContext, ResolveFuture};
use crate::subscription::EventStream;
use crate::types::{FieldDef, ObjectType, Schema};
use crate::validation::validate_with_source_flags;
use crate::value::Value;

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
    /// When an outer parse hook returns [`ParseResult::validated`], inner
    /// `DocumentOnly` hooks are skipped because the cached document already
    /// passed them before being stored.
    DocumentOnly,
    /// Validation may depend on per-request inputs (`ValidateContext::data`,
    /// `extensions`, `operation_name`, per-request state, or dynamic policy).
    ///
    /// Even when a parse hook returns [`ParseResult::validated`], `PerRequest`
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

/// Opaque identity of one operation execution.
///
/// A single [`Instrumentation`] instance is usually shared (behind an `Arc`) by
/// many concurrent executions. Every hook of one execution receives the same
/// `ExecutionId`, and no two executions in the process share one, so stateful
/// instrumentations can keep per-execution state keyed by it instead of in one
/// shared buffer that concurrent executions would interleave into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExecutionId(u64);

impl ExecutionId {
    /// Sentinel id used on execution paths where no `EXECUTE` or `FIELD` hook
    /// can observe an `ExecutionId`, avoiding a global atomic increment.
    pub(crate) const NONE: Self = Self(0);

    /// Allocate a fresh, process-unique execution id.
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// High-level execution metadata passed to [`Instrumentation::on_execute_start`],
/// [`Instrumentation::on_execute_end`], [`Instrumentation::on_execute_cancelled`],
/// and [`Instrumentation::wrap_execute`].
#[derive(Clone, Copy)]
pub struct ExecutionInfo<'a> {
    /// Identity of this execution (shared with its [`FieldInstrumentationContext`]s).
    pub execution_id: ExecutionId,
    /// The schema being executed against.
    pub schema: &'a Schema,
    /// The parsed GraphQL document.
    pub document: &'a ast::Document,
    /// Optional operation name selected for execution.
    pub operation_name: Option<&'a str>,
    /// Operation type (`query`, `mutation`, `subscription`).
    pub operation_type: ast::OperationType,
    /// The operation definition selected for execution (resolved from
    /// `document` and `operation_name` by the executor).
    ///
    /// Pass it to [`compute_query_complexity`] together with
    /// [`ExecuteContext::variables`] to score the executing operation.
    pub operation: &'a ast::OperationDefinition,
    pub(crate) data: &'a RequestData,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
    pub(crate) is_incremental_followup: bool,
}

impl<'a> ExecutionInfo<'a> {
    /// `true` when this execution is a follow-up incremental unit (deferred
    /// grouped field set or streamed list batch) rather than a single or
    /// initial execution.
    #[inline]
    pub(crate) const fn is_incremental_followup(&self) -> bool {
        self.is_incremental_followup
    }
    /// Request-scoped context data attached to the [`ExecutionRequest`].
    #[inline]
    pub const fn data(&self) -> &'a RequestData {
        self.data
    }

    /// Request-scoped `extensions` map (for example `persistedQuery`).
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.extensions
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }
}

/// Per-field metadata passed to [`Instrumentation::on_field_start`] and
/// [`Instrumentation::on_field_end`].
#[derive(Clone, Copy)]
pub struct FieldInstrumentationContext<'a> {
    /// Identity of the execution resolving this field.
    pub execution_id: ExecutionId,
    /// Concrete parent object type.
    pub parent_type: &'a ObjectType,
    /// Field definition being resolved.
    pub field_def: &'a FieldDef,
    /// Response field name (alias if present, otherwise field name).
    pub response_name: &'a str,
    /// Response path to this field.
    pub path: &'a [PathSegment],
    /// `true` when this field is resolved by a registered custom
    /// [`FieldResolver`](crate::FieldResolver); `false` for the default
    /// property lookup or built-in introspection resolvers.
    pub has_custom_resolver: bool,
    pub(crate) data: &'a RequestData,
    pub(crate) local_context: &'a LocalContext,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> FieldInstrumentationContext<'a> {
    /// Request-scoped context data attached to the [`ExecutionRequest`].
    #[inline]
    pub const fn data(&self) -> &'a RequestData {
        self.data
    }

    /// Subtree-scoped local context inherited by this field.
    #[inline]
    pub const fn local_context(&self) -> &'a LocalContext {
        self.local_context
    }

    /// Look up a subtree-scoped local context value by type.
    #[inline]
    pub fn local<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.local_context.get::<T>()
    }

    /// Request-scoped `extensions` map.
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.extensions
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }
}

// ---------------------------------------------------------------------------
// Per-request state and wrapping hook types
// ---------------------------------------------------------------------------

/// Per-request bitset of instrumentations that returned
/// [`RequestAction::Continue`] (not [`RequestAction::Skip`]).
#[derive(Default)]
enum ActiveMask {
    #[default]
    All,
    Small(u64),
    Large(Vec<bool>),
}

impl ActiveMask {
    fn empty_for(total: usize) -> Self {
        if total <= 64 {
            Self::Small(0)
        } else {
            Self::Large(vec![false; total])
        }
    }

    #[inline]
    fn mark_active(&mut self, idx: usize) {
        match self {
            Self::All => {}
            Self::Small(bits) => *bits |= 1_u64 << idx,
            Self::Large(flags) => {
                if let Some(slot) = flags.get_mut(idx) {
                    *slot = true;
                }
            }
        }
    }

    #[inline]
    fn is_active(&self, idx: usize) -> bool {
        match self {
            Self::All => true,
            Self::Small(bits) => idx < 64 && ((*bits >> idx) & 1) != 0,
            Self::Large(flags) => flags.get(idx).copied().unwrap_or(false),
        }
    }

    #[inline]
    fn active_bits_u64(&self) -> Option<u64> {
        match self {
            Self::All => Some(!0u64),
            Self::Small(bits) => Some(*bits),
            Self::Large(_) => None,
        }
    }
}

/// Zero-allocation per-request state storage for the common 0–1
/// stateful-instrumentation cases (at any slot index, e.g. slot 1 behind
/// `DocumentCache` at slot 0).
#[derive(Default)]
enum StateSlots {
    #[default]
    None,
    One(u32, Box<dyn Any + Send + Sync>),
    Many(Box<[Option<Box<dyn Any + Send + Sync>>]>),
}

const _: () = assert!(std::mem::size_of::<StateSlots>() == 24);

/// Per-request instrumentation state and active-mask container.
#[derive(Default)]
pub(crate) struct RequestStates {
    active: ActiveMask,
    slots: StateSlots,
}

impl RequestStates {
    pub(crate) const EMPTY: Self = Self {
        active: ActiveMask::All,
        slots: StateSlots::None,
    };

    pub(crate) fn new_for(total: usize) -> Self {
        Self {
            active: ActiveMask::empty_for(total),
            slots: StateSlots::None,
        }
    }

    #[inline]
    pub(crate) fn mark_active(&mut self, idx: usize) {
        self.active.mark_active(idx);
    }

    #[inline]
    pub(crate) fn is_active(&self, idx: usize) -> bool {
        self.active.is_active(idx)
    }

    #[inline]
    pub(crate) fn active_bits_u64(&self) -> Option<u64> {
        self.active.active_bits_u64()
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> Option<&(dyn Any + Send + Sync)> {
        match &self.slots {
            StateSlots::None => None,
            StateSlots::One(slot, val) => (idx == *slot as usize).then_some(val.as_ref()),
            StateSlots::Many(slots) => slots.get(idx).and_then(Option::as_deref),
        }
    }

    #[inline]
    fn get_mut(&mut self, idx: usize) -> Option<&mut (dyn Any + Send + Sync)> {
        match &mut self.slots {
            StateSlots::None => None,
            StateSlots::One(slot, val) => (idx == *slot as usize).then_some(val.as_mut()),
            StateSlots::Many(slots) => slots.get_mut(idx).and_then(Option::as_deref_mut),
        }
    }

    fn take(&mut self, idx: usize) -> Option<Box<dyn Any + Send + Sync>> {
        match &mut self.slots {
            StateSlots::One(slot, _) if idx == *slot as usize => {
                match std::mem::take(&mut self.slots) {
                    StateSlots::One(_, val) => Some(val),
                    _ => unreachable!(),
                }
            }
            StateSlots::None | StateSlots::One(_, _) => None,
            StateSlots::Many(slots) => slots.get_mut(idx).and_then(Option::take),
        }
    }

    fn set(&mut self, idx: usize, total: usize, value: Box<dyn Any + Send + Sync>) {
        match &mut self.slots {
            StateSlots::None => {
                if let Ok(slot) = u32::try_from(idx) {
                    self.slots = StateSlots::One(slot, value);
                } else {
                    let mut v: Box<[Option<Box<dyn Any + Send + Sync>>]> =
                        (0..total.max(idx + 1)).map(|_| None).collect();
                    v[idx] = Some(value);
                    self.slots = StateSlots::Many(v);
                }
            }
            StateSlots::One(slot, val) if idx == *slot as usize => {
                *val = value;
            }
            StateSlots::One(_, _) => {
                let StateSlots::One(prev_slot, prev_val) = std::mem::take(&mut self.slots) else {
                    unreachable!();
                };
                let len = total.max(idx + 1).max(prev_slot as usize + 1);
                let mut v: Box<[Option<Box<dyn Any + Send + Sync>>]> =
                    (0..len).map(|_| None).collect();
                v[prev_slot as usize] = Some(prev_val);
                v[idx] = Some(value);
                self.slots = StateSlots::Many(v);
            }
            StateSlots::Many(slots) => {
                if idx < slots.len() {
                    slots[idx] = Some(value);
                } else {
                    let mut v = Vec::with_capacity(idx + 1);
                    for s in slots.iter_mut() {
                        v.push(s.take());
                    }
                    v.resize_with(idx + 1, || None);
                    v[idx] = Some(value);
                    self.slots = StateSlots::Many(v.into_boxed_slice());
                }
            }
        }
    }
}

/// Owned instrumentation list backing [`OwnedRequestHooks`] without cloning a
/// server's shared `Arc<[Arc<dyn Instrumentation>]>`.
pub(crate) enum OwnedInstrumentations {
    Vec(Vec<Arc<dyn Instrumentation>>),
    Shared(Arc<[Arc<dyn Instrumentation>]>),
}

impl OwnedInstrumentations {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[Arc<dyn Instrumentation>] {
        match self {
            Self::Vec(v) => v,
            Self::Shared(s) => s,
        }
    }
}

pub(crate) enum MutOrCow<'a, T: Clone> {
    Mut(&'a mut T),
    Borrowed(&'a T),
    Owned(T),
}

impl<T: Clone> MutOrCow<'_, T> {
    #[inline]
    pub(crate) fn get(&self) -> &T {
        match self {
            Self::Mut(v) => v,
            Self::Borrowed(v) => v,
            Self::Owned(v) => v,
        }
    }

    #[inline]
    fn get_mut(&mut self) -> &mut T {
        if let Self::Borrowed(v) = self {
            *self = Self::Owned((*v).clone());
        }
        match self {
            Self::Mut(v) => v,
            Self::Owned(v) => v,
            Self::Borrowed(_) => unreachable!(),
        }
    }
}

/// Mutable view of a GraphQL request passed to [`Instrumentation::on_request_start`].
///
/// Instrumentations can read request metadata (such as `extensions` for persisted
/// operations or `data` for HTTP headers), mutate the request (for example
/// substituting `query` before parsing), attach per-request state via
/// [`RequestContext::set_state`], or short-circuit the request by returning
/// [`RequestAction::Respond`].
pub struct RequestContext<'a> {
    schema: &'a Schema,
    query: MutOrCow<'a, String>,
    document_id: MutOrCow<'a, Option<String>>,
    operation_name: MutOrCow<'a, Option<String>>,
    variables: MutOrCow<'a, OrderedMap<String, Value>>,
    extensions: MutOrCow<'a, OrderedMap<String, Value>>,
    data: MutOrCow<'a, RequestData>,
    local_context: MutOrCow<'a, LocalContext>,
    validate: MutOrCow<'a, bool>,
    states: RequestStates,
    index: usize,
    total: usize,
}

impl<'a> RequestContext<'a> {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn from_mut_fields(
        schema: &'a Schema,
        query: &'a mut String,
        document_id: &'a mut Option<String>,
        operation_name: &'a mut Option<String>,
        variables: &'a mut OrderedMap<String, Value>,
        extensions: &'a mut OrderedMap<String, Value>,
        data: &'a mut RequestData,
        local_context: &'a mut LocalContext,
        validate: &'a mut bool,
        total: usize,
    ) -> Self {
        Self {
            schema,
            query: MutOrCow::Mut(query),
            document_id: MutOrCow::Mut(document_id),
            operation_name: MutOrCow::Mut(operation_name),
            variables: MutOrCow::Mut(variables),
            extensions: MutOrCow::Mut(extensions),
            data: MutOrCow::Mut(data),
            local_context: MutOrCow::Mut(local_context),
            validate: MutOrCow::Mut(validate),
            states: RequestStates::new_for(total),
            index: 0,
            total,
        }
    }

    pub(crate) fn from_ref(
        schema: &'a Schema,
        request: &'a ExecutionRequest,
        total: usize,
    ) -> Self {
        Self {
            schema,
            query: MutOrCow::Borrowed(&request.query),
            document_id: MutOrCow::Borrowed(&request.document_id),
            operation_name: MutOrCow::Borrowed(&request.operation_name),
            variables: MutOrCow::Borrowed(&request.variables),
            extensions: MutOrCow::Borrowed(&request.extensions),
            data: MutOrCow::Borrowed(&request.data),
            local_context: MutOrCow::Borrowed(&request.local_context),
            validate: MutOrCow::Borrowed(&request.validate),
            states: RequestStates::new_for(total),
            index: 0,
            total,
        }
    }

    pub(crate) fn into_ref_parts(self) -> (RequestStates, RequestRefOverrides) {
        let operation_name = match self.operation_name {
            MutOrCow::Owned(v) => OperationNameOverride::Set(v),
            _ => OperationNameOverride::Unchanged,
        };
        let variables = match self.variables {
            MutOrCow::Owned(v) => Some(v),
            _ => None,
        };
        let extensions = match self.extensions {
            MutOrCow::Owned(v) => Some(v),
            _ => None,
        };
        let data = match self.data {
            MutOrCow::Owned(v) => Some(v),
            _ => None,
        };
        let local_context = match self.local_context {
            MutOrCow::Owned(v) => Some(v),
            _ => None,
        };
        let owned = if !matches!(operation_name, OperationNameOverride::Unchanged)
            || variables.is_some()
            || extensions.is_some()
            || data.is_some()
            || local_context.is_some()
        {
            Some(Box::new(RequestOwnedOverrides {
                operation_name,
                variables,
                extensions,
                data,
                local_context,
            }))
        } else {
            None
        };
        (
            self.states,
            RequestRefOverrides {
                owned,
                validate: *self.validate.get(),
            },
        )
    }

    /// The schema this request runs against.
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.schema
    }

    /// The GraphQL document source text.
    #[inline]
    pub fn query(&self) -> &str {
        self.query.get()
    }

    /// Replace the GraphQL document source text before parsing.
    #[inline]
    pub fn set_query(&mut self, query: impl Into<String>) {
        *self.query.get_mut() = query.into();
    }

    /// Mutable access to the GraphQL document source text.
    #[inline]
    pub fn query_mut(&mut self) -> &mut String {
        self.query.get_mut()
    }

    /// The persisted document identifier (`documentId`), if supplied.
    #[inline]
    pub fn document_id(&self) -> Option<&str> {
        self.document_id.get().as_deref()
    }

    /// Set or clear the persisted document identifier (`documentId`).
    #[inline]
    pub fn set_document_id(&mut self, id: Option<String>) {
        *self.document_id.get_mut() = id;
    }

    /// The selected operation name, if any.
    #[inline]
    pub fn operation_name(&self) -> Option<&str> {
        self.operation_name.get().as_deref()
    }

    /// Set or clear the selected operation name.
    #[inline]
    pub fn set_operation_name(&mut self, name: Option<String>) {
        *self.operation_name.get_mut() = name;
    }

    /// Raw operation variables.
    #[inline]
    pub fn variables(&self) -> &OrderedMap<String, Value> {
        self.variables.get()
    }

    /// Mutable access to raw operation variables.
    #[inline]
    pub fn variables_mut(&mut self) -> &mut OrderedMap<String, Value> {
        self.variables.get_mut()
    }

    /// Request `extensions` map (for example `persistedQuery.sha256Hash`).
    #[inline]
    pub fn extensions(&self) -> &OrderedMap<String, Value> {
        self.extensions.get()
    }

    /// Mutable access to the request `extensions` map.
    #[inline]
    pub fn extensions_mut(&mut self) -> &mut OrderedMap<String, Value> {
        self.extensions.get_mut()
    }

    /// Request-scoped context data (for example HTTP headers or auth claims).
    #[inline]
    pub fn data(&self) -> &RequestData {
        self.data.get()
    }

    /// Mutable access to request-scoped context data.
    #[inline]
    pub fn data_mut(&mut self) -> &mut RequestData {
        self.data.get_mut()
    }

    /// Initial subtree-scoped local context for this request.
    #[inline]
    pub fn local_context(&self) -> &LocalContext {
        self.local_context.get()
    }

    /// Mutable access to the initial subtree-scoped local context for this request.
    #[inline]
    pub fn local_context_mut(&mut self) -> &mut LocalContext {
        self.local_context.get_mut()
    }

    /// Whether document validation is enabled for this request.
    #[inline]
    pub fn validate(&self) -> bool {
        *self.validate.get()
    }

    /// Enable or disable document validation for this request.
    #[inline]
    pub fn set_validate(&mut self, validate: bool) {
        *self.validate.get_mut() = validate;
    }

    /// Attach per-request state belonging to this instrumentation.
    ///
    /// Every subsequent hook of this request invoked on the same
    /// instrumentation receives this value via its `.state::<T>()` accessor,
    /// without needing a global map keyed by [`ExecutionId`].
    pub fn set_state<T: Send + Sync + 'static>(&mut self, state: T) {
        self.states.set(self.index, self.total, Box::new(state));
    }

    /// Retrieve this instrumentation's per-request state, downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.states
            .get(self.index)
            .and_then(|s| s.downcast_ref::<T>())
    }

    /// Mutably retrieve this instrumentation's per-request state, downcast to `T`.
    #[inline]
    pub fn state_mut<T: Send + Sync + 'static>(&mut self) -> Option<&mut T> {
        self.states
            .get_mut(self.index)
            .and_then(|s| s.downcast_mut::<T>())
    }

    /// Remove and return this instrumentation's per-request state if it has type `T`.
    pub fn take_state<T: Send + Sync + 'static>(&mut self) -> Option<T> {
        let boxed = self.states.take(self.index)?;
        match boxed.downcast::<T>() {
            Ok(val) => Some(*val),
            Err(orig) => {
                self.states.set(self.index, self.total, orig);
                None
            }
        }
    }
}

pub(crate) enum OperationNameOverride {
    Unchanged,
    Set(Option<String>),
}

/// Owned request overrides allocated out-of-line only when an
/// `on_request_start` hook actually mutates a field during `execute_document`.
pub(crate) struct RequestOwnedOverrides {
    pub(crate) operation_name: OperationNameOverride,
    pub(crate) variables: Option<OrderedMap<String, Value>>,
    pub(crate) extensions: Option<OrderedMap<String, Value>>,
    pub(crate) data: Option<RequestData>,
    pub(crate) local_context: Option<LocalContext>,
}

/// Compact borrowed-or-mutated request fields returned after `on_request_start`
/// in `execute_document` (which receives `&ExecutionRequest`).
pub(crate) struct RequestRefOverrides {
    pub(crate) owned: Option<Box<RequestOwnedOverrides>>,
    pub(crate) validate: bool,
}

impl RequestRefOverrides {
    /// No `on_request_start` edits: every accessor returns `req`'s field.
    #[inline]
    pub(crate) const fn unchanged(req: &ExecutionRequest) -> Self {
        Self {
            owned: None,
            validate: req.validate,
        }
    }

    #[inline]
    pub(crate) fn operation_name<'a>(&'a self, req: &'a ExecutionRequest) -> Option<&'a str> {
        match self.owned.as_deref() {
            Some(RequestOwnedOverrides {
                operation_name: OperationNameOverride::Set(v),
                ..
            }) => v.as_deref(),
            _ => req.operation_name.as_deref(),
        }
    }

    #[inline]
    pub(crate) fn variables<'a>(
        &'a self,
        req: &'a ExecutionRequest,
    ) -> &'a OrderedMap<String, Value> {
        self.owned
            .as_deref()
            .and_then(|o| o.variables.as_ref())
            .unwrap_or(&req.variables)
    }

    #[inline]
    pub(crate) fn extensions<'a>(
        &'a self,
        req: &'a ExecutionRequest,
    ) -> &'a OrderedMap<String, Value> {
        self.owned
            .as_deref()
            .and_then(|o| o.extensions.as_ref())
            .unwrap_or(&req.extensions)
    }

    #[inline]
    pub(crate) fn data<'a>(&'a self, req: &'a ExecutionRequest) -> &'a RequestData {
        self.owned
            .as_deref()
            .and_then(|o| o.data.as_ref())
            .unwrap_or(&req.data)
    }

    #[inline]
    pub(crate) fn local_context<'a>(&'a self, req: &'a ExecutionRequest) -> &'a LocalContext {
        self.owned
            .as_deref()
            .and_then(|o| o.local_context.as_ref())
            .unwrap_or(&req.local_context)
    }
}

/// Control flow returned by [`Instrumentation::on_request_start`].
pub enum RequestAction {
    /// Proceed to the next instrumentation and the remaining request phases.
    Continue,
    /// Opt this instrumentation out of all remaining hooks for this request
    /// (`on_request_end`, `on_request_cancelled`, parse/validate/subscribe/execute,
    /// and field hooks). When every instrumentation skips, the executor takes its
    /// zero-overhead uninstrumented fast path.
    Skip,
    /// Short-circuit the request and return this response immediately without
    /// parsing, validating, subscribing, or executing.
    Respond(ExecutionResponse),
}

/// Read-only request metadata passed to [`Instrumentation::on_request_end`] and
/// [`Instrumentation::on_request_cancelled`].
pub struct RequestEndContext<'a> {
    schema: &'a Schema,
    data: &'a RequestData,
    extensions: &'a OrderedMap<String, Value>,
    state: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> RequestEndContext<'a> {
    /// The schema this request ran against.
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.schema
    }

    /// Request-scoped context data.
    #[inline]
    pub const fn data(&self) -> &'a RequestData {
        self.data
    }

    /// Request `extensions` map.
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.extensions
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.state.and_then(|s| s.downcast_ref::<T>())
    }
}

/// Context passed to [`Instrumentation::wrap_parse`].
#[derive(Clone, Copy)]
pub struct ParseContext<'a> {
    /// The schema this request runs against.
    pub schema: &'a Schema,
    /// GraphQL document source text to parse.
    pub source: &'a str,
    /// Selected operation name, if any.
    pub operation_name: Option<&'a str>,
    /// Request-scoped context data.
    pub data: &'a RequestData,
    /// Request `extensions` map.
    pub extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
    pub(crate) parse_options: &'a ast::ParseOptions,
}

impl<'a> ParseContext<'a> {
    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }

    /// The parser limits and grammar options ([`crate::ExecutionRequest::parse_options`])
    /// configured for this request.
    #[inline]
    pub const fn parse_options(&self) -> ast::ParseOptions {
        *self.parse_options
    }
}

/// Output of the parse phase returned by [`Instrumentation::wrap_parse`] and
/// [`NextParse::run`].
pub struct ParseResult {
    /// Shared parsed AST document, or syntax/parse errors.
    pub result: Result<Arc<ast::Document>, Vec<GraphQLError>>,
    /// When `true`, the document is already known to be valid for this schema
    /// (including any validation-time guards such as depth/complexity limits),
    /// so the validation phase is skipped.
    pub validated: bool,
}

impl ParseResult {
    /// Return a freshly parsed (not yet validated) document.
    #[inline]
    pub const fn parsed(document: Arc<ast::Document>) -> Self {
        Self {
            result: Ok(document),
            validated: false,
        }
    }

    /// Return a cached document that has already passed validation and
    /// validation-time guards; the executor will skip both parsing and
    /// validation.
    #[inline]
    pub const fn validated(document: Arc<ast::Document>) -> Self {
        Self {
            result: Ok(document),
            validated: true,
        }
    }

    /// Return parse errors, aborting the request before validation or execution.
    #[inline]
    pub const fn errors(errors: Vec<GraphQLError>) -> Self {
        Self {
            result: Err(errors),
            validated: false,
        }
    }

    /// `true` if parsing produced a document with no errors.
    #[inline]
    pub const fn is_ok(&self) -> bool {
        self.result.is_ok()
    }
}

/// Lifecycle phase of parse-chain validation attribution.
///
/// Model-checked in `spec/ParseValidation.tla`; [`parse_validation_transition`]
/// is pinned to that spec's transition table on every `(phase, event)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseValidationPhase {
    /// No validated document is currently attributed (initial state, or the
    /// latest returning layer produced an unvalidated `Ok` document).
    Unvalidated,
    /// A parse hook returned `Ok(doc)` with `validated: true`, and no enclosing
    /// hook has downgraded, errored, or replaced that `Arc<ast::Document>`.
    Validated,
    /// The latest returning layer produced `Err(...)` (regardless of
    /// `ParseResult::validated`), clearing any inner attribution so an
    /// enclosing recovery hook cannot inherit a stale `validated_by`.
    Error,
}

/// Event observed when a parse hook returns a [`ParseResult`].
///
/// Mirrors `ValidationEvents` in `spec/ParseValidation.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseValidationEvent {
    /// Returned `Ok(doc)` with `validated: false`.
    Unvalidated,
    /// Returned `Ok(doc)` with `validated: true` and the exact same
    /// `Arc<ast::Document>` allocation as the currently attributed document
    /// (pass-through).
    ValidatedSameDoc,
    /// Returned `Ok(doc)` with `validated: true` for a document that is not
    /// the currently attributed `Arc<ast::Document>` (initial cache hit,
    /// upgrade from unvalidated/error, or document replacement).
    ValidatedNewDoc,
    /// Returned `Err(...)` (whether `validated` is `false` or `true`).
    Error,
}

/// Action executed by [`ParseValidationState::on_hook_return`] for one
/// `(phase, event)` transition.
///
/// Mirrors `ValidationTransition` in `spec/ParseValidation.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseValidationAction {
    /// Clear any stored attribution and enter `Unvalidated`.
    ClearToUnvalidated,
    /// Clear any stored attribution and enter `Error`.
    ClearToError,
    /// Keep the existing `Validated { by, doc }` attribution unchanged.
    PreserveAttribution,
    /// Attribute `Validated { by: idx, doc: Arc::downgrade(doc) }` to the
    /// returning hook `idx`.
    AttributeToHook,
}

/// Pure transition function of parse-chain validation attribution
/// (`spec/ParseValidation.tla`).
#[expect(clippy::match_same_arms)] // one row per row of the spec's table
pub(crate) const fn parse_validation_transition(
    phase: ParseValidationPhase,
    event: ParseValidationEvent,
) -> (ParseValidationPhase, ParseValidationAction) {
    use ParseValidationAction as A;
    use ParseValidationEvent as E;
    use ParseValidationPhase as P;
    match (phase, event) {
        (P::Unvalidated, E::Unvalidated) => (P::Unvalidated, A::ClearToUnvalidated),
        (P::Unvalidated, E::ValidatedSameDoc) => (P::Validated, A::AttributeToHook),
        (P::Unvalidated, E::ValidatedNewDoc) => (P::Validated, A::AttributeToHook),
        (P::Unvalidated, E::Error) => (P::Error, A::ClearToError),
        (P::Validated, E::Unvalidated) => (P::Unvalidated, A::ClearToUnvalidated),
        (P::Validated, E::ValidatedSameDoc) => (P::Validated, A::PreserveAttribution),
        (P::Validated, E::ValidatedNewDoc) => (P::Validated, A::AttributeToHook),
        (P::Validated, E::Error) => (P::Error, A::ClearToError),
        (P::Error, E::Unvalidated) => (P::Unvalidated, A::ClearToUnvalidated),
        (P::Error, E::ValidatedSameDoc) => (P::Validated, A::AttributeToHook),
        (P::Error, E::ValidatedNewDoc) => (P::Validated, A::AttributeToHook),
        (P::Error, E::Error) => (P::Error, A::ClearToError),
    }
}

/// Explicit parse-chain validation attribution state threaded through
/// [`NextParse`] inside [`run_parse_chain`].
///
/// Only [`Self::Validated`] carries a validator hook index and a [`Weak`]
/// identity anchor for the exact `Arc<ast::Document>` that hook vouched for.
/// Keeping the `Weak` alive prevents the `ArcInner` heap block from being
/// reused at the same address (eliminating ABA false positives when an outer
/// hook drops `doc_a` and allocates `doc_b`) and ensures `Arc::make_mut`
/// allocates a distinct `Arc` address if an outer hook mutates a unique `Arc`.
#[derive(Default)]
pub(crate) enum ParseValidationState {
    #[default]
    Unvalidated,
    Validated {
        by: usize,
        doc: Weak<ast::Document>,
    },
    Error,
}

impl ParseValidationState {
    #[inline]
    pub(crate) const fn phase(&self) -> ParseValidationPhase {
        match self {
            Self::Unvalidated => ParseValidationPhase::Unvalidated,
            Self::Validated { .. } => ParseValidationPhase::Validated,
            Self::Error => ParseValidationPhase::Error,
        }
    }

    /// The attributed validator hook index, present iff in [`Self::Validated`].
    #[inline]
    pub(crate) const fn validated_by(&self) -> Option<usize> {
        match self {
            Self::Validated { by, .. } => Some(*by),
            Self::Unvalidated | Self::Error => None,
        }
    }

    /// Record the default parser's outcome at the bottom of the parse chain.
    #[inline]
    pub(crate) fn on_default_parse(&mut self, is_ok: bool) {
        let event = if is_ok {
            ParseValidationEvent::Unvalidated
        } else {
            ParseValidationEvent::Error
        };
        let (next_phase, action) = parse_validation_transition(self.phase(), event);
        match action {
            ParseValidationAction::ClearToUnvalidated => *self = Self::Unvalidated,
            ParseValidationAction::ClearToError => *self = Self::Error,
            ParseValidationAction::PreserveAttribution | ParseValidationAction::AttributeToHook => {
                unreachable!("default parser never produces a validated event")
            }
        }
        debug_assert_eq!(self.phase(), next_phase);
    }

    /// Classify a returning parse hook's [`ParseResult`] against the current
    /// state and apply [`parse_validation_transition`].
    #[inline]
    pub(crate) fn on_hook_return(&mut self, idx: usize, result: &ParseResult) {
        const {
            assert!(
                size_of::<ast::Document>() > 0,
                "Weak::as_ptr identity check requires non-ZST ast::Document"
            );
        }
        let event = match (&result.result, result.validated) {
            (Err(_), _) => ParseValidationEvent::Error,
            (Ok(_), false) => ParseValidationEvent::Unvalidated,
            (Ok(doc), true) => match self {
                Self::Validated { doc: prev, .. }
                    if std::ptr::eq(prev.as_ptr(), Arc::as_ptr(doc)) =>
                {
                    ParseValidationEvent::ValidatedSameDoc
                }
                _ => ParseValidationEvent::ValidatedNewDoc,
            },
        };
        let (next_phase, action) = parse_validation_transition(self.phase(), event);
        match action {
            ParseValidationAction::ClearToUnvalidated => {
                *self = Self::Unvalidated;
            }
            ParseValidationAction::ClearToError => {
                *self = Self::Error;
            }
            ParseValidationAction::PreserveAttribution => {}
            ParseValidationAction::AttributeToHook => {
                if let Ok(doc) = &result.result {
                    *self = Self::Validated {
                        by: idx,
                        doc: Arc::downgrade(doc),
                    };
                }
            }
        }
        debug_assert_eq!(self.phase(), next_phase);
    }
}

/// Continuation invoking the next [`Instrumentation::wrap_parse`] layer or the
/// default GraphQL parser.
pub struct NextParse<'a> {
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    index: usize,
    parse_mask: u64,
    parse_options: &'a ast::ParseOptions,
    validation: &'a Cell<ParseValidationState>,
}

impl<'a> NextParse<'a> {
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
                    Ok(doc) => ParseResult::parsed(Arc::new(doc)),
                    Err(parse_errs) => ParseResult::errors(
                        parse_errs
                            .iter()
                            .map(GraphQLError::from_parse_error)
                            .collect(),
                    ),
                };
            let mut state = self.validation.take();
            state.on_default_parse(result.is_ok());
            self.validation.set(state);
            return result;
        }
        let inst = &self.instrumentations[idx];
        inst.on_parse_start(ctx.source);
        ctx.request_state = self.states.get(idx);
        let result = inst.wrap_parse(
            ctx,
            NextParse {
                instrumentations: self.instrumentations,
                states: self.states,
                index: idx + 1,
                parse_mask: self.parse_mask,
                parse_options: self.parse_options,
                validation: self.validation,
            },
        );
        let mut state = self.validation.take();
        state.on_hook_return(idx, &result);
        self.validation.set(state);
        match &result.result {
            Ok(_) => inst.on_parse_end(&[]),
            Err(errs) => inst.on_parse_end(errs),
        }
        result
    }
}

/// Context passed to [`Instrumentation::wrap_validate`].
#[derive(Clone, Copy)]
pub struct ValidateContext<'a> {
    /// The schema being validated against.
    pub schema: &'a Schema,
    /// The parsed GraphQL document.
    pub document: &'a ast::Document,
    /// Original document source text, if available (`None` when called via
    /// [`crate::execute_document`]).
    pub source: Option<&'a str>,
    /// Selected operation name, if any.
    pub operation_name: Option<&'a str>,
    /// Request-scoped context data.
    pub data: &'a RequestData,
    /// Request `extensions` map.
    pub extensions: &'a OrderedMap<String, Value>,
    pub(crate) document_arc: Option<&'a Arc<ast::Document>>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
    pub(crate) already_validated: bool,
    pub(crate) max_depth: Option<usize>,
    pub(crate) deferred_commits: &'a crate::persisted::DeferredValidateCommits,
}

impl<'a> ValidateContext<'a> {
    /// Shared `Arc<ast::Document>` handle when the document was parsed (or
    /// supplied by [`Instrumentation::wrap_parse`]), allowing a validation cache
    /// to store it via `Arc::clone` without cloning the AST.
    ///
    /// Returns `None` when [`crate::execute_document`] is called directly with
    /// a borrowed `&ast::Document`.
    #[inline]
    pub const fn document_arc(&self) -> Option<&'a Arc<ast::Document>> {
        self.document_arc
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }

    /// `true` when the document was served from a parse hook as
    /// [`ParseResult::validated`] and this validation pass is running only
    /// per-request or outer hooks (the built-in GraphQL validator is skipped).
    #[inline]
    pub const fn already_validated(&self) -> bool {
        self.already_validated
    }

    /// The built-in selection-set depth limit (`ExecutionRequest::max_depth`)
    /// configured for this request, or `None` if disabled.
    #[inline]
    pub const fn max_depth(&self) -> Option<usize> {
        self.max_depth
    }
}

/// Output of the validation phase returned by [`Instrumentation::wrap_validate`]
/// and [`NextValidate::run`].
pub struct ValidateResult {
    /// Validation errors (empty means the document is valid).
    pub errors: Vec<GraphQLError>,
    pub(crate) saw_incremental: Option<bool>,
}

impl ValidateResult {
    /// Return a successful validation result with no errors.
    #[inline]
    pub const fn ok() -> Self {
        Self {
            errors: Vec::new(),
            saw_incremental: None,
        }
    }

    /// Return validation errors, aborting the request before execution.
    #[inline]
    pub const fn errors(errors: Vec<GraphQLError>) -> Self {
        Self {
            errors,
            saw_incremental: None,
        }
    }

    /// `true` if validation produced no errors.
    #[inline]
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Whether instrumentation `index` must run during validation when an outer
/// parse hook at `validated_by` returned [`ParseResult::validated`].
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
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    index: usize,
    validate_mask: u64,
    validated_by: Option<usize>,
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

/// Context passed to [`Instrumentation::wrap_subscribe`].
#[derive(Clone, Copy)]
pub struct SubscribeContext<'a> {
    /// The schema being subscribed against.
    pub schema: &'a Schema,
    /// The parsed GraphQL document.
    pub document: &'a ast::Document,
    /// Selected operation name, if any.
    pub operation_name: Option<&'a str>,
    /// The selected subscription operation definition.
    pub operation: &'a ast::OperationDefinition,
    /// Coerced operation variables.
    pub variables: &'a OrderedMap<String, Value>,
    /// Request-scoped context data.
    pub data: &'a RequestData,
    /// Request `extensions` map.
    pub extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> SubscribeContext<'a> {
    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }
}

pub(crate) trait DynSubscribeBase<'a>: Send {
    fn call(
        &mut self,
        ctx: SubscribeContext<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>>;
}

struct FnSubscribeBase<F>(Option<F>);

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
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    index: usize,
    subscribe_mask: u64,
    base: &'a mut dyn DynSubscribeBase<'a>,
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

/// Context passed to [`Instrumentation::wrap_execute`].
#[derive(Clone, Copy)]
pub struct ExecuteContext<'a> {
    /// Execution metadata (`execution_id`, `schema`, `document`,
    /// `operation_name`, `operation_type`, `data`, `extensions`, `state`).
    pub info: ExecutionInfo<'a>,
    /// Coerced operation variables.
    pub variables: &'a OrderedMap<String, Value>,
}

impl<'a> ExecuteContext<'a> {
    /// Request-scoped context data.
    #[inline]
    pub const fn data(&self) -> &'a RequestData {
        self.info.data()
    }

    /// Request `extensions` map.
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.info.extensions()
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.info.state()
    }
}

/// Control flow returned by [`Instrumentation::wrap_execute`].
///
/// Returning [`ExecuteAction::Continue`] (the default) passes control to the
/// next layer without boxing a future, keeping observing-only instrumentations
/// allocation-free on the execution boundary.
pub enum ExecuteAction<'a> {
    /// Pass through to the next wrapper or executor with no future allocation.
    Continue(ExecuteContext<'a>, NextExecute<'a>),
    /// Short-circuit this execution immediately with a complete response.
    Respond(ExecutionResponse),
    /// Wrap this execution asynchronously (typically calling `next.run(ctx).await`).
    Future(BoxFuture<'a, ExecutionResponse>),
}

impl<'a> ExecuteAction<'a> {
    /// Wrap an async future as [`ExecuteAction::Future`].
    #[inline]
    pub fn future<F>(fut: F) -> Self
    where
        F: Future<Output = ExecutionResponse> + Send + 'a,
    {
        Self::Future(Box::pin(fut))
    }
}

pub(crate) trait DynExecuteBase<'a>: Send {
    fn call(&mut self, ctx: ExecuteContext<'a>) -> BoxFuture<'a, ExecutionResponse>;
}

struct FnExecuteBase<F>(Option<F>);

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
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    index: usize,
    execute_mask: u64,
    base: &'a mut dyn DynExecuteBase<'a>,
    commit: Option<&'a crate::executor::ExecuteCommit>,
}

impl<'a> NextExecute<'a> {
    pub(crate) fn new(
        instrumentations: &'a [Arc<dyn Instrumentation>],
        states: &'a RequestStates,
        index: usize,
        execute_mask: u64,
        base: &'a mut dyn DynExecuteBase<'a>,
        commit: Option<&'a crate::executor::ExecuteCommit>,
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
        let first = next_slot_with_phase(
            instrumentations,
            states,
            execute_mask,
            self.index,
            InstrumentationPhases::EXECUTE,
        );
        if first >= instrumentations.len() {
            return self.base.call(ctx);
        }
        let mut base = self.base;
        let cancellation = ctx.info.data.get::<crate::timeout::Cancellation>();
        Box::pin(async move {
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
                    ExecuteAction::Respond(mut resp) => {
                        if let Some(commit) = commit {
                            return commit.settle_nested_guard(cancellation, guard, resp);
                        }
                        guard.finish(&mut resp);
                        return resp;
                    }
                    ExecuteAction::Future(fut) => {
                        let mut resp = fut.await;
                        if let Some(commit) = commit {
                            return commit.settle_nested_guard(cancellation, guard, resp);
                        }
                        guard.finish(&mut resp);
                        return resp;
                    }
                }
                i = next_slot_with_phase(
                    instrumentations,
                    states,
                    execute_mask,
                    i + 1,
                    InstrumentationPhases::EXECUTE,
                );
            }
            let mut resp = base.call(ctx).await;
            if let Some(commit) = commit {
                return commit.settle_nested_guard(cancellation, guard, resp);
            }
            guard.finish(&mut resp);
            resp
        })
    }
}

/// Context passed to [`FieldWrapper::wrap_field`].
pub struct FieldWrapContext<'a> {
    /// Identity of the execution resolving this field.
    pub execution_id: ExecutionId,
    /// Response field name (alias if present, otherwise field name).
    pub response_name: &'a str,
    /// `true` when this field is resolved by a registered custom
    /// [`FieldResolver`](crate::FieldResolver); `false` for the default
    /// property lookup or built-in introspection resolvers.
    pub has_custom_resolver: bool,
    /// Full resolver context for this field.
    pub resolve: ResolveContext<'a>,
    /// Request `extensions` map.
    pub extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_state: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> FieldWrapContext<'a> {
    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
    }

    /// Create a view of this context with `resolve.parent` replaced by a
    /// shorter-lived reference.
    #[inline]
    pub(crate) fn reborrow_with_parent<'p>(&self, parent: &'p Value) -> FieldWrapContext<'p>
    where
        'a: 'p,
    {
        FieldWrapContext {
            execution_id: self.execution_id,
            response_name: self.response_name,
            has_custom_resolver: self.has_custom_resolver,
            resolve: self.resolve.reborrow_with_parent(parent),
            extensions: self.extensions,
            request_state: self.request_state,
        }
    }
}

pub(crate) trait DynFieldBase: Send {
    /// `true` when [`Self::resolve`] is guaranteed to return
    /// [`ResolveFuture::Ready`] without suspending (e.g., default property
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
        ResolveFuture::Pending(Box::pin(async move {
            let parent = parent;
            let ctx = ctx.reborrow_with_parent(&parent);
            this.resolve(ctx).await
        }))
    }
}

/// Continuation invoking the next [`FieldWrapper`] or the underlying field
/// resolver (custom resolver, introspection resolver, or default property
/// lookup).
pub struct NextField<'a> {
    instrumentations: &'a [Arc<dyn Instrumentation>],
    states: &'a RequestStates,
    index: usize,
    field_mask: u64,
    field_cb_mask: u64,
    location: Option<SourceLocation>,
    base: &'a mut (dyn DynFieldBase + 'a),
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
        let inner_may_suspend = if has_inner_callbacks {
            !self.base.is_always_sync()
                || has_matching_inner_wrapper(
                    self.instrumentations,
                    self.states,
                    self.field_mask,
                    self.index,
                    ctx.resolve.parent_type,
                    ctx.resolve.field_def,
                    ctx.has_custom_resolver,
                    field_depth_of_path(ctx.resolve.path),
                )
        } else {
            false
        };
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
                ResolveFuture::Pending(Box::pin(run_field_layer_async(layer, ctx)))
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
        ResolveFuture::Pending(Box::pin(async move {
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
        }))
    }
}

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
    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
    }

    /// Called instead of [`Self::on_request_end`] when a request that entered
    /// [`Self::on_request_start`] is cancelled before completing (future
    /// dropped, streaming response closed/dropped early, or panic unwind).
    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {}

    /// Called before parsing a GraphQL query string.
    fn on_parse_start(&self, _source: &str) {}

    /// Wrap, replace, or short-circuit the parse phase.
    ///
    /// Return [`ParseResult::validated`] to supply a cached, already-validated
    /// `Arc<ast::Document>` and skip both parsing and validation; return
    /// [`ParseResult::parsed`] to skip parsing while still running validation;
    /// or call `next.run(ctx)` to delegate to inner layers and the parser.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_validation_state_detects_drop_realloc_and_make_mut() {
        let mut state = ParseValidationState::Unvalidated;

        // Inner hook (2) produces a unique validated Arc<Document>.
        let doc_a = Arc::new(ast::parse("{ a }").into_result().expect("valid"));
        let res_inner = ParseResult::validated(doc_a);
        state.on_hook_return(2, &res_inner);
        assert_eq!(state.phase(), ParseValidationPhase::Validated);
        assert_eq!(state.validated_by(), Some(2));

        // Pass-through of the exact same Arc preserves inner attribution (2).
        state.on_hook_return(1, &res_inner);
        assert_eq!(state.validated_by(), Some(2));

        // Dropping `res_inner` while `state` holds a `Weak` prevents address reuse
        // (ABA); allocating a fresh Arc must re-attribute to hook 0.
        drop(res_inner);
        let doc_b = Arc::new(ast::parse("{ b }").into_result().expect("valid"));
        let mut res_outer = ParseResult::validated(doc_b);
        state.on_hook_return(0, &res_outer);
        assert_eq!(state.phase(), ParseValidationPhase::Validated);
        assert_eq!(state.validated_by(), Some(0));

        // Calling `Arc::make_mut` on the unique `Arc` while `state` holds a `Weak`
        // forces a new `ArcInner` allocation, so returning it re-attributes.
        let mut state2 = ParseValidationState::Unvalidated;
        state2.on_hook_return(2, &res_outer);
        assert_eq!(state2.validated_by(), Some(2));
        if let Ok(doc_arc) = &mut res_outer.result {
            let _mut_doc = Arc::make_mut(doc_arc);
        }
        state2.on_hook_return(0, &res_outer);
        assert_eq!(state2.validated_by(), Some(0));
    }
}
