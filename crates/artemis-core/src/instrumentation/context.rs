//! Execution, field, request, parse, validate, subscribe, and execute context
//! types plus per-request state containers.

use std::any::Any;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use artemis_parser as ast;

use crate::error::{GraphQLError, PathSegment};
use crate::executor::{ExecutionRequest, ExecutionResponse};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolveContext, ResolverRegistry};
use crate::types::{FieldDef, ObjectType, Schema};
use crate::value::Value;

#[cfg(doc)]
use super::{
    FieldWrapper, NextParse, NextValidate, OwnedRequestHooks, ValidationCacheability,
    compute_query_complexity, run_parse_chain,
};
use super::{Instrumentation, NextExecute};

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

/// Explicit per-request [`DocumentCache`](crate::DocumentCache) lookup status
/// recorded during the parse phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub(crate) enum DocumentCacheStatus {
    /// No `DocumentCache` ran for this request, or the request terminated
    /// before reaching a `DocumentCache` lookup.
    #[default]
    NotRun = 0,
    /// `DocumentCache` looked up the query and missed.
    Miss = 1,
    /// `DocumentCache` served the validated document from cache.
    Hit = 2,
}

impl DocumentCacheStatus {
    /// Convert to the public `Option<bool>` representation:
    /// `None` for `NotRun`, `Some(false)` for `Miss`, `Some(true)` for `Hit`.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn into_option(self) -> Option<bool> {
        match self {
            Self::NotRun => None,
            Self::Miss => Some(false),
            Self::Hit => Some(true),
        }
    }
}

/// Event recorded by [`DocumentCache`](crate::DocumentCache) during the parse phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DocumentCacheEvent {
    /// A `DocumentCache` lookup missed.
    Miss,
    /// A `DocumentCache` lookup hit and returned a cached validated AST.
    Hit,
}

/// Pure transition table for per-request [`DocumentCacheStatus`].
///
/// `Hit` is sticky once any `DocumentCache` in the parse chain serves a cached
/// document; an outer miss followed by an inner hit transitions `Miss -> Hit`.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn document_cache_transition(
    status: DocumentCacheStatus,
    event: DocumentCacheEvent,
) -> DocumentCacheStatus {
    use DocumentCacheEvent as E;
    use DocumentCacheStatus as S;
    match status {
        S::NotRun | S::Miss => match event {
            E::Miss => S::Miss,
            E::Hit => S::Hit,
        },
        S::Hit => match event {
            E::Miss | E::Hit => S::Hit,
        },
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
    /// The request's `operationName`, if any: as supplied by the client (or the
    /// `execute_document` caller), or as replaced by an
    /// [`Instrumentation::on_request_start`] hook via
    /// [`RequestContext::set_operation_name`].
    ///
    /// This is `None` when the request omitted `operationName`, even if the
    /// single operation in [`document`](Self::document) has a name (for example
    /// `query GetUser { user }`). Use
    /// [`ExecutionInfo::resolved_operation_name`] to obtain the name of the
    /// selected operation.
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
    pub(crate) document_cache_status: DocumentCacheStatus,
}

impl<'a> ExecutionInfo<'a> {
    /// Whether the parsed/validated document was served from a [`DocumentCache`](crate::DocumentCache).
    ///
    /// Returns `Some(true)` on a cache hit, `Some(false)` on a cache miss,
    /// and `None` when no document cache ran for this request (for example when
    /// no cache is configured, when [`crate::execute_document`] ran on a
    /// pre-parsed AST, or when an outer hook such as
    /// [`PersistedOperations`](crate::PersistedOperations) supplied the document
    /// before the cache ran).
    ///
    /// This is the outcome of the cache lookup: it stays `Some(true)` when a
    /// [`wrap_parse`](Instrumentation::wrap_parse) hook outside the cache then
    /// replaces the cached document.
    #[inline]
    pub const fn document_cache_hit(&self) -> Option<bool> {
        self.document_cache_status.into_option()
    }

    /// Resolved name of the executing operation.
    ///
    /// Unlike [`ExecutionInfo::operation_name`] (the request's
    /// `operationName`), this returns the selected operation's AST name:
    ///
    /// - `Some("GetUser")` for `query GetUser { user }`, even when the request
    ///   omitted `operationName`;
    /// - `Some("B")` when the request selected `B` from a multi-operation
    ///   document (the AST name equals the request's `operationName`);
    /// - `None` for an anonymous operation such as `{ user }`.
    ///
    /// Falls back to [`ExecutionInfo::operation_name`] only if the selected
    /// operation has no AST name (which operation selection never produces
    /// for a request that names its operation).
    #[inline]
    pub fn resolved_operation_name(&self) -> Option<&'a str> {
        resolved_operation_name(self.operation, self.operation_name)
    }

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

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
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

/// Resolve the effective operation name from a selected AST operation and the
/// raw client-supplied `operationName` from the request payload.
#[inline]
pub(crate) fn resolved_operation_name<'a>(
    operation: &'a ast::OperationDefinition,
    request_operation_name: Option<&'a str>,
) -> Option<&'a str> {
    operation
        .name
        .as_ref()
        .map(ast::Name::as_str)
        .or(request_operation_name)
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

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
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

    /// Look up a cloned `Arc<T>` from subtree-scoped local context.
    #[inline]
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.local_context.get_arc::<T>()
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
    pub(super) schema: &'a Schema,
    query: MutOrCow<'a, String>,
    document_id: MutOrCow<'a, Option<String>>,
    operation_name: MutOrCow<'a, Option<String>>,
    variables: MutOrCow<'a, OrderedMap<String, Value>>,
    pub(super) extensions: MutOrCow<'a, OrderedMap<String, Value>>,
    pub(super) data: MutOrCow<'a, RequestData>,
    local_context: MutOrCow<'a, LocalContext>,
    validate: MutOrCow<'a, bool>,
    pub(super) states: RequestStates,
    pub(super) index: usize,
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

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.data.get().get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get().get_arc::<T>()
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
    ///
    /// If the request was cancelled or its deadline passed by then, the caller
    /// gets the timeout response instead and the hooks that already started run
    /// `on_request_cancelled`.
    Respond(ExecutionResponse),
}

/// Terminal phase / outcome of a GraphQL request observed in
/// [`Instrumentation::on_request_end`] and
/// [`Instrumentation::on_request_cancelled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOutcome<'a> {
    /// Short-circuited in [`Instrumentation::on_request_start`] via
    /// [`RequestAction::Respond`] before parsing.
    ShortCircuited,
    /// Failed during parsing (syntax error, token/depth/source-length limit, or
    /// custom [`Instrumentation::wrap_parse`] error).
    ParseFailed,
    /// Failed during GraphQL validation, depth-limit enforcement, disabled
    /// introspection, or validation instrumentation
    /// ([`Instrumentation::wrap_validate`] / [`Instrumentation::on_validate_end`]).
    ValidationFailed,
    /// Document parsed and validated, but operation selection, operation-type
    /// guard ([`ExecutionRequest::allowed_operations`] or running a
    /// subscription on a single-response entry point), root-type lookup, or
    /// variable coercion failed.
    PreparationFailed,
    /// Reached operation execution ([`Instrumentation::wrap_execute`] /
    /// executor), whether the operation completed cleanly or with resolver
    /// errors, and for both single-response and incremental
    /// (`@defer`/`@stream`) delivery.
    Executed {
        /// Resolved name of the executed operation, if named.
        operation_name: Option<&'a str>,
        /// Operation type (`query` or `mutation`).
        operation_type: ast::OperationType,
    },
    /// Reached subscription stream setup ([`Instrumentation::wrap_subscribe`] /
    /// `CreateSourceEventStream`).
    Subscribed {
        /// Resolved name of the subscribed operation, if named.
        operation_name: Option<&'a str>,
    },
    /// Request future or response stream was dropped, timed out, or unwound
    /// before completing normally.
    Cancelled,
}

impl<'a> RequestOutcome<'a> {
    /// Resolved operation name when the request reached execution or
    /// subscription setup, or `None` otherwise.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn operation_name(&self) -> Option<&'a str> {
        match *self {
            Self::Executed { operation_name, .. } | Self::Subscribed { operation_name } => {
                operation_name
            }
            Self::ShortCircuited
            | Self::ParseFailed
            | Self::ValidationFailed
            | Self::PreparationFailed
            | Self::Cancelled => None,
        }
    }

    /// Operation type when the request reached execution or subscription
    /// setup, or `None` otherwise.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn operation_type(&self) -> Option<ast::OperationType> {
        match *self {
            Self::Executed { operation_type, .. } => Some(operation_type),
            Self::Subscribed { .. } => Some(ast::OperationType::Subscription),
            Self::ShortCircuited
            | Self::ParseFailed
            | Self::ValidationFailed
            | Self::PreparationFailed
            | Self::Cancelled => None,
        }
    }
}

/// Read-only request metadata passed to [`Instrumentation::on_request_end`] and
/// [`Instrumentation::on_request_cancelled`].
pub struct RequestEndContext<'a> {
    pub(super) schema: &'a Schema,
    pub(super) data: &'a RequestData,
    pub(super) extensions: &'a OrderedMap<String, Value>,
    pub(super) state: Option<&'a (dyn Any + Send + Sync)>,
    pub(super) outcome: RequestOutcome<'a>,
    pub(super) document_cache: DocumentCacheStatus,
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

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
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

    /// Terminal phase / outcome of this request.
    ///
    /// Always [`RequestOutcome::Cancelled`] inside
    /// [`Instrumentation::on_request_cancelled`].
    #[inline]
    pub const fn outcome(&self) -> RequestOutcome<'a> {
        self.outcome
    }

    /// Convenience helper returning the resolved operation name when this
    /// request reached execution or subscription setup
    /// ([`RequestOutcome::Executed`] or [`RequestOutcome::Subscribed`]).
    #[inline]
    pub const fn operation_name(&self) -> Option<&'a str> {
        self.outcome.operation_name()
    }

    /// Convenience helper returning the operation type when this request
    /// reached execution or subscription setup ([`RequestOutcome::Executed`] or
    /// [`RequestOutcome::Subscribed`]).
    #[inline]
    pub const fn operation_type(&self) -> Option<ast::OperationType> {
        self.outcome.operation_type()
    }

    /// Whether the parsed/validated document was served from a [`DocumentCache`](crate::DocumentCache).
    ///
    /// Returns `Some(true)` on a cache hit, `Some(false)` on a cache miss,
    /// and `None` when no document cache ran for this request (or the request
    /// terminated before lookup). See [`ExecutionInfo::document_cache_hit`].
    #[inline]
    pub const fn document_cache_hit(&self) -> Option<bool> {
        self.document_cache.into_option()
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
    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
    }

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
///
/// The three variants make illegal combinations (such as parse errors paired
/// with a `validated` flag) unrepresentable at compile time.
#[must_use]
#[derive(Debug, Clone)]
pub enum ParseResult {
    /// Freshly parsed (not yet validated) document.
    Parsed(Arc<ast::Document>),
    /// Document already known to be valid for this schema (including any
    /// validation-time guards such as depth/complexity limits), so the
    /// built-in GraphQL validator and inner
    /// [`ValidationCacheability::DocumentOnly`] hooks are skipped.
    ///
    /// Editing the document in place (for example with `Arc::make_mut`) keeps
    /// this variant, so the editing hook vouches for the edited document.
    /// Return [`Self::Parsed`] instead to have it validated.
    Validated(Arc<ast::Document>),
    /// Syntax/parse errors, aborting the request before validation or
    /// execution.
    ///
    /// Should contain at least one error; if an [`Instrumentation::wrap_parse`]
    /// hook returns an empty `Vec`, [`NextParse::run`] inserts a generic
    /// `"parse failed"` [`GraphQLError`] so `on_parse_end`, enclosing hooks,
    /// and the GraphQL response never observe an error-less failure.
    Errors(Vec<GraphQLError>),
}

// All three variants share the niche in `Vec`'s capacity, so telling `Parsed`
// from `Validated` costs no extra word over a plain `Result`.
const _: () = assert!(
    std::mem::size_of::<ParseResult>()
        <= std::mem::size_of::<Result<Arc<ast::Document>, Vec<GraphQLError>>>()
);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<ParseResult>() == 24);

impl ParseResult {
    /// `true` if parsing produced a document with no errors
    /// ([`Self::Parsed`] or [`Self::Validated`]).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn is_ok(&self) -> bool {
        match self {
            Self::Parsed(_) | Self::Validated(_) => true,
            Self::Errors(_) => false,
        }
    }

    /// `true` if parsing failed ([`Self::Errors`]).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn is_err(&self) -> bool {
        match self {
            Self::Errors(_) => true,
            Self::Parsed(_) | Self::Validated(_) => false,
        }
    }

    /// `true` when this parse result carries an already-validated document
    /// ([`Self::Validated`], for example from a parse & validation cache hit
    /// such as [`crate::DocumentCache`] or [`crate::PersistedOperations`]),
    /// indicating the built-in GraphQL validator and inner
    /// [`ValidationCacheability::DocumentOnly`] validation hooks will be
    /// skipped.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn is_validated(&self) -> bool {
        match self {
            Self::Validated(_) => true,
            Self::Parsed(_) | Self::Errors(_) => false,
        }
    }

    /// Borrow the parsed or validated document, or `None` for [`Self::Errors`].
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn document(&self) -> Option<&Arc<ast::Document>> {
        match self {
            Self::Parsed(doc) | Self::Validated(doc) => Some(doc),
            Self::Errors(_) => None,
        }
    }

    /// Borrow parse errors as a slice (empty for [`Self::Parsed`] and
    /// [`Self::Validated`]).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub const fn errors(&self) -> &[GraphQLError] {
        match self {
            Self::Errors(errs) => errs.as_slice(),
            Self::Parsed(_) | Self::Validated(_) => &[],
        }
    }

    /// Ensure [`Self::Errors`] carries at least one [`GraphQLError`] so
    /// downstream hooks (`on_parse_end`, tracing spans) and GraphQL responses
    /// never observe an error-less failure.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn normalize_empty_errors(&mut self) {
        match self {
            Self::Errors(errs) => {
                if errs.is_empty() {
                    errs.push(GraphQLError::new("parse failed"));
                }
            }
            Self::Parsed(_) | Self::Validated(_) => {}
        }
    }

    /// Consume this parse result into `Ok(doc)` for [`Self::Parsed`] /
    /// [`Self::Validated`] or `Err(errors)` for [`Self::Errors`].
    ///
    /// This drops the [`Self::Parsed`] / [`Self::Validated`] distinction;
    /// match on the enum to keep it.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn into_result(self) -> Result<Arc<ast::Document>, Vec<GraphQLError>> {
        match self {
            Self::Parsed(doc) | Self::Validated(doc) => Ok(doc),
            Self::Errors(errs) => Err(errs),
        }
    }
}

/// Lifecycle phase of parse-chain validation attribution.
///
/// Model-checked in `spec/ParseValidation.tla`; [`parse_validation_transition`]
/// is pinned to that spec's transition table on every `(phase, event)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseValidationPhase {
    /// No validated document is currently attributed (initial state, or the
    /// latest returning layer produced [`ParseResult::Parsed`]).
    Unvalidated,
    /// A parse hook returned [`ParseResult::Validated`], and no enclosing
    /// hook has downgraded, errored, or replaced that `Arc<ast::Document>`.
    Validated,
    /// The latest returning layer produced [`ParseResult::Errors`], clearing
    /// any inner attribution so an enclosing recovery hook cannot inherit a
    /// stale `validated_by`.
    Error,
}

/// Event observed when a parse hook returns a [`ParseResult`].
///
/// Mirrors `ValidationEvents` in `spec/ParseValidation.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseValidationEvent {
    /// Returned [`ParseResult::Parsed`].
    Unvalidated,
    /// Returned [`ParseResult::Validated`] with the exact same
    /// `Arc<ast::Document>` allocation as the currently attributed document
    /// (pass-through).
    ValidatedSameDoc,
    /// Returned [`ParseResult::Validated`] for a document that is not the
    /// currently attributed `Arc<ast::Document>` (initial cache hit, upgrade
    /// from unvalidated/error, or document replacement).
    ValidatedNewDoc,
    /// Returned [`ParseResult::Errors`].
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
#[deny(clippy::wildcard_enum_match_arm)]
#[expect(clippy::match_same_arms)] // one row per row of the spec's table
pub(crate) const fn parse_validation_transition(
    phase: ParseValidationPhase,
    event: ParseValidationEvent,
) -> (ParseValidationPhase, ParseValidationAction) {
    use ParseValidationAction as A;
    use ParseValidationEvent as E;
    use ParseValidationPhase as P;
    match phase {
        P::Unvalidated => match event {
            E::Unvalidated => (P::Unvalidated, A::ClearToUnvalidated),
            E::ValidatedSameDoc => (P::Validated, A::AttributeToHook),
            E::ValidatedNewDoc => (P::Validated, A::AttributeToHook),
            E::Error => (P::Error, A::ClearToError),
        },
        P::Validated => match event {
            E::Unvalidated => (P::Unvalidated, A::ClearToUnvalidated),
            E::ValidatedSameDoc => (P::Validated, A::PreserveAttribution),
            E::ValidatedNewDoc => (P::Validated, A::AttributeToHook),
            E::Error => (P::Error, A::ClearToError),
        },
        P::Error => match event {
            E::Unvalidated => (P::Unvalidated, A::ClearToUnvalidated),
            E::ValidatedSameDoc => (P::Validated, A::AttributeToHook),
            E::ValidatedNewDoc => (P::Validated, A::AttributeToHook),
            E::Error => (P::Error, A::ClearToError),
        },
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
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn phase(&self) -> ParseValidationPhase {
        match self {
            Self::Unvalidated => ParseValidationPhase::Unvalidated,
            Self::Validated { .. } => ParseValidationPhase::Validated,
            Self::Error => ParseValidationPhase::Error,
        }
    }

    /// The attributed validator hook index, present iff in [`Self::Validated`].
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn validated_by(&self) -> Option<usize> {
        match self {
            Self::Validated { by, .. } => Some(*by),
            Self::Unvalidated | Self::Error => None,
        }
    }

    /// Record the default parser's outcome at the bottom of the parse chain.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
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
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn on_hook_return(&mut self, idx: usize, result: &ParseResult) {
        const {
            assert!(
                size_of::<ast::Document>() > 0,
                "Weak::as_ptr identity check requires non-ZST ast::Document"
            );
        }
        let event = match result {
            ParseResult::Errors(_) => ParseValidationEvent::Error,
            ParseResult::Parsed(_) => ParseValidationEvent::Unvalidated,
            ParseResult::Validated(doc) => match self {
                Self::Validated { doc: prev, .. }
                    if std::ptr::eq(prev.as_ptr(), Arc::as_ptr(doc)) =>
                {
                    ParseValidationEvent::ValidatedSameDoc
                }
                Self::Unvalidated | Self::Validated { .. } | Self::Error => {
                    ParseValidationEvent::ValidatedNewDoc
                }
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
            ParseValidationAction::AttributeToHook => match result {
                ParseResult::Validated(doc) => {
                    *self = Self::Validated {
                        by: idx,
                        doc: Arc::downgrade(doc),
                    };
                }
                ParseResult::Parsed(_) | ParseResult::Errors(_) => {
                    unreachable!("only a validated result attributes a hook")
                }
            },
        }
        debug_assert_eq!(self.phase(), next_phase);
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
    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
    }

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
    /// [`ParseResult::Validated`] and this validation pass is running only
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
    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
    }

    /// Retrieve this instrumentation's per-request state set in
    /// [`Instrumentation::on_request_start`], downcast to `T`.
    #[inline]
    pub fn state<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.request_state.and_then(|s| s.downcast_ref::<T>())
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

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data().get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data().get_arc::<T>()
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

    /// Whether the parsed/validated document was served from a [`DocumentCache`](crate::DocumentCache).
    ///
    /// Returns `Some(true)` on a cache hit, `Some(false)` on a cache miss,
    /// and `None` when no document cache ran for this request. See
    /// [`ExecutionInfo::document_cache_hit`].
    #[inline]
    pub const fn document_cache_hit(&self) -> Option<bool> {
        self.info.document_cache_hit()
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
    pub(crate) request_resolvers: Option<&'a ResolverRegistry>,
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
            request_resolvers: self.request_resolvers,
            request_state: self.request_state,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_result_accessors_reflect_enum_variant() {
        #[cfg(target_pointer_width = "64")]
        assert_eq!(std::mem::size_of::<ParseResult>(), 24);

        let doc = Arc::new(ast::parse("{ a }").into_result().expect("valid"));

        let mut parsed = ParseResult::Parsed(Arc::clone(&doc));
        parsed.normalize_empty_errors();
        assert!(parsed.is_ok());
        assert!(!parsed.is_err());
        assert!(!parsed.is_validated());
        assert!(Arc::ptr_eq(parsed.document().unwrap(), &doc));
        assert_eq!(parsed.errors(), []);
        assert!(Arc::ptr_eq(&parsed.into_result().unwrap(), &doc));

        let mut validated = ParseResult::Validated(Arc::clone(&doc));
        validated.normalize_empty_errors();
        assert!(validated.is_ok());
        assert!(!validated.is_err());
        assert!(validated.is_validated());
        assert!(Arc::ptr_eq(validated.document().unwrap(), &doc));
        assert_eq!(validated.errors(), []);
        assert!(Arc::ptr_eq(&validated.into_result().unwrap(), &doc));

        let mut errors = ParseResult::Errors(vec![GraphQLError::new("syntax error")]);
        errors.normalize_empty_errors();
        assert!(!errors.is_ok());
        assert!(errors.is_err());
        assert!(!errors.is_validated());
        assert!(errors.document().is_none());
        assert_eq!(errors.errors().len(), 1);
        assert_eq!(errors.errors()[0].message, "syntax error");
        assert_eq!(errors.into_result().unwrap_err().len(), 1);

        let mut empty_errors = ParseResult::Errors(Vec::new());
        empty_errors.normalize_empty_errors();
        assert!(empty_errors.is_err());
        assert_eq!(empty_errors.errors().len(), 1);
        assert_eq!(empty_errors.errors()[0].message, "parse failed");
    }

    /// Pins all 12 `(ParseValidationPhase, ParseValidationEvent)` pairs of
    /// `parse_validation_transition` against `ValidationTransition` in
    /// `crates/artemis-core/spec/ParseValidation.tla`.
    #[test]
    #[expect(clippy::match_same_arms)] // one row per row of the spec's table
    fn parse_validation_transition_agrees_with_spec_on_every_pair() {
        use ParseValidationAction as A;
        use ParseValidationEvent as E;
        use ParseValidationPhase as P;

        let all_phases = [P::Unvalidated, P::Validated, P::Error];
        let all_events = [
            E::Unvalidated,
            E::ValidatedSameDoc,
            E::ValidatedNewDoc,
            E::Error,
        ];

        let mut checked = 0usize;
        for &phase in &all_phases {
            for &event in &all_events {
                let expected = match (phase, event) {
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
                };
                assert_eq!(
                    parse_validation_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 12);
    }

    #[test]
    fn parse_validation_state_detects_drop_realloc_and_make_mut() {
        let mut state = ParseValidationState::Unvalidated;

        // Inner hook (2) produces a unique validated Arc<Document>.
        let doc_a = Arc::new(ast::parse("{ a }").into_result().expect("valid"));
        let res_inner = ParseResult::Validated(doc_a);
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
        let mut res_outer = ParseResult::Validated(doc_b);
        state.on_hook_return(0, &res_outer);
        assert_eq!(state.phase(), ParseValidationPhase::Validated);
        assert_eq!(state.validated_by(), Some(0));

        // Calling `Arc::make_mut` on the unique `Arc` while `state` holds a `Weak`
        // forces a new `ArcInner` allocation, so returning it re-attributes.
        let mut state2 = ParseValidationState::Unvalidated;
        state2.on_hook_return(2, &res_outer);
        assert_eq!(state2.validated_by(), Some(2));
        if let ParseResult::Validated(doc_arc) = &mut res_outer {
            let _mut_doc = Arc::make_mut(doc_arc);
        }
        state2.on_hook_return(0, &res_outer);
        assert_eq!(state2.validated_by(), Some(0));
    }

    #[test]
    fn document_cache_transition_covers_all_pairs_and_into_option() {
        use DocumentCacheEvent as E;
        use DocumentCacheStatus as S;

        assert_eq!(S::NotRun.into_option(), None);
        assert_eq!(S::Miss.into_option(), Some(false));
        assert_eq!(S::Hit.into_option(), Some(true));

        let table = [
            (S::NotRun, E::Miss, S::Miss),
            (S::NotRun, E::Hit, S::Hit),
            (S::Miss, E::Miss, S::Miss),
            (S::Miss, E::Hit, S::Hit),
            (S::Hit, E::Miss, S::Hit),
            (S::Hit, E::Hit, S::Hit),
        ];
        assert_eq!(table.len(), 6);
        for (status, event, expected) in table {
            assert_eq!(
                document_cache_transition(status, event),
                expected,
                "mismatch for ({status:?}, {event:?})"
            );
        }
    }
}
