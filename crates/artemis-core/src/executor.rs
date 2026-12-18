//! GraphQL execution engine (Section 6 of the GraphQL specification):
//! field collection, variable & argument coercion, parallel query & serial
//! mutation execution, async resolvers, null propagation, error paths,
//! introspection, instrumentation, and executor-driven `DataLoader` dispatch.

use std::any::Any;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use artemis_parser as ast;

use crate::coerce::{
    coerce_argument_values, coerce_variable_values, serialize_leaf_value,
    serialize_leaf_value_owned,
};
use crate::dispatch::{BatchDispatcher, DispatchDriver, JoinAll};
use crate::error::{ErrorSink, GraphQLError, PathSegment, SourceLocation, codes};
use crate::headers::{ResponseHeaderSink, ResponseHeaders};
use crate::incremental::{IncrementalParts, ListStreamResolver};
use crate::instrumentation::{
    DeferredFieldEnds, DynExecuteBase, DynFieldBase, ExecuteAction, ExecuteContext,
    ExecuteHooksRange, ExecutionId, ExecutionInfo, FieldInstrumentationContext, FieldWrapContext,
    Instrumentation, InstrumentationPhases, NextExecute, OwnedInstrumentations, PhaseMasks,
    RequestHooks, RequestStates, needs_cached_validate, next_slot_with_phase, run_field_layer_root,
    run_parse_chain, run_validate_chain, start_request_mut, start_request_ref,
};
use crate::introspection::{
    IntroFieldOp, IntroObjKind, IntroSchemaObjs, IntrospectionTarget, format_input_default_value,
    resolve_introspection_field,
};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::{OrderedMap, fast_str_eq};
use crate::resolver::{
    BorrowedPathSeg, BoxFuture, FieldEntry, FieldEntryKind, FieldResolver, OwnedFieldNodes,
    OwnedResolveContext, RequestData, ResolveContext, ResolveFuture, ResolvedLookup,
    ResolverRegistry, SAVED_PATH_INLINE_CAP, SavedPath, default_type_resolver,
    resolve_stream_lookup,
};
use crate::subscription::EventScope;
use crate::timeout::{
    CancelGuard, Cancellation, TimeoutBudget, TimeoutFuture, Timer, request_timeout_response,
    resolve_timeout,
};
use crate::types::{
    EnumType, FieldDef, ObjectType, ScalarType, Schema, TypeDef, TypeRef, is_introspection_type,
};
use crate::validation::validate_with_source_flags;
use crate::value::{JsonSink, ObjectField, TypedObject, Value};

/// Shared static `Value::Null` for zero-allocation borrowed default field lookups.
const NULL_VALUE: Value = Value::Null;

/// Shared empty argument map for [`FieldResolver::resolve_taking_args`].
const EMPTY_ARGS: OrderedMap<String, Value> = OrderedMap::new();

/// Default maximum request document source length in bytes (`1 MiB`) enforced
/// by [`DEFAULT_PARSE_OPTIONS`].
pub const DEFAULT_MAX_SOURCE_LENGTH: usize = 1024 * 1024;

/// Default maximum lexical token count (`15,000`, excluding comments and EOF)
/// enforced by [`DEFAULT_PARSE_OPTIONS`].
pub const DEFAULT_MAX_TOKENS: usize = 15_000;

/// Default maximum `#` comment count (`1,000`) enforced by
/// [`DEFAULT_PARSE_OPTIONS`].
pub const DEFAULT_MAX_COMMENTS: usize = 1_000;

/// Default [`ast::ParseOptions`] used by [`ExecutionRequest::new`] when parsing
/// GraphQL request documents.
///
/// Unlike [`ast::ParseOptions::default`] (which leaves source length, token
/// count, and comment count unbounded for general SDL / tooling use), request
/// execution bounds every parser dimension by default:
/// - `max_source_bytes`: `Some(DEFAULT_MAX_SOURCE_LENGTH)` (`1 MiB`)
/// - `max_tokens`: `Some(DEFAULT_MAX_TOKENS)` (`15,000`)
/// - `max_comments`: `Some(DEFAULT_MAX_COMMENTS)` (`1,000`)
/// - `max_nesting_depth`: `256`
/// - `max_errors`: `100`
/// - `allow_empty_selection_sets`: `true`
///
/// Override per request via [`ExecutionRequest::parse_options`].
pub const DEFAULT_PARSE_OPTIONS: ast::ParseOptions = ast::ParseOptions {
    max_nesting_depth: 256,
    max_errors: 100,
    allow_empty_selection_sets: true,
    max_tokens: Some(DEFAULT_MAX_TOKENS),
    max_comments: Some(DEFAULT_MAX_COMMENTS),
    max_source_bytes: Some(DEFAULT_MAX_SOURCE_LENGTH),
};

/// Request parameters for executing a GraphQL document against a [`Schema`].
pub struct ExecutionRequest {
    /// GraphQL document source text (ignored when calling [`execute_document`] directly).
    pub query: String,
    /// Optional persisted document identifier (GraphQL-over-HTTP Appendix A
    /// `documentId`, for example `"sha256:<hex>"` or a custom operation ID).
    pub document_id: Option<String>,
    /// Optional operation name (required when the document contains multiple operations).
    pub operation_name: Option<String>,
    /// Raw variable values (coerced against the operation's variable definitions).
    pub variables: OrderedMap<String, Value>,
    /// Request `extensions` map (for example `persistedQuery.sha256Hash`).
    pub extensions: OrderedMap<String, Value>,
    /// Root value passed as `parent` to top-level resolvers (defaults to `Value::Null`).
    pub root_value: Value,
    /// Request-scoped context / dependency injection container.
    pub data: RequestData,
    /// Optional initial subtree-scoped local context available at the root of
    /// execution (defaults to empty).
    pub local_context: LocalContext,
    /// Optional per-request resolver overrides (falls back to `schema.resolvers()`).
    pub resolvers: Option<Arc<ResolverRegistry>>,
    /// Optional batch dispatcher hook (e.g. wrapping `artemis_dataloader::LoaderRegistry`).
    ///
    /// It is driven whenever the execution is pending with keys queued. For a
    /// subscription it also drives the subscribe resolver and the source
    /// stream while the response stream waits for its next event; each
    /// event's execution uses the [`EventScope`]'s dispatcher instead, when
    /// one is attached.
    pub dispatcher: Option<Arc<dyn BatchDispatcher>>,
    /// Optional instrumentation hooks (empty = zero-overhead fast path).
    pub instrumentations: Vec<Arc<dyn Instrumentation>>,
    /// Shared immutable instrumentation list (e.g. from `artemis-server`) so
    /// per-request execution avoids cloning a `Vec` on every request.
    shared_instrumentations: Option<Arc<[Arc<dyn Instrumentation>]>>,
    /// Whether to validate the document before execution (default `true`).
    pub validate: bool,
    /// Parser limits and grammar options used when parsing [`query`](Self::query)
    /// (default [`DEFAULT_PARSE_OPTIONS`]).
    ///
    /// Enforced whenever `artemis-core` parses `query` itself — both on the
    /// uninstrumented path and at the end of the [`Instrumentation::wrap_parse`]
    /// chain on a cache miss (for example behind [`DocumentCache`](crate::DocumentCache)).
    /// Cache hits return the cached AST without re-parsing, adding no work on
    /// the cache-hit path. Exceeding any limit returns a normal GraphQL request
    /// error.
    pub parse_options: ast::ParseOptions,
    /// Maximum allowed selection-set nesting depth (default
    /// `Some(DEFAULT_MAX_DEPTH)`).
    ///
    /// Enforced before execution (including when [`validate`](Self::validate)
    /// is `false`) without installing any [`Instrumentation`], preserving the
    /// zero-overhead uninstrumented execution fast path. Set to `None` to
    /// disable the built-in guard.
    ///
    /// When a [`MaxDepthInstrumentation`](crate::MaxDepthInstrumentation) is
    /// also attached, both limits are enforced (the stricter one wins). To
    /// allow queries deeper than [`DEFAULT_MAX_DEPTH`](crate::DEFAULT_MAX_DEPTH),
    /// raise or disable `max_depth` as well.
    pub max_depth: Option<usize>,
    /// The operation types this request may run (default
    /// [`OperationTypes::ALL`]).
    ///
    /// Once the operation is selected, and before anything else looks at it
    /// (validation and its hooks, the depth guard, any resolver), an
    /// operation of a type outside this set is refused with a request error
    /// coded [`codes::OPERATION_NOT_ALLOWED`]. Every entry point checks it:
    /// [`execute`], [`execute_document`], [`crate::subscribe`] and
    /// [`crate::execute_incremental`], whatever document a hook resolved or
    /// a cache supplied, with validation on or off. Instrumentation hooks
    /// cannot change it. A transport sets it for requests that must not
    /// change state, such as GraphQL over HTTP's GET
    /// (`OperationTypes::ALL.without(OperationTypes::MUTATION)`).
    pub allowed_operations: OperationTypes,
    /// Optional per-event scope for subscriptions: called before each source
    /// event is executed to give that execution its own context data and
    /// batch dispatcher (see [`EventScope`]). Without one, every event
    /// execution shares the request's `data` and `dispatcher`.
    pub event_scope: Option<Arc<dyn EventScope>>,
    /// Optional execution timeout duration (default `None`).
    ///
    /// When set, Artemis aborts in-flight async resolvers, dataloaders, and
    /// incremental units once the timeout elapses, stops starting new
    /// synchronous resolvers/mutation fields/list items, runs
    /// `on_execute_cancelled` / `on_request_cancelled`, and returns
    /// [`crate::request_timeout_response`].
    pub timeout: Option<Duration>,
    /// Optional absolute deadline (default `None`). When both `deadline` and
    /// `timeout` are set, the earlier (stricter) deadline wins.
    pub deadline: Option<Instant>,
    /// Optional custom [`Timer`] driving async timeouts (default `None`: uses
    /// the built-in lazy `std` timer thread).
    pub timer: Option<Arc<dyn Timer>>,
}

/// A set of operation types: the ones a request may run
/// ([`ExecutionRequest::allowed_operations`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OperationTypes(u8);

impl OperationTypes {
    /// `query` operations.
    pub const QUERY: Self = Self(1 << 0);
    /// `mutation` operations.
    pub const MUTATION: Self = Self(1 << 1);
    /// `subscription` operations.
    pub const SUBSCRIPTION: Self = Self(1 << 2);
    /// Every operation type (the default: no restriction).
    pub const ALL: Self = Self(Self::QUERY.0 | Self::MUTATION.0 | Self::SUBSCRIPTION.0);

    /// The types in either set.
    #[inline]
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// The types in both sets.
    #[inline]
    #[must_use]
    pub const fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /// The types in `self` but not in `other`.
    #[inline]
    #[must_use]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// `true` if operations of type `ty` are in the set.
    #[inline]
    pub const fn allows(self, ty: ast::OperationType) -> bool {
        let bit = match ty {
            ast::OperationType::Query => Self::QUERY.0,
            ast::OperationType::Mutation => Self::MUTATION.0,
            ast::OperationType::Subscription => Self::SUBSCRIPTION.0,
        };
        self.0 & bit != 0
    }
}

impl Default for OperationTypes {
    fn default() -> Self {
        Self::ALL
    }
}

/// The request error for an operation of type `ty` refused by
/// [`ExecutionRequest::allowed_operations`].
fn operation_not_allowed(ty: ast::OperationType) -> ExecutionResponse {
    let message = match ty {
        ast::OperationType::Query => "This request may not run a query operation.",
        ast::OperationType::Mutation => "This request may not run a mutation operation.",
        ast::OperationType::Subscription => "This request may not run a subscription operation.",
    };
    ExecutionResponse::from_errors(vec![
        GraphQLError::new(message)
            .with_extension("code", Value::from(codes::OPERATION_NOT_ALLOWED)),
    ])
}

/// The operation guard of [`ExecutionRequest::allowed_operations`]: the
/// operation `operation_name` selects from `document`, if its type is not
/// in `allowed`, refused. `None` when it is allowed, or when no operation
/// can be selected (selection reports that after validation; nothing runs).
///
/// It runs before validation, so a validation hook never admits a refused
/// document (an APQ registration, a trusted manifest slot), and it selects
/// as `select_operation` does: by name, or the only operation.
#[cold]
#[inline(never)]
fn refuse_operation(
    document: &ast::Document,
    operation_name: Option<&str>,
    allowed: OperationTypes,
) -> Option<ExecutionResponse> {
    let mut selected = None;
    for def in &document.definitions {
        let ast::Definition::Operation(op) = def else {
            continue;
        };
        if let Some(name) = operation_name {
            if op.name.as_ref().is_some_and(|n| n.as_str() == name) {
                selected = Some(op.operation_type);
                break;
            }
        } else {
            if selected.is_some() {
                return None; // ambiguous: selection fails later
            }
            selected = Some(op.operation_type);
        }
    }
    let ty = selected?;
    (!allowed.allows(ty)).then(|| operation_not_allowed(ty))
}

/// Explicit state of [`ExecutionRequest`]'s dual instrumentation storage
/// (`instrumentations: Vec<Arc<dyn Instrumentation>>` and private
/// `shared_instrumentations: Option<Arc<[Arc<dyn Instrumentation>]>>`).
///
/// Because `ExecutionRequest::instrumentations` is public, a caller can attach
/// shared server hooks via [`ExecutionRequest::shared_instrumentations`]
/// and then push per-request hooks directly onto `req.instrumentations`,
/// entering [`Split`](Self::Split). Modeling all four states explicitly and
/// routing every storage operation through [`storage_transition`] ensures
/// canonical `[shared..., owned...]` ordering and keeps [`PhaseMasks`] bit
/// indices aligned across every entry path (see `spec/RequestInstrumentations.tla`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstrumentationStoragePhase {
    /// Neither `shared_instrumentations` nor `instrumentations` holds hooks.
    Empty,
    /// Only `shared_instrumentations` holds hooks (`instrumentations` is empty).
    SharedOnly,
    /// Only `instrumentations` holds hooks (`shared_instrumentations` is `None`).
    OwnedOnly,
    /// Both `shared_instrumentations` and `instrumentations` hold hooks.
    Split,
}

impl InstrumentationStoragePhase {
    #[inline]
    pub(crate) const fn classify(has_shared: bool, has_owned: bool) -> Self {
        match (has_shared, has_owned) {
            (false, false) => Self::Empty,
            (true, false) => Self::SharedOnly,
            (false, true) => Self::OwnedOnly,
            (true, true) => Self::Split,
        }
    }
}

/// Events handled by [`storage_transition`] on [`ExecutionRequest`]'s
/// instrumentation storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstrumentationStorageEvent {
    /// [`ExecutionRequest::instrumentation`].
    WithOwned,
    /// [`ExecutionRequest::shared_instrumentations`] with a non-empty slice.
    WithSharedNonEmpty,
    /// [`ExecutionRequest::shared_instrumentations`] with an empty slice.
    WithSharedEmpty,
    /// Normalize an owned request before computing [`PhaseMasks`]
    /// (`execute`, `subscribe`, `execute_incremental`, `split_for_request_start`).
    Normalize,
    /// Resolve a borrowed `&ExecutionRequest` without mutating it
    /// (`execute_document`).
    ResolveRef,
    /// Consume storage into [`OwnedInstrumentations`]
    /// (`take_owned_instrumentations`).
    TakeOwned,
}

/// Pure storage action prescribed by [`storage_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstrumentationStorageAction {
    /// Leave storage unchanged.
    Noop,
    /// Push the single hook onto `instrumentations`.
    PushOwned,
    /// Materialize `[shared..., owned..., new_inst]` into `instrumentations`
    /// and clear `shared_instrumentations`.
    MergeSharedBeforeOwnedThenPush,
    /// Store the non-empty shared slice in `shared_instrumentations` with zero allocation.
    StoreShared,
    /// Extend `instrumentations` with the new shared slice.
    ExtendOwnedWithShared,
    /// Materialize `[shared..., owned..., new_shared...]` into `instrumentations`
    /// and clear `shared_instrumentations`.
    MergeSharedBeforeOwnedThenExtend,
    /// Materialize `[shared..., owned...]` into `instrumentations` and clear
    /// `shared_instrumentations`.
    MergeSharedBeforeOwned,
    /// Borrow `&[]` with zero allocation.
    BorrowEmpty,
    /// Borrow `shared_instrumentations` with zero allocation.
    BorrowShared,
    /// Borrow `&instrumentations` with zero allocation.
    BorrowOwned,
    /// Allocate a temporary merged `Vec` `[shared..., owned...]` for a borrowed request.
    MaterializeSplit,
    /// Return an empty `OwnedInstrumentations::Vec`.
    TakeEmpty,
    /// Move `shared_instrumentations` out as `OwnedInstrumentations::Shared`.
    TakeShared,
    /// Move `instrumentations` out as `OwnedInstrumentations::Vec`.
    TakeOwnedVec,
    /// Merge `[shared..., owned...]` into `OwnedInstrumentations::Vec` and clear both fields.
    TakeMergedSplit,
}

/// Pure transition table for [`ExecutionRequest`]'s instrumentation storage.
///
/// Exact mirror of `StorageTransition(p, ev)` in
/// `spec/RequestInstrumentations.tla`, pinned across all 24 `(phase, event)`
/// pairs by `executor::tests::storage_transition_agrees_with_spec_on_every_pair`.
#[inline]
pub(crate) const fn storage_transition(
    phase: InstrumentationStoragePhase,
    event: InstrumentationStorageEvent,
) -> (InstrumentationStoragePhase, InstrumentationStorageAction) {
    use InstrumentationStorageAction as A;
    use InstrumentationStorageEvent as E;
    use InstrumentationStoragePhase as P;

    match (phase, event) {
        (P::Empty | P::OwnedOnly, E::WithOwned) => (P::OwnedOnly, A::PushOwned),
        (P::SharedOnly | P::Split, E::WithOwned) => {
            (P::OwnedOnly, A::MergeSharedBeforeOwnedThenPush)
        }

        (P::Empty, E::WithSharedNonEmpty) => (P::SharedOnly, A::StoreShared),
        (P::OwnedOnly, E::WithSharedNonEmpty) => (P::OwnedOnly, A::ExtendOwnedWithShared),
        (P::SharedOnly | P::Split, E::WithSharedNonEmpty) => {
            (P::OwnedOnly, A::MergeSharedBeforeOwnedThenExtend)
        }

        (p, E::WithSharedEmpty) => (p, A::Noop),

        (P::Empty, E::Normalize) => (P::Empty, A::Noop),
        (P::SharedOnly, E::Normalize) => (P::SharedOnly, A::Noop),
        (P::OwnedOnly, E::Normalize) => (P::OwnedOnly, A::Noop),
        (P::Split, E::Normalize) => (P::OwnedOnly, A::MergeSharedBeforeOwned),

        (P::Empty, E::ResolveRef) => (P::Empty, A::BorrowEmpty),
        (P::SharedOnly, E::ResolveRef) => (P::SharedOnly, A::BorrowShared),
        (P::OwnedOnly, E::ResolveRef) => (P::OwnedOnly, A::BorrowOwned),
        (P::Split, E::ResolveRef) => (P::Split, A::MaterializeSplit),

        (P::Empty, E::TakeOwned) => (P::Empty, A::TakeEmpty),
        (P::SharedOnly, E::TakeOwned) => (P::Empty, A::TakeShared),
        (P::OwnedOnly, E::TakeOwned) => (P::Empty, A::TakeOwnedVec),
        (P::Split, E::TakeOwned) => (P::Empty, A::TakeMergedSplit),
    }
}

/// Borrowed or materialized instrumentation slice for `&ExecutionRequest`
/// entry points ([`execute_document`]).
///
/// Zero-allocation in [`Empty`](InstrumentationStoragePhase::Empty),
/// [`SharedOnly`](InstrumentationStoragePhase::SharedOnly), and
/// [`OwnedOnly`](InstrumentationStoragePhase::OwnedOnly); allocates once only
/// in [`Split`](InstrumentationStoragePhase::Split).
pub(crate) enum ResolvedInstrumentations<'a> {
    Borrowed(&'a [Arc<dyn Instrumentation>]),
    Merged(Vec<Arc<dyn Instrumentation>>),
}

impl ResolvedInstrumentations<'_> {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[Arc<dyn Instrumentation>] {
        match self {
            Self::Borrowed(s) => s,
            Self::Merged(v) => v,
        }
    }
}

impl ExecutionRequest {
    /// Create a new execution request from a GraphQL query string.
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            document_id: None,
            operation_name: None,
            variables: OrderedMap::new(),
            extensions: OrderedMap::new(),
            root_value: Value::Null,
            data: RequestData::new(),
            local_context: LocalContext::new(),
            resolvers: None,
            dispatcher: None,
            instrumentations: Vec::new(),
            shared_instrumentations: None,
            validate: true,
            parse_options: DEFAULT_PARSE_OPTIONS,
            max_depth: Some(crate::depth::DEFAULT_MAX_DEPTH),
            allowed_operations: OperationTypes::ALL,
            event_scope: None,
            timeout: None,
            deadline: None,
            timer: None,
        }
    }

    /// Select a specific named operation to execute.
    pub fn operation_name(mut self, name: impl Into<String>) -> Self {
        self.operation_name = Some(name.into());
        self
    }

    /// Set a persisted document identifier (`documentId`, GraphQL-over-HTTP
    /// Appendix A).
    pub fn document_id(mut self, id: impl Into<String>) -> Self {
        self.document_id = Some(id.into());
        self
    }

    /// Set the full variables map.
    pub fn variables(mut self, variables: OrderedMap<String, Value>) -> Self {
        self.variables = variables;
        self
    }

    /// Insert a single variable value.
    pub fn variable(mut self, name: impl Into<String>, value: Value) -> Self {
        self.variables.insert(name.into(), value);
        self
    }

    /// Set the request `extensions` map.
    pub fn extensions(mut self, extensions: OrderedMap<String, Value>) -> Self {
        self.extensions = extensions;
        self
    }

    /// Insert a single request extension entry.
    pub fn extension(mut self, name: impl Into<String>, value: Value) -> Self {
        self.extensions.insert(name.into(), value);
        self
    }

    /// Set the root value passed to top-level resolvers.
    pub fn root_value(mut self, root_value: Value) -> Self {
        self.root_value = root_value;
        self
    }

    /// Insert a request-scoped context value.
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.data.insert(value);
        self
    }

    /// Insert an `Arc`-wrapped request-scoped context value.
    pub fn data_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.data.insert_arc(value);
        self
    }

    /// Replace the initial subtree-scoped [`LocalContext`] for this request.
    pub fn local_context(mut self, local_context: LocalContext) -> Self {
        self.local_context = local_context;
        self
    }

    /// Layer a typed value onto the initial subtree-scoped [`LocalContext`].
    pub fn local<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.local_context.insert(value);
        self
    }

    /// Layer an `Arc`-wrapped value onto the initial subtree-scoped [`LocalContext`].
    pub fn local_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.local_context.insert_arc(value);
        self
    }

    /// Supply a per-request [`ResolverRegistry`] override.
    pub fn resolvers(mut self, resolvers: Arc<ResolverRegistry>) -> Self {
        self.resolvers = Some(resolvers);
        self
    }

    /// Attach a [`BatchDispatcher`] hook for executor-driven batching.
    pub fn dispatcher(mut self, dispatcher: Arc<dyn BatchDispatcher>) -> Self {
        self.dispatcher = Some(dispatcher);
        self
    }

    #[inline]
    pub(crate) fn storage_phase(&self) -> InstrumentationStoragePhase {
        InstrumentationStoragePhase::classify(
            self.shared_instrumentations
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            !self.instrumentations.is_empty(),
        )
    }

    fn merge_shared_before_owned(&mut self, extra_cap: usize) {
        if let Some(shared) = self.shared_instrumentations.take() {
            let mut merged =
                Vec::with_capacity(shared.len() + self.instrumentations.len() + extra_cap);
            merged.extend(shared.iter().cloned());
            merged.append(&mut self.instrumentations);
            self.instrumentations = merged;
        }
    }

    /// Attach an [`Instrumentation`] hook.
    pub fn instrumentation(mut self, inst: Arc<dyn Instrumentation>) -> Self {
        let (expected_phase, action) =
            storage_transition(self.storage_phase(), InstrumentationStorageEvent::WithOwned);
        match action {
            InstrumentationStorageAction::PushOwned => {
                self.shared_instrumentations = None;
                self.instrumentations.push(inst);
            }
            InstrumentationStorageAction::MergeSharedBeforeOwnedThenPush => {
                self.merge_shared_before_owned(1);
                self.instrumentations.push(inst);
            }
            _ => unreachable!("unexpected action for WithOwned: {action:?}"),
        }
        debug_assert_eq!(self.storage_phase(), expected_phase);
        self
    }

    /// Attach a shared slice of [`Instrumentation`] hooks without per-request
    /// `Vec` allocation (useful for servers sharing one list across requests).
    pub fn shared_instrumentations(
        mut self,
        instrumentations: Arc<[Arc<dyn Instrumentation>]>,
    ) -> Self {
        let event = if instrumentations.is_empty() {
            InstrumentationStorageEvent::WithSharedEmpty
        } else {
            InstrumentationStorageEvent::WithSharedNonEmpty
        };
        let (expected_phase, action) = storage_transition(self.storage_phase(), event);
        match action {
            InstrumentationStorageAction::Noop => {}
            InstrumentationStorageAction::StoreShared => {
                self.shared_instrumentations = Some(instrumentations);
            }
            InstrumentationStorageAction::ExtendOwnedWithShared => {
                self.shared_instrumentations = None;
                self.instrumentations
                    .extend(instrumentations.iter().cloned());
            }
            InstrumentationStorageAction::MergeSharedBeforeOwnedThenExtend => {
                self.merge_shared_before_owned(instrumentations.len());
                self.instrumentations
                    .extend(instrumentations.iter().cloned());
            }
            _ => unreachable!("unexpected action for WithShared*: {action:?}"),
        }
        debug_assert_eq!(self.storage_phase(), expected_phase);
        self
    }

    #[inline]
    pub(crate) fn has_instrumentations(&self) -> bool {
        self.storage_phase() != InstrumentationStoragePhase::Empty
    }

    /// Normalize dual storage in place (`Split -> OwnedOnly` in canonical
    /// `[shared..., owned...]` order) and return the normalized slice.
    ///
    /// Must be called on owned requests (`execute`, `subscribe`,
    /// `execute_incremental`) before computing [`PhaseMasks`] so every later
    /// call to [`effective_instrumentations`](Self::effective_instrumentations)
    /// and [`take_owned_instrumentations`](Self::take_owned_instrumentations)
    /// sees identical slot indices.
    #[inline]
    pub(crate) fn normalize_instrumentations(&mut self) -> &[Arc<dyn Instrumentation>] {
        let (expected_phase, action) =
            storage_transition(self.storage_phase(), InstrumentationStorageEvent::Normalize);
        match action {
            InstrumentationStorageAction::Noop => {}
            InstrumentationStorageAction::MergeSharedBeforeOwned => {
                self.merge_shared_before_owned(0);
            }
            _ => unreachable!("unexpected action for Normalize: {action:?}"),
        }
        debug_assert_eq!(self.storage_phase(), expected_phase);
        self.effective_instrumentations()
    }

    /// Resolve instrumentation storage on a borrowed `&ExecutionRequest`
    /// (`execute_document`) without mutating it.
    #[inline]
    pub(crate) fn resolve_instrumentations(&self) -> ResolvedInstrumentations<'_> {
        let (_, action) = storage_transition(
            self.storage_phase(),
            InstrumentationStorageEvent::ResolveRef,
        );
        match action {
            InstrumentationStorageAction::BorrowEmpty => ResolvedInstrumentations::Borrowed(&[]),
            InstrumentationStorageAction::BorrowShared => ResolvedInstrumentations::Borrowed(
                self.shared_instrumentations.as_deref().unwrap_or(&[]),
            ),
            InstrumentationStorageAction::BorrowOwned => {
                ResolvedInstrumentations::Borrowed(&self.instrumentations)
            }
            InstrumentationStorageAction::MaterializeSplit => {
                let shared = self.shared_instrumentations.as_deref().unwrap_or(&[]);
                let mut merged = Vec::with_capacity(shared.len() + self.instrumentations.len());
                merged.extend(shared.iter().cloned());
                merged.extend(self.instrumentations.iter().cloned());
                ResolvedInstrumentations::Merged(merged)
            }
            _ => unreachable!("unexpected action for ResolveRef: {action:?}"),
        }
    }

    #[inline]
    pub(crate) fn effective_instrumentations(&self) -> &[Arc<dyn Instrumentation>] {
        let phase = self.storage_phase();
        debug_assert_ne!(
            phase,
            InstrumentationStoragePhase::Split,
            "effective_instrumentations called on unnormalized Split storage; \
             call normalize_instrumentations() or resolve_instrumentations() first"
        );
        match phase {
            InstrumentationStoragePhase::Empty => &[],
            InstrumentationStoragePhase::SharedOnly => {
                self.shared_instrumentations.as_deref().unwrap_or(&[])
            }
            InstrumentationStoragePhase::OwnedOnly | InstrumentationStoragePhase::Split => {
                &self.instrumentations
            }
        }
    }

    /// Normalize storage (if `Split`) and return the instrumentation slice
    /// alongside a [`RequestContext`] borrowing the remaining mutable fields
    /// of `self` disjointly.
    ///
    /// Keeping the instrumentation storage in place avoids any take/restore
    /// round-trip in `start_request_mut`, so even a panic unwinding out of
    /// `on_request_start` leaves `self`'s instrumentations intact.
    pub(crate) fn split_for_request_start<'a>(
        &'a mut self,
        schema: &'a Schema,
    ) -> (&'a [Arc<dyn Instrumentation>], crate::RequestContext<'a>) {
        let (expected_phase, action) =
            storage_transition(self.storage_phase(), InstrumentationStorageEvent::Normalize);
        match action {
            InstrumentationStorageAction::Noop => {}
            InstrumentationStorageAction::MergeSharedBeforeOwned => {
                self.merge_shared_before_owned(0);
            }
            _ => unreachable!("unexpected action for Normalize: {action:?}"),
        }
        debug_assert_eq!(self.storage_phase(), expected_phase);
        let instrumentations: &[Arc<dyn Instrumentation>] = match expected_phase {
            InstrumentationStoragePhase::Empty => &[],
            InstrumentationStoragePhase::SharedOnly => {
                self.shared_instrumentations.as_deref().unwrap_or(&[])
            }
            InstrumentationStoragePhase::OwnedOnly | InstrumentationStoragePhase::Split => {
                &self.instrumentations
            }
        };
        let total = instrumentations.len();
        let ctx = crate::RequestContext::from_mut_fields(
            schema,
            &mut self.query,
            &mut self.document_id,
            &mut self.operation_name,
            &mut self.variables,
            &mut self.extensions,
            &mut self.data,
            &mut self.local_context,
            &mut self.validate,
            total,
        );
        (instrumentations, ctx)
    }

    pub(crate) fn take_owned_instrumentations(&mut self) -> OwnedInstrumentations {
        let (expected_phase, action) =
            storage_transition(self.storage_phase(), InstrumentationStorageEvent::TakeOwned);
        let out = match action {
            InstrumentationStorageAction::TakeEmpty => {
                self.shared_instrumentations = None;
                self.instrumentations.clear();
                OwnedInstrumentations::Vec(Vec::new())
            }
            InstrumentationStorageAction::TakeShared => OwnedInstrumentations::Shared(
                self.shared_instrumentations
                    .take()
                    .expect("SharedOnly guarantees shared_instrumentations is Some"),
            ),
            InstrumentationStorageAction::TakeOwnedVec => {
                self.shared_instrumentations = None;
                OwnedInstrumentations::Vec(std::mem::take(&mut self.instrumentations))
            }
            InstrumentationStorageAction::TakeMergedSplit => {
                let shared = self
                    .shared_instrumentations
                    .take()
                    .expect("Split guarantees shared_instrumentations is Some");
                let mut merged = Vec::with_capacity(shared.len() + self.instrumentations.len());
                merged.extend(shared.iter().cloned());
                merged.append(&mut self.instrumentations);
                OwnedInstrumentations::Vec(merged)
            }
            _ => unreachable!("unexpected action for TakeOwned: {action:?}"),
        };
        debug_assert_eq!(self.storage_phase(), expected_phase);
        out
    }

    /// Attach a per-event [`EventScope`] for subscriptions (see
    /// [`ExecutionRequest::event_scope`]).
    pub fn event_scope(mut self, scope: Arc<dyn EventScope>) -> Self {
        self.event_scope = Some(scope);
        self
    }

    /// Enable or disable document validation before execution (default `true`).
    ///
    /// Disabling validation also skips the [`Instrumentation::on_validate_start`]
    /// and [`Instrumentation::on_validate_end`] hooks, so validation-time guards
    /// such as [`MaxDepthInstrumentation`](crate::MaxDepthInstrumentation) and
    /// [`MaxComplexityInstrumentation`](crate::MaxComplexityInstrumentation) do
    /// not run. The built-in [`max_depth`](Self::max_depth) guard still runs
    /// unless explicitly disabled with `max_depth(None)`. Only disable
    /// validation for documents that have already passed validation *and* any
    /// custom guards (e.g. from a persisted-query cache).
    pub fn validate(mut self, validate: bool) -> Self {
        self.validate = validate;
        self
    }

    /// Configure the parser limits and grammar options used when parsing
    /// [`ExecutionRequest::query`] (default [`DEFAULT_PARSE_OPTIONS`]).
    ///
    /// Exceeding any configured limit (`max_source_bytes`, `max_tokens`,
    /// `max_comments`, `max_nesting_depth`) aborts parsing and returns a normal GraphQL
    /// request error before validation or execution.
    pub fn parse_options(mut self, options: ast::ParseOptions) -> Self {
        self.parse_options = options;
        self
    }

    /// Set the maximum allowed selection-set nesting depth (default
    /// `Some(DEFAULT_MAX_DEPTH)`), or `None` to disable the built-in depth
    /// guard.
    ///
    /// Rejects deeper operations with a normal GraphQL request error before
    /// execution without installing any [`Instrumentation`]. If a
    /// [`MaxDepthInstrumentation`](crate::MaxDepthInstrumentation) is also
    /// attached, both limits apply (the stricter limit wins).
    pub fn max_depth(mut self, max_depth: Option<usize>) -> Self {
        self.max_depth = max_depth;
        self
    }

    /// Set the operation types this request may run (see
    /// [`ExecutionRequest::allowed_operations`]).
    pub fn allowed_operations(mut self, allowed: OperationTypes) -> Self {
        self.allowed_operations = allowed;
        self
    }

    /// Set a timeout for this request (default `None`).
    pub fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set an absolute deadline for this request (default `None`). When both
    /// `deadline` and `timeout` are set, the stricter (earlier) deadline wins.
    pub fn deadline(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self
    }

    /// Attach a custom [`Timer`] (owned, `Arc<T>`, or `Arc<dyn Timer>`) to
    /// drive async timeout expiration (e.g. tokio's timer wheel). Without one,
    /// the built-in lazy `std` timer is used.
    pub fn timer(mut self, timer: impl Timer + 'static) -> Self {
        self.timer = Some(timer.into_shared());
        self
    }
}

/// GraphQL execution response conforming to Section 7.1 of the GraphQL spec.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionResponse {
    /// Execution data payload:
    /// - `None` if execution never started (parse, validation, operation selection,
    ///   or variable coercion errors)
    /// - `Some(Value::Null)` if a non-null error bubbled to the root
    /// - `Some(Value::Object(_))` on normal execution
    pub data: Option<Value>,
    /// Execution, validation, or parse errors.
    pub errors: Vec<GraphQLError>,
    /// Optional response extensions map.
    pub extensions: OrderedMap<String, Value>,
    /// Incremental delivery parts (`pending`, `incremental`, `completed`,
    /// `hasNext`) when this response is one payload of an incremental
    /// response ([`crate::execute_incremental`]); `None` for a complete,
    /// single result.
    ///
    /// The initial payload has `data` and announces `pending` work; each
    /// subsequent payload has no `data` and delivers results for earlier
    /// `pending` ids. See [`crate::incremental`] for the format.
    pub incremental: Option<Box<IncrementalParts>>,
    /// Transport-agnostic outgoing HTTP response headers attached during
    /// execution (by resolvers or instrumentations). Empty (zero-allocation)
    /// when unused; never serialized into the GraphQL JSON payload.
    pub headers: ResponseHeaders,
}

impl ExecutionResponse {
    /// Create an error-only response (where execution did not start).
    pub fn from_errors(errors: Vec<GraphQLError>) -> Self {
        Self {
            data: None,
            errors,
            extensions: OrderedMap::new(),
            incremental: None,
            headers: ResponseHeaders::new(),
        }
    }

    /// A response with `data` (and any field `errors`): a complete result.
    pub fn new(data: Option<Value>, errors: Vec<GraphQLError>) -> Self {
        Self {
            data,
            errors,
            extensions: OrderedMap::new(),
            incremental: None,
            headers: ResponseHeaders::new(),
        }
    }

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    pub fn set_header(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> &mut Self {
        self.headers.insert(name, value);
        self
    }

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    pub fn append_header(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> &mut Self {
        self.headers.append(name, value);
        self
    }

    /// Builder-style variant of [`ExecutionResponse::set_header`].
    pub fn with_header(
        mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> Self {
        self.headers.insert(name, value);
        self
    }

    /// Builder-style variant of [`ExecutionResponse::append_header`].
    pub fn with_appended_header(
        mut self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) -> Self {
        self.headers.append(name, value);
        self
    }

    /// `true` unless this payload of an incremental response announces that
    /// more payloads follow (`hasNext: true`). A complete result is always
    /// the last.
    #[inline]
    pub fn is_last(&self) -> bool {
        self.incremental
            .as_ref()
            .is_none_or(|parts| !parts.has_next)
    }

    /// Return `true` if `errors` is empty.
    #[inline]
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    /// Convert this response into its spec-compliant GraphQL JSON [`Value`].
    pub fn to_value(&self) -> Value {
        let mut obj = OrderedMap::with_capacity(3);
        if !self.errors.is_empty() {
            obj.push_unique(
                "errors".to_owned(),
                Value::List(self.errors.iter().map(GraphQLError::to_value).collect()),
            );
        }
        if let Some(data) = &self.data {
            obj.push_unique("data".to_owned(), data.clone());
        }
        if let Some(parts) = &self.incremental {
            parts.push_values(&mut obj);
        }
        if !self.extensions.is_empty() {
            obj.push_unique(
                "extensions".to_owned(),
                Value::Object(self.extensions.clone()),
            );
        }
        Value::Object(obj)
    }

    /// Render this response as compact JSON text without cloning the response tree.
    pub fn to_json_string(&self) -> String {
        let mut out = String::with_capacity(self.json_size_hint());
        self.write_json(&mut out);
        out
    }

    /// An estimate of the length of [`to_json_string`](Self::to_json_string),
    /// to size a buffer [`write_json`](Self::write_json) appends to.
    pub fn json_size_hint(&self) -> usize {
        let mut est = 2usize;
        if !self.errors.is_empty() {
            est += 12 + self.errors.len() * 64;
        }
        if let Some(data) = &self.data {
            est += 9 + data.estimate_json_size();
        }
        if let Some(parts) = &self.incremental {
            est += parts.estimate_json_size();
        }
        if !self.extensions.is_empty() {
            est += 16;
            for (k, v) in &self.extensions {
                est += k.len() + 4 + v.estimate_json_size();
            }
        }
        est
    }

    /// Append this response as compact JSON directly into `out` (what
    /// [`to_json_string`](Self::to_json_string) returns), for transports
    /// that frame it inside a larger message without a second buffer.
    ///
    /// ```
    /// use artemis_core::{ExecutionResponse, GraphQLError};
    ///
    /// let response = ExecutionResponse::from_errors(vec![GraphQLError::new("nope")]);
    /// let mut frame = String::from(r#"{"payload":"#);
    /// response.write_json(&mut frame);
    /// frame.push('}');
    /// assert_eq!(frame, r#"{"payload":{"errors":[{"message":"nope"}]}}"#);
    /// ```
    pub fn write_json(&self, out: &mut String) {
        crate::value::with_json_sink(out, |sink| self.write_json_to(sink));
    }

    /// Emit this response as compact UTF-8 JSON chunks passed to `write`
    /// (the exact bytes [`to_json_string`](Self::to_json_string) produces),
    /// for transports writing directly into byte buffers such as `BytesMut`
    /// without an intermediate `String`.
    ///
    /// ```
    /// use artemis_core::{ExecutionResponse, GraphQLError};
    ///
    /// let response = ExecutionResponse::from_errors(vec![GraphQLError::new("nope")]);
    /// let mut bytes = Vec::from(&b"data: "[..]);
    /// response.write_json_bytes(|chunk| bytes.extend_from_slice(chunk));
    /// assert_eq!(bytes, br#"data: {"errors":[{"message":"nope"}]}"#);
    /// ```
    pub fn write_json_bytes(&self, write: impl FnMut(&[u8])) {
        crate::value::with_json_sink(crate::value::FnOut(write), |sink| self.write_json_to(sink));
    }

    fn write_json_to<O: crate::value::JsonOut>(&self, sink: &mut JsonSink<'_, O>) {
        if self.errors.is_empty() && self.incremental.is_none() && self.extensions.is_empty() {
            if let Some(data) = &self.data {
                sink.push_str("{\"data\":");
                sink.write_value(data);
                sink.push_ascii(b'}');
            } else {
                sink.push_str("{}");
            }
            return;
        }
        sink.push_ascii(b'{');
        let mut first = true;
        if !self.errors.is_empty() {
            first = false;
            sink.push_str("\"errors\":[");
            for (i, err) in self.errors.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                err.write_json_into(sink);
            }
            sink.push_ascii(b']');
        }
        if let Some(data) = &self.data {
            if !first {
                sink.push_ascii(b',');
            }
            first = false;
            sink.push_str("\"data\":");
            sink.write_value(data);
        }
        if let Some(parts) = &self.incremental {
            parts.write_json(sink, first);
            first = false;
        }
        if !self.extensions.is_empty() {
            if !first {
                sink.push_ascii(b',');
            }
            sink.push_str("\"extensions\":{");
            for (i, (k, v)) in self.extensions.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                sink.write_json_key_colon(k);
                sink.write_value(v);
            }
            sink.push_ascii(b'}');
        }
        sink.push_ascii(b'}');
    }
}

/// Zero-allocation instrumentation state container for the common 0–1
/// stateful field-hook cases (and any number of hooks that all return `None`).
pub(crate) enum InstStates {
    /// No field callbacks ran.
    None,
    /// One or more field callbacks ran and all returned `None`.
    AllNone,
    /// One or more field callbacks ran and exactly one (at the stored slot
    /// index) returned `Some(state)`.
    One(u32, Box<dyn Any + Send>),
    /// Two or more field callbacks returned `Some(state)`.
    Many(Box<[Option<Box<dyn Any + Send>>]>),
}

const _: () = assert!(std::mem::size_of::<InstStates>() == 24);

impl InstStates {
    #[inline]
    pub(crate) fn start<'a>(
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        ctx: &mut FieldInstrumentationContext<'a>,
    ) -> Self {
        let len = instrumentations.len();
        if len == 0 {
            return Self::None;
        }
        if len <= 64 {
            if field_cb_mask == 0 {
                return Self::None;
            }
            if field_cb_mask.is_power_of_two() {
                let idx = field_cb_mask.trailing_zeros() as usize;
                ctx.request_state = request_states.get(idx);
                return match instrumentations[idx].on_field_start(ctx) {
                    #[allow(clippy::cast_possible_truncation)]
                    Some(state) => Self::One(idx as u32, state),
                    None => Self::AllNone,
                };
            }
            let mut bits = field_cb_mask;
            let mut out = Self::AllNone;
            while bits != 0 {
                let i = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                ctx.request_state = request_states.get(i);
                if let Some(state) = instrumentations[i].on_field_start(ctx) {
                    out.push_state(i, len, state);
                }
            }
            return out;
        }

        let mut out = Self::None;
        for (i, inst) in instrumentations.iter().enumerate() {
            if request_states.is_active(i)
                && inst.phases().contains(InstrumentationPhases::FIELD)
                && inst.has_field_callbacks()
            {
                if matches!(out, Self::None) {
                    out = Self::AllNone;
                }
                ctx.request_state = request_states.get(i);
                if let Some(state) = inst.on_field_start(ctx) {
                    out.push_state(i, len, state);
                }
            }
        }
        out
    }

    #[inline]
    pub(crate) fn push_state(&mut self, idx: usize, total: usize, state: Box<dyn Any + Send>) {
        match self {
            Self::AllNone | Self::None => {
                if let Ok(slot) = u32::try_from(idx) {
                    *self = Self::One(slot, state);
                } else {
                    let mut v: Box<[Option<Box<dyn Any + Send>>]> =
                        (0..total).map(|_| None).collect();
                    v[idx] = Some(state);
                    *self = Self::Many(v);
                }
            }
            Self::One(_, _) => {
                let Self::One(prev_idx, prev_state) = std::mem::replace(self, Self::AllNone) else {
                    unreachable!();
                };
                let mut v: Box<[Option<Box<dyn Any + Send>>]> = (0..total).map(|_| None).collect();
                v[prev_idx as usize] = Some(prev_state);
                v[idx] = Some(state);
                *self = Self::Many(v);
            }
            Self::Many(v) => {
                v[idx] = Some(state);
            }
        }
    }

    #[inline]
    pub(crate) fn end<'a>(
        self,
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        ctx: &mut FieldInstrumentationContext<'a>,
        result: Result<&Value, &GraphQLError>,
    ) {
        if matches!(self, Self::None) {
            return;
        }
        let len = instrumentations.len();
        if len <= 64 {
            if field_cb_mask.is_power_of_two() {
                let idx = field_cb_mask.trailing_zeros() as usize;
                let state = match self {
                    Self::AllNone => None,
                    Self::One(_, s) => Some(s),
                    Self::Many(mut v) => v.get_mut(idx).and_then(Option::take),
                    Self::None => return,
                };
                ctx.request_state = request_states.get(idx);
                instrumentations[idx].on_field_end(ctx, state, result);
                return;
            }
            let mut bits = field_cb_mask;
            match self {
                Self::None => {}
                Self::AllNone => {
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        instrumentations[i].on_field_end(ctx, None, result);
                    }
                }
                Self::One(slot, state) => {
                    let mut state = Some(state);
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        let s = if i == slot as usize {
                            state.take()
                        } else {
                            None
                        };
                        instrumentations[i].on_field_end(ctx, s, result);
                    }
                }
                Self::Many(mut states) => {
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        let s = states.get_mut(i).and_then(Option::take);
                        instrumentations[i].on_field_end(ctx, s, result);
                    }
                }
            }
            return;
        }

        let (mut single, mut many) = match self {
            Self::One(slot, state) => (Some((slot as usize, state)), None),
            Self::Many(v) => (None, Some(v)),
            Self::None | Self::AllNone => (None, None),
        };
        for i in (0..len).rev() {
            if request_states.is_active(i)
                && instrumentations[i]
                    .phases()
                    .contains(InstrumentationPhases::FIELD)
                && instrumentations[i].has_field_callbacks()
            {
                ctx.request_state = request_states.get(i);
                let s = if let Some(ref mut v) = many {
                    v.get_mut(i).and_then(Option::take)
                } else if single.as_ref().is_some_and(|(slot, _)| *slot == i) {
                    single.take().map(|(_, s)| s)
                } else {
                    None
                };
                instrumentations[i].on_field_end(ctx, s, result);
            }
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn end_range<'a>(
        self,
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        start_index: usize,
        end_index: usize,
        ctx: &mut FieldInstrumentationContext<'a>,
        result: Result<&Value, &GraphQLError>,
    ) {
        if matches!(self, Self::None) || start_index >= end_index {
            return;
        }
        let len = instrumentations.len();
        if len <= 64 {
            let lo_mask = if start_index >= 64 {
                0
            } else {
                !0u64 << start_index
            };
            let hi_mask = if end_index >= 64 {
                !0u64
            } else {
                (1u64 << end_index) - 1
            };
            let range_mask = field_cb_mask & lo_mask & hi_mask;
            if range_mask != 0 {
                self.end(instrumentations, range_mask, request_states, ctx, result);
            }
            return;
        }

        let (mut single, mut many) = match self {
            Self::One(slot, state) => (Some((slot as usize, state)), None),
            Self::Many(v) => (None, Some(v)),
            Self::None | Self::AllNone => (None, None),
        };
        for i in (start_index..end_index.min(len)).rev() {
            if request_states.is_active(i)
                && instrumentations[i]
                    .phases()
                    .contains(InstrumentationPhases::FIELD)
                && instrumentations[i].has_field_callbacks()
            {
                ctx.request_state = request_states.get(i);
                let s = if let Some(ref mut v) = many {
                    v.get_mut(i).and_then(Option::take)
                } else if single.as_ref().is_some_and(|(slot, _)| *slot == i) {
                    single.take().map(|(_, s)| s)
                } else {
                    None
                };
                instrumentations[i].on_field_end(ctx, s, result);
            }
        }
    }
}

/// Internal sentinel indicating a non-null error bubbled up from a child.
pub(crate) struct NullBubble;

/// Explicit outcome of executing a single response field.
pub(crate) enum FieldOutcome {
    /// Field resolved and completed to a response value.
    Value(Value),
    /// Unknown field selected on an unvalidated query; omit from response map.
    Omit,
    /// Non-null field failed or received null; bubble null up to parent.
    NullBubble,
}

/// Result of an execution step that completes synchronously whenever possible
/// and only boxes an async future when a resolver or child actually suspends.
pub(crate) enum StepResult<'a, T> {
    Ready(T),
    Pending(BoxFuture<'a, T>),
}

/// Borrowed or owned runtime value passed into `CompleteValue`, avoiding
/// intermediate cloning of subtrees and leaf strings on default property reads.
pub(crate) enum ValueInput<'v> {
    Borrowed(&'v Value),
    Owned(Value),
}

impl ValueInput<'_> {
    #[inline]
    const fn is_null(&self) -> bool {
        match self {
            Self::Borrowed(v) => v.is_null(),
            Self::Owned(v) => v.is_null(),
        }
    }

    #[inline]
    const fn as_ref(&self) -> &Value {
        match self {
            Self::Borrowed(v) => v,
            Self::Owned(v) => v,
        }
    }
}

/// Compact representation of merged AST field nodes (avoids allocating a `Vec`
/// in the 99.9% case where a response name appears once).
enum FieldNodes<'a> {
    One(&'a ast::Field),
    Many(Vec<&'a ast::Field>),
}

impl<'a> FieldNodes<'a> {
    #[inline]
    fn first(&self) -> &'a ast::Field {
        match self {
            Self::One(f) => f,
            Self::Many(v) => v[0],
        }
    }

    #[inline]
    fn as_slice(&self) -> &[&'a ast::Field] {
        match self {
            Self::One(f) => std::slice::from_ref(f),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    fn push(&mut self, field: &'a ast::Field) {
        match self {
            Self::One(first) => {
                *self = Self::Many(vec![*first, field]);
            }
            Self::Many(v) => v.push(field),
        }
    }

    #[inline]
    fn clone_ref(&self) -> Self {
        match self {
            Self::One(f) => Self::One(f),
            Self::Many(v) => Self::Many(v.clone()),
        }
    }

    #[inline]
    fn to_owned_nodes(&self) -> OwnedFieldNodes<'a> {
        match self {
            Self::One(f) => OwnedFieldNodes::One(f),
            Self::Many(v) => OwnedFieldNodes::Many(Box::new(v.clone())),
        }
    }

    #[inline]
    fn from_owned_nodes(nodes: OwnedFieldNodes<'a>) -> Self {
        match nodes {
            OwnedFieldNodes::One(f) => Self::One(f),
            OwnedFieldNodes::Many(v) => Self::Many(*v),
        }
    }
}

/// Stack-allocated lazy response path chain (zero heap allocations on the
/// synchronous fast path until materialized for an error, custom resolver, or
/// instrumentation callback).
#[derive(Clone, Copy)]
enum PathNode<'p, 'a> {
    Root,
    Saved(&'p [BorrowedPathSeg<'a>]),
    Field(&'p PathNode<'p, 'a>, &'a str),
    Index(&'p PathNode<'p, 'a>, usize),
}

impl<'a> PathNode<'_, 'a> {
    #[inline]
    fn field_depth(self) -> usize {
        let mut depth = 0usize;
        let mut cur = self;
        loop {
            match cur {
                Self::Root => return depth,
                Self::Saved(slice) => {
                    for seg in slice {
                        if matches!(seg, BorrowedPathSeg::Field(_)) {
                            depth += 1;
                        }
                    }
                    return depth;
                }
                Self::Field(parent, _) => {
                    depth += 1;
                    cur = *parent;
                }
                Self::Index(parent, _) => {
                    cur = *parent;
                }
            }
        }
    }

    fn to_saved_cap<const N: usize>(self) -> SavedPath<'a, N> {
        let mut extra = 0usize;
        let mut cur = self;
        let prefix: &[BorrowedPathSeg<'a>] = loop {
            match cur {
                Self::Root => break &[],
                Self::Saved(slice) => break slice,
                Self::Field(parent, _) | Self::Index(parent, _) => {
                    extra += 1;
                    cur = *parent;
                }
            }
        };
        let total = prefix.len() + extra;
        if total <= N {
            let mut segs = [BorrowedPathSeg::Index(0); N];
            segs[..prefix.len()].copy_from_slice(prefix);
            let mut write = total;
            cur = self;
            loop {
                match cur {
                    Self::Root | Self::Saved(_) => break,
                    Self::Field(parent, name) => {
                        write -= 1;
                        segs[write] = BorrowedPathSeg::Field(name);
                        cur = *parent;
                    }
                    Self::Index(parent, idx) => {
                        write -= 1;
                        segs[write] = BorrowedPathSeg::Index(idx);
                        cur = *parent;
                    }
                }
            }
            #[allow(clippy::cast_possible_truncation)]
            return SavedPath::Inline {
                len: total as u8,
                segs,
            };
        }

        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(prefix);
        let start = out.len();
        cur = self;
        loop {
            match cur {
                Self::Root | Self::Saved(_) => break,
                Self::Field(parent, name) => {
                    out.push(BorrowedPathSeg::Field(name));
                    cur = *parent;
                }
                Self::Index(parent, idx) => {
                    out.push(BorrowedPathSeg::Index(idx));
                    cur = *parent;
                }
            }
        }
        out[start..].reverse();
        SavedPath::Heap(out)
    }

    fn to_saved(self) -> SavedPath<'a> {
        self.to_saved_cap()
    }

    fn to_vec(self) -> Vec<PathSegment> {
        let mut extra = 0usize;
        let mut cur = self;
        let prefix: &[BorrowedPathSeg<'a>] = loop {
            match cur {
                Self::Root => break &[],
                Self::Saved(slice) => break slice,
                Self::Field(parent, _) | Self::Index(parent, _) => {
                    extra += 1;
                    cur = *parent;
                }
            }
        };
        let mut out = Vec::with_capacity(prefix.len() + extra);
        for &seg in prefix {
            match seg {
                BorrowedPathSeg::Field(name) => out.push(PathSegment::Field(name.to_owned())),
                BorrowedPathSeg::Index(idx) => out.push(PathSegment::Index(idx)),
            }
        }
        let start = out.len();
        cur = self;
        loop {
            match cur {
                Self::Root | Self::Saved(_) => break,
                Self::Field(parent, name) => {
                    out.push(PathSegment::Field(name.to_owned()));
                    cur = *parent;
                }
                Self::Index(parent, idx) => {
                    out.push(PathSegment::Index(idx));
                    cur = *parent;
                }
            }
        }
        out[start..].reverse();
        out
    }
}

/// Reusable active path buffer with `String` pooling so traversing sibling
/// fields and list items never re-allocates `PathSegment::Field` strings.
struct ActivePathBuf<'a> {
    segments: Vec<PathSegment>,
    borrowed: Vec<BorrowedPathSeg<'a>>,
    spare_strings: Vec<String>,
}

impl<'a> ActivePathBuf<'a> {
    fn with_capacity(cap: usize) -> Self {
        Self {
            segments: Vec::with_capacity(cap),
            borrowed: Vec::with_capacity(cap),
            spare_strings: Vec::with_capacity(cap),
        }
    }

    fn from_saved(saved: &SavedPath<'a>) -> Self {
        let slice = saved.as_slice();
        let cap = slice.len().max(8);
        let mut buf = Self::with_capacity(cap);
        for &seg in slice {
            match seg {
                BorrowedPathSeg::Field(name) => buf.push_field(name),
                BorrowedPathSeg::Index(idx) => buf.push_index(idx),
            }
        }
        buf
    }

    fn from_path_node(node: PathNode<'_, 'a>) -> Self {
        let saved = node.to_saved();
        Self::from_saved(&saved)
    }

    /// Update this buffer in place to match `saved`, reusing existing `String`
    /// allocations when the field-name segments match (e.g. sibling list items
    /// differing only in their index segment).
    fn set_from_saved(&mut self, saved: &SavedPath<'a>) {
        let slice = saved.as_slice();
        if self.borrowed.len() == slice.len() {
            let mut all_fields_match = true;
            for (cur, &want) in self.borrowed.iter().zip(slice.iter()) {
                match (cur, want) {
                    (BorrowedPathSeg::Field(a), BorrowedPathSeg::Field(b)) if *a == b => {}
                    (BorrowedPathSeg::Index(_), BorrowedPathSeg::Index(_)) => {}
                    _ => {
                        all_fields_match = false;
                        break;
                    }
                }
            }
            if all_fields_match {
                for (i, &want) in slice.iter().enumerate() {
                    if let BorrowedPathSeg::Index(idx) = want {
                        self.segments[i] = PathSegment::Index(idx);
                        self.borrowed[i] = BorrowedPathSeg::Index(idx);
                    }
                }
                return;
            }
        }
        while let Some(seg) = self.segments.pop() {
            if let PathSegment::Field(mut s) = seg {
                s.clear();
                self.spare_strings.push(s);
            }
        }
        self.borrowed.clear();
        for &seg in slice {
            match seg {
                BorrowedPathSeg::Field(name) => self.push_field(name),
                BorrowedPathSeg::Index(idx) => self.push_index(idx),
            }
        }
    }

    #[inline]
    fn as_slice(&self) -> &[PathSegment] {
        &self.segments
    }

    #[inline]
    fn as_borrowed_slice(&self) -> &[BorrowedPathSeg<'a>] {
        &self.borrowed
    }

    #[inline(never)]
    fn push_field(&mut self, name: &'a str) {
        let mut s = self
            .spare_strings
            .pop()
            .unwrap_or_else(|| String::with_capacity(name.len().max(16)));
        s.clear();
        s.push_str(name);
        self.segments.push(PathSegment::Field(s));
        self.borrowed.push(BorrowedPathSeg::Field(name));
    }

    #[inline(never)]
    fn pop_field(&mut self) {
        self.borrowed.pop();
        if let Some(PathSegment::Field(s)) = self.segments.pop() {
            self.spare_strings.push(s);
        }
    }

    #[inline(never)]
    fn push_index(&mut self, idx: usize) {
        self.segments.push(PathSegment::Index(idx));
        self.borrowed.push(BorrowedPathSeg::Index(idx));
    }

    #[inline(never)]
    fn pop_index(&mut self) {
        self.borrowed.pop();
        self.segments.pop();
    }

    #[inline]
    fn to_saved_cap<const N: usize>(&self) -> SavedPath<'a, N> {
        SavedPath::from_borrowed_slice(&self.borrowed)
    }
}

/// Execution path handle: zero-allocation [`PathNode`] when no instrumentation
/// or repeated custom resolver is active, or a single string-pooled
/// [`ActivePathBuf`] when paths are inspected on every field.
enum ExecPath<'p, 'b, 'a> {
    Lazy(PathNode<'p, 'a>),
    Active(&'b mut ActivePathBuf<'a>),
}

impl<'a> ExecPath<'_, '_, 'a> {
    #[inline]
    fn reborrow(&mut self) -> ExecPath<'_, '_, 'a> {
        match self {
            Self::Lazy(node) => ExecPath::Lazy(*node),
            Self::Active(buf) => ExecPath::Active(buf),
        }
    }

    #[inline]
    fn to_vec(&self) -> Vec<PathSegment> {
        match self {
            Self::Lazy(node) => node.to_vec(),
            Self::Active(buf) => buf.segments.clone(),
        }
    }

    #[inline]
    fn to_saved_cap<const N: usize>(&self) -> SavedPath<'a, N> {
        match self {
            Self::Lazy(node) => node.to_saved_cap(),
            Self::Active(buf) => buf.to_saved_cap(),
        }
    }

    #[inline]
    fn to_saved(&self) -> SavedPath<'a> {
        self.to_saved_cap()
    }

    #[inline]
    fn as_cow(&self) -> Cow<'_, [PathSegment]> {
        match self {
            Self::Lazy(node) => Cow::Owned(node.to_vec()),
            Self::Active(buf) => Cow::Borrowed(buf.as_slice()),
        }
    }

    #[inline]
    fn field_depth(&self) -> usize {
        match self {
            Self::Lazy(node) => node.field_depth(),
            Self::Active(buf) => crate::instrumentation::field_depth_of_path(&buf.segments),
        }
    }

    #[inline]
    fn with_field<R>(
        &mut self,
        response_name: &'a str,
        f: impl FnOnce(&mut ExecPath<'_, '_, 'a>) -> R,
    ) -> R {
        match self {
            Self::Lazy(node) => {
                let mut child = ExecPath::Lazy(PathNode::Field(node, response_name));
                f(&mut child)
            }
            Self::Active(buf) => {
                buf.push_field(response_name);
                let res = {
                    let mut child = ExecPath::Active(buf);
                    f(&mut child)
                };
                buf.pop_field();
                res
            }
        }
    }

    #[inline]
    fn with_index<R>(&mut self, idx: usize, f: impl FnOnce(&mut ExecPath<'_, '_, 'a>) -> R) -> R {
        match self {
            Self::Lazy(node) => {
                let mut child = ExecPath::Lazy(PathNode::Index(node, idx));
                f(&mut child)
            }
            Self::Active(buf) => {
                buf.push_index(idx);
                let res = {
                    let mut child = ExecPath::Active(buf);
                    f(&mut child)
                };
                buf.pop_index();
                res
            }
        }
    }
}

/// Strategy for consuming an owned `Value::Object` parent map across a compiled
/// selection set.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnedParentMode {
    /// Cannot consume the owned parent map (e.g. non-`__typename` introspection,
    /// duplicate default fields, or unknown fields).
    BorrowedOnly,
    /// Every field is a unique, argument-free, default-resolved field: consume
    /// the parent map in place or by draining.
    AllDefault,
    /// Same as `AllDefault`, plus a single uninstrumented `__typename` field.
    AllDefaultWithTypename,
    /// Mix of custom resolvers and unique, argument-free, default-resolved
    /// fields (plus optionally a single uninstrumented `__typename` field):
    /// start custom resolvers while `parent` is intact, then consume the owned
    /// parent map for default fields.
    HybridCustomAndDefault,
}

/// Pre-classified leaf serialization kind, avoiding per-value string dispatch
/// on built-in scalar names (`"Int"`, `"String"`, `"ID"`, `"Float"`, `"Boolean"`).
#[derive(Clone, Copy)]
enum LeafKind<'a> {
    NotLeaf,
    Int,
    Float,
    String,
    Boolean,
    Id,
    CustomScalar(&'a ScalarType),
    Enum(&'a EnumType),
}

impl<'a> LeafKind<'a> {
    #[inline]
    fn from_type_def(td: Option<&'a TypeDef>) -> Self {
        match td {
            Some(TypeDef::Scalar(scalar)) => {
                if scalar.coercer.is_some() {
                    Self::CustomScalar(scalar)
                } else {
                    match scalar.name.as_str() {
                        "Int" => Self::Int,
                        "Float" => Self::Float,
                        "String" => Self::String,
                        "Boolean" => Self::Boolean,
                        "ID" => Self::Id,
                        _ => Self::CustomScalar(scalar),
                    }
                }
            }
            Some(TypeDef::Enum(enum_ty)) => Self::Enum(enum_ty),
            _ => Self::NotLeaf,
        }
    }
}

/// Pre-compiled selection set for a concrete [`ObjectType`] child (direct
/// object field or list of objects), built once and shared across list
/// elements and suspended async resolver continuations.
struct CompiledSelection<'a> {
    fields: Box<[CollectedField<'a>]>,
    mode: OwnedParentMode,
    all_leaves: bool,
    has_custom: bool,
}

/// Inline-first cache of observed `OrderedMap` key positions across elements
/// of a homogeneous list, turning repeated subset or reordered key lookups
/// into O(1) first-try hits without heap allocation for `<= 16` fields.
enum SlotHints {
    Inline([usize; 16]),
    Heap(Vec<usize>),
}

impl SlotHints {
    #[inline]
    fn new(len: usize) -> Self {
        if len <= 16 {
            let mut arr = [0usize; 16];
            for (i, slot) in arr.iter_mut().take(len).enumerate() {
                *slot = i;
            }
            Self::Inline(arr)
        } else {
            Self::Heap((0..len).collect())
        }
    }

    #[inline]
    fn as_mut_slice(&mut self, len: usize) -> &mut [usize] {
        match self {
            Self::Inline(arr) => &mut arr[..len],
            Self::Heap(v) => v.as_mut_slice(),
        }
    }
}

/// Pre-resolved collected field metadata for a concrete [`ObjectType`].
///
/// Built once per selection set and reused across every element of a list of
/// objects, amortizing field collection, schema field lookup, resolver lookup,
/// and return-type lookup.
struct CollectedField<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    resolver: Option<&'a Arc<dyn FieldResolver>>,
    /// Pre-resolved `TypeDef` when `field_def.ty.nullable_type()` is `TypeRef::Named`.
    named_return_type: Option<&'a TypeDef>,
    /// Pre-classified leaf kind for `named_return_type`.
    leaf_kind: LeafKind<'a>,
    /// Whether `field_def.ty` is non-null.
    non_null: bool,
    /// Whether `response_name != field_name` (field has an alias).
    is_aliased: bool,
    is_introspection: bool,
    /// Pre-compiled child selection set when this field returns a concrete
    /// `Object` (directly or wrapped in one or more `List`s).
    child_selection: Option<Arc<CompiledSelection<'a>>>,
}

/// Per-type field entry map reference.
type TypeFieldResolvers<'a> = &'a OrderedMap<String, FieldEntry>;

/// Pair of `(request_override, schema_default)` resolver maps for a single GraphQL type.
#[derive(Clone, Copy)]
pub(crate) struct TypeResolvers<'a> {
    request: Option<TypeFieldResolvers<'a>>,
    schema: Option<TypeFieldResolvers<'a>>,
}

/// Resolved field / list-stream pair selected by
/// [`TypeResolvers::resolve_for_stream`].
#[derive(Clone, Copy)]
pub(crate) struct StreamFieldResolvers<'a> {
    pub(crate) field: Option<&'a Arc<dyn FieldResolver>>,
    pub(crate) list_stream: Option<&'a Arc<dyn ListStreamResolver>>,
}

impl<'a> TypeResolvers<'a> {
    #[cfg(test)]
    pub(crate) fn from_parts(
        request: Option<TypeFieldResolvers<'a>>,
        schema: Option<TypeFieldResolvers<'a>>,
    ) -> Self {
        Self { request, schema }
    }

    #[inline]
    pub(crate) fn get_entry(self, field_name: &str) -> Option<&'a FieldEntry> {
        self.request
            .and_then(|m| m.get(field_name))
            .or_else(|| self.schema.and_then(|m| m.get(field_name)))
    }

    #[inline]
    pub(crate) fn get(self, field_name: &str) -> Option<&'a Arc<dyn FieldResolver>> {
        self.get_entry(field_name).map(FieldEntry::field_resolver)
    }

    /// Resolve both the field resolver and (when `stream_active` is `true`) the
    /// list-stream resolver for `field_name` through the single
    /// [`resolve_stream_lookup`] precedence table (`spec/ResolverRegistry.tla`).
    #[inline]
    pub(crate) fn resolve_for_stream(
        self,
        field_name: &str,
        stream_active: bool,
    ) -> StreamFieldResolvers<'a> {
        let req_entry = self.request.and_then(|m| m.get(field_name));
        let schema_entry = if req_entry.is_some() {
            None
        } else {
            self.schema.and_then(|m| m.get(field_name))
        };
        let req_kind = req_entry.map_or(FieldEntryKind::Empty, FieldEntry::kind);
        let schema_kind = schema_entry.map_or(FieldEntryKind::Empty, FieldEntry::kind);
        let (field, list_stream) = match resolve_stream_lookup(req_kind, schema_kind, stream_active)
        {
            ResolvedLookup::Default => (None, None),
            ResolvedLookup::RequestField => (req_entry.map(FieldEntry::field_resolver), None),
            ResolvedLookup::RequestListStream => (
                req_entry.map(FieldEntry::field_resolver),
                req_entry.and_then(FieldEntry::list_stream),
            ),
            ResolvedLookup::SchemaField => (schema_entry.map(FieldEntry::field_resolver), None),
            ResolvedLookup::SchemaListStream => (
                schema_entry.map(FieldEntry::field_resolver),
                schema_entry.and_then(FieldEntry::list_stream),
            ),
        };
        StreamFieldResolvers { field, list_stream }
    }
}

/// Shared empty per-request state table for uninstrumented/fast paths.
pub(crate) static EMPTY_REQUEST_STATES: RequestStates = RequestStates::EMPTY;

/// Parsed AST document: owned directly on the uninstrumented fast path (zero
/// extra `Arc` allocation) or shared via `Arc` when instrumentation is active
/// so parse/validation caches can clone the handle in O(1).
pub(crate) enum ParsedDoc {
    Owned(ast::Document),
    Shared(Arc<ast::Document>),
}

impl std::ops::Deref for ParsedDoc {
    type Target = ast::Document;

    #[inline]
    fn deref(&self) -> &ast::Document {
        match self {
            Self::Owned(doc) => doc,
            Self::Shared(doc) => doc,
        }
    }
}

impl ParsedDoc {
    #[inline]
    pub(crate) fn as_arc(&self) -> Option<&Arc<ast::Document>> {
        match self {
            Self::Owned(_) => None,
            Self::Shared(arc) => Some(arc),
        }
    }
}

/// Per-item [`LocalContextTree`] routed from a subscription event to its
/// primary default-resolved root field (`field_depth == 1` and
/// `field_name == self.field_name`).
///
/// Only constructed when `RootEventMode::EventIsValue` is active and the
/// canonicalized event tree carries non-empty per-list-item updates
/// (`spec/SubscriptionEventLocal.tla`).
#[derive(Clone, Copy)]
pub(crate) struct RootFieldLocal<'a> {
    field_name: &'a str,
    tree: &'a LocalContextTree,
}

impl<'a> RootFieldLocal<'a> {
    #[inline]
    pub(crate) const fn new(field_name: &'a str, tree: &'a LocalContextTree) -> Self {
        Self { field_name, tree }
    }

    /// Resolve the optional root-field [`LocalContextTree`] for a
    /// default-resolved field with schema name `field_name`. Short-circuits on
    /// `None` without computing `field_depth`, and enforces both `depth == 1`
    /// and root-field identity so sibling depth-1 fields never inherit it.
    #[inline]
    pub(crate) fn for_default_field(
        opt: Option<Self>,
        field_name: &str,
        field_depth: impl FnOnce() -> usize,
    ) -> Option<Box<LocalContextTree>> {
        let root = opt?;
        if root.field_name == field_name && field_depth() == 1 {
            Some(Box::new(root.tree.clone()))
        } else {
            None
        }
    }
}

/// Shared immutable execution state for a single operation execution.
pub(crate) struct ExecCtx<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) source: Option<&'a str>,
    pub(crate) operation: &'a ast::OperationDefinition,
    pub(crate) fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    pub(crate) variables: &'a OrderedMap<String, Value>,
    pub(crate) data: &'a RequestData,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_resolvers: Option<&'a ResolverRegistry>,
    pub(crate) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) request_states: &'a RequestStates,
    pub(crate) field_mask: u64,
    pub(crate) field_cb_mask: u64,
    pub(crate) has_field_hooks: bool,
    pub(crate) has_field_callbacks: bool,
    pub(crate) has_field_wrappers: bool,
    pub(crate) execution_id: ExecutionId,
    pub(crate) errors: ErrorSink<'a>,
    pub(crate) response_headers: ResponseHeaderSink,
    pub(crate) cancellation: Option<&'a Cancellation>,
}

impl ExecCtx<'_> {
    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancellation.is_some_and(Cancellation::is_cancelled)
    }
}

/// Return `true` if any active instrumentation implements `on_field_start` /
/// `on_field_end` callbacks (not solely a filtered [`crate::FieldWrapper`]).
#[inline]
pub(crate) fn has_any_field_callbacks(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_cb_mask: u64,
) -> bool {
    if instrumentations.len() <= 64 {
        return field_cb_mask != 0;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.has_field_callbacks()
    })
}

/// Return `true` if any active instrumentation provides a [`crate::FieldWrapper`].
#[inline]
pub(crate) fn has_any_field_wrapper(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_mask: u64,
) -> bool {
    if instrumentations.len() <= 64 {
        let mut bits = field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if instrumentations[i].field_wrapper().is_some() {
                return true;
            }
        }
        return false;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.field_wrapper().is_some()
    })
}

/// Return `true` if any active [`crate::FieldWrapper`] opts into wrapping at
/// least one field in `collected` at `child_depth`.
#[inline]
fn any_collected_field_wrapped(
    ctx: &ExecCtx<'_>,
    parent_type: &ObjectType,
    collected: &[CollectedField<'_>],
    child_depth: usize,
) -> bool {
    ctx.has_field_wrappers
        && collected.iter().any(|cf| {
            cf.field_def.is_some_and(|fd| {
                any_wrapper_wraps_field(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    parent_type,
                    fd,
                    cf.resolver.is_some(),
                    child_depth,
                )
            })
        })
}

/// Return `true` if any active instrumentation's [`crate::FieldWrapper`] opts
/// into wrapping this specific field.
#[inline]
pub(crate) fn any_wrapper_wraps_field(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_mask: u64,
    parent_type: &ObjectType,
    field_def: &FieldDef,
    has_custom_resolver: bool,
    depth: usize,
) -> bool {
    if instrumentations.len() <= 64 {
        let mut bits = field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if instrumentations[i]
                .field_wrapper()
                .is_some_and(|w| w.wraps_field(parent_type, field_def, has_custom_resolver, depth))
            {
                return true;
            }
        }
        return false;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst
                .field_wrapper()
                .is_some_and(|w| w.wraps_field(parent_type, field_def, has_custom_resolver, depth))
    })
}

impl<'a> ExecCtx<'a> {
    pub(crate) fn push_error(&self, err: GraphQLError) {
        self.errors.push(err);
    }

    pub(crate) fn location(&self, span: ast::Span) -> Option<SourceLocation> {
        self.source.map(|s| SourceLocation::from_span(s, span))
    }

    #[inline]
    pub(crate) fn get_type_resolvers(&self, type_name: &str) -> TypeResolvers<'a> {
        TypeResolvers {
            request: self
                .request_resolvers
                .and_then(|r| r.get_type_fields(type_name)),
            schema: self.schema.resolvers().get_type_fields(type_name),
        }
    }

    pub(crate) fn resolve_abstract_type<'v>(
        &self,
        abstract_type: &str,
        value: &'v Value,
    ) -> Option<Cow<'v, str>> {
        if let Some(req_reg) = self.request_resolvers
            && let Some(tr) = req_reg.type_resolver(abstract_type)
            && let Some(name) = tr.resolve_type(value, abstract_type, self.data)
        {
            return Some(Cow::Owned(name));
        }
        if let Some(tr) = self.schema.resolvers().type_resolver(abstract_type)
            && let Some(name) = tr.resolve_type(value, abstract_type, self.data)
        {
            return Some(Cow::Owned(name));
        }
        default_type_resolver(value).map(Cow::Borrowed)
    }
}

/// Which route a request takes once its `on_request_start` hooks ran
/// (`spec/RequestEntry.tla`). Every entry path (`execute`,
/// `execute_document`) branches through [`entry_branch`]; on every branch the
/// request's edits made by `on_request_start` apply, including edits made by
/// a hook that then returned `Skip`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryBranch {
    /// No hook stays active: the uninstrumented fast path.
    Uninstrumented,
    /// Only parse and validate hooks stay active: the unboxed path.
    ParseValidateOnly,
    /// A request, execute or field hook stays active: the boxed path with a
    /// request and execute guard.
    Instrumented,
}

/// Pure branch decision on the phases still active after `on_request_start`.
pub(crate) const fn entry_branch(effective: InstrumentationPhases) -> EntryBranch {
    if effective.is_empty() {
        EntryBranch::Uninstrumented
    } else if !effective.intersects(
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    ) {
        EntryBranch::ParseValidateOnly
    } else {
        EntryBranch::Instrumented
    }
}

enum StartExecute<'a> {
    Uninstrumented(ExecutionRequest),
    ParseValidateOnly(ExecutionRequest, RequestStates, PhaseMasks),
    ShortCircuit(ExecutionResponse),
    Instrumented(BoxFuture<'a, ExecutionResponse>),
}

#[cold]
#[inline(never)]
fn start_execute_instrumented(
    schema: &Schema,
    mut request: ExecutionRequest,
    masks: PhaseMasks,
) -> StartExecute<'_> {
    let mut states = RequestStates::EMPTY;
    let has_request = masks.active.contains(InstrumentationPhases::REQUEST);
    let started = if has_request {
        match start_request_mut(schema, &mut request, &mut states, masks.request) {
            Ok(started) => started,
            Err(response) => return StartExecute::ShortCircuit(response),
        }
    } else {
        0
    };
    let effective_masks = if has_request {
        masks.filter_by_states(request.effective_instrumentations(), &states)
    } else {
        masks
    };
    match entry_branch(effective_masks.active) {
        EntryBranch::Uninstrumented => return StartExecute::Uninstrumented(request),
        EntryBranch::ParseValidateOnly => {
            return StartExecute::ParseValidateOnly(request, states, effective_masks);
        }
        EntryBranch::Instrumented => {}
    }
    let has_active_request = has_request
        && effective_masks
            .active
            .contains(InstrumentationPhases::REQUEST);
    StartExecute::Instrumented(Box::pin(execute_instrumented(
        schema,
        request,
        states,
        effective_masks,
        started,
        has_active_request,
    )))
}

/// Parse, validate, and execute a GraphQL [`ExecutionRequest`] against a [`Schema`].
#[allow(clippy::too_many_lines)]
pub async fn execute(schema: &Schema, mut request: ExecutionRequest) -> ExecutionResponse {
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return execute_timed(schema, request, budget).await;
    }
    let (states, masks) = if request.has_instrumentations() {
        let masks = PhaseMasks::from_slice(request.normalize_instrumentations());
        if masks.active.intersects(
            InstrumentationPhases::REQUEST
                .union(InstrumentationPhases::EXECUTE)
                .union(InstrumentationPhases::FIELD),
        ) {
            match start_execute_instrumented(schema, request, masks) {
                StartExecute::Uninstrumented(req) => {
                    request = req;
                    (None, PhaseMasks::EMPTY)
                }
                StartExecute::ParseValidateOnly(req, states, masks) => {
                    request = req;
                    (Some(states), masks)
                }
                StartExecute::ShortCircuit(response) => return response,
                StartExecute::Instrumented(fut) => return fut.await,
            }
        } else {
            (None, masks)
        }
    } else {
        (None, PhaseMasks::EMPTY)
    };

    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let (doc, validated_by) = match parse_request(schema, &request, states_ref, masks) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    if let Some(cancel) = request.data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate {
        request.effective_instrumentations()
    } else {
        &[]
    };
    let prepared = match prepare_operation_parts(
        schema,
        &doc,
        doc.as_arc(),
        Some(&request.query),
        request.operation_name.as_deref(),
        &request.variables,
        &request.extensions,
        &request.data,
        insts,
        request.validate,
        request.max_depth,
        request.allowed_operations,
        validated_by,
        states_ref,
        has_validate,
        masks.validate,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    drop(states);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return ExecutionResponse::from_errors(vec![GraphQLError::new(
            SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )]);
    }
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let ctx = ExecCtx {
        schema,
        source: Some(&request.query),
        operation: prepared.operation,
        fragments: &prepared.fragments,
        variables: &prepared.variables,
        data: &request.data,
        root_field_local: None,
        extensions: &request.extensions,
        request_resolvers: request.resolvers.as_deref(),
        instrumentations: &[],
        request_states: &EMPTY_REQUEST_STATES,
        field_mask: 0,
        field_cb_mask: 0,
        has_field_hooks: false,
        has_field_callbacks: false,
        has_field_wrappers: false,
        execution_id: ExecutionId::NONE,
        errors: ErrorSink::new(Some(&request.query)),
        response_headers: ResponseHeaderSink::new(),
        cancellation: request.data.get::<Cancellation>(),
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let serial = prepared.operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let mut path = ExecPath::Lazy(PathNode::Root);
        let step = execute_selection_set_step(
            &ctx,
            root_type,
            ValueInput::Borrowed(&request.root_value),
            &[&prepared.operation.selection_set],
            &mut path,
            &request.local_context,
            serial,
        );
        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = request.dispatcher.as_ref() {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let data = match data_result {
        Ok(val) => Some(val),
        Err(NullBubble) => Some(Value::Null),
    };
    ExecutionResponse {
        data,
        errors: ctx.errors.into_errors(),
        extensions: OrderedMap::new(),
        incremental: None,
        headers: ctx.response_headers.into_headers(),
    }
}

#[cold]
#[inline(never)]
fn execute_timed(
    schema: &Schema,
    mut request: ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'_, ExecutionResponse> {
    Box::pin(async move {
        if budget.is_expired() {
            return request_timeout_response();
        }
        let timer = request.timer.take();
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        request.data.insert(cancellation);
        TimeoutFuture::with_cancel_guard(
            execute_inner(schema, request),
            budget,
            timer,
            cancel_guard,
        )
        .await
        .unwrap_or_else(|_| request_timeout_response())
    })
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_lines)]
async fn execute_inner(schema: &Schema, mut request: ExecutionRequest) -> ExecutionResponse {
    let (states, masks) = if request.has_instrumentations() {
        let masks = PhaseMasks::from_slice(request.normalize_instrumentations());
        if masks.active.intersects(
            InstrumentationPhases::REQUEST
                .union(InstrumentationPhases::EXECUTE)
                .union(InstrumentationPhases::FIELD),
        ) {
            match start_execute_instrumented(schema, request, masks) {
                StartExecute::Uninstrumented(req) => {
                    request = req;
                    (None, PhaseMasks::EMPTY)
                }
                StartExecute::ParseValidateOnly(req, states, masks) => {
                    request = req;
                    (Some(states), masks)
                }
                StartExecute::ShortCircuit(response) => return response,
                StartExecute::Instrumented(fut) => return fut.await,
            }
        } else {
            (None, masks)
        }
    } else {
        (None, PhaseMasks::EMPTY)
    };

    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let (doc, validated_by) = match parse_request(schema, &request, states_ref, masks) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    if let Some(cancel) = request.data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate {
        request.effective_instrumentations()
    } else {
        &[]
    };
    let prepared = match prepare_operation_parts(
        schema,
        &doc,
        doc.as_arc(),
        Some(&request.query),
        request.operation_name.as_deref(),
        &request.variables,
        &request.extensions,
        &request.data,
        insts,
        request.validate,
        request.max_depth,
        request.allowed_operations,
        validated_by,
        states_ref,
        has_validate,
        masks.validate,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    drop(states);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return ExecutionResponse::from_errors(vec![GraphQLError::new(
            SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )]);
    }
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let ctx = ExecCtx {
        schema,
        source: Some(&request.query),
        operation: prepared.operation,
        fragments: &prepared.fragments,
        variables: &prepared.variables,
        data: &request.data,
        root_field_local: None,
        extensions: &request.extensions,
        request_resolvers: request.resolvers.as_deref(),
        instrumentations: &[],
        request_states: &EMPTY_REQUEST_STATES,
        field_mask: 0,
        field_cb_mask: 0,
        has_field_hooks: false,
        has_field_callbacks: false,
        has_field_wrappers: false,
        execution_id: ExecutionId::NONE,
        errors: ErrorSink::new(Some(&request.query)),
        response_headers: ResponseHeaderSink::new(),
        cancellation: request.data.get::<Cancellation>(),
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let serial = prepared.operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let mut path = ExecPath::Lazy(PathNode::Root);
        let step = execute_selection_set_step(
            &ctx,
            root_type,
            ValueInput::Borrowed(&request.root_value),
            &[&prepared.operation.selection_set],
            &mut path,
            &request.local_context,
            serial,
        );
        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = request.dispatcher.as_ref() {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let data = match data_result {
        Ok(val) => Some(val),
        Err(NullBubble) => Some(Value::Null),
    };
    ExecutionResponse {
        data,
        errors: ctx.errors.into_errors(),
        extensions: OrderedMap::new(),
        incremental: None,
        headers: ctx.response_headers.into_headers(),
    }
}

#[cold]
#[inline(never)]
async fn execute_instrumented(
    schema: &Schema,
    request: ExecutionRequest,
    states: RequestStates,
    masks: PhaseMasks,
    started: usize,
    has_request: bool,
) -> ExecutionResponse {
    let insts = request.effective_instrumentations();
    let request_hooks = has_request.then(|| {
        RequestHooks::new(
            schema,
            &request.data,
            &request.extensions,
            insts,
            &states,
            masks.request,
            started,
        )
    });
    let mut response = match parse_request(schema, &request, &states, masks) {
        Ok((doc, validated_by)) => {
            if let Some(cancel) = request.data.get::<Cancellation>()
                && cancel.is_cancelled()
            {
                cancel.trigger();
                drop(request_hooks);
                return request_timeout_response();
            }
            execute_document_parts(
                schema,
                &doc,
                doc.as_arc(),
                Some(&request.query),
                request.operation_name.as_deref(),
                &request.variables,
                &request.extensions,
                &request.data,
                &request.local_context,
                &request.root_value,
                request.resolvers.as_deref(),
                request.dispatcher.as_ref(),
                insts,
                request.validate,
                request.max_depth,
                request.allowed_operations,
                validated_by,
                &states,
                masks,
            )
            .await
        }
        Err(response) => response,
    };
    if let Some(cancel) = request.data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        drop(request_hooks);
        return request_timeout_response();
    }
    if let Some(h) = request_hooks {
        h.finish(Some(&mut response));
    }
    response
}

#[allow(clippy::result_large_err)]
pub(crate) fn parse_query_uninstrumented(
    query: &str,
    options: ast::ParseOptions,
) -> Result<ast::Document, ExecutionResponse> {
    match ast::parse_with_options(query, options).into_result() {
        Ok(doc) => Ok(doc),
        Err(parse_errs) => {
            let errors: Vec<GraphQLError> = parse_errs
                .iter()
                .map(GraphQLError::from_parse_error)
                .collect();
            Err(ExecutionResponse::from_errors(errors))
        }
    }
}

/// Parse `request.query`, running the parse hooks; a syntax error is a
/// request error. Returns `(document, validated_by)` where `validated_by` is
/// `Some(index)` if the parse hook at `index` vouched for the final document
/// with [`crate::ParseResult::validated`] (and no enclosing hook downgraded,
/// errored, or replaced it).
// A request error is the response itself, returned once per request.
#[allow(clippy::result_large_err)]
pub(crate) fn parse_request(
    schema: &Schema,
    request: &ExecutionRequest,
    states: &RequestStates,
    masks: PhaseMasks,
) -> Result<(ParsedDoc, Option<usize>), ExecutionResponse> {
    if !masks.active.contains(InstrumentationPhases::PARSE) {
        return parse_query_uninstrumented(&request.query, request.parse_options)
            .map(|doc| (ParsedDoc::Owned(doc), None));
    }

    let (parsed, validated_by) = run_parse_chain(schema, request, states, masks.parse);
    debug_assert_eq!(
        validated_by.is_some(),
        parsed.result.is_ok() && parsed.validated
    );
    match parsed.result {
        Ok(doc) => Ok((ParsedDoc::Shared(doc), validated_by)),
        Err(errors) => Err(ExecutionResponse::from_errors(errors)),
    }
}

enum StartExecuteDocument<'a> {
    /// No hook stays active; `on_request_start` edits (made before `Skip`)
    /// still apply.
    Uninstrumented(crate::instrumentation::RequestRefOverrides),
    ParseValidateOnly(
        RequestStates,
        PhaseMasks,
        crate::instrumentation::RequestRefOverrides,
    ),
    ShortCircuit(ExecutionResponse),
    Instrumented(BoxFuture<'a, ExecutionResponse>),
}

#[cold]
#[inline(never)]
fn start_execute_document_instrumented<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    masks: PhaseMasks,
) -> StartExecuteDocument<'a> {
    if !masks.active.contains(InstrumentationPhases::REQUEST) {
        return StartExecuteDocument::Instrumented(Box::pin(execute_document_parts(
            schema,
            document,
            None,
            None,
            request.operation_name.as_deref(),
            &request.variables,
            &request.extensions,
            &request.data,
            &request.local_context,
            &request.root_value,
            request.resolvers.as_deref(),
            request.dispatcher.as_ref(),
            instrumentations,
            request.validate,
            request.max_depth,
            request.allowed_operations,
            None,
            &EMPTY_REQUEST_STATES,
            masks,
        )));
    }
    let (started, states, overrides) =
        match start_request_ref(schema, request, instrumentations, masks.request) {
            Ok(ok) => ok,
            Err(response) => return StartExecuteDocument::ShortCircuit(response),
        };
    let effective_masks = masks.filter_by_states(instrumentations, &states);
    match entry_branch(effective_masks.active) {
        EntryBranch::Uninstrumented => return StartExecuteDocument::Uninstrumented(overrides),
        EntryBranch::ParseValidateOnly => {
            return StartExecuteDocument::ParseValidateOnly(states, effective_masks, overrides);
        }
        EntryBranch::Instrumented => {}
    }
    let has_active_request = effective_masks
        .active
        .contains(InstrumentationPhases::REQUEST);
    StartExecuteDocument::Instrumented(Box::pin(execute_document_instrumented(
        schema,
        document,
        request,
        instrumentations,
        started,
        states,
        effective_masks,
        overrides,
        has_active_request,
    )))
}

/// Execute an already-parsed [`ast::Document`] against a [`Schema`].
///
/// Useful when the caller caches parsed ASTs (or in benchmarks measuring
/// validation and execution separately from parsing).
pub async fn execute_document(
    schema: &Schema,
    document: &ast::Document,
    request: &ExecutionRequest,
) -> ExecutionResponse {
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return execute_document_timed(schema, document, request, budget).await;
    }
    execute_document_inner(schema, document, request).await
}

#[cold]
#[inline(never)]
fn execute_document_timed<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'a, ExecutionResponse> {
    Box::pin(async move {
        if budget.is_expired() {
            return request_timeout_response();
        }
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        let mut timed_req = ExecutionRequest {
            query: String::new(),
            document_id: request.document_id.clone(),
            operation_name: request.operation_name.clone(),
            variables: request.variables.clone(),
            extensions: request.extensions.clone(),
            root_value: request.root_value.clone(),
            data: request.data.clone(),
            local_context: request.local_context.clone(),
            resolvers: request.resolvers.clone(),
            dispatcher: request.dispatcher.clone(),
            instrumentations: request.instrumentations.clone(),
            shared_instrumentations: request.shared_instrumentations.clone(),
            validate: request.validate,
            parse_options: request.parse_options,
            max_depth: request.max_depth,
            allowed_operations: request.allowed_operations,
            event_scope: request.event_scope.clone(),
            timeout: None,
            deadline: None,
            timer: None,
        };
        timed_req.data.insert(cancellation);
        TimeoutFuture::with_cancel_guard(
            async move { execute_document_inner(schema, document, &timed_req).await },
            budget,
            request.timer.clone(),
            cancel_guard,
        )
        .await
        .unwrap_or_else(|_| request_timeout_response())
    })
}

async fn execute_document_inner(
    schema: &Schema,
    document: &ast::Document,
    request: &ExecutionRequest,
) -> ExecutionResponse {
    let resolved = request.resolve_instrumentations();
    let all_insts = resolved.as_slice();
    let (states, masks, overrides) = if all_insts.is_empty() {
        (None, PhaseMasks::EMPTY, None)
    } else {
        let masks = PhaseMasks::from_slice(all_insts);
        if masks.active.intersects(
            InstrumentationPhases::REQUEST
                .union(InstrumentationPhases::EXECUTE)
                .union(InstrumentationPhases::FIELD),
        ) {
            match start_execute_document_instrumented(schema, document, request, all_insts, masks) {
                StartExecuteDocument::Uninstrumented(ov) => (None, PhaseMasks::EMPTY, Some(ov)),
                StartExecuteDocument::ParseValidateOnly(states, masks, ov) => {
                    (Some(states), masks, Some(ov))
                }
                StartExecuteDocument::ShortCircuit(response) => return response,
                StartExecuteDocument::Instrumented(fut) => return fut.await,
            }
        } else {
            (None, masks, None)
        }
    };
    let overrides = overrides
        .unwrap_or_else(|| crate::instrumentation::RequestRefOverrides::unchanged(request));

    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate { all_insts } else { &[] };
    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let operation_name = overrides.operation_name(request);
    let extensions = overrides.extensions(request);
    let data = overrides.data(request);
    let prepared = match prepare_operation_parts(
        schema,
        document,
        None,
        None,
        operation_name,
        overrides.variables(request),
        extensions,
        data,
        insts,
        overrides.validate,
        request.max_depth,
        request.allowed_operations,
        None,
        states_ref,
        has_validate,
        masks.validate,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    drop(states);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return ExecutionResponse::from_errors(vec![GraphQLError::new(
            SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )]);
    }
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let env = OperationEnv {
        data,
        local_context: overrides.local_context(request),
        extensions,
        operation_name,
        ..OperationEnv::uninstrumented(request)
    };
    execute_operation_body(
        schema,
        None,
        prepared.operation,
        root_type,
        &prepared.fragments,
        &prepared.variables,
        &env,
        ValueInput::Borrowed(&request.root_value),
        ExecutionId::NONE,
        false,
        false,
        false,
        0,
        0,
    )
    .await
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
async fn execute_document_instrumented<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    insts: &'a [Arc<dyn Instrumentation>],
    started: usize,
    states: RequestStates,
    masks: PhaseMasks,
    overrides: crate::instrumentation::RequestRefOverrides,
    has_active_request: bool,
) -> ExecutionResponse {
    let data = overrides.data(request);
    let extensions = overrides.extensions(request);
    let request_hooks = has_active_request.then(|| {
        RequestHooks::new(
            schema,
            data,
            extensions,
            insts,
            &states,
            masks.request,
            started,
        )
    });
    let mut response = execute_document_parts(
        schema,
        document,
        None,
        None,
        overrides.operation_name(request),
        overrides.variables(request),
        extensions,
        data,
        overrides.local_context(request),
        &request.root_value,
        request.resolvers.as_deref(),
        request.dispatcher.as_ref(),
        insts,
        overrides.validate,
        request.max_depth,
        request.allowed_operations,
        None,
        &states,
        masks,
    )
    .await;
    if let Some(cancel) = data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        drop(request_hooks);
        return request_timeout_response();
    }
    if let Some(h) = request_hooks {
        h.finish(Some(&mut response));
    }
    response
}

#[allow(clippy::too_many_arguments)]
async fn execute_document_parts(
    schema: &Schema,
    document: &ast::Document,
    document_arc: Option<&Arc<ast::Document>>,
    source: Option<&str>,
    operation_name: Option<&str>,
    variables: &OrderedMap<String, Value>,
    extensions: &OrderedMap<String, Value>,
    data: &RequestData,
    local_context: &LocalContext,
    root_value: &Value,
    resolvers: Option<&ResolverRegistry>,
    dispatcher: Option<&Arc<dyn BatchDispatcher>>,
    instrumentations: &[Arc<dyn Instrumentation>],
    validate: bool,
    max_depth: Option<usize>,
    allowed: OperationTypes,
    validated_by: Option<usize>,
    states: &RequestStates,
    masks: PhaseMasks,
) -> ExecutionResponse {
    let prepared = match prepare_operation_parts(
        schema,
        document,
        document_arc,
        source,
        operation_name,
        variables,
        extensions,
        data,
        instrumentations,
        validate,
        max_depth,
        allowed,
        validated_by,
        states,
        masks.active.contains(InstrumentationPhases::VALIDATE),
        masks.validate,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        // Spec §6.1 `ExecuteRequest`: a subscription operation is answered
        // by `Subscribe`, with a stream of responses. A single-response
        // entry point cannot return one, so it is a request error rather
        // than one execution of the selection set against the root value.
        return ExecutionResponse::from_errors(vec![GraphQLError::new(
            SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )]);
    }
    let env = OperationEnv {
        data,
        local_context,
        root_field_local: None,
        extensions,
        resolvers,
        dispatcher,
        instrumentations,
        request_states: states,
        operation_name,
    };
    execute_operation_with_phases(
        schema,
        document,
        source,
        prepared.operation,
        &prepared.fragments,
        &prepared.variables,
        &env,
        ValueInput::Borrowed(root_value),
        masks.active,
        masks.execute,
        masks.field,
        masks.field_callbacks,
    )
    .await
}

/// The request error [`execute`] and [`execute_document`] return for a
/// subscription operation.
pub const SUBSCRIPTION_NEEDS_STREAM_MESSAGE: &str = "The operation is a subscription, which returns a \
     stream of results: execute it with a subscription entry point (`subscribe`), not as a \
     single request.";

/// An operation selected from a document, with its fragments indexed and its
/// variables coerced: the steps of spec §6.1 `ExecuteRequest` before
/// `ExecuteQuery`, `ExecuteMutation` or `Subscribe`.
pub(crate) struct PreparedOperation<'d> {
    /// Index of the operation in `document.definitions`.
    pub(crate) index: usize,
    pub(crate) operation: &'d ast::OperationDefinition,
    pub(crate) fragments: HashMap<String, &'d ast::FragmentDefinition>,
    pub(crate) variables: OrderedMap<String, Value>,
    /// `Some(saw)` when validation ran and checked for `@defer`/`@stream`;
    /// `None` when `request.validate` was `false`.
    pub(crate) saw_incremental: Option<bool>,
}

/// Validate `document` (if enabled, with the validation hooks), select the
/// operation, check the schema has its root type and coerce the variables.
/// Every failure is a request error: a response without `data`.
#[allow(clippy::result_large_err, clippy::too_many_arguments)]
pub(crate) fn prepare_operation<'d>(
    schema: &Schema,
    document: &'d ast::Document,
    document_arc: Option<&Arc<ast::Document>>,
    source: Option<&str>,
    request: &ExecutionRequest,
    validated_by: Option<usize>,
    states: &RequestStates,
    masks: PhaseMasks,
) -> Result<PreparedOperation<'d>, ExecutionResponse> {
    prepare_operation_parts(
        schema,
        document,
        document_arc,
        source,
        request.operation_name.as_deref(),
        &request.variables,
        &request.extensions,
        &request.data,
        request.effective_instrumentations(),
        request.validate,
        request.max_depth,
        request.allowed_operations,
        validated_by,
        states,
        masks.active.contains(InstrumentationPhases::VALIDATE),
        masks.validate,
    )
}

#[allow(
    clippy::result_large_err,
    clippy::too_many_arguments,
    clippy::too_many_lines
)]
fn prepare_operation_parts<'d>(
    schema: &Schema,
    document: &'d ast::Document,
    document_arc: Option<&Arc<ast::Document>>,
    source: Option<&str>,
    operation_name: Option<&str>,
    raw_variables: &OrderedMap<String, Value>,
    extensions: &OrderedMap<String, Value>,
    data: &RequestData,
    instrumentations: &[Arc<dyn Instrumentation>],
    validate: bool,
    max_depth: Option<usize>,
    allowed: OperationTypes,
    validated_by: Option<usize>,
    states: &RequestStates,
    has_validate: bool,
    validate_mask: u64,
) -> Result<PreparedOperation<'d>, ExecutionResponse> {
    // 0. The request's operation types (`ExecutionRequest::allowed_operations`).
    // Every entry point passes here with the document it will run, whoever
    // supplied it (the query text, a persisted-operation or custom
    // `REQUEST` hook, a parse cache, `execute_document`'s caller). Before
    // validation, so no validation hook admits a refused document (an APQ
    // registration happens in `PersistedOperations::wrap_validate`).
    if allowed != OperationTypes::ALL
        && let Some(refusal) = refuse_operation(document, operation_name, allowed)
    {
        return Err(refusal);
    }

    // 1. Validate document (if enabled). When `validated_by` is `Some(cache_idx)`,
    // built-in validation and inner `DocumentOnly` validators are skipped, while
    // outer and `PerRequest` validators still run.
    let mut saw_incremental = None;
    if validate {
        let (val_errors, saw) = match validated_by {
            None => {
                if has_validate {
                    let res = run_validate_chain(
                        schema,
                        document,
                        document_arc,
                        source,
                        operation_name,
                        data,
                        extensions,
                        max_depth,
                        instrumentations,
                        states,
                        validate_mask,
                        None,
                    );
                    (res.errors, res.saw_incremental)
                } else {
                    let (errs, saw) = validate_with_source_flags(schema, document, source);
                    (errs, Some(saw))
                }
            }
            Some(cache_idx) => {
                let any_needed = if !has_validate {
                    false
                } else if instrumentations.len() <= 64 {
                    let other_mask = validate_mask & !(1u64 << cache_idx);
                    if other_mask == 0 {
                        false
                    } else {
                        let mut bits = other_mask;
                        let mut found = false;
                        while bits != 0 {
                            let i = bits.trailing_zeros() as usize;
                            bits &= bits - 1;
                            if needs_cached_validate(
                                i,
                                instrumentations,
                                states,
                                validate_mask,
                                cache_idx,
                            ) {
                                found = true;
                                break;
                            }
                        }
                        found
                    }
                } else {
                    (0..instrumentations.len()).any(|i| {
                        needs_cached_validate(i, instrumentations, states, validate_mask, cache_idx)
                    })
                };
                if any_needed {
                    let res = run_validate_chain(
                        schema,
                        document,
                        document_arc,
                        source,
                        operation_name,
                        data,
                        extensions,
                        max_depth,
                        instrumentations,
                        states,
                        validate_mask,
                        Some(cache_idx),
                    );
                    (res.errors, res.saw_incremental)
                } else {
                    (Vec::new(), None)
                }
            }
        };
        saw_incremental = saw;
        if !val_errors.is_empty() {
            return Err(ExecutionResponse::from_errors(val_errors));
        }
    }

    // 2. Select operation & index fragments (fast path for single-operation documents).
    let mut fragments: HashMap<String, &ast::FragmentDefinition> = HashMap::new();
    let mut single_op: Option<(usize, &ast::OperationDefinition)> = None;
    let mut multi_ops: Option<Vec<(usize, &ast::OperationDefinition)>> = None;
    for (index, def) in document.definitions.iter().enumerate() {
        match def {
            ast::Definition::Operation(op) => {
                if let Some(ops) = &mut multi_ops {
                    ops.push((index, op));
                } else if let Some(first) = single_op {
                    multi_ops = Some(vec![first, (index, op)]);
                } else {
                    single_op = Some((index, op));
                }
            }
            ast::Definition::Fragment(frag) => {
                fragments.insert(frag.name.as_str().to_owned(), frag);
            }
            _ => {}
        }
    }

    let op_res = if let Some(ops) = &multi_ops {
        select_operation(ops, operation_name)
    } else if let Some(op) = single_op {
        select_operation(&[op], operation_name)
    } else {
        select_operation(&[], operation_name)
    };
    let (index, operation) = match op_res {
        Ok(op) => op,
        Err(err) => return Err(ExecutionResponse::from_errors(vec![*err])),
    };

    // Without validation, a fragment cycle through a field has no finite
    // expansion (see `fragment_cycles`): reject it as validation would.
    if !validate
        && validated_by.is_none()
        && !fragments.is_empty()
        && let Some(err) =
            crate::fragment_cycles::cycle_through_field(document, operation, &fragments, source)
    {
        return Err(ExecutionResponse::from_errors(vec![err]));
    }

    // Default stack-safety depth guard: enforced without installing any
    // instrumentation (preserving the uninstrumented execution fast path),
    // across execute, execute_document, subscribe, and execute_incremental.
    if let Some(max_depth) = max_depth {
        let depth = crate::depth::measure_operation_depth(operation, &fragments);
        if depth > max_depth {
            return Err(ExecutionResponse::from_errors(vec![GraphQLError::new(
                format!("Query depth {depth} exceeds maximum allowed depth of {max_depth}."),
            )]));
        }
    }

    if schema.root_type(operation.operation_type).is_none() {
        return Err(ExecutionResponse::from_errors(vec![GraphQLError::new(
            format!(
                "Schema is not configured for {} operations.",
                operation.operation_type.as_str()
            ),
        )]));
    }

    // 3. Coerce operation variables.
    let variables = if operation.variable_definitions.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_variable_values(schema, operation, raw_variables, source) {
            Ok(vars) => vars,
            Err(errs) => return Err(ExecutionResponse::from_errors(errs)),
        }
    };

    Ok(PreparedOperation {
        index,
        operation,
        fragments,
        variables,
        saw_incremental,
    })
}

/// Index the fragment definitions of `document` by name.
pub(crate) fn index_fragments(
    document: &ast::Document,
) -> HashMap<String, &ast::FragmentDefinition> {
    let mut fragments = HashMap::new();
    for def in &document.definitions {
        if let ast::Definition::Fragment(frag) = def {
            fragments.insert(frag.name.as_str().to_owned(), frag);
        }
    }
    fragments
}

/// What one execution of an operation runs with besides the operation
/// itself: the request's context data, resolver overrides, batch dispatcher
/// and instrumentation.
pub(crate) struct OperationEnv<'a> {
    pub(crate) data: &'a RequestData,
    pub(crate) local_context: &'a LocalContext,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) resolvers: Option<&'a ResolverRegistry>,
    pub(crate) dispatcher: Option<&'a Arc<dyn BatchDispatcher>>,
    pub(crate) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) request_states: &'a RequestStates,
    pub(crate) operation_name: Option<&'a str>,
}

impl<'a> OperationEnv<'a> {
    pub(crate) fn uninstrumented(request: &'a ExecutionRequest) -> Self {
        Self {
            data: &request.data,
            local_context: &request.local_context,
            root_field_local: None,
            extensions: &request.extensions,
            resolvers: request.resolvers.as_deref(),
            dispatcher: request.dispatcher.as_ref(),
            instrumentations: &[],
            request_states: &EMPTY_REQUEST_STATES,
            operation_name: request.operation_name.as_deref(),
        }
    }
}

struct ExecuteBodyRefs<'a> {
    schema: &'a Schema,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    root_type: &'a ObjectType,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    execution_id: ExecutionId,
    has_field: bool,
    has_field_callbacks: bool,
    has_field_wrappers: bool,
    field_mask: u64,
    field_cb_mask: u64,
}

struct ExecuteBodyBase<'r, 'a> {
    refs: &'r ExecuteBodyRefs<'a>,
    root_value: Option<ValueInput<'a>>,
}

impl<'b, 'r: 'b, 'a: 'b> DynExecuteBase<'b> for ExecuteBodyBase<'r, 'a> {
    fn call(&mut self, _ctx: ExecuteContext<'b>) -> BoxFuture<'b, ExecutionResponse> {
        let root_value = self
            .root_value
            .take()
            .expect("NextExecute::run called once");
        let r = self.refs;
        Box::pin(execute_operation_body(
            r.schema,
            r.source,
            r.operation,
            r.root_type,
            r.fragments,
            r.variables,
            r.env,
            root_value,
            r.execution_id,
            r.has_field,
            r.has_field_callbacks,
            r.has_field_wrappers,
            r.field_mask,
            r.field_cb_mask,
        ))
    }
}

/// Execute a prepared operation's root selection set against `root_value`
/// using precomputed [`PhaseMasks`] (spec §6.2.1 `ExecuteQuery`, §6.2.2
/// `ExecuteMutation`, and `ExecuteSubscriptionEvent`).
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn execute_operation_with_phases<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    active: InstrumentationPhases,
    execute_mask: u64,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecutionResponse {
    let root_type = schema
        .root_type(operation.operation_type)
        .expect("prepare_operation checked the root type");
    let has_execute = active.contains(InstrumentationPhases::EXECUTE);
    let has_field = active.contains(InstrumentationPhases::FIELD);
    let has_field_callbacks = has_field
        && has_any_field_callbacks(env.instrumentations, env.request_states, field_cb_mask);
    let has_field_wrappers =
        has_field && has_any_field_wrapper(env.instrumentations, env.request_states, field_mask);
    if !has_execute {
        let execution_id = if has_field {
            ExecutionId::next()
        } else {
            ExecutionId::NONE
        };
        return execute_operation_body(
            schema,
            source,
            operation,
            root_type,
            fragments,
            variables,
            env,
            root_value,
            execution_id,
            has_field,
            has_field_callbacks,
            has_field_wrappers,
            field_mask,
            field_cb_mask,
        )
        .await;
    }

    let execution_id = ExecutionId::next();
    let mut guard = ExecuteHooksRange::new(
        ExecutionInfo {
            execution_id,
            schema,
            document,
            operation_name: env.operation_name,
            operation_type: operation.operation_type,
            operation,
            data: env.data,
            extensions: env.extensions,
            request_state: None,
        },
        env.instrumentations,
        env.request_states,
        0,
        execute_mask,
    );
    let root_value = {
        let refs = ExecuteBodyRefs {
            schema,
            source,
            operation,
            root_type,
            fragments,
            variables,
            env,
            execution_id,
            has_field,
            has_field_callbacks,
            has_field_wrappers,
            field_mask,
            field_cb_mask,
        };
        let mut base_holder = ExecuteBodyBase {
            refs: &refs,
            root_value: Some(root_value),
        };
        {
            let wrapped_fut = {
                let mut inner_ctx = ExecuteContext {
                    info: guard.info,
                    variables,
                };
                let mut base_ref: &mut dyn DynExecuteBase<'_> = &mut base_holder;
                let mut fut_out = None;
                let mut i = next_slot_with_phase(
                    env.instrumentations,
                    env.request_states,
                    execute_mask,
                    0,
                    InstrumentationPhases::EXECUTE,
                );
                while i < env.instrumentations.len() {
                    guard.enter(i);
                    inner_ctx.info.request_state = env.request_states.get(i);
                    let next = NextExecute::new(
                        env.instrumentations,
                        env.request_states,
                        i + 1,
                        execute_mask,
                        base_ref,
                    );
                    match env.instrumentations[i].wrap_execute(inner_ctx, next) {
                        ExecuteAction::Continue(returned_ctx, returned_next) => {
                            inner_ctx = returned_ctx;
                            base_ref = returned_next.into_base();
                        }
                        ExecuteAction::Respond(mut resp) => {
                            guard.finish(&mut resp);
                            return resp;
                        }
                        ExecuteAction::Future(fut) => {
                            fut_out = Some(fut);
                            break;
                        }
                    }
                    i = next_slot_with_phase(
                        env.instrumentations,
                        env.request_states,
                        execute_mask,
                        i + 1,
                        InstrumentationPhases::EXECUTE,
                    );
                }
                fut_out
            };
            if let Some(fut) = wrapped_fut {
                let mut resp = fut.await;
                if let Some(cancel) = env.data.get::<Cancellation>()
                    && cancel.is_cancelled()
                {
                    cancel.trigger();
                    drop(guard);
                    return request_timeout_response();
                }
                guard.finish(&mut resp);
                return resp;
            }
        }
        base_holder
            .root_value
            .take()
            .expect("base not consumed when all wrappers continued")
    };

    let mut resp = execute_operation_body(
        schema,
        source,
        operation,
        root_type,
        fragments,
        variables,
        env,
        root_value,
        execution_id,
        has_field,
        has_field_callbacks,
        has_field_wrappers,
        field_mask,
        field_cb_mask,
    )
    .await;
    if let Some(cancel) = env.data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        drop(guard);
        return request_timeout_response();
    }
    guard.finish(&mut resp);
    resp
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_operation_body<'a>(
    schema: &'a Schema,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    root_type: &'a ObjectType,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    execution_id: ExecutionId,
    has_field_hooks: bool,
    has_field_callbacks: bool,
    has_field_wrappers: bool,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecutionResponse {
    let ctx = ExecCtx {
        schema,
        source,
        operation,
        fragments,
        variables,
        data: env.data,
        root_field_local: env.root_field_local,
        extensions: env.extensions,
        request_resolvers: env.resolvers,
        instrumentations: env.instrumentations,
        request_states: env.request_states,
        field_mask,
        field_cb_mask,
        has_field_hooks,
        has_field_callbacks,
        has_field_wrappers,
        execution_id,
        errors: ErrorSink::new(source),
        response_headers: ResponseHeaderSink::new(),
        cancellation: env.data.get::<Cancellation>(),
    };

    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }

    // Execute the root selection set (serial for mutations, concurrent otherwise).
    let serial = operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let step = if has_field_hooks {
            let mut path_buf = ActivePathBuf::with_capacity(8);
            let mut path = ExecPath::Active(&mut path_buf);
            execute_selection_set_step(
                &ctx,
                root_type,
                root_value,
                &[&operation.selection_set],
                &mut path,
                env.local_context,
                serial,
            )
        } else {
            let mut path = ExecPath::Lazy(PathNode::Root);
            execute_selection_set_step(
                &ctx,
                root_type,
                root_value,
                &[&operation.selection_set],
                &mut path,
                env.local_context,
                serial,
            )
        };

        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = env.dispatcher {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };

    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }

    let data = match data_result {
        Ok(val) => Some(val),
        Err(NullBubble) => Some(Value::Null),
    };

    let errors = ctx.errors.into_errors();

    ExecutionResponse {
        data,
        errors,
        extensions: OrderedMap::new(),
        incremental: None,
        headers: ctx.response_headers.into_headers(),
    }
}

fn select_operation<'a>(
    operations: &[(usize, &'a ast::OperationDefinition)],
    operation_name: Option<&str>,
) -> Result<(usize, &'a ast::OperationDefinition), Box<GraphQLError>> {
    match operation_name {
        None => match operations.len() {
            0 => Err(Box::new(GraphQLError::new("Must provide an operation."))),
            1 => Ok(operations[0]),
            _ => Err(Box::new(GraphQLError::new(
                "Must provide operation name if query contains multiple operations.",
            ))),
        },
        Some(name) => operations
            .iter()
            .copied()
            .find(|(_, op)| op.name.as_ref().is_some_and(|n| n.as_str() == name))
            .ok_or_else(|| {
                Box::new(GraphQLError::new(format!(
                    "Unknown operation named \"{name}\"."
                )))
            }),
    }
}

/// Evaluate `@skip` and `@include` directives on a selection node (Section 6.3.2).
#[inline]
pub(crate) fn should_include_directives(
    schema: &Schema,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    directives: &[ast::Directive],
) -> bool {
    if directives.is_empty() {
        return true;
    }
    should_include_directives_slow(schema, variables, source, directives)
}

fn should_include_directives_slow(
    schema: &Schema,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    directives: &[ast::Directive],
) -> bool {
    for dir in directives {
        let name = dir.name.as_str();
        if name == "skip" {
            if let Some(b) = fast_bool_if_arg(&dir.arguments, variables) {
                if b {
                    return false;
                }
                continue;
            }
            if let Some(skip_def) = schema.directive("skip")
                && let Ok(args) = coerce_argument_values(
                    schema,
                    &skip_def.arguments,
                    &dir.arguments,
                    variables,
                    source,
                )
                && args.get("if").and_then(Value::as_bool) == Some(true)
            {
                return false;
            }
        } else if name == "include" {
            if let Some(b) = fast_bool_if_arg(&dir.arguments, variables) {
                if !b {
                    return false;
                }
                continue;
            }
            if let Some(inc_def) = schema.directive("include")
                && let Ok(args) = coerce_argument_values(
                    schema,
                    &inc_def.arguments,
                    &dir.arguments,
                    variables,
                    source,
                )
                && args.get("if").and_then(Value::as_bool) == Some(false)
            {
                return false;
            }
        }
    }
    true
}

#[inline]
fn fast_bool_if_arg(args: &[ast::Argument], variables: &OrderedMap<String, Value>) -> Option<bool> {
    if args.len() != 1 || args[0].name.as_str() != "if" {
        return None;
    }
    match &args[0].value.kind {
        ast::ValueKind::Boolean(b) => Some(*b),
        ast::ValueKind::Variable(v) => variables.get(v.as_str()).and_then(Value::as_bool),
        _ => None,
    }
}

/// Determine whether a fragment type condition applies to a concrete `object_type`.
#[inline]
pub(crate) fn does_fragment_type_apply(
    schema: &Schema,
    object_type: &ObjectType,
    fragment_type: &str,
) -> bool {
    if object_type.name == fragment_type {
        return true;
    }
    schema.is_possible_type(fragment_type, &object_type.name)
}

/// GraphQL spec Section 6.3.2 `CollectFields`: collects and groups fields across
/// one or more merged selection sets for a concrete `object_type`.
pub fn collect_fields<'a, S: std::hash::BuildHasher>(
    schema: &Schema,
    fragments: &HashMap<String, &'a ast::FragmentDefinition, S>,
    variables: &OrderedMap<String, Value>,
    object_type: &ObjectType,
    selection_sets: &[&'a ast::SelectionSet],
) -> OrderedMap<&'a str, Vec<&'a ast::Field>> {
    let est = selection_sets.first().map_or(0, |ss| ss.selections.len());
    let mut grouped: OrderedMap<&'a str, Vec<&'a ast::Field>> = OrderedMap::with_capacity(est);
    let mut visited_frags: HashSet<&'a str> = HashSet::new();
    for ss in selection_sets {
        collect_fields_inner(
            schema,
            fragments,
            variables,
            None,
            object_type,
            ss,
            &mut visited_frags,
            &mut grouped,
        );
    }
    grouped
}

#[allow(clippy::too_many_arguments)]
fn collect_fields_inner<'a, S: std::hash::BuildHasher>(
    schema: &Schema,
    fragments: &HashMap<String, &'a ast::FragmentDefinition, S>,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    object_type: &ObjectType,
    selection_set: &'a ast::SelectionSet,
    visited_frags: &mut HashSet<&'a str>,
    grouped: &mut OrderedMap<&'a str, Vec<&'a ast::Field>>,
) {
    let mut stack = crate::depth::SliceStack::new();
    let mut cur: &'a [ast::Selection] = &selection_set.selections;
    loop {
        let mut i = 0;
        while i < cur.len() {
            let sel = &cur[i];
            i += 1;
            match sel {
                ast::Selection::Field(field) => {
                    if !should_include_directives(schema, variables, source, &field.directives) {
                        continue;
                    }
                    let response_name = field
                        .alias
                        .as_ref()
                        .map_or_else(|| field.name.as_str(), ast::Name::as_str);
                    if let Some(list) = grouped.get_mut(response_name) {
                        list.push(field);
                    } else {
                        grouped.push_unique(response_name, vec![field]);
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    if !should_include_directives(schema, variables, source, &inline.directives) {
                        continue;
                    }
                    if let Some(tc) = &inline.type_condition
                        && !does_fragment_type_apply(schema, object_type, tc.as_str())
                    {
                        continue;
                    }
                    if i < cur.len() {
                        stack.push(&cur[i..]);
                    }
                    cur = &inline.selection_set.selections;
                    i = 0;
                }
                ast::Selection::FragmentSpread(spread) => {
                    if !should_include_directives(schema, variables, source, &spread.directives) {
                        continue;
                    }
                    let fname = spread.name.as_str();
                    if !visited_frags.insert(fname) {
                        continue;
                    }
                    if let Some(&frag) = fragments.get(fname)
                        && does_fragment_type_apply(
                            schema,
                            object_type,
                            frag.type_condition.as_str(),
                        )
                    {
                        if i < cur.len() {
                            stack.push(&cur[i..]);
                        }
                        cur = &frag.selection_set.selections;
                        i = 0;
                    }
                }
            }
        }
        match stack.pop() {
            Some(next) => cur = next,
            None => break,
        }
    }
}

// ---------------------------------------------------------------------------
// Compiled field collection (zero per-field Vec, pre-resolved schema/resolvers)
// ---------------------------------------------------------------------------

#[inline]
fn build_collected_field<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    type_resolvers: TypeResolvers<'a>,
    is_intro_obj: bool,
    is_query_root: bool,
    response_name: &'a str,
    field: &'a ast::Field,
) -> CollectedField<'a> {
    let field_name = field.name.as_str();
    let field_def = ctx.schema.get_object_field_def(object_type, field_name);
    let is_introspection = is_intro_obj
        || field_name == "__typename"
        || (is_query_root && (field_name == "__schema" || field_name == "__type"));
    let resolver = if is_introspection {
        None
    } else {
        type_resolvers.get(field_name)
    };
    let named_return_type = field_def.and_then(|fd| match fd.ty.nullable_type() {
        TypeRef::Named(tname) => ctx.schema.type_def(tname),
        _ => None,
    });
    let leaf_kind = LeafKind::from_type_def(named_return_type);
    let non_null = field_def.is_some_and(|fd| fd.ty.is_non_null());
    let is_aliased = response_name != field_name;
    CollectedField {
        response_name,
        field_name,
        nodes: FieldNodes::One(field),
        field_def,
        resolver,
        named_return_type,
        leaf_kind,
        non_null,
        is_aliased,
        is_introspection,
        child_selection: None,
    }
}

/// Classify whether an owned `Value::Object` parent can be consumed directly
/// (`AllDefault`) or after starting detached custom resolvers
/// (`HybridCustomAndDefault`).
fn classify_owned_parent_mode(collected: &[CollectedField<'_>], has_inst: bool) -> OwnedParentMode {
    let mut has_custom = false;
    let mut has_typename = false;
    for (i, cf) in collected.iter().enumerate() {
        if cf.is_introspection {
            if has_inst || cf.field_name != "__typename" || cf.field_def.is_none() || has_typename {
                return OwnedParentMode::BorrowedOnly;
            }
            has_typename = true;
            continue;
        }
        if cf.field_def.is_none() {
            return OwnedParentMode::BorrowedOnly;
        }
        if cf.resolver.is_some() {
            has_custom = true;
            continue;
        }
        if cf.field_def.is_some_and(|fd| !fd.arguments.is_empty()) {
            return OwnedParentMode::BorrowedOnly;
        }
        for prev in &collected[..i] {
            if prev.resolver.is_none() && prev.field_name == cf.field_name {
                return OwnedParentMode::BorrowedOnly;
            }
        }
    }
    if has_custom {
        OwnedParentMode::HybridCustomAndDefault
    } else if has_typename {
        OwnedParentMode::AllDefaultWithTypename
    } else {
        OwnedParentMode::AllDefault
    }
}

/// Return `true` if every collected field is a leaf scalar/enum.
#[inline]
fn is_all_leaves(collected: &[CollectedField<'_>]) -> bool {
    collected
        .iter()
        .all(|cf| !matches!(cf.leaf_kind, LeafKind::NotLeaf))
}

/// Return `true` if any collected field (or precompiled nested object/list
/// child) has a custom resolver, indicating list execution benefits from a
/// shared string-pooled [`ActivePathBuf`].
fn has_any_custom_resolver(collected: &[CollectedField<'_>]) -> bool {
    collected.iter().any(|cf| {
        cf.resolver.is_some()
            || cf
                .child_selection
                .as_deref()
                .is_some_and(|child| child.has_custom)
    })
}

/// Unwrap any `NonNull` / `List` wrappers around `ty` and return the inner
/// concrete [`ObjectType`] if the innermost named type is an Object.
#[inline]
fn unwrap_object_return_type<'a>(
    schema: &'a Schema,
    mut ty: &'a TypeRef,
) -> Option<&'a ObjectType> {
    loop {
        match ty.nullable_type() {
            TypeRef::Named(name) => return schema.type_def(name).and_then(TypeDef::as_object),
            TypeRef::List(inner) => ty = inner,
            TypeRef::NonNull(_) => unreachable!(),
        }
    }
}

/// Pre-compile nested concrete-object selection sets (both direct object
/// fields and list-of-object fields) inside a list element's collected fields
/// (bounded by `max_depth` to guarantee termination even on unvalidated cyclic
/// fragments).
fn precompile_object_children<'a>(
    ctx: &ExecCtx<'a>,
    collected: &mut [CollectedField<'a>],
    max_depth: usize,
) {
    if max_depth == 0 {
        return;
    }
    let has_inst = ctx.has_field_hooks;
    for cf in collected.iter_mut() {
        if cf.is_introspection {
            continue;
        }
        let child_obj = match cf.named_return_type {
            Some(TypeDef::Object(obj)) => Some(obj),
            Some(_) => None,
            None => cf
                .field_def
                .and_then(|fd| unwrap_object_return_type(ctx.schema, &fd.ty)),
        };
        if let Some(child_obj) = child_obj {
            let mut children = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                collect_compiled_fields(ctx, child_obj, sub_sets)
            });
            precompile_object_children(ctx, &mut children, max_depth - 1);
            let mode = classify_owned_parent_mode(&children, has_inst);
            let all_leaves = is_all_leaves(&children);
            let has_custom = has_any_custom_resolver(&children);
            cf.child_selection = Some(Arc::new(CompiledSelection {
                fields: children.into_boxed_slice(),
                mode,
                all_leaves,
                has_custom,
            }));
        }
    }
}

/// Zero-allocation visited fragment tracker for the common 0–1 fragment spread case.
enum VisitedFrags<'a> {
    Empty,
    One(&'a str),
    Many(HashSet<&'a str>),
}

impl<'a> VisitedFrags<'a> {
    #[inline]
    fn insert(&mut self, name: &'a str) -> bool {
        match self {
            Self::Empty => {
                *self = Self::One(name);
                true
            }
            Self::One(first) => {
                if *first == name {
                    false
                } else {
                    let mut set = HashSet::with_capacity(4);
                    set.insert(*first);
                    set.insert(name);
                    *self = Self::Many(set);
                    true
                }
            }
            Self::Many(set) => set.insert(name),
        }
    }
}

fn collect_compiled_fields<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    selection_sets: &[&'a ast::SelectionSet],
) -> Vec<CollectedField<'a>> {
    let est = selection_sets.first().map_or(0, |ss| {
        let mut count = 0usize;
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(_) => count += 1,
                ast::Selection::InlineFragment(inf) => {
                    count += inf.selection_set.selections.len();
                }
                ast::Selection::FragmentSpread(fs) => {
                    count += ctx
                        .fragments
                        .get(fs.name.as_str())
                        .map_or(1, |f| f.selection_set.selections.len());
                }
            }
        }
        count
    });
    let mut out: Vec<CollectedField<'a>> = Vec::with_capacity(est);
    let mut index: Option<HashMap<&'a str, usize>> = None;
    let mut visited_frags = VisitedFrags::Empty;

    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();

    for ss in selection_sets {
        collect_compiled_fields_inner(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            ss,
            &mut visited_frags,
            &mut out,
            &mut index,
        );
    }
    out
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn collect_compiled_fields_inner<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    type_resolvers: TypeResolvers<'a>,
    is_intro_obj: bool,
    is_query_root: bool,
    selection_set: &'a ast::SelectionSet,
    visited_frags: &mut VisitedFrags<'a>,
    out: &mut Vec<CollectedField<'a>>,
    index: &mut Option<HashMap<&'a str, usize>>,
) {
    const LINEAR_LIMIT: usize = 12;

    let mut stack = crate::depth::SliceStack::new();
    let mut cur: &'a [ast::Selection] = &selection_set.selections;
    loop {
        let mut i = 0;
        while i < cur.len() {
            let sel = &cur[i];
            i += 1;
            match sel {
                ast::Selection::Field(field) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &field.directives,
                    ) {
                        continue;
                    }
                    let response_name = field
                        .alias
                        .as_ref()
                        .map_or_else(|| field.name.as_str(), ast::Name::as_str);

                    let existing_idx = if let Some(map) = index.as_ref() {
                        map.get(response_name).copied()
                    } else {
                        out.iter().position(|c| c.response_name == response_name)
                    };

                    if let Some(idx) = existing_idx {
                        out[idx].nodes.push(field);
                    } else {
                        let pos = out.len();
                        out.push(build_collected_field(
                            ctx,
                            object_type,
                            type_resolvers,
                            is_intro_obj,
                            is_query_root,
                            response_name,
                            field,
                        ));
                        if let Some(map) = index.as_mut() {
                            map.insert(response_name, pos);
                        } else if out.len() > LINEAR_LIMIT {
                            let mut map = HashMap::with_capacity(out.len() * 2);
                            for (i, c) in out.iter().enumerate() {
                                map.insert(c.response_name, i);
                            }
                            *index = Some(map);
                        }
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &inline.directives,
                    ) {
                        continue;
                    }
                    if let Some(tc) = &inline.type_condition
                        && !does_fragment_type_apply(ctx.schema, object_type, tc.as_str())
                    {
                        continue;
                    }
                    if i < cur.len() {
                        stack.push(&cur[i..]);
                    }
                    cur = &inline.selection_set.selections;
                    i = 0;
                }
                ast::Selection::FragmentSpread(spread) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &spread.directives,
                    ) {
                        continue;
                    }
                    let fname = spread.name.as_str();
                    if !visited_frags.insert(fname) {
                        continue;
                    }
                    if let Some(&frag) = ctx.fragments.get(fname)
                        && does_fragment_type_apply(
                            ctx.schema,
                            object_type,
                            frag.type_condition.as_str(),
                        )
                    {
                        if i < cur.len() {
                            stack.push(&cur[i..]);
                        }
                        cur = &frag.selection_set.selections;
                        i = 0;
                    }
                }
            }
        }
        match stack.pop() {
            Some(next) => cur = next,
            None => break,
        }
    }
}

/// Extract sub-selection sets from a [`FieldNodes`] slice, avoiding `Vec`
/// allocation in the common single-field case.
#[inline]
fn with_sub_selection_sets<'a, R>(
    field_nodes: &[&'a ast::Field],
    f: impl FnOnce(&[&'a ast::SelectionSet]) -> R,
) -> R {
    if field_nodes.len() == 1 {
        if let Some(sub) = field_nodes[0].selection_set.as_ref() {
            f(std::slice::from_ref(&sub))
        } else {
            f(&[])
        }
    } else {
        let sub_sets: Vec<&'a ast::SelectionSet> = field_nodes
            .iter()
            .filter_map(|node| node.selection_set.as_ref())
            .collect();
        f(&sub_sets)
    }
}

// ---------------------------------------------------------------------------
// Selection set & field execution (sync fast-path + async fallback)
// ---------------------------------------------------------------------------

/// Compact 32-byte return value for [`execute_field_step`]: avoids returning
/// the larger [`PendingDetachedField`] by value on every synchronous field call.
enum FieldStep<'a> {
    Ready(FieldOutcome),
    /// A detached async resolver suspended; its payload was written into the
    /// caller-provided `detached_out` slot.
    PendingDetached,
    /// Already-boxed pending field (nested async selection/list or borrowing
    /// `resolve()` fallback).
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

/// Unboxed continuation state for a detached async resolver future.
struct PendingDetachedField<'a> {
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    response_name: &'a str,
    field_nodes: FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    path: SavedPath<'a>,
    local_context: LocalContext,
    inst_states: InstStates,
}

impl<'a> PendingDetachedField<'a> {
    fn into_boxed(self, ctx: &'a ExecCtx<'a>) -> BoxFuture<'a, FieldOutcome> {
        Box::pin(async move {
            let resolved = self.fut.await;
            finish_resolved_saved_async(
                ctx,
                self.parent_type,
                self.field_def,
                self.response_name,
                &self.field_def.name,
                self.field_nodes,
                self.named_return_type,
                self.child_selection.as_deref(),
                self.path,
                &self.local_context,
                self.inst_states,
                resolved,
            )
            .await
        })
    }
}

/// Compact pending-field tracker for `AllDefault` selection sets (never has
/// detached custom resolvers, so stays 48 bytes on the stack).
enum PendingFutures<'a> {
    None,
    One {
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingFutures<'a> {
    #[inline]
    fn push(&mut self, slot_idx: usize, fut: BoxFuture<'a, FieldOutcome>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One { slot_idx, fut },
            Self::One {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, fut],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }
}

/// Compact 48-byte pending-field tracker for selection sets that may include
/// detached custom resolvers (payload lives in a single sibling `Option`).
enum PendingObjectFields<'a> {
    None,
    OneDetached(usize),
    OneFuture {
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingObjectFields<'a> {
    #[inline]
    fn push_detached(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot_idx: usize,
        pd: PendingDetachedField<'a>,
        detached_holder: &mut Option<PendingDetachedField<'a>>,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => {
                *detached_holder = Some(pd);
                *self = Self::OneDetached(slot_idx);
            }
            Self::OneDetached(first_slot) => {
                let first_pd = detached_holder
                    .take()
                    .expect("OneDetached always populates detached_holder");
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_pd.into_boxed(ctx), pd.into_boxed(ctx)],
                };
            }
            Self::OneFuture {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, pd.into_boxed(ctx)],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(pd.into_boxed(ctx));
                *self = Self::Many { slots, futs };
            }
        }
    }

    #[inline]
    fn push_future(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
        detached_holder: &mut Option<PendingDetachedField<'a>>,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::OneFuture { slot_idx, fut },
            Self::OneDetached(first_slot) => {
                let first_pd = detached_holder
                    .take()
                    .expect("OneDetached always populates detached_holder");
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_pd.into_boxed(ctx), fut],
                };
            }
            Self::OneFuture {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, fut],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }
}

/// Inline storage for custom resolver results pre-started while an owned
/// `Value::Object` parent map is still intact.
enum HybridSlot<'a> {
    Ready(FieldOutcome),
    PendingDetached,
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

enum HybridResults<'a> {
    None,
    One(usize, Option<HybridSlot<'a>>),
    Many(Vec<(usize, Option<HybridSlot<'a>>)>),
}

impl<'a> HybridResults<'a> {
    #[inline]
    fn push(&mut self, idx: usize, slot: HybridSlot<'a>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One(idx, Some(slot)),
            Self::One(first_idx, first_slot) => {
                *self = Self::Many(vec![(first_idx, first_slot), (idx, Some(slot))]);
            }
            Self::Many(mut v) => {
                v.push((idx, Some(slot)));
                *self = Self::Many(v);
            }
        }
    }

    #[inline]
    fn take(&mut self, target_idx: usize) -> HybridSlot<'a> {
        match self {
            Self::One(idx, slot) if *idx == target_idx => {
                slot.take().expect("hybrid slot already consumed")
            }
            Self::Many(v) => v
                .iter_mut()
                .find(|(idx, _)| *idx == target_idx)
                .and_then(|(_, slot)| slot.take())
                .expect("hybrid slot missing"),
            _ => unreachable!("hybrid slot index mismatch"),
        }
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn execute_direct_fields_1<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    rname: &'a str,
    field: &'a ast::Field,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cf = build_collected_field(
        ctx,
        object_type,
        type_resolvers,
        is_intro_obj,
        is_query_root,
        rname,
        field,
    );
    let mode = classify_owned_parent_mode(std::slice::from_ref(&cf), ctx.has_field_hooks);
    let all_leaves = !matches!(cf.leaf_kind, LeafKind::NotLeaf);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        std::slice::from_ref(&cf),
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn execute_direct_fields_2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    r0: &'a str,
    f0: &'a ast::Field,
    r1: &'a str,
    f1: &'a ast::Field,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cfs = [
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            r0,
            f0,
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            r1,
            f1,
        ),
    ];
    let mode = classify_owned_parent_mode(&cfs, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&cfs);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &cfs,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn execute_direct_fields_3<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    names: [&'a str; 3],
    fields: [&'a ast::Field; 3],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cfs = [
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[0],
            fields[0],
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[1],
            fields[1],
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[2],
            fields[2],
        ),
    ];
    let mode = classify_owned_parent_mode(&cfs, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&cfs);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &cfs,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[allow(clippy::too_many_lines)]
fn execute_selection_set_step<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    selection_sets: &[&'a ast::SelectionSet],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    // Fast path for a single selection set: unwrap a single unconditional
    // fragment spread (e.g. `{ ...F1 }`) and handle 1–3 direct distinct fields
    // with no directives entirely on the stack (zero `Vec<CollectedField>` alloc).
    // Each arity lives in its own `#[inline(never)]` helper so debug builds do
    // not reserve stack slots for all arities in every recursive frame.
    if selection_sets.len() == 1 {
        let mut ss = selection_sets[0];
        if ss.selections.len() == 1
            && let ast::Selection::FragmentSpread(spread) = &ss.selections[0]
            && spread.directives.is_empty()
            && let Some(&frag) = ctx.fragments.get(spread.name.as_str())
            && does_fragment_type_apply(ctx.schema, object_type, frag.type_condition.as_str())
        {
            ss = &frag.selection_set;
        }

        match ss.selections.as_slice() {
            [ast::Selection::Field(f0)] if f0.directives.is_empty() => {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                return execute_direct_fields_1(
                    ctx,
                    object_type,
                    parent_value,
                    r0,
                    f0,
                    path,
                    local,
                    serial,
                );
            }
            [ast::Selection::Field(f0), ast::Selection::Field(f1)]
                if f0.directives.is_empty() && f1.directives.is_empty() =>
            {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                let r1 = f1
                    .alias
                    .as_ref()
                    .map_or_else(|| f1.name.as_str(), ast::Name::as_str);
                if r0 != r1 {
                    return execute_direct_fields_2(
                        ctx,
                        object_type,
                        parent_value,
                        r0,
                        f0,
                        r1,
                        f1,
                        path,
                        local,
                        serial,
                    );
                }
            }
            [
                ast::Selection::Field(f0),
                ast::Selection::Field(f1),
                ast::Selection::Field(f2),
            ] if f0.directives.is_empty()
                && f1.directives.is_empty()
                && f2.directives.is_empty() =>
            {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                let r1 = f1
                    .alias
                    .as_ref()
                    .map_or_else(|| f1.name.as_str(), ast::Name::as_str);
                let r2 = f2
                    .alias
                    .as_ref()
                    .map_or_else(|| f2.name.as_str(), ast::Name::as_str);
                if r0 != r1 && r0 != r2 && r1 != r2 {
                    return execute_direct_fields_3(
                        ctx,
                        object_type,
                        parent_value,
                        [r0, r1, r2],
                        [f0, f1, f2],
                        path,
                        local,
                        serial,
                    );
                }
            }
            _ => {}
        }
    }

    let collected = collect_compiled_fields(ctx, object_type, selection_sets);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&collected);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &collected,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn execute_compiled_fields_step<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if !serial {
        if any_collected_field_wrapped(ctx, object_type, collected, path.field_depth() + 1) {
            if collected.len() > 1 {
                return execute_compiled_fields_wrapped(
                    ctx,
                    object_type,
                    parent_value,
                    collected,
                    path,
                    local,
                );
            }
        } else if let ValueInput::Owned(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                ctx,
                object_type,
                parent_arc,
                collected,
                mode,
                all_leaves,
                path,
                local,
            );
        } else if let ValueInput::Borrowed(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                ctx,
                object_type,
                Arc::clone(parent_arc),
                collected,
                mode,
                all_leaves,
                path,
                local,
            );
        } else if let ValueInput::Owned(Value::Object(parent_map)) = parent_value {
            match mode {
                OwnedParentMode::AllDefault => {
                    if all_leaves && !ctx.has_field_callbacks {
                        return StepResult::Ready(execute_all_leaf_fields_owned(
                            ctx,
                            object_type,
                            parent_map,
                            collected,
                            hints,
                            path,
                        ));
                    }
                    return execute_compiled_fields_owned::<false>(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::AllDefaultWithTypename => {
                    return execute_compiled_fields_owned::<true>(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
                    return execute_compiled_fields_hybrid_owned(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
                    return execute_compiled_fields_borrowed(
                        ctx,
                        object_type,
                        &Value::Object(parent_map),
                        collected,
                        path,
                        local,
                        false,
                    );
                }
            }
        } else if let ValueInput::Borrowed(parent_val @ Value::Object(parent_map)) = parent_value {
            return execute_compiled_fields_borrowed_object_dispatch(
                ctx,
                object_type,
                parent_val,
                parent_map,
                collected,
                mode,
                all_leaves,
                hints,
                path,
                local,
            );
        }
    }

    execute_compiled_fields_borrowed(
        ctx,
        object_type,
        parent_value.as_ref(),
        collected,
        path,
        local,
        serial,
    )
}

#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if serial || collected.len() <= 1 {
        let mut result_map = OrderedMap::with_capacity(collected.len());
        let mut detached_slot: Option<PendingDetachedField<'a>> = None;
        for (idx, cf) in collected.iter().enumerate() {
            if ctx.is_cancelled() {
                return StepResult::Ready(Err(NullBubble));
            }
            let step = path.with_field(cf.response_name, |field_path| {
                execute_field_step(
                    ctx,
                    object_type,
                    parent_value,
                    cf,
                    field_path,
                    local,
                    &mut detached_slot,
                )
            });
            match step {
                FieldStep::Ready(FieldOutcome::Value(val)) => {
                    result_map.push_unique(cf.response_name.to_owned(), val);
                }
                FieldStep::Ready(FieldOutcome::Omit) => {}
                FieldStep::Ready(FieldOutcome::NullBubble) => {
                    return StepResult::Ready(Err(NullBubble));
                }
                FieldStep::PendingDetached => {
                    let pd = detached_slot
                        .take()
                        .expect("PendingDetached always populates detached_slot");
                    let response_name = cf.response_name;
                    let has_remaining = idx + 1 < collected.len();
                    if !has_remaining {
                        return StepResult::Pending(Box::pin(async move {
                            let resolved = pd.fut.await;
                            match finish_resolved_saved_async(
                                ctx,
                                pd.parent_type,
                                pd.field_def,
                                pd.response_name,
                                &pd.field_def.name,
                                pd.field_nodes,
                                pd.named_return_type,
                                pd.child_selection.as_deref(),
                                pd.path,
                                &pd.local_context,
                                pd.inst_states,
                                resolved,
                            )
                            .await
                            {
                                FieldOutcome::Value(val) => {
                                    result_map.push_unique(response_name.to_owned(), val);
                                    Ok(Value::Object(result_map))
                                }
                                FieldOutcome::Omit => Ok(Value::Object(result_map)),
                                FieldOutcome::NullBubble => Err(NullBubble),
                            }
                        }));
                    }
                    let fut = pd.into_boxed(ctx);
                    return continue_serial_pending(
                        ctx,
                        object_type,
                        parent_value,
                        collected,
                        idx,
                        response_name,
                        result_map,
                        path,
                        local,
                        fut,
                    );
                }
                FieldStep::PendingFuture(fut) => {
                    let response_name = cf.response_name;
                    let has_remaining = idx + 1 < collected.len();
                    if !has_remaining {
                        return StepResult::Pending(Box::pin(async move {
                            match fut.await {
                                FieldOutcome::Value(val) => {
                                    result_map.push_unique(response_name.to_owned(), val);
                                    Ok(Value::Object(result_map))
                                }
                                FieldOutcome::Omit => Ok(Value::Object(result_map)),
                                FieldOutcome::NullBubble => Err(NullBubble),
                            }
                        }));
                    }
                    return continue_serial_pending(
                        ctx,
                        object_type,
                        parent_value,
                        collected,
                        idx,
                        response_name,
                        result_map,
                        path,
                        local,
                        fut,
                    );
                }
            }
        }
        return StepResult::Ready(Ok(Value::Object(result_map)));
    }

    // Parallel execution (queries & nested object selection sets):
    // execute all synchronous fields inline without boxing, and only box/join
    // fields that genuinely suspend.
    let mut result_map = OrderedMap::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut detached_holder: Option<PendingDetachedField<'a>> = None;

    for cf in collected {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let mut step_detached: Option<PendingDetachedField<'a>> = None;
        let step = path.with_field(cf.response_name, |field_path| {
            let slot = if detached_holder.is_none() {
                &mut detached_holder
            } else {
                &mut step_detached
            };
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local, slot)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                result_map.push_unique(cf.response_name.to_owned(), val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            FieldStep::PendingDetached => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                if let Some(pd) = step_detached.take() {
                    pending.push_detached(ctx, slot_idx, pd, &mut detached_holder);
                } else if matches!(pending, PendingObjectFields::None) {
                    pending = PendingObjectFields::OneDetached(slot_idx);
                } else {
                    let pd = detached_holder
                        .take()
                        .expect("PendingDetached populated detached_holder");
                    pending.push_detached(ctx, slot_idx, pd, &mut detached_holder);
                }
            }
            FieldStep::PendingFuture(fut) => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.push_future(ctx, slot_idx, fut, &mut detached_holder);
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        });
    }
    finalize_pending_object_results(ctx, result_map, bubbled, pending, detached_holder)
}

#[inline(never)]
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_borrowed_parallel_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let mut result_map = OrderedMap::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut detached_holder: Option<PendingDetachedField<'a>> = None;

    for cf in collected {
        if ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        let mut step_detached: Option<PendingDetachedField<'a>> = None;
        let step = path.with_field(cf.response_name, |field_path| {
            let slot = if detached_holder.is_none() {
                &mut detached_holder
            } else {
                &mut step_detached
            };
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local, slot)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                result_map.push_unique(cf.response_name.to_owned(), val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            FieldStep::PendingDetached => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                if let Some(pd) = step_detached.take() {
                    pending.push_detached(ctx, slot_idx, pd, &mut detached_holder);
                } else if matches!(pending, PendingObjectFields::None) {
                    pending = PendingObjectFields::OneDetached(slot_idx);
                } else {
                    let pd = detached_holder
                        .take()
                        .expect("PendingDetached populated detached_holder");
                    pending.push_detached(ctx, slot_idx, pd, &mut detached_holder);
                }
            }
            FieldStep::PendingFuture(fut) => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.push_future(ctx, slot_idx, fut, &mut detached_holder);
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        });
    }
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = detached_holder.expect("OneDetached always populates detached_holder");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, detached_holder) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[allow(clippy::too_many_arguments)]
fn continue_serial_pending<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    idx: usize,
    response_name: &'a str,
    mut result_map: OrderedMap<String, Value>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    fut: BoxFuture<'a, FieldOutcome>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let remaining: Vec<OwnedCollectedField<'a>> = collected[(idx + 1)..]
        .iter()
        .map(OwnedCollectedField::from_ref)
        .collect();
    let owned_parent = parent_value.clone();
    let owned_local = local.clone();
    let saved_path = path.to_saved();
    StepResult::Pending(Box::pin(async move {
        match fut.await {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => return Err(NullBubble),
        }
        for rem in remaining {
            if ctx.is_cancelled() {
                return Err(NullBubble);
            }
            let rem_cf = rem.as_collected();
            let mut detached_slot: Option<PendingDetachedField<'a>> = None;
            let next_step = {
                let mut p = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                p.with_field(rem_cf.response_name, |fp| {
                    execute_field_step(
                        ctx,
                        object_type,
                        &owned_parent,
                        &rem_cf,
                        fp,
                        &owned_local,
                        &mut detached_slot,
                    )
                })
            };
            let outcome = match next_step {
                FieldStep::Ready(o) => o,
                FieldStep::PendingDetached => {
                    let pd = detached_slot
                        .take()
                        .expect("PendingDetached always populates detached_slot");
                    let resolved = pd.fut.await;
                    finish_resolved_saved_async(
                        ctx,
                        pd.parent_type,
                        pd.field_def,
                        pd.response_name,
                        &pd.field_def.name,
                        pd.field_nodes,
                        pd.named_return_type,
                        pd.child_selection.as_deref(),
                        pd.path,
                        &pd.local_context,
                        pd.inst_states,
                        resolved,
                    )
                    .await
                }
                FieldStep::PendingFuture(f) => f.await,
            };
            match outcome {
                FieldOutcome::Value(val) => {
                    result_map.push_unique(rem_cf.response_name.to_owned(), val);
                }
                FieldOutcome::Omit => {}
                FieldOutcome::NullBubble => return Err(NullBubble),
            }
        }
        Ok(Value::Object(result_map))
    }))
}

struct OwnedCollectedField<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    resolver: Option<&'a Arc<dyn FieldResolver>>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    non_null: bool,
    is_aliased: bool,
    is_introspection: bool,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
}

impl<'a> OwnedCollectedField<'a> {
    fn from_ref(cf: &CollectedField<'a>) -> Self {
        Self {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            resolver: cf.resolver,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            non_null: cf.non_null,
            is_aliased: cf.is_aliased,
            is_introspection: cf.is_introspection,
            child_selection: cf.child_selection.clone(),
        }
    }

    fn as_collected(&self) -> CollectedField<'a> {
        CollectedField {
            response_name: self.response_name,
            field_name: self.field_name,
            nodes: self.nodes.clone_ref(),
            field_def: self.field_def,
            resolver: self.resolver,
            named_return_type: self.named_return_type,
            leaf_kind: self.leaf_kind,
            non_null: self.non_null,
            is_aliased: self.is_aliased,
            is_introspection: self.is_introspection,
            child_selection: self.child_selection.clone(),
        }
    }
}

#[inline]
fn is_valid_enum_fast(enum_ty: &EnumType, s: &str) -> bool {
    let slice = enum_ty.values.as_slice();
    if slice.len() <= 12 {
        for (k, _) in slice {
            if fast_str_eq(k, s) {
                return true;
            }
        }
        false
    } else {
        enum_ty.values.contains_key(s)
    }
}

/// Fast read-only check whether `val` is already a valid serialized leaf value
/// for `kind` with no coercion, allocation, or error needed.
#[allow(clippy::inline_always)]
#[inline(always)]
fn is_valid_leaf_fast(kind: LeafKind<'_>, val: &Value) -> bool {
    match kind {
        LeafKind::String | LeafKind::Id => matches!(val, Value::String(_)),
        LeafKind::Int => matches!(val, Value::Int(i) if i32::try_from(*i).is_ok()),
        LeafKind::Float => matches!(val, Value::Float(f) if f.is_finite()),
        LeafKind::Boolean => matches!(val, Value::Boolean(_)),
        LeafKind::Enum(enum_ty) => matches!(val, Value::Enum(s) if is_valid_enum_fast(enum_ty, s)),
        LeafKind::CustomScalar(scalar) => scalar.coercer.is_none() && !val.is_null(),
        LeafKind::NotLeaf => false,
    }
}

#[cold]
#[inline(never)]
fn push_non_null_error_for_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
) {
    let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
    push_non_null_error(
        ctx,
        &object_type.name,
        cf.field_name,
        cf.nodes.first().span,
        err_path,
    );
}

/// Cold path for leaf serialization when `val` is null, needs coercion (e.g.
/// `Int` -> `ID`, `String` -> `Enum`), uses a custom scalar coercer, or fails
/// validation. Mutates `val` in place and returns `true` on `NullBubble`.
#[cold]
#[inline(never)]
fn finish_leaf_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    val: &mut Value,
) -> bool {
    if val.is_null() {
        if cf.non_null {
            push_non_null_error_for_field(ctx, object_type, cf, path);
            return true;
        }
        return false;
    }
    let type_def = cf
        .named_return_type
        .expect("leaf field always has named_return_type");
    let owned = std::mem::replace(val, Value::Null);
    match serialize_leaf_value_owned(type_def, owned) {
        Ok(v) => {
            *val = v;
            false
        }
        Err(err) => {
            let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
            let gql_err = err.into_graphql_error(ctx.location(cf.nodes.first().span), err_path);
            ctx.push_error(gql_err);
            cf.non_null
        }
    }
}

/// Find `field_name` in `raw[idx..]` using `hints[idx]` first, updating the
/// hint on a miss.
#[allow(clippy::inline_always)]
#[inline(always)]
fn find_entry_with_hint(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h >= idx && h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
fn find_entry_miss(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw
        .get(idx..)?
        .iter()
        .position(|(k, _)| fast_str_eq(k, field_name))
        .map(|rel| idx + rel)?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Overwrite `raw[idx]`'s key with `name`, reusing an existing string buffer
/// (picking a sufficiently large spare buffer in `raw[idx..]` when available)
/// so renaming a discarded field into a custom resolver's key allocates zero
/// memory.
#[inline]
fn reuse_spare_key_in_place(raw: &mut [(String, Value)], idx: usize, name: &str) {
    if raw[idx].0 == name {
        return;
    }
    if raw[idx].0.capacity() < name.len()
        && let Some(rel) = raw[(idx + 1)..]
            .iter()
            .position(|(k, _)| k.capacity() >= name.len())
    {
        raw.swap(idx, idx + 1 + rel);
    }
    raw[idx].0.clear();
    raw[idx].0.push_str(name);
}

/// Zero-allocation, zero-clone tight fast path for owned objects whose
/// collected fields are all unique, argument-free, default-resolved leaves
/// with no instrumentation active.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints` so subsets and reordered field selections never allocate a
/// second `Vec` or linearly scan keys after the first element.
/// In-place core of [`execute_all_leaf_fields_owned`]: compacts `raw` and
/// validates every leaf field without moving the owning `Value::Object`.
/// Returns `true` if a non-null error bubbled up.
#[inline]
fn execute_all_leaf_entries_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    raw: &mut Vec<(String, Value)>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let n = collected.len();
    let mut bubbled = false;

    for (idx, cf) in collected.iter().enumerate() {
        if let Some(pos) = find_entry_with_hint(raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
        } else {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, Value::Null));
            let last = raw.len() - 1;
            if idx != last {
                raw.swap(idx, last);
            }
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
        }
    }

    if !bubbled {
        raw.truncate(n);
    }
    bubbled
}

/// Read-only hint lookup across the full slice `raw` (entries are never swapped).
#[allow(clippy::inline_always)]
#[inline(always)]
fn find_entry_with_hint_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss_ro(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
fn find_entry_miss_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw.iter().position(|(k, _)| fast_str_eq(k, field_name))?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Outcome of validating a shared read-only all-leaf object against `collected`.
enum SharedLeafPlan {
    Narrow {
        start: u32,
        end: u32,
    },
    Project {
        indices: [u8; crate::map::PROJECTED_INLINE_CAP],
        len: u8,
    },
    Empty,
    Fallback,
}

/// Validate a shared read-only slice in a tight loop without touching `Arc`
/// refcounts. Returns a plan that mutates `parent_map` in place when all fields
/// are unaliased, present, and valid leaves.
#[allow(clippy::cast_possible_truncation, clippy::inline_always)]
#[inline(always)]
fn plan_all_leaf_shared(
    active: &[(String, Value)],
    start: usize,
    end: usize,
    collected: &[CollectedField<'_>],
    hints: &mut [usize],
    any_alias: bool,
) -> SharedLeafPlan {
    let n = collected.len();
    if n == 0 {
        return SharedLeafPlan::Empty;
    }
    if any_alias {
        return SharedLeafPlan::Fallback;
    }
    let mut indices = [0u8; crate::map::PROJECTED_INLINE_CAP];
    let can_project = n <= crate::map::PROJECTED_INLINE_CAP && end <= 256;
    let mut first_abs = 0usize;
    let mut contiguous = n <= crate::map::INDEX_THRESHOLD;
    let active_len = active.len();
    let has_hints = hints.len() >= n;

    for (idx, cf) in collected.iter().enumerate() {
        let h = if has_hints { hints[idx] } else { idx };
        let rel_pos = if h < active_len && fast_str_eq(&active[h].0, cf.field_name) {
            h
        } else if let Some(pos) = find_entry_miss_ro(active, idx, cf.field_name, hints) {
            pos
        } else {
            return SharedLeafPlan::Fallback;
        };
        if !is_valid_leaf_fast(cf.leaf_kind, &active[rel_pos].1) {
            return SharedLeafPlan::Fallback;
        }
        let abs_pos = start + rel_pos;
        if idx == 0 {
            first_abs = abs_pos;
        } else if abs_pos != first_abs + idx {
            contiguous = false;
        }
        if can_project {
            indices[idx] = abs_pos as u8;
        }
    }

    if contiguous {
        SharedLeafPlan::Narrow {
            start: first_abs as u32,
            end: (first_abs + n) as u32,
        }
    } else if can_project {
        SharedLeafPlan::Project {
            indices,
            len: n as u8,
        }
    } else {
        SharedLeafPlan::Fallback
    }
}

#[cold]
#[inline(never)]
fn execute_all_leaf_shared_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let Some((data, start, end)) = parent_map.as_shared_slice() else {
        return parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        });
    };
    let active = &data[start..end];
    let mut out = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    for (idx, cf) in collected.iter().enumerate() {
        if let Some(rel_pos) = find_entry_with_hint_ro(active, idx, cf.field_name, hints) {
            let mut val = active[rel_pos].1.clone();
            if !is_valid_leaf_fast(cf.leaf_kind, &val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
            {
                bubbled = true;
            }
            if !bubbled {
                let key = if cf.is_aliased {
                    cf.response_name.to_owned()
                } else {
                    active[rel_pos].0.clone()
                };
                out.push((key, val));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((cf.response_name.to_owned(), Value::Null));
            }
        }
    }
    if !bubbled {
        *parent_map = OrderedMap::from_unique_entries(out);
    }
    bubbled
}

#[inline]
fn take_spare_key(spare_slice: &mut [(String, Value)], response_name: &str) -> String {
    let need = response_name.len();
    for (k, _) in spare_slice {
        if k.capacity() >= need && !k.is_empty() {
            let mut reused = std::mem::take(k);
            reused.clear();
            reused.push_str(response_name);
            return reused;
        }
    }
    response_name.to_owned()
}

#[cold]
#[inline(never)]
fn finish_unique_shared_missing_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    missing_idx: usize,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    mut bubbled: bool,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = if bubbled {
        Vec::new()
    } else {
        let mut v = Vec::with_capacity(n);
        for entry in &mut active[..missing_idx] {
            v.push(std::mem::replace(entry, (String::new(), Value::Null)));
        }
        v
    };

    let cf_missing = &collected[missing_idx];
    if cf_missing.non_null {
        push_non_null_error_for_field(ctx, object_type, cf_missing, path);
        bubbled = true;
    }
    if !bubbled {
        out.push((String::new(), Value::Null));
    }

    let mut rem_start = missing_idx;
    for cf in &collected[missing_idx + 1..] {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    for (entry, cf) in out[missing_idx..].iter_mut().zip(&collected[missing_idx..]) {
        if entry.0.is_empty() {
            entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

#[cold]
#[inline(never)]
fn execute_all_leaf_unique_shared_grow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = Vec::with_capacity(n);
    let mut bubbled = false;
    let mut any_missing = false;
    let mut rem_start = 0usize;

    for cf in collected {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                any_missing = true;
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    if any_missing {
        for (entry, cf) in out.iter_mut().zip(collected) {
            if entry.0.is_empty() {
                entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
            }
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

/// Complete all-leaf default fields directly on `parent_map`, using in-place
/// compaction for uniquely-owned maps (`Linear` or uniquely-owned `SharedSlice`)
/// and zero-allocation, zero-refcount-churn slicing/projection for shared maps.
#[inline]
#[allow(clippy::cast_possible_truncation, clippy::too_many_lines)]
fn execute_all_leaf_map_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> bool {
    match parent_map.leaf_access_mut() {
        crate::map::LeafMapAccess::ReadOnlyShared { data, start, end } => {
            match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
                SharedLeafPlan::Narrow {
                    start: new_start,
                    end: new_end,
                } => {
                    parent_map.narrow_shared_slice(new_start, new_end);
                    false
                }
                SharedLeafPlan::Project { indices, len } => {
                    parent_map.convert_shared_to_projected(indices, len);
                    false
                }
                SharedLeafPlan::Empty => {
                    *parent_map = OrderedMap::new();
                    false
                }
                SharedLeafPlan::Fallback => execute_all_leaf_shared_slow(
                    ctx,
                    object_type,
                    parent_map,
                    collected,
                    hints,
                    path,
                ),
            }
        }
        crate::map::LeafMapAccess::Owned(raw) => {
            if raw.len() <= crate::map::INDEX_THRESHOLD
                && collected.len() <= crate::map::INDEX_THRESHOLD
            {
                return execute_all_leaf_entries_in_place(
                    ctx,
                    object_type,
                    raw,
                    collected,
                    hints,
                    path,
                );
            }
            parent_map.mutate_entries_unique(|raw| {
                execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
            })
        }
        crate::map::LeafMapAccess::UniqueShared { slice, start, end } => {
            let active = &mut slice[start as usize..*end as usize];
            let n = collected.len();
            if n <= active.len() {
                let mut bubbled = false;
                let mut replaced: Option<Option<OrderedMap<String, Value>>> = None;
                for (idx, cf) in collected.iter().enumerate() {
                    if let Some(pos) = find_entry_with_hint(active, idx, cf.field_name, hints) {
                        if pos != idx {
                            active.swap(idx, pos);
                        }
                        if cf.is_aliased {
                            active[idx].0.clear();
                            active[idx].0.push_str(cf.response_name);
                        }
                        if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                            && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                        {
                            bubbled = true;
                        }
                    } else {
                        replaced = Some(finish_unique_shared_missing_slow(
                            ctx,
                            object_type,
                            active,
                            idx,
                            collected,
                            path,
                            bubbled,
                        ));
                        break;
                    }
                }
                if let Some(maybe_map) = replaced {
                    if let Some(map) = maybe_map {
                        *parent_map = map;
                        return false;
                    }
                    return true;
                }
                if !bubbled {
                    for entry in &mut active[n..] {
                        entry.0 = String::new();
                        entry.1 = Value::Null;
                    }
                    *end = start + n as u32;
                }
                return bubbled;
            }
            match execute_all_leaf_unique_shared_grow(ctx, object_type, active, collected, path) {
                Some(map) => {
                    *parent_map = map;
                    false
                }
                None => true,
            }
        }
        crate::map::LeafMapAccess::Other => parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        }),
    }
}

fn execute_all_leaf_fields_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    if execute_all_leaf_map_in_place(
        ctx,
        object_type,
        &mut parent_map,
        collected,
        hints,
        path,
        any_alias,
    ) {
        return Err(NullBubble);
    }
    Ok(Value::Object(parent_map))
}

/// Complete all-leaf default fields from a borrowed [`OrderedMap`], returning a
/// zero-copy `SharedSlice` or `Projected` view (single `Arc::clone`, zero heap
/// allocations) whenever `parent_map` is a `SharedSlice` and all selected fields
/// are unaliased valid leaves.
#[inline]
fn execute_all_leaf_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> Result<Value, NullBubble> {
    if let Some((data, start, end)) = parent_map.as_shared_slice() {
        match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
            SharedLeafPlan::Narrow {
                start: new_start,
                end: new_end,
            } => {
                return Ok(Value::Object(OrderedMap::from_shared_slice(
                    Arc::clone(data),
                    new_start,
                    new_end,
                )));
            }
            SharedLeafPlan::Project { indices, len } => {
                return Ok(Value::Object(OrderedMap::from_projected(
                    Arc::clone(data),
                    indices,
                    len,
                )));
            }
            SharedLeafPlan::Empty => return Ok(Value::empty_object()),
            SharedLeafPlan::Fallback => {}
        }
    }
    execute_all_leaf_borrowed_slow(ctx, object_type, parent_map, collected, hints, path)
}

#[inline(never)]
fn execute_all_leaf_borrowed_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    for (idx, cf) in collected.iter().enumerate() {
        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };
        if let Some(raw_val) = entry_val {
            if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                if !bubbled {
                    out.push((cf.response_name.to_owned(), raw_val.clone()));
                }
            } else {
                let mut val = raw_val.clone();
                if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                    bubbled = true;
                }
                if !bubbled {
                    out.push((cf.response_name.to_owned(), val));
                }
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((cf.response_name.to_owned(), Value::Null));
            }
        }
    }
    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(out)))
    }
}

/// Convert a borrowed field value from a shared/borrowed parent into a
/// [`ValueInput`], cloning `SharedSlice`/`Projected`/`Typed` handles in O(1)
/// (zero heap allocation) so nested all-leaf objects can narrow/project
/// zero-copy and nested objects keep owned fast paths.
#[inline]
fn shared_child_input(entry_val: &Value) -> ValueInput<'_> {
    match entry_val {
        Value::Object(map) if map.is_shared_or_projected() => {
            ValueInput::Owned(Value::Object(map.clone()))
        }
        Value::Typed(arc) => ValueInput::Owned(Value::Typed(Arc::clone(arc))),
        other => ValueInput::Borrowed(other),
    }
}

/// Out-of-line dispatch for borrowed `Value::Object` parents so
/// [`execute_compiled_fields_step`] stays compact on owned hot paths.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn execute_compiled_fields_borrowed_object_dispatch<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves && !ctx.has_field_callbacks {
                let any_alias = collected.iter().any(|cf| cf.is_aliased);
                return StepResult::Ready(execute_all_leaf_fields_borrowed(
                    ctx,
                    object_type,
                    parent_map,
                    collected,
                    hints,
                    path,
                    any_alias,
                ));
            }
            execute_compiled_fields_shared::<false>(
                ctx,
                object_type,
                parent_map,
                collected,
                hints,
                path,
                local,
            )
        }
        OwnedParentMode::AllDefaultWithTypename => execute_compiled_fields_shared::<true>(
            ctx,
            object_type,
            parent_map,
            collected,
            hints,
            path,
            local,
        ),
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
            execute_compiled_fields_hybrid_borrowed(
                ctx,
                object_type,
                parent_val,
                parent_map,
                collected,
                hints,
                path,
                local,
            )
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(
                ctx,
                object_type,
                parent_val,
                collected,
                path,
                local,
                false,
            )
        }
    }
}

/// Out-of-line dispatch for owned [`Value::Typed`] parents so the recursive
/// [`execute_compiled_fields_step`] frame stays compact in debug builds.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn execute_compiled_fields_typed_dispatch<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves && !ctx.has_field_callbacks {
                return StepResult::Ready(execute_all_leaf_fields_typed(
                    ctx,
                    object_type,
                    &mut parent_arc,
                    collected,
                    path,
                ));
            }
            execute_compiled_fields_typed::<false>(
                ctx,
                object_type,
                parent_arc,
                collected,
                path,
                local,
            )
        }
        OwnedParentMode::AllDefaultWithTypename => execute_compiled_fields_typed::<true>(
            ctx,
            object_type,
            parent_arc,
            collected,
            path,
            local,
        ),
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
            execute_compiled_fields_hybrid_typed(
                ctx,
                object_type,
                parent_arc,
                collected,
                path,
                local,
            )
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(
                ctx,
                object_type,
                &Value::Typed(parent_arc),
                collected,
                path,
                local,
                false,
            )
        }
    }
}

/// Access to a [`TypedObject`] after checking `Arc::get_mut` once: moves
/// fields out when uniquely owned, otherwise borrows.
enum TypedAccess<'a> {
    Unique(&'a mut dyn TypedObject),
    Shared(&'a dyn TypedObject),
}

impl TypedAccess<'_> {
    #[inline]
    fn read(&mut self, field_name: &str) -> Value {
        match self {
            Self::Unique(obj) => obj.take_field(field_name).unwrap_or(Value::Null),
            Self::Shared(obj) => obj
                .field(field_name)
                .map_or(Value::Null, ObjectField::into_value),
        }
    }

    /// Read a nested (non-leaf) field as a [`ValueInput`]: moves it out when
    /// uniquely owned, otherwise borrows it from the shared object instead of
    /// deep-cloning the whole subtree.
    #[inline]
    fn read_input(&mut self, field_name: &str) -> ValueInput<'_> {
        match self {
            Self::Unique(obj) => {
                ValueInput::Owned(obj.take_field(field_name).unwrap_or(Value::Null))
            }
            Self::Shared(obj) => typed_default_field(*obj, field_name),
        }
    }
}

/// Fast path for owned [`Value::Typed`] objects whose collected fields are all
/// unique, argument-free, default-resolved leaves. Moves field values out via
/// `take_field` when the executor owns the sole `Arc` reference.
fn execute_all_leaf_fields_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: &mut Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let unique = Arc::get_mut(parent_arc);

    if let Some(obj) = unique {
        for cf in collected {
            match obj.take_field(cf.field_name) {
                Some(mut val) => {
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        bubbled = true;
                    }
                    if !bubbled {
                        raw.push((cf.response_name.to_owned(), val));
                    }
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        bubbled = true;
                    } else if !bubbled {
                        raw.push((cf.response_name.to_owned(), Value::Null));
                    }
                }
            }
        }
    } else {
        for cf in collected {
            match parent_arc.field(cf.field_name) {
                Some(field) => {
                    let mut val = field.into_value();
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        bubbled = true;
                    }
                    if !bubbled {
                        raw.push((cf.response_name.to_owned(), val));
                    }
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        bubbled = true;
                    } else if !bubbled {
                        raw.push((cf.response_name.to_owned(), Value::Null));
                    }
                }
            }
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
    }
}

/// Fast path for owned [`Value::Typed`] objects when all collected fields are
/// unique, argument-free, default-resolved fields (possibly with nested objects,
/// lists, `__typename`, or field instrumentation).
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_typed<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingFutures::None;
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            raw.push((key, val));
            continue;
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                bubbled = true;
            }
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, raw_val));
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = typed_access.read_input(cf.field_name);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        let key = if bubbled {
            String::new()
        } else {
            cf.response_name.to_owned()
        };
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                raw.push((key, val));
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                raw.push((key, Value::Null));
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
                raw.push((String::new(), Value::Null));
            }
            StepResult::Pending(fut) => {
                raw.push((key, Value::Null));
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(raw);
    finalize_pending_futures(result_map, bubbled, pending)
}

/// Fast execution path for shared/borrowed `Value::Object` parents when all
/// collected fields are unique, argument-free, default-resolved fields (with
/// nested objects, lists, `__typename`, or field instrumentation).
///
/// Clones only the selected leaf entries using `hints` and `is_valid_leaf_fast`
/// and passes O(1)-cloned shared child objects / borrowed child lists downstream.
#[inline(never)]
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_shared<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
            continue;
        }

        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if let Some(raw_val) = entry_val {
                if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), raw_val.clone()));
                    }
                } else {
                    let mut val = raw_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), val));
                    }
                }
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = match entry_val {
            Some(v) => shared_child_input(v),
            None => ValueInput::Borrowed(&NULL_VALUE),
        };
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
                out.push((String::new(), Value::Null));
            }
            StepResult::Pending(fut) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    finalize_pending_futures(result_map, bubbled, pending)
}

#[inline]
fn owned_peak_capacity<const HAS_TYPENAME: bool>(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
) -> usize {
    let len = parent_map.len();
    let mut extra = 0usize;
    if let Some(slice) = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD)
    {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if !slice.iter().any(|(k, _)| fast_str_eq(k, key)) {
                extra += 1;
            }
        }
    } else {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if parent_map.get_str(key).is_none() {
                extra += 1;
            }
        }
    }
    (len + extra).max(collected.len())
}

#[inline]
fn hybrid_owned_peak_capacity(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
    last_default_idx: Option<usize>,
) -> usize {
    let mut peak = parent_map.len();
    let small_slice = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() || cf.is_introspection {
            if !(last_default_idx.is_none_or(|last| idx > last) && idx < peak) {
                peak += 1;
            }
        } else {
            let present = if let Some(slice) = small_slice {
                slice.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
            } else {
                parent_map.get_str(cf.field_name).is_some()
            };
            if !present {
                peak += 1;
            }
        }
    }
    peak.max(collected.len())
}

/// Zero-clone execution path when `parent_map` is owned and all collected fields
/// are unique, argument-free, default-resolved fields.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints`, completing fields without allocating a new `Vec`, key
/// `String`s, or leaf `String`s even when the selection is a subset or
/// reordered relative to the parent object's keys.
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_owned<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        return execute_compiled_fields_shared::<HAS_TYPENAME>(
            ctx,
            object_type,
            &parent_map,
            collected,
            hints,
            path,
            local,
        );
    }

    // In-place compaction on uniquely-owned `SharedSlice` (`strong_count == 1`)
    // when no extra entries need pushing, avoiding a `Vec` allocation and clones.
    if let Some((slice, start, end)) = parent_map.try_unique_shared_mut() {
        let active = &mut slice[start as usize..*end as usize];
        let n = collected.len();
        if n <= active.len()
            && (!HAS_TYPENAME || !collected.iter().any(|cf| cf.is_introspection))
            && collected
                .iter()
                .all(|cf| active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name)))
        {
            let mut bubbled = false;
            let mut pending = PendingFutures::None;
            for (idx, cf) in collected.iter().enumerate() {
                let pos = find_entry_with_hint(active, idx, cf.field_name, hints)
                    .expect("all fields verified present");
                if pos != idx {
                    active.swap(idx, pos);
                }
                if cf.is_aliased {
                    active[idx].0.clear();
                    active[idx].0.push_str(cf.response_name);
                }
                if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                    {
                        bubbled = true;
                    }
                    continue;
                }
                let field_def = cf.field_def.expect("AllDefault guarantees field_def");
                let raw_val = std::mem::replace(&mut active[idx].1, Value::Null);
                let step = path.with_field(cf.response_name, |field_path| {
                    let inst_states = if has_inst {
                        let p = field_path.as_cow();
                        let mut inst_ctx = FieldInstrumentationContext {
                            execution_id: ctx.execution_id,
                            parent_type: object_type,
                            field_def,
                            response_name: cf.response_name,
                            path: p.as_ref(),
                            has_custom_resolver: false,
                            data: ctx.data,
                            local_context: local,
                            extensions: ctx.extensions,
                            request_state: None,
                        };
                        InstStates::start(
                            ctx.instrumentations,
                            ctx.field_cb_mask,
                            ctx.request_states,
                            &mut inst_ctx,
                        )
                    } else {
                        InstStates::None
                    };
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        inst_states,
                        Ok((ValueInput::Owned(raw_val), local_tree)),
                    )
                });
                match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        active[idx].1 = val;
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                    }
                    StepResult::Pending(fut) => {
                        pending.push(idx, fut);
                    }
                }
            }
            for entry in &mut active[n..] {
                entry.0 = String::new();
                entry.1 = Value::Null;
            }
            #[allow(clippy::cast_possible_truncation)]
            {
                *end = start + n as u32;
            }
            if matches!(pending, PendingFutures::None) {
                return StepResult::Ready(if bubbled {
                    Err(NullBubble)
                } else {
                    Ok(Value::Object(parent_map))
                });
            }
            return finalize_pending_futures(parent_map, bubbled, pending);
        }
    }

    let n = collected.len();
    let peak_cap = owned_peak_capacity::<HAS_TYPENAME>(&parent_map, collected);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);
    let mut bubbled = false;
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            // `__typename` never consumes a later default field's key unless it
            // matches `__typename` itself; push + swap if another key sits at `idx`.
            if let Some(pos) = find_entry_with_hint(&raw, idx, "__typename", hints) {
                if pos != idx {
                    raw.swap(idx, pos);
                }
                if cf.response_name != "__typename" {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
                let keep = matches!(&raw[idx].1, Value::String(s) if *s == object_type.name);
                if !keep {
                    raw[idx].1 = Value::String(object_type.name.clone());
                }
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, Value::String(object_type.name.clone())));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
            continue;
        }

        if let Some(pos) = find_entry_with_hint(&raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
        } else {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, Value::Null));
            let last = raw.len() - 1;
            if idx != last {
                raw.swap(idx, last);
            }
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let raw_val = std::mem::replace(&mut raw[idx].1, Value::Null);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((ValueInput::Owned(raw_val), local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                raw[idx].1 = val;
            }
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            StepResult::Pending(fut) => {
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            raw.truncate(n);
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    raw.truncate(n);
    let result_map = OrderedMap::from_unique_entries(raw);
    finalize_pending_futures(result_map, bubbled, pending)
}

/// Hybrid zero-clone execution path when `parent_map` is owned, instrumentation
/// is inactive, and `collected` mixes custom resolvers with unique,
/// argument-free default-resolved fields.
///
/// Phase 1 starts all custom resolvers while `&parent_val` is completely intact.
/// Phase 2 compacts `parent_map`'s existing `Vec` in place for default fields
/// and custom resolver outputs, reusing spare key buffers so neither the `Vec`
/// nor response key `String`s need fresh heap allocations.
enum HybridStep<'a> {
    Ready(Result<Value, NullBubble>),
    OneDetached {
        result_map: OrderedMap<String, Value>,
        bubbled: bool,
        slot_idx: usize,
        pending: PendingDetachedField<'a>,
    },
    Pending(BoxFuture<'a, Result<Value, NullBubble>>),
}

struct PendingListDetached<'a> {
    list_idx: usize,
    result_map: OrderedMap<String, Value>,
    bubbled: bool,
    slot_idx: usize,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    field_nodes: FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    path: SavedPath<'a>,
    local_context: LocalContext,
}

impl<'a> PendingListDetached<'a> {
    #[inline]
    fn from_parts(
        list_idx: usize,
        result_map: OrderedMap<String, Value>,
        bubbled: bool,
        slot_idx: usize,
        pd: PendingDetachedField<'a>,
    ) -> (
        BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        Self,
    ) {
        (
            pd.fut,
            Self {
                list_idx,
                result_map,
                bubbled,
                slot_idx,
                parent_type: pd.parent_type,
                field_def: pd.field_def,
                field_nodes: pd.field_nodes,
                named_return_type: pd.named_return_type,
                child_selection: pd.child_selection,
                path: pd.path,
                local_context: pd.local_context,
            },
        )
    }
}

/// Complete an uninstrumented detached async resolver's result synchronously
/// whenever possible (leaves and sync child objects complete inline without
/// boxing an async continuation).
fn complete_detached_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: &PendingListDetached<'a>,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
    shared_path_buf: &mut Option<ActivePathBuf<'a>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let field_node = meta.field_nodes.first();
    let field_name = &meta.field_def.name;
    match resolved {
        Err(field_err) => {
            let gql_err =
                field_err.into_graphql_error(ctx.location(field_node.span), meta.path.to_vec());
            ctx.push_error(gql_err);
            StepResult::Ready(if meta.field_def.ty.is_non_null() {
                Err(NullBubble)
            } else {
                Ok(Value::Null)
            })
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if let Some(type_def @ (TypeDef::Scalar(_) | TypeDef::Enum(_))) = meta.named_return_type
            {
                if raw_value.is_null() {
                    if meta.field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &meta.parent_type.name,
                            field_name,
                            field_node.span,
                            meta.path.to_vec(),
                        );
                        return StepResult::Ready(Err(NullBubble));
                    }
                    return StepResult::Ready(Ok(Value::Null));
                }
                return StepResult::Ready(match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => Ok(v),
                    Err(err) => {
                        let gql_err = err
                            .into_graphql_error(ctx.location(field_node.span), meta.path.to_vec());
                        ctx.push_error(gql_err);
                        if meta.field_def.ty.is_non_null() {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Null)
                        }
                    }
                });
            }

            let use_active = meta
                .child_selection
                .as_deref()
                .is_some_and(|c| c.has_custom);
            let mut exec_path = if use_active {
                let buf = match shared_path_buf.as_mut() {
                    Some(buf) => {
                        buf.set_from_saved(&meta.path);
                        buf
                    }
                    None => shared_path_buf.insert(ActivePathBuf::from_saved(&meta.path)),
                };
                ExecPath::Active(buf)
            } else {
                ExecPath::Lazy(PathNode::Saved(meta.path.as_slice()))
            };
            complete_value_step(
                ctx,
                &meta.field_def.ty,
                &meta.parent_type.name,
                field_name,
                meta.field_nodes.as_slice(),
                meta.named_return_type,
                meta.child_selection.as_deref(),
                &mut exec_path,
                &meta.local_context,
                local_tree,
                ValueInput::Owned(raw_value),
            )
        }
    }
}

#[inline]
fn execute_compiled_fields_hybrid_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_owned_raw(
        ctx,
        object_type,
        parent_map,
        collected,
        hints,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn execute_compiled_fields_hybrid_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_borrowed_raw(
        ctx,
        object_type,
        parent_val,
        parent_map,
        collected,
        hints,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

struct Phase1ErrorsInner {
    cursor: usize,
    entries: Vec<(usize, Vec<GraphQLError>)>,
}

/// Errors emitted synchronously by custom resolvers during hybrid Phase 1,
/// buffered out-of-line so Phase 2 can re-emit them in document order alongside
/// default-field errors. Zero allocations and zero mutex locks when no errors
/// occur.
#[derive(Default)]
struct Phase1Errors(Option<Box<Phase1ErrorsInner>>);

impl Phase1Errors {
    #[inline]
    fn record_if_any(&mut self, ctx: &ExecCtx<'_>, field_idx: usize, err_mark: usize) {
        if ctx.errors.count_fast() > err_mark {
            self.record_cold(ctx, field_idx, err_mark);
        }
    }

    #[cold]
    #[inline(never)]
    fn record_cold(&mut self, ctx: &ExecCtx<'_>, field_idx: usize, err_mark: usize) {
        let drained = ctx.errors.truncate_and_drain(err_mark);
        if drained.is_empty() {
            return;
        }
        let inner = self.0.get_or_insert_with(|| {
            Box::new(Phase1ErrorsInner {
                cursor: 0,
                entries: Vec::new(),
            })
        });
        inner.entries.push((field_idx, drained));
    }

    #[inline]
    fn flush_field(&mut self, ctx: &ExecCtx<'_>, field_idx: usize) {
        if self.0.is_some() {
            self.flush_field_cold(ctx, field_idx);
        }
    }

    #[cold]
    #[inline(never)]
    fn flush_field_cold(&mut self, ctx: &ExecCtx<'_>, field_idx: usize) {
        let Some(inner) = self.0.as_mut() else {
            return;
        };
        if let Some((idx, errs)) = inner.entries.get_mut(inner.cursor)
            && *idx == field_idx
        {
            ctx.errors.extend(std::mem::take(errs));
            inner.cursor += 1;
        }
    }

    #[cold]
    #[inline(never)]
    fn flush_remaining(&mut self, ctx: &ExecCtx<'_>) {
        let Some(mut inner) = self.0.take() else {
            return;
        };
        for (_, errs) in inner.entries.drain(inner.cursor..) {
            ctx.errors.extend(errs);
        }
    }

    #[cfg(debug_assertions)]
    fn is_drained(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|inner| inner.cursor == inner.entries.len())
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[inline]
fn resolve_hybrid_custom_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    single_detached: &mut Option<PendingDetachedField<'a>>,
    bubbled: &mut bool,
) -> HybridSlot<'a> {
    let field_def = cf
        .field_def
        .expect("HybridCustomAndDefault guarantees field_def");
    let field_node = cf.nodes.first();
    path.with_field(cf.response_name, |field_path| {
        let arguments = if field_def.arguments.is_empty() {
            OrderedMap::new()
        } else {
            match coerce_argument_values(
                ctx.schema,
                &field_def.arguments,
                &field_node.arguments,
                ctx.variables,
                ctx.source,
            ) {
                Ok(args) => args,
                Err(mut err) => {
                    err.path = field_path.to_vec();
                    if err.locations.is_empty()
                        && let Some(loc) = ctx.location(field_node.span)
                    {
                        err.locations.push(loc);
                    }
                    ctx.push_error(*err);
                    return HybridSlot::Ready(if field_def.ty.is_non_null() {
                        *bubbled = true;
                        FieldOutcome::NullBubble
                    } else {
                        FieldOutcome::Value(Value::Null)
                    });
                }
            }
        };

        let p_cow = field_path.as_cow();
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_val,
            parent_type: object_type,
            field_def,
            field_node,
            field_nodes: cf.nodes.as_slice(),
            arguments: &arguments,
            variables: ctx.variables,
            path: p_cow.as_ref(),
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };

        match resolver.resolve_detached_borrowed(rctx) {
            Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                InstStates::None,
                res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
            ) {
                StepResult::Ready(o) => {
                    if matches!(o, FieldOutcome::NullBubble) {
                        *bubbled = true;
                    }
                    HybridSlot::Ready(o)
                }
                StepResult::Pending(f) => HybridSlot::PendingFuture(f),
            },
            Some(ResolveFuture::Pending(fut)) => {
                let pd = PendingDetachedField {
                    fut,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    field_nodes: cf.nodes.clone_ref(),
                    named_return_type: cf.named_return_type,
                    child_selection: cf.child_selection.clone(),
                    path: field_path.to_saved(),
                    local_context: local.clone(),
                    inst_states: InstStates::None,
                };
                if single_detached.is_none() {
                    *single_detached = Some(pd);
                    HybridSlot::PendingDetached
                } else {
                    HybridSlot::PendingFuture(pd.into_boxed(ctx))
                }
            }
            None => {
                drop(p_cow);
                resolve_hybrid_owned_or_borrowed_async(
                    ctx,
                    parent_val,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    resolver,
                    arguments,
                    single_detached,
                    bubbled,
                )
            }
        }
    })
}

/// Single-pass document-order hybrid execution for borrowed or shared
/// `Value::Object` parents: runs custom resolvers and default property lookups
/// in selection-set order without mutating `parent_map`.
#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_compiled_fields_hybrid_borrowed_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        if let Some(resolver) = cf.resolver {
            let mut step_detached: Option<PendingDetachedField<'a>> = None;
            let slot = resolve_hybrid_custom_field(
                ctx,
                object_type,
                parent_val,
                cf,
                resolver,
                path,
                local,
                &mut step_detached,
                &mut bubbled,
            );
            let val = match slot {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = step_detached
                        .take()
                        .expect("PendingDetached always populates step_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            out.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            if let Some(entry_val) = entry_val {
                if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    let field_def = cf
                        .field_def
                        .expect("HybridCustomAndDefault guarantees field_def");
                    let child_input = shared_child_input(entry_val);
                    let step = path.with_field(cf.response_name, |field_path| {
                        let local_tree = RootFieldLocal::for_default_field(
                            ctx.root_field_local,
                            cf.field_name,
                            || field_path.field_depth(),
                        );
                        finish_resolved_value_step(
                            ctx,
                            object_type,
                            field_def,
                            cf,
                            field_path,
                            local,
                            InstStates::None,
                            Ok((child_input, local_tree)),
                        )
                    });
                    let val = match step {
                        StepResult::Ready(FieldOutcome::Value(val)) => val,
                        StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                        StepResult::Ready(FieldOutcome::NullBubble) => {
                            bubbled = true;
                            Value::Null
                        }
                        StepResult::Pending(fut) => {
                            let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                            pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                            Value::Null
                        }
                    };
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), entry_val.clone()));
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                }
            } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Borrowed(&NULL_VALUE), local_tree)),
                    )
                });
                let val = match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => val,
                    StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                        Value::Null
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                        Value::Null
                    }
                };
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_compiled_fields_hybrid_shared_phase2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut custom_results: HybridResults<'a>,
    mut single_detached: Option<PendingDetachedField<'a>>,
    phase1_bubbled: bool,
    mut phase1_errors: Phase1Errors,
) -> HybridStep<'a> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            out.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            if let Some(entry_val) = entry_val {
                if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    let field_def = cf
                        .field_def
                        .expect("HybridCustomAndDefault guarantees field_def");
                    let child_input = shared_child_input(entry_val);
                    let step = path.with_field(cf.response_name, |field_path| {
                        let local_tree = RootFieldLocal::for_default_field(
                            ctx.root_field_local,
                            cf.field_name,
                            || field_path.field_depth(),
                        );
                        finish_resolved_value_step(
                            ctx,
                            object_type,
                            field_def,
                            cf,
                            field_path,
                            local,
                            InstStates::None,
                            Ok((child_input, local_tree)),
                        )
                    });
                    let val = match step {
                        StepResult::Ready(FieldOutcome::Value(val)) => val,
                        StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                        StepResult::Ready(FieldOutcome::NullBubble) => {
                            bubbled = true;
                            Value::Null
                        }
                        StepResult::Pending(fut) => {
                            let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                            pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                            Value::Null
                        }
                    };
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), entry_val.clone()));
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                }
            } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Borrowed(&NULL_VALUE), local_tree)),
                    )
                });
                let val = match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => val,
                    StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                        Value::Null
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                        Value::Null
                    }
                };
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[allow(clippy::type_complexity)]
fn execute_compiled_fields_hybrid_phase1<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Result<
    (
        HybridResults<'a>,
        Option<PendingDetachedField<'a>>,
        bool,
        Phase1Errors,
    ),
    NullBubble,
> {
    let mut custom_results = HybridResults::None;
    let mut single_detached: Option<PendingDetachedField<'a>> = None;
    let mut phase1_bubbled = false;
    let mut phase1_errors = Phase1Errors::default();

    // Phase 1: start custom resolvers while `parent_val` is intact. Any errors
    // pushed synchronously are extracted into `phase1_errors` so Phase 2 emits
    // them in document order alongside default-field errors.
    for (idx, cf) in collected.iter().enumerate() {
        let Some(resolver) = cf.resolver else {
            continue;
        };
        if ctx.is_cancelled() {
            phase1_errors.flush_remaining(ctx);
            return Err(NullBubble);
        }
        let err_mark = ctx.errors.count_fast();
        let slot = resolve_hybrid_custom_field(
            ctx,
            object_type,
            parent_val,
            cf,
            resolver,
            path,
            local,
            &mut single_detached,
            &mut phase1_bubbled,
        );
        phase1_errors.record_if_any(ctx, idx, err_mark);
        custom_results.push(idx, slot);
    }

    Ok((
        custom_results,
        single_detached,
        phase1_bubbled,
        phase1_errors,
    ))
}

#[inline(never)]
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_hybrid_owned_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    // Already-shared `SharedSlice` parents cannot be compacted in place, so
    // execute them in a single document-order pass without Phase 1/2 staging.
    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        let parent_val = Value::Object(parent_map);
        let Value::Object(ref parent_ref) = parent_val else {
            unreachable!("parent_val was constructed from Value::Object");
        };
        return execute_compiled_fields_hybrid_borrowed_raw(
            ctx,
            object_type,
            &parent_val,
            parent_ref,
            collected,
            hints,
            path,
            local,
        );
    }

    let parent_val = Value::Object(parent_map);
    let Ok((mut custom_results, mut single_detached, phase1_bubbled, mut phase1_errors)) =
        execute_compiled_fields_hybrid_phase1(
            ctx,
            object_type,
            &parent_val,
            collected,
            path,
            local,
        )
    else {
        return HybridStep::Ready(Err(NullBubble));
    };

    // Phase 2: nothing borrows `parent_val` anymore; compact `parent_map` in place
    // (or clone only the selected default fields if an async resolver in Phase 1
    // cloned `parent_val` and turned it shared).
    let Value::Object(mut parent_map) = parent_val else {
        unreachable!("parent_val was constructed from Value::Object");
    };
    let n = collected.len();
    let last_default_idx = collected
        .iter()
        .rposition(|cf| cf.resolver.is_none() && !cf.is_introspection);

    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        return execute_compiled_fields_hybrid_shared_phase2(
            ctx,
            object_type,
            &parent_map,
            collected,
            hints,
            path,
            local,
            custom_results,
            single_detached,
            phase1_bubbled,
            phase1_errors,
        );
    }

    if let Some((slice, start, end)) = parent_map.try_unique_shared_mut() {
        let active = &mut slice[start as usize..*end as usize];
        let can_compact_in_place = n <= active.len()
            && collected.iter().enumerate().all(|(idx, cf)| {
                if cf.resolver.is_some() || cf.is_introspection {
                    last_default_idx.is_none_or(|last| idx > last)
                } else {
                    true
                }
            });
        if can_compact_in_place {
            let mut bubbled = phase1_bubbled;
            let mut pending = PendingObjectFields::None;
            let mut pending_detached: Option<PendingDetachedField<'a>> = None;
            let mut all_defaults_present = true;
            // Verify default fields exist before mutating custom slots.
            for cf in collected {
                if cf.resolver.is_none()
                    && !cf.is_introspection
                    && !active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
                {
                    all_defaults_present = false;
                    break;
                }
            }
            if all_defaults_present {
                for (idx, cf) in collected.iter().enumerate() {
                    if cf.resolver.is_some() {
                        phase1_errors.flush_field(ctx, idx);
                        let val = match custom_results.take(idx) {
                            HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                            HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                            HybridSlot::Ready(FieldOutcome::NullBubble) => {
                                bubbled = true;
                                Value::Null
                            }
                            HybridSlot::PendingDetached => {
                                let pd = single_detached
                                    .take()
                                    .expect("PendingDetached always populates single_detached");
                                let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                                Value::Null
                            }
                            HybridSlot::PendingFuture(fut) => {
                                let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                                Value::Null
                            }
                        };
                        if !bubbled {
                            reuse_spare_key_in_place(active, idx, cf.response_name);
                        }
                        active[idx].1 = val;
                    } else if cf.is_introspection {
                        if !bubbled {
                            let keep = active[idx].0 == "__typename"
                                && matches!(&active[idx].1, Value::String(s) if *s == object_type.name);
                            reuse_spare_key_in_place(active, idx, cf.response_name);
                            if !keep {
                                active[idx].1 = Value::String(object_type.name.clone());
                            }
                        }
                    } else {
                        let pos = find_entry_with_hint(active, idx, cf.field_name, hints)
                            .expect("all_defaults_present verified");
                        if pos != idx {
                            active.swap(idx, pos);
                        }
                        if !bubbled && cf.is_aliased {
                            active[idx].0.clear();
                            active[idx].0.push_str(cf.response_name);
                        }
                        if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                            let field_def = cf
                                .field_def
                                .expect("HybridCustomAndDefault guarantees field_def");
                            let raw_val = std::mem::replace(&mut active[idx].1, Value::Null);
                            let step = path.with_field(cf.response_name, |field_path| {
                                let local_tree = RootFieldLocal::for_default_field(
                                    ctx.root_field_local,
                                    cf.field_name,
                                    || field_path.field_depth(),
                                );
                                finish_resolved_value_step(
                                    ctx,
                                    object_type,
                                    field_def,
                                    cf,
                                    field_path,
                                    local,
                                    InstStates::None,
                                    Ok((ValueInput::Owned(raw_val), local_tree)),
                                )
                            });
                            match step {
                                StepResult::Ready(FieldOutcome::Value(val)) => {
                                    active[idx].1 = val;
                                }
                                StepResult::Ready(FieldOutcome::Omit) => {}
                                StepResult::Ready(FieldOutcome::NullBubble) => {
                                    bubbled = true;
                                }
                                StepResult::Pending(fut) => {
                                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                                }
                            }
                        } else if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                            && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                        {
                            bubbled = true;
                        }
                    }
                }
                #[cfg(debug_assertions)]
                debug_assert!(phase1_errors.is_drained());
                for entry in &mut active[n..] {
                    entry.0 = String::new();
                    entry.1 = Value::Null;
                }
                #[allow(clippy::cast_possible_truncation)]
                {
                    *end = start + n as u32;
                }
                if matches!(pending, PendingObjectFields::None) {
                    return HybridStep::Ready(if bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::Object(parent_map))
                    });
                }
                if let PendingObjectFields::OneDetached(slot_idx) = pending {
                    let pending =
                        pending_detached.expect("OneDetached always populates pending_detached");
                    return HybridStep::OneDetached {
                        result_map: parent_map,
                        bubbled,
                        slot_idx,
                        pending,
                    };
                }
                return match finalize_pending_object_results(
                    ctx,
                    parent_map,
                    bubbled,
                    pending,
                    pending_detached,
                ) {
                    StepResult::Ready(r) => HybridStep::Ready(r),
                    StepResult::Pending(fut) => HybridStep::Pending(fut),
                };
            }
        }
    }

    let peak_cap = hybrid_owned_peak_capacity(&parent_map, collected, last_default_idx);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);

    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            if last_default_idx.is_none_or(|last| idx > last) && idx < raw.len() {
                if !bubbled {
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                }
                raw[idx].1 = val;
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, val));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
        } else if cf.is_introspection {
            if last_default_idx.is_none_or(|last| idx > last) && idx < raw.len() {
                if !bubbled {
                    let keep = raw[idx].0 == "__typename"
                        && matches!(&raw[idx].1, Value::String(s) if *s == object_type.name);
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                    if !keep {
                        raw[idx].1 = Value::String(object_type.name.clone());
                    }
                }
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                let val = if bubbled {
                    Value::Null
                } else {
                    Value::String(object_type.name.clone())
                };
                raw.push((key, val));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
        } else {
            if let Some(pos) = find_entry_with_hint(&raw, idx, cf.field_name, hints) {
                if pos != idx {
                    raw.swap(idx, pos);
                }
                if !bubbled && cf.is_aliased {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, Value::Null));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }

            if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let raw_val = std::mem::replace(&mut raw[idx].1, Value::Null);
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Owned(raw_val), local_tree)),
                    )
                });
                match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        raw[idx].1 = val;
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    }
                }
            } else if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            raw.truncate(n);
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    raw.truncate(n);
    let result_map = OrderedMap::from_unique_entries(raw);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[inline]
fn execute_compiled_fields_hybrid_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_typed_raw(
        ctx,
        object_type,
        parent_arc,
        collected,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

/// Hybrid execution path for owned [`Value::Typed`] parents mixing custom
/// resolvers with default-resolved struct fields.
///
/// Phase 1 dispatches all custom resolvers while `&parent_val` is intact (so
/// sync resolvers borrow `&T` directly and async resolvers clone `Arc<T>`).
/// Phase 2 builds the response map, moving fields via `take_field` when no
/// async resolver retained an `Arc` clone.
#[inline(never)]
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_hybrid_typed_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let parent_val = Value::Typed(parent_arc);
    let Ok((mut custom_results, mut single_detached, phase1_bubbled, mut phase1_errors)) =
        execute_compiled_fields_hybrid_phase1(
            ctx,
            object_type,
            &parent_val,
            collected,
            path,
            local,
        )
    else {
        return HybridStep::Ready(Err(NullBubble));
    };

    // Phase 2: all sync custom resolvers finished; move default fields when no
    // async resolver retained an `Arc` clone (`Arc::get_mut` succeeds).
    let Value::Typed(mut parent_arc) = parent_val else {
        unreachable!("parent_val was constructed from Value::Typed");
    };
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            raw.push((key, val));
        } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let field_def = cf
                .field_def
                .expect("HybridCustomAndDefault guarantees field_def");
            let child_input = typed_access.read_input(cf.field_name);
            let step = path.with_field(cf.response_name, |field_path| {
                let local_tree =
                    RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                        field_path.field_depth()
                    });
                finish_resolved_value_step(
                    ctx,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    InstStates::None,
                    Ok((child_input, local_tree)),
                )
            });
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            match step {
                StepResult::Ready(FieldOutcome::Value(val)) => {
                    raw.push((key, val));
                }
                StepResult::Ready(FieldOutcome::Omit) => {
                    raw.push((key, Value::Null));
                }
                StepResult::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    raw.push((String::new(), Value::Null));
                }
                StepResult::Pending(fut) => {
                    raw.push((key, Value::Null));
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                }
            }
        } else {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                bubbled = true;
            }
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, raw_val));
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(raw);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

/// Write the joined outcomes of an object's pending fields into their slots.
///
/// The result map is only written when no field of the object bubbled a
/// null: once one has (`bubbled`, or a `NullBubble` among `results`), the
/// whole object is discarded, so nothing is written. This is what makes the
/// slot indices safe: a path that already knows the object bubbled stops
/// building its entries and registers later pending fields under
/// [`DISCARDED_SLOT`], which addresses nothing. The pending siblings are
/// still awaited (as on every other path) so their own errors are reported,
/// one per response position; their futures are dropped once joined.
fn fill_pending_slots(
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    slots: Vec<usize>,
    results: Vec<FieldOutcome>,
) -> Result<Value, NullBubble> {
    if bubbled
        || results
            .iter()
            .any(|res| matches!(res, FieldOutcome::NullBubble))
    {
        return Err(NullBubble);
    }
    for (slot_idx, res) in slots.into_iter().zip(results) {
        if let FieldOutcome::Value(val) = res {
            debug_assert!(slot_idx < result_map.len(), "pending slot out of range");
            result_map.set_value_at(slot_idx, val);
        }
    }
    Ok(Value::Object(result_map))
}

/// The slot of a pending field registered after its object already bubbled
/// a null: the object's entries are no longer built, and
/// [`fill_pending_slots`] never writes a slot once the object bubbled.
const DISCARDED_SLOT: usize = usize::MAX;

#[inline(never)]
fn finalize_pending_futures(
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    pending: PendingFutures<'_>,
) -> StepResult<'_, Result<Value, NullBubble>> {
    match pending {
        PendingFutures::None => StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        }),
        PendingFutures::One { slot_idx, fut } => StepResult::Pending(Box::pin(async move {
            match fut.await {
                FieldOutcome::Value(val) => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        result_map.set_value_at(slot_idx, val);
                        Ok(Value::Object(result_map))
                    }
                }
                FieldOutcome::Omit => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::Object(result_map))
                    }
                }
                FieldOutcome::NullBubble => Err(NullBubble),
            }
        })),
        PendingFutures::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            fill_pending_slots(result_map, bubbled, slots, results)
        })),
    }
}

#[inline(never)]
fn finalize_pending_object_results<'a>(
    ctx: &'a ExecCtx<'a>,
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    pending: PendingObjectFields<'a>,
    detached_holder: Option<PendingDetachedField<'a>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match pending {
        PendingObjectFields::None => StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        }),
        PendingObjectFields::OneDetached(slot_idx) => {
            let pd = detached_holder.expect("OneDetached always populates detached_holder");
            StepResult::Pending(Box::pin(async move {
                let resolved = pd.fut.await;
                match finish_resolved_saved_async(
                    ctx,
                    pd.parent_type,
                    pd.field_def,
                    pd.response_name,
                    &pd.field_def.name,
                    pd.field_nodes,
                    pd.named_return_type,
                    pd.child_selection.as_deref(),
                    pd.path,
                    &pd.local_context,
                    pd.inst_states,
                    resolved,
                )
                .await
                {
                    FieldOutcome::Value(val) => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::Omit => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::NullBubble => Err(NullBubble),
                }
            }))
        }
        PendingObjectFields::OneFuture { slot_idx, fut } => {
            StepResult::Pending(Box::pin(async move {
                match fut.await {
                    FieldOutcome::Value(val) => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::Omit => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::NullBubble => Err(NullBubble),
                }
            }))
        }
        PendingObjectFields::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            fill_pending_slots(result_map, bubbled, slots, results)
        })),
    }
}

#[allow(clippy::too_many_lines)]
fn execute_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &Value,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    detached_out: &mut Option<PendingDetachedField<'a>>,
) -> FieldStep<'a> {
    let Some(field_def) = cf.field_def else {
        // Unvalidated query selecting unknown field: omit it from the response
        // (GraphQL spec Section 6.3 `ExecuteSelectionSet`).
        return FieldStep::Ready(FieldOutcome::Omit);
    };
    let field_node = cf.nodes.first();
    let field_name = cf.field_name;
    let response_name = cf.response_name;
    let has_inst = ctx.has_field_hooks;

    // Zero-allocation borrowed introspection fast path (when no instrumentation needs raw descriptors).
    if cf.is_introspection && !has_inst {
        if field_name == "__typename" {
            return FieldStep::Ready(FieldOutcome::Value(Value::String(parent_type.name.clone())));
        }
        if parent_type.name == ctx.schema.query_type_name() {
            if field_name == "__schema" {
                let Some(objs) = IntroSchemaObjs::from_schema(ctx.schema) else {
                    return FieldStep::Ready(FieldOutcome::Value(Value::Null));
                };
                let mut plan = IntrospectionPlan::new(objs);
                let root_set = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                    plan.compile(ctx, IntroObjKind::Schema, sub_sets)
                });
                let path_node = match path {
                    ExecPath::Lazy(node) => *node,
                    ExecPath::Active(buf) => PathNode::Saved(buf.as_borrowed_slice()),
                };
                let outcome = execute_introspection_plan_node(
                    ctx,
                    &plan,
                    root_set,
                    IntrospectionTarget::Schema,
                    path_node,
                );
                return FieldStep::Ready(match outcome {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(NullBubble) => FieldOutcome::NullBubble,
                });
            }
            if field_name == "__type" {
                return FieldStep::Ready(execute_root_type_introspection(ctx, field_def, cf, path));
            }
        }
    }

    // Coerce arguments (0 allocations when `field_def.arguments` is empty).
    let arguments = if field_def.arguments.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &field_node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => args,
            Err(mut err) => {
                err.path = path.to_vec();
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(field_node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(*err);
                return FieldStep::Ready(if field_def.ty.is_non_null() {
                    FieldOutcome::NullBubble
                } else {
                    FieldOutcome::Value(Value::Null)
                });
            }
        }
    };

    let has_custom_resolver = cf.resolver.is_some();

    // Field wrappers: run the full onion chain (on_field_start -> wrap_field -> on_field_end)
    // around custom resolvers, introspection, and default property lookups,
    // unless every active wrapper opted out for this field via `wraps_field`.
    if ctx.has_field_wrappers
        && any_wrapper_wraps_field(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            parent_type,
            field_def,
            has_custom_resolver,
            path.field_depth(),
        )
    {
        return execute_field_wrapped(
            ctx,
            parent_type,
            parent_value,
            cf,
            field_def,
            arguments,
            path,
            local,
        );
    }

    // Instrumentation: field start.
    let inst_states = if ctx.has_field_callbacks {
        let p = path.as_cow();
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type,
            field_def,
            response_name,
            path: p.as_ref(),
            has_custom_resolver,
            data: ctx.data,
            local_context: local,
            extensions: ctx.extensions,
            request_state: None,
        };
        InstStates::start(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
        )
    } else {
        InstStates::None
    };

    // 1. Introspection (when instrumentation is active).
    if cf.is_introspection
        && let Some(intro_val) = resolve_introspection_field(
            ctx.schema,
            &parent_type.name,
            field_name,
            parent_value,
            &arguments,
        )
    {
        return match finish_resolved_value_step(
            ctx,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
            Ok((ValueInput::Owned(intro_val), None)),
        ) {
            StepResult::Ready(o) => FieldStep::Ready(o),
            StepResult::Pending(f) => FieldStep::PendingFuture(f),
        };
    }

    // 2. Custom resolver (if registered).
    if let Some(resolver) = cf.resolver {
        let p_cow = path.as_cow();
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_value,
            parent_type,
            field_def,
            field_node,
            field_nodes: cf.nodes.as_slice(),
            arguments: &arguments,
            variables: ctx.variables,
            path: p_cow.as_ref(),
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };

        match resolver.resolve_detached_borrowed(rctx) {
            Some(ResolveFuture::Ready(res)) => {
                return match finish_resolved_value_step(
                    ctx,
                    parent_type,
                    field_def,
                    cf,
                    path,
                    local,
                    inst_states,
                    res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
                ) {
                    StepResult::Ready(o) => FieldStep::Ready(o),
                    StepResult::Pending(f) => FieldStep::PendingFuture(f),
                };
            }
            Some(ResolveFuture::Pending(fut)) => {
                *detached_out = Some(PendingDetachedField {
                    fut,
                    parent_type,
                    field_def,
                    response_name,
                    field_nodes: cf.nodes.clone_ref(),
                    named_return_type: cf.named_return_type,
                    child_selection: cf.child_selection.clone(),
                    path: path.to_saved(),
                    local_context: local.clone(),
                    inst_states,
                });
                return FieldStep::PendingDetached;
            }
            None => {
                // Out-of-line path for owned-context async resolvers (`resolve_owned`) and
                // custom `FieldResolver` implementations whose `resolve()` future may borrow
                // from `ResolveContext`. Kept out-of-line so neither `OwnedResolveContext`
                // nor the fallback `async move` state machine bloats `execute_field_step`'s
                // stack frame on deep recursive queries in debug builds.
                drop(p_cow);
                return execute_field_step_owned_or_borrowed_async(
                    ctx,
                    parent_value,
                    parent_type,
                    field_def,
                    cf,
                    path,
                    local,
                    resolver,
                    arguments,
                    inst_states,
                    detached_out,
                );
            }
        }
    }

    // 3. Default property resolver (zero-clone borrowed lookup!).
    let value_input = match parent_value {
        Value::Object(map) => ValueInput::Borrowed(map.get_str(field_name).unwrap_or(&NULL_VALUE)),
        Value::Typed(obj) => typed_default_field(obj.as_ref(), field_name),
        _ => ValueInput::Borrowed(&NULL_VALUE),
    };
    let local_tree =
        RootFieldLocal::for_default_field(ctx.root_field_local, field_name, || path.field_depth());
    match finish_resolved_value_step(
        ctx,
        parent_type,
        field_def,
        cf,
        path,
        local,
        inst_states,
        Ok((value_input, local_tree)),
    ) {
        StepResult::Ready(o) => FieldStep::Ready(o),
        StepResult::Pending(f) => FieldStep::PendingFuture(f),
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn box_borrowed_async_fallback<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    owned: OwnedResolveContext<'a>,
    inst_states: InstStates,
) -> BoxFuture<'a, FieldOutcome> {
    let OwnedResolveContext {
        parent: owned_parent,
        field_nodes,
        arguments,
        saved_path,
        local_context: owned_local,
        ..
    } = owned;
    let owned_path = saved_path.to_vec();
    let owned_nodes = FieldNodes::from_owned_nodes(field_nodes);
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let response_name = cf.response_name;
    let field_name = cf.field_name;
    Box::pin(async move {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: &owned_parent,
            parent_type,
            field_def,
            field_node: owned_nodes.first(),
            field_nodes: owned_nodes.as_slice(),
            arguments: &EMPTY_ARGS,
            variables: ctx.variables,
            path: &owned_path,
            data: ctx.data,
            local_context: &owned_local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        let outcome = match resolver.resolve_taking_args(rctx, arguments) {
            Ok(ResolveFuture::Ready(res)) => res,
            Ok(ResolveFuture::Pending(fut)) => fut.await,
            Err(arguments) => {
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: &owned_parent,
                    parent_type,
                    field_def,
                    field_node: owned_nodes.first(),
                    field_nodes: owned_nodes.as_slice(),
                    arguments: &arguments,
                    variables: ctx.variables,
                    path: &owned_path,
                    data: ctx.data,
                    local_context: &owned_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                match resolver.resolve(rctx) {
                    ResolveFuture::Ready(res) => res,
                    ResolveFuture::Pending(fut) => fut.await,
                }
            }
        };
        finish_resolved_saved_async(
            ctx,
            parent_type,
            field_def,
            response_name,
            field_name,
            owned_nodes,
            named_return_type,
            child_selection.as_deref(),
            saved_path.into_default_cap(),
            &owned_local,
            inst_states,
            outcome,
        )
        .await
    })
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn resolve_hybrid_owned_or_borrowed_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_val: &Value,
    object_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    field_path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    single_detached: &mut Option<PendingDetachedField<'a>>,
    phase1_bubbled: &mut bool,
) -> HybridSlot<'a> {
    let mut owned_slot = Some(OwnedResolveContext {
        exec: ctx,
        parent: parent_val.clone(),
        parent_type: object_type,
        field_def,
        field_nodes: cf.nodes.to_owned_nodes(),
        arguments,
        saved_path: field_path.to_saved_cap(),
        path_cache: OnceLock::new(),
        local_context: local.clone(),
    });
    match resolver.resolve_owned(&mut owned_slot) {
        Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
            ctx,
            object_type,
            field_def,
            cf,
            field_path,
            local,
            InstStates::None,
            res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
        ) {
            StepResult::Ready(o) => {
                if matches!(o, FieldOutcome::NullBubble) {
                    *phase1_bubbled = true;
                }
                HybridSlot::Ready(o)
            }
            StepResult::Pending(f) => HybridSlot::PendingFuture(f),
        },
        Some(ResolveFuture::Pending(fut)) => {
            let pd = PendingDetachedField {
                fut,
                parent_type: object_type,
                field_def,
                response_name: cf.response_name,
                field_nodes: cf.nodes.clone_ref(),
                named_return_type: cf.named_return_type,
                child_selection: cf.child_selection.clone(),
                path: field_path.to_saved(),
                local_context: local.clone(),
                inst_states: InstStates::None,
            };
            if single_detached.is_none() {
                *single_detached = Some(pd);
                HybridSlot::PendingDetached
            } else {
                HybridSlot::PendingFuture(pd.into_boxed(ctx))
            }
        }
        None => HybridSlot::PendingFuture(box_borrowed_async_fallback(
            ctx,
            object_type,
            field_def,
            cf,
            resolver,
            owned_slot.expect("owned_slot populated when resolve_owned returns None"),
            InstStates::None,
        )),
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn execute_field_step_owned_or_borrowed_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_value: &Value,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    inst_states: InstStates,
    detached_out: &mut Option<PendingDetachedField<'a>>,
) -> FieldStep<'a> {
    let mut owned_slot = Some(OwnedResolveContext {
        exec: ctx,
        parent: parent_value.clone(),
        parent_type,
        field_def,
        field_nodes: cf.nodes.to_owned_nodes(),
        arguments,
        saved_path: path.to_saved_cap(),
        path_cache: OnceLock::new(),
        local_context: local.clone(),
    });
    match resolver.resolve_owned(&mut owned_slot) {
        Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
            ctx,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
            res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
        ) {
            StepResult::Ready(o) => FieldStep::Ready(o),
            StepResult::Pending(f) => FieldStep::PendingFuture(f),
        },
        Some(ResolveFuture::Pending(fut)) => {
            *detached_out = Some(PendingDetachedField {
                fut,
                parent_type,
                field_def,
                response_name: cf.response_name,
                field_nodes: cf.nodes.clone_ref(),
                named_return_type: cf.named_return_type,
                child_selection: cf.child_selection.clone(),
                path: path.to_saved(),
                local_context: local.clone(),
                inst_states,
            });
            FieldStep::PendingDetached
        }
        None => FieldStep::PendingFuture(box_borrowed_async_fallback(
            ctx,
            parent_type,
            field_def,
            cf,
            resolver,
            owned_slot.expect("owned_slot populated when resolve_owned returns None"),
            inst_states,
        )),
    }
}

#[inline(never)]
fn typed_default_field<'p>(obj: &'p dyn TypedObject, field_name: &str) -> ValueInput<'p> {
    match obj.field(field_name) {
        None | Some(ObjectField::Null) => ValueInput::Borrowed(&NULL_VALUE),
        Some(ObjectField::Value(v)) => ValueInput::Borrowed(v),
        Some(other) => ValueInput::Owned(other.into_value()),
    }
}

pub(crate) struct WrappedFieldBase<'a> {
    pub(crate) field_name: &'a str,
    pub(crate) is_introspection: bool,
    pub(crate) resolver: Option<&'a Arc<dyn FieldResolver>>,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
}

impl DynFieldBase for WrappedFieldBase<'_> {
    fn resolve<'b>(&'b mut self, wctx: FieldWrapContext<'b>) -> ResolveFuture<'b> {
        if self.is_introspection
            && let Some(intro_val) = resolve_introspection_field(
                wctx.resolve.schema,
                &wctx.resolve.parent_type.name,
                self.field_name,
                wctx.resolve.parent,
                wctx.resolve.arguments,
            )
        {
            return ResolveFuture::ready_value(Ok(intro_val));
        }
        if let Some(resolver) = self.resolver {
            return resolver.resolve(wctx.resolve);
        }
        // A field path starts at a root object field (never an index), so
        // `path.len() == 1` iff `field_depth == 1`.
        let local_tree =
            RootFieldLocal::for_default_field(self.root_field_local, self.field_name, || {
                wctx.resolve.path.len()
            });
        ResolveFuture::Ready(
            crate::resolver::default_field_resolver(wctx.resolve.parent, self.field_name)
                .map(|v| ResolvedValue::with_local_updates(v, local_tree)),
        )
    }

    fn resolve_with_parent<'b>(
        &'b mut self,
        wctx: FieldWrapContext<'b>,
        parent: Value,
    ) -> ResolveFuture<'b> {
        if self.is_introspection
            && let Some(intro_val) = resolve_introspection_field(
                wctx.resolve.schema,
                &wctx.resolve.parent_type.name,
                self.field_name,
                &parent,
                wctx.resolve.arguments,
            )
        {
            return ResolveFuture::ready_value(Ok(intro_val));
        }
        if let Some(resolver) = self.resolver {
            let rctx = wctx.resolve.reborrow_with_parent(&parent);
            if let Some(fut) = resolver.resolve_detached_borrowed(rctx) {
                return fut;
            }
            return ResolveFuture::Pending(Box::pin(async move {
                let parent = parent;
                let rctx = wctx.resolve.reborrow_with_parent(&parent);
                resolver.resolve(rctx).await
            }));
        }
        let local_tree =
            RootFieldLocal::for_default_field(self.root_field_local, self.field_name, || {
                wctx.resolve.path.len()
            });
        ResolveFuture::Ready(
            crate::resolver::default_field_resolver_owned(parent, self.field_name)
                .map(|v| ResolvedValue::with_local_updates(v, local_tree)),
        )
    }
}

/// A wrapped field's deferred `on_field_end` hooks with what they report,
/// copied out of its [`WrappedFieldEntry`] (whose `base` the pending resolver
/// borrows) so they can run as soon as the field's resolver completes.
struct PendingFieldEnd<'a> {
    ends: DeferredFieldEnds,
    location: Option<SourceLocation>,
    field_def: &'a FieldDef,
    response_name: &'a str,
    has_custom_resolver: bool,
}

struct WrappedFieldEntry<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    location: Option<SourceLocation>,
    base: WrappedFieldBase<'a>,
}

/// Object-level field-wrapper execution path for concurrent selection sets:
/// moves/clones `parent_value` once per object (never per field), packs all
/// sibling field paths into one flat buffer, and completes synchronous
/// `FieldWrapper` + resolver results inline without per-field `Box::pin` or
/// `JoinAll`, while still driving async sibling resolvers and child
/// completions concurrently.
#[cold]
#[inline(never)]
#[allow(clippy::too_many_lines)]
fn execute_compiled_fields_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    collected: &[CollectedField<'a>],
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let parent_val = match parent_value {
        ValueInput::Owned(v) => v,
        ValueInput::Borrowed(v) => v.clone(),
    };
    let owned_local = local.clone();
    let saved_parent_path = path.to_saved();
    let parent_borrowed = saved_parent_path.as_slice();
    let stride = parent_borrowed.len() + 1;
    let n = collected.len();
    let mut flat_paths = Vec::with_capacity(n * stride);
    let mut entries = Vec::with_capacity(n);
    let mut any_args = false;
    for cf in collected {
        for &seg in parent_borrowed {
            match seg {
                BorrowedPathSeg::Field(name) => {
                    flat_paths.push(PathSegment::Field(name.to_owned()));
                }
                BorrowedPathSeg::Index(idx) => flat_paths.push(PathSegment::Index(idx)),
            }
        }
        flat_paths.push(PathSegment::Field(cf.response_name.to_owned()));
        if cf.field_def.is_some_and(|fd| !fd.arguments.is_empty()) {
            any_args = true;
        }
        entries.push(WrappedFieldEntry {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            child_selection: cf.child_selection.clone(),
            location: ctx.location(cf.nodes.first().span),
            base: WrappedFieldBase {
                field_name: cf.field_name,
                is_introspection: cf.is_introspection,
                resolver: cf.resolver,
                root_field_local: ctx.root_field_local,
            },
        });
    }

    StepResult::Pending(Box::pin(async move {
        type CoercedFieldArgs = Option<Result<OrderedMap<String, Value>, GraphQLError>>;
        let mut bubbled = false;
        let coerced_args: Option<Vec<CoercedFieldArgs>> = if any_args {
            let mut v = Vec::with_capacity(n);
            for entry in &entries {
                let Some(field_def) = entry.field_def else {
                    v.push(None);
                    continue;
                };
                if field_def.arguments.is_empty() {
                    v.push(None);
                    continue;
                }
                let field_node = entry.nodes.first();
                match coerce_argument_values(
                    ctx.schema,
                    &field_def.arguments,
                    &field_node.arguments,
                    ctx.variables,
                    ctx.source,
                ) {
                    Ok(args) => v.push(Some(Ok(args))),
                    Err(err) => v.push(Some(Err(*err))),
                }
            }
            Some(v)
        } else {
            None
        };

        let empty_args = EMPTY_ARGS;
        let mut result_map = OrderedMap::with_capacity(n);
        let mut pending_comp_slots: Vec<usize> = Vec::new();
        let mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>> = Vec::new();
        let mut pending_resolve_meta: Vec<(usize, usize, Option<PendingFieldEnd<'a>>)> = Vec::new();

        let resolved_vals = {
            let mut pending_resolves: Vec<
                BoxFuture<'_, Result<ResolvedValue, crate::error::FieldError>>,
            > = Vec::new();

            for (idx, entry) in entries.iter_mut().enumerate() {
                if ctx.is_cancelled() {
                    return Err(NullBubble);
                }
                let Some(field_def) = entry.field_def else {
                    continue;
                };
                let field_path_slice = &flat_paths[idx * stride..(idx + 1) * stride];
                let arguments: &OrderedMap<String, Value> = if field_def.arguments.is_empty() {
                    &empty_args
                } else if let Some(Some(res)) = coerced_args.as_ref().and_then(|v| v.get(idx)) {
                    match res {
                        Ok(args) => args,
                        Err(err_template) => {
                            let mut err = err_template.clone();
                            err.path = field_path_slice.to_vec();
                            if err.locations.is_empty()
                                && let Some(loc) = entry.location
                            {
                                err.locations.push(loc);
                            }
                            ctx.push_error(err);
                            if field_def.ty.is_non_null() {
                                bubbled = true;
                            } else if !bubbled {
                                result_map.push_unique(entry.response_name.to_owned(), Value::Null);
                            }
                            continue;
                        }
                    }
                } else {
                    &empty_args
                };
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: &parent_val,
                    parent_type: object_type,
                    field_def,
                    field_node: entry.nodes.first(),
                    field_nodes: entry.nodes.as_slice(),
                    arguments,
                    variables: ctx.variables,
                    path: field_path_slice,
                    data: ctx.data,
                    local_context: &owned_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                let has_custom_resolver = entry.base.resolver.is_some();
                let wrap_ctx = FieldWrapContext {
                    execution_id: ctx.execution_id,
                    response_name: entry.response_name,
                    has_custom_resolver,
                    resolve: rctx,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                match run_field_layer_root(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    ctx.field_cb_mask,
                    entry.location,
                    wrap_ctx,
                    &mut entry.base,
                ) {
                    (ResolveFuture::Ready(Ok(rv)), _)
                        if !matches!(entry.leaf_kind, LeafKind::NotLeaf)
                            && is_valid_leaf_fast(entry.leaf_kind, &rv.value) =>
                    {
                        if !bubbled {
                            result_map.push_unique(entry.response_name.to_owned(), rv.value);
                        }
                    }
                    (ResolveFuture::Ready(res), _) => {
                        let parent_node = PathNode::Saved(saved_parent_path.as_slice());
                        let mut field_path =
                            ExecPath::Lazy(PathNode::Field(&parent_node, entry.response_name));
                        let step = complete_wrapped_field_result(
                            ctx,
                            object_type,
                            field_def,
                            entry.field_name,
                            &entry.nodes,
                            entry.named_return_type,
                            entry.leaf_kind,
                            entry.child_selection.as_deref(),
                            entry.location,
                            &mut field_path,
                            &owned_local,
                            res,
                        );
                        match step {
                            StepResult::Ready(FieldOutcome::Value(val)) => {
                                if !bubbled {
                                    result_map.push_unique(entry.response_name.to_owned(), val);
                                }
                            }
                            StepResult::Ready(FieldOutcome::Omit) => {}
                            StepResult::Ready(FieldOutcome::NullBubble) => {
                                bubbled = true;
                            }
                            StepResult::Pending(fut) => {
                                let slot_idx = if bubbled {
                                    DISCARDED_SLOT
                                } else {
                                    let s = result_map.len();
                                    result_map
                                        .push_unique(entry.response_name.to_owned(), Value::Null);
                                    s
                                };
                                pending_comp_slots.push(slot_idx);
                                pending_comps.push(fut);
                            }
                        }
                    }
                    (ResolveFuture::Pending(fut), deferred) => {
                        let slot_idx = if bubbled {
                            DISCARDED_SLOT
                        } else {
                            let s = result_map.len();
                            result_map.push_unique(entry.response_name.to_owned(), Value::Null);
                            s
                        };
                        let end = deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: entry.location,
                            field_def,
                            response_name: entry.response_name,
                            has_custom_resolver,
                        });
                        pending_resolve_meta.push((slot_idx, idx, end));
                        pending_resolves.push(fut);
                    }
                }
            }

            // Each field's deferred `on_field_end` runs in the poll that
            // completes that field's resolver: a field's end is observed when
            // it completes, not when its slowest sibling does
            // (tests/field_end_states.rs).
            let mut end_field =
                |i: usize, res: &Result<ResolvedValue, crate::error::FieldError>| {
                    let (_, idx, end) = &mut pending_resolve_meta[i];
                    if let Some(end) = end.take() {
                        let field_path_slice = &flat_paths[*idx * stride..(*idx + 1) * stride];
                        end.ends.finish(
                            ctx.instrumentations,
                            ctx.request_states,
                            ctx.field_cb_mask,
                            end.location,
                            ctx.execution_id,
                            object_type,
                            end.field_def,
                            end.response_name,
                            end.has_custom_resolver,
                            field_path_slice,
                            ctx.data,
                            &owned_local,
                            ctx.extensions,
                            res,
                        );
                    }
                };
            if pending_resolves.is_empty() {
                Vec::new()
            } else if pending_comps.is_empty() {
                let mut res_join = JoinAll::new(pending_resolves);
                std::future::poll_fn(|cx| res_join.poll_with(cx, &mut end_field)).await
            } else {
                // Poll pending sibling resolves and already-started child
                // completions concurrently so DataLoader waves batch across both.
                let mut res_join = JoinAll::new(pending_resolves);
                let mut comp_join = JoinAll::new(std::mem::take(&mut pending_comps));
                let mut res_out = None;
                let mut comp_out = None;
                std::future::poll_fn(|cx| {
                    if res_out.is_none()
                        && let std::task::Poll::Ready(v) = res_join.poll_with(cx, &mut end_field)
                    {
                        res_out = Some(v);
                    }
                    if comp_out.is_none()
                        && let std::task::Poll::Ready(v) =
                            std::pin::Pin::new(&mut comp_join).poll(cx)
                    {
                        comp_out = Some(v);
                    }
                    if res_out.is_some() && comp_out.is_some() {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                })
                .await;
                let slots = std::mem::take(&mut pending_comp_slots);
                for (slot_idx, outcome) in slots.into_iter().zip(comp_out.unwrap()) {
                    match outcome {
                        FieldOutcome::Value(val) => {
                            if !bubbled && slot_idx != DISCARDED_SLOT {
                                result_map.set_value_at(slot_idx, val);
                            }
                        }
                        FieldOutcome::Omit => {}
                        FieldOutcome::NullBubble => bubbled = true,
                    }
                }
                res_out.unwrap()
            }
        };

        for ((slot_idx, idx, end), res) in pending_resolve_meta.into_iter().zip(resolved_vals) {
            debug_assert!(
                end.is_none(),
                "every field end ran when its field completed"
            );
            let entry = &entries[idx];
            let field_def = entry.field_def.expect("checked above");
            match res {
                Ok(rv)
                    if !matches!(entry.leaf_kind, LeafKind::NotLeaf)
                        && is_valid_leaf_fast(entry.leaf_kind, &rv.value) =>
                {
                    if !bubbled && slot_idx != DISCARDED_SLOT {
                        result_map.set_value_at(slot_idx, rv.value);
                    }
                }
                res => {
                    let parent_node = PathNode::Saved(saved_parent_path.as_slice());
                    let mut field_path =
                        ExecPath::Lazy(PathNode::Field(&parent_node, entry.response_name));
                    let step = complete_wrapped_field_result(
                        ctx,
                        object_type,
                        field_def,
                        entry.field_name,
                        &entry.nodes,
                        entry.named_return_type,
                        entry.leaf_kind,
                        entry.child_selection.as_deref(),
                        entry.location,
                        &mut field_path,
                        &owned_local,
                        res,
                    );
                    match step {
                        StepResult::Ready(FieldOutcome::Value(val)) => {
                            if !bubbled && slot_idx != DISCARDED_SLOT {
                                result_map.set_value_at(slot_idx, val);
                            }
                        }
                        StepResult::Ready(FieldOutcome::Omit) => {}
                        StepResult::Ready(FieldOutcome::NullBubble) => {
                            bubbled = true;
                        }
                        StepResult::Pending(fut) => {
                            pending_comp_slots.push(slot_idx);
                            pending_comps.push(fut);
                        }
                    }
                }
            }
        }

        if !pending_comps.is_empty() {
            let outcomes = JoinAll::new(pending_comps).await;
            for (slot_idx, outcome) in pending_comp_slots.into_iter().zip(outcomes) {
                match outcome {
                    FieldOutcome::Value(val) => {
                        if !bubbled && slot_idx != DISCARDED_SLOT {
                            result_map.set_value_at(slot_idx, val);
                        }
                    }
                    FieldOutcome::Omit => {}
                    FieldOutcome::NullBubble => bubbled = true,
                }
            }
        }

        if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        }
    }))
}

/// Field metadata shared across all elements of a list in
/// [`execute_list_objects_wrapped`], avoiding per-item copies of `CollectedField`.
struct WrappedFieldTemplate<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    location: Option<SourceLocation>,
    is_introspection: bool,
    resolver: Option<&'a Arc<dyn FieldResolver>>,
    /// `true` when this field needs no wrapper and no field callbacks, is a
    /// plain default property lookup with no arguments, and can be read
    /// directly from the parent object without entering `run_field_layer_root`.
    bypass_default: bool,
}

impl WrappedFieldTemplate<'_> {
    /// `true` when this field enters `run_field_layer_root` and therefore needs
    /// a path buffer and [`WrappedFieldBase`] entry.
    #[inline]
    const fn needs_wrapped_entry(&self) -> bool {
        self.field_def.is_some() && !self.bypass_default
    }
}

#[inline]
fn map_get_hinted<'m>(
    map: &'m OrderedMap<String, Value>,
    key: &str,
    hint: &mut usize,
) -> Option<&'m Value> {
    if let Some((k, v)) = map.get_index(*hint)
        && k.as_str() == key
    {
        return Some(v);
    }
    let (idx, v) = map.get_full(key)?;
    *hint = idx;
    Some(v)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn apply_wrapped_list_ready<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    list_borrowed: &[BorrowedPathSeg<'a>],
    item_idx: usize,
    item_local: &LocalContext,
    tpl: &WrappedFieldTemplate<'a>,
    field_def: &'a FieldDef,
    res: Result<ResolvedValue, crate::error::FieldError>,
    result_map: &mut OrderedMap<String, Value>,
    item_bubbled: &mut bool,
    pending_comp_meta: &mut Vec<(usize, usize)>,
    pending_comps: &mut Vec<BoxFuture<'a, FieldOutcome>>,
) {
    if let Ok(rv) = &res
        && !matches!(tpl.leaf_kind, LeafKind::NotLeaf)
        && is_valid_leaf_fast(tpl.leaf_kind, &rv.value)
    {
        if !*item_bubbled {
            let Ok(rv) = res else { unreachable!() };
            result_map.push_unique(tpl.response_name.to_owned(), rv.value);
        }
        return;
    }
    let list_node = PathNode::Saved(list_borrowed);
    let item_node = PathNode::Index(&list_node, item_idx);
    let mut field_path = ExecPath::Lazy(PathNode::Field(&item_node, tpl.response_name));
    let step = complete_wrapped_field_result(
        ctx,
        item_obj,
        field_def,
        tpl.field_name,
        &tpl.nodes,
        tpl.named_return_type,
        tpl.leaf_kind,
        tpl.child_selection.as_deref(),
        tpl.location,
        &mut field_path,
        item_local,
        res,
    );
    match step {
        StepResult::Ready(FieldOutcome::Value(val)) => {
            if !*item_bubbled {
                result_map.push_unique(tpl.response_name.to_owned(), val);
            }
        }
        StepResult::Ready(FieldOutcome::Omit) => {}
        StepResult::Ready(FieldOutcome::NullBubble) => {
            *item_bubbled = true;
        }
        StepResult::Pending(fut) => {
            let slot_idx = if *item_bubbled {
                DISCARDED_SLOT
            } else {
                let s = result_map.len();
                result_map.push_unique(tpl.response_name.to_owned(), Value::Null);
                s
            };
            pending_comp_meta.push((item_idx, slot_idx));
            pending_comps.push(fut);
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn resolve_bypass_default_list_field<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    list_borrowed: &[BorrowedPathSeg<'a>],
    item_idx: usize,
    parent_val: &Value,
    item_local: &LocalContext,
    tpl: &WrappedFieldTemplate<'a>,
    field_def: &'a FieldDef,
    hint: &mut usize,
    result_map: &mut OrderedMap<String, Value>,
    item_bubbled: &mut bool,
    pending_comp_meta: &mut Vec<(usize, usize)>,
    pending_comps: &mut Vec<BoxFuture<'a, FieldOutcome>>,
) {
    let raw_val = match parent_val {
        Value::Object(map) => map_get_hinted(map, tpl.field_name, hint)
            .cloned()
            .unwrap_or(Value::Null),
        Value::Typed(obj) => obj
            .field(tpl.field_name)
            .map_or(Value::Null, ObjectField::into_value),
        _ => Value::Null,
    };
    apply_wrapped_list_ready(
        ctx,
        item_obj,
        list_borrowed,
        item_idx,
        item_local,
        tpl,
        field_def,
        Ok(ResolvedValue::new(raw_val)),
        result_map,
        item_bubbled,
        pending_comp_meta,
        pending_comps,
    );
}

#[inline]
fn apply_list_comp_outcomes(
    out: &mut [Value],
    item_non_null: bool,
    list_bubbled: &mut bool,
    comp_meta: Vec<(usize, usize)>,
    outcomes: Vec<FieldOutcome>,
) {
    for ((item_idx, slot_idx), outcome) in comp_meta.into_iter().zip(outcomes) {
        match outcome {
            FieldOutcome::Value(val) => {
                if slot_idx != DISCARDED_SLOT
                    && let Value::Object(map) = &mut out[item_idx]
                {
                    map.set_value_at(slot_idx, val);
                }
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => {
                out[item_idx] = Value::Null;
                if item_non_null {
                    *list_bubbled = true;
                }
            }
        }
    }
}

/// List-level field-wrapper execution path: runs all `len` objects in a single
/// `Box::pin(async move { ... })`, sharing one `WrappedFieldTemplate` slice,
/// reusing `n` per-field path buffers while fields resolve synchronously (only
/// allocating `flat_paths` / `bases` for remaining fields if a field returns
/// `Pending`), bypassing unwrapped default fields when no field callbacks are
/// active, and sharing one `JoinAll` across the entire list instead of boxing
/// per element.
#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_list_objects_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    item_non_null: bool,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_span: ast::Span,
    collected: &[CollectedField<'a>],
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let parent_items: Vec<Value> = match result {
        ValueInput::Owned(Value::List(items)) => items,
        ValueInput::Borrowed(Value::List(items)) => items.clone(),
        _ => unreachable!("execute_list_objects_wrapped requires Value::List"),
    };
    let len = parent_items.len();
    let n = collected.len();
    let owned_local = local.clone();
    let resolved_item_locals: Option<Vec<Option<LocalContext>>> = item_locals.take().map(|arr| {
        let mut v = Vec::with_capacity(len);
        for slot in arr.into_vec() {
            v.push(slot.map(|tree| tree.split_for_value(&owned_local).0));
        }
        v
    });
    let saved_list_path = path.to_saved();
    let list_len = saved_list_path.as_slice().len();
    let stride = list_len + 2; // [list_path..., Index(i), Field(resp)]
    let field_depth = path.field_depth() + 1;

    let mut templates = Vec::with_capacity(n);
    let mut any_args = false;
    for cf in collected {
        let has_args = cf.field_def.is_some_and(|fd| !fd.arguments.is_empty());
        if has_args {
            any_args = true;
        }
        let is_wrapped = cf.field_def.is_some_and(|fd| {
            any_wrapper_wraps_field(
                ctx.instrumentations,
                ctx.request_states,
                ctx.field_mask,
                item_obj,
                fd,
                cf.resolver.is_some(),
                field_depth,
            )
        });
        let bypass_default = !is_wrapped
            && !ctx.has_field_callbacks
            && cf.resolver.is_none()
            && !cf.is_introspection
            && !has_args;
        templates.push(WrappedFieldTemplate {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            child_selection: cf.child_selection.clone(),
            location: ctx.location(cf.nodes.first().span),
            is_introspection: cf.is_introspection,
            resolver: cf.resolver,
            bypass_default,
        });
    }

    StepResult::Pending(Box::pin(async move {
        // Coerce each field's arguments ONCE for the whole list; if a field's
        // arguments fail coercion, record its error per non-null item below.
        type CoercedFieldArgs = Option<Result<OrderedMap<String, Value>, GraphQLError>>;
        let coerced_args: Option<Vec<CoercedFieldArgs>> = if any_args {
            let mut v = Vec::with_capacity(n);
            for tpl in &templates {
                let Some(field_def) = tpl.field_def else {
                    v.push(None);
                    continue;
                };
                if field_def.arguments.is_empty() {
                    v.push(None);
                    continue;
                }
                let field_node = tpl.nodes.first();
                match coerce_argument_values(
                    ctx.schema,
                    &field_def.arguments,
                    &field_node.arguments,
                    ctx.variables,
                    ctx.source,
                ) {
                    Ok(args) => v.push(Some(Ok(args))),
                    Err(err) => v.push(Some(Err(*err))),
                }
            }
            Some(v)
        } else {
            None
        };

        let empty_args = EMPTY_ARGS;
        let list_borrowed = saved_list_path.as_slice();
        let mut sync_paths: Vec<Vec<PathSegment>> = templates
            .iter()
            .map(|tpl| {
                if !tpl.needs_wrapped_entry() {
                    return Vec::new();
                }
                let mut p = Vec::with_capacity(stride);
                for &seg in list_borrowed {
                    match seg {
                        BorrowedPathSeg::Field(name) => {
                            p.push(PathSegment::Field(name.to_owned()));
                        }
                        BorrowedPathSeg::Index(idx) => p.push(PathSegment::Index(idx)),
                    }
                }
                p.push(PathSegment::Index(0));
                p.push(PathSegment::Field(tpl.response_name.to_owned()));
                p
            })
            .collect();
        let mut sync_bases: Vec<WrappedFieldBase<'a>> = templates
            .iter()
            .map(|tpl| WrappedFieldBase {
                field_name: tpl.field_name,
                is_introspection: tpl.is_introspection,
                resolver: tpl.resolver,
                root_field_local: ctx.root_field_local,
            })
            .collect();

        let mut slot_hints = SlotHints::new(n);
        let hints = slot_hints.as_mut_slice(n);

        let mut out: Vec<Value> = Vec::with_capacity(len);
        let mut list_bubbled = false;
        let mut pending_comp_meta: Vec<(usize, usize)> = Vec::new();
        let mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>> = Vec::new();

        for (item_idx, parent_val) in parent_items.iter().enumerate() {
            if parent_val.is_null() {
                if item_non_null {
                    let list_node = PathNode::Saved(list_borrowed);
                    let item_path = PathNode::Index(&list_node, item_idx);
                    push_non_null_error(
                        ctx,
                        parent_type_name,
                        field_name,
                        field_span,
                        item_path.to_vec(),
                    );
                    list_bubbled = true;
                }
                out.push(Value::Null);
                continue;
            }

            let item_local = resolved_item_locals
                .as_ref()
                .and_then(|v| v.get(item_idx))
                .and_then(Option::as_ref)
                .unwrap_or(&owned_local);
            let mut result_map = OrderedMap::with_capacity(n);
            let mut item_bubbled = false;

            for (f_idx, tpl) in templates.iter().enumerate() {
                let Some(field_def) = tpl.field_def else {
                    continue;
                };

                if tpl.bypass_default {
                    resolve_bypass_default_list_field(
                        ctx,
                        item_obj,
                        list_borrowed,
                        item_idx,
                        parent_val,
                        item_local,
                        tpl,
                        field_def,
                        &mut hints[f_idx],
                        &mut result_map,
                        &mut item_bubbled,
                        &mut pending_comp_meta,
                        &mut pending_comps,
                    );
                    continue;
                }

                sync_paths[f_idx][list_len] = PathSegment::Index(item_idx);
                let arguments: &OrderedMap<String, Value> = if field_def.arguments.is_empty() {
                    &empty_args
                } else if let Some(Some(res)) = coerced_args.as_ref().and_then(|v| v.get(f_idx)) {
                    match res {
                        Ok(args) => args,
                        Err(err_template) => {
                            let mut err = err_template.clone();
                            err.path.clone_from(&sync_paths[f_idx]);
                            if err.locations.is_empty()
                                && let Some(loc) = tpl.location
                            {
                                err.locations.push(loc);
                            }
                            ctx.push_error(err);
                            if field_def.ty.is_non_null() {
                                item_bubbled = true;
                            } else if !item_bubbled {
                                result_map.push_unique(tpl.response_name.to_owned(), Value::Null);
                            }
                            continue;
                        }
                    }
                } else {
                    &empty_args
                };

                let base = &mut sync_bases[f_idx];
                let has_custom_resolver = base.resolver.is_some();
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: parent_val,
                    parent_type: item_obj,
                    field_def,
                    field_node: tpl.nodes.first(),
                    field_nodes: tpl.nodes.as_slice(),
                    arguments,
                    variables: ctx.variables,
                    path: &sync_paths[f_idx],
                    data: ctx.data,
                    local_context: item_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                let wrap_ctx = FieldWrapContext {
                    execution_id: ctx.execution_id,
                    response_name: tpl.response_name,
                    has_custom_resolver,
                    resolve: rctx,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                match run_field_layer_root(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    ctx.field_cb_mask,
                    tpl.location,
                    wrap_ctx,
                    base,
                ) {
                    (ResolveFuture::Ready(res), _) => {
                        apply_wrapped_list_ready(
                            ctx,
                            item_obj,
                            list_borrowed,
                            item_idx,
                            item_local,
                            tpl,
                            field_def,
                            res,
                            &mut result_map,
                            &mut item_bubbled,
                            &mut pending_comp_meta,
                            &mut pending_comps,
                        );
                    }
                    (ResolveFuture::Pending(first_fut), first_deferred) => {
                        // First async field encountered: keep `sync_paths[f_idx]`
                        // and `sync_bases[f_idx]` borrowed by `first_fut`,
                        // allocate `flat_paths` / `bases` only for the
                        // remaining fields, drive all pending fields
                        // concurrently, and return directly.
                        let first_f_idx = f_idx;
                        let first_slot_idx = if item_bubbled {
                            DISCARDED_SLOT
                        } else {
                            let s = result_map.len();
                            result_map.push_unique(tpl.response_name.to_owned(), Value::Null);
                            s
                        };
                        let first_end = first_deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: tpl.location,
                            field_def,
                            response_name: tpl.response_name,
                            has_custom_resolver,
                        });

                        let active_per_item =
                            templates.iter().filter(|t| t.needs_wrapped_entry()).count();
                        let rem_non_null = parent_items[item_idx + 1..]
                            .iter()
                            .filter(|v| !v.is_null())
                            .count();
                        let rem_this_item = templates[first_f_idx + 1..]
                            .iter()
                            .filter(|t| t.needs_wrapped_entry())
                            .count();
                        let rem_total = rem_this_item + rem_non_null * active_per_item;

                        let mut flat_paths = Vec::with_capacity(rem_total * stride);
                        let mut bases = Vec::with_capacity(rem_total);
                        let push_entry =
                            |flat_paths: &mut Vec<PathSegment>,
                             bases: &mut Vec<WrappedFieldBase<'a>>,
                             idx: usize,
                             t: &WrappedFieldTemplate<'a>| {
                                for &seg in list_borrowed {
                                    match seg {
                                        BorrowedPathSeg::Field(name) => {
                                            flat_paths.push(PathSegment::Field(name.to_owned()));
                                        }
                                        BorrowedPathSeg::Index(i) => {
                                            flat_paths.push(PathSegment::Index(i));
                                        }
                                    }
                                }
                                flat_paths.push(PathSegment::Index(idx));
                                flat_paths.push(PathSegment::Field(t.response_name.to_owned()));
                                bases.push(WrappedFieldBase {
                                    field_name: t.field_name,
                                    is_introspection: t.is_introspection,
                                    resolver: t.resolver,
                                    root_field_local: ctx.root_field_local,
                                });
                            };
                        for t in &templates[first_f_idx + 1..] {
                            if t.needs_wrapped_entry() {
                                push_entry(&mut flat_paths, &mut bases, item_idx, t);
                            }
                        }
                        for (rem_item_idx, item) in
                            parent_items.iter().enumerate().skip(item_idx + 1)
                        {
                            if item.is_null() {
                                continue;
                            }
                            for t in &templates {
                                if t.needs_wrapped_entry() {
                                    push_entry(&mut flat_paths, &mut bases, rem_item_idx, t);
                                }
                            }
                        }

                        // Sentinel flat_idx meaning `&sync_paths[first_f_idx]`.
                        let first_sync_path: usize = usize::MAX;
                        let mut pending_resolve_meta: Vec<(
                            usize,
                            usize,
                            usize,
                            usize,
                            Option<PendingFieldEnd<'a>>,
                        )> = Vec::with_capacity(rem_total.min(64) + 1);
                        let resolved_vals = {
                            let mut pending_resolves: Vec<
                                BoxFuture<'_, Result<ResolvedValue, crate::error::FieldError>>,
                            > = Vec::with_capacity(rem_total.min(64) + 1);
                            pending_resolve_meta.push((
                                item_idx,
                                first_slot_idx,
                                first_f_idx,
                                first_sync_path,
                                first_end,
                            ));
                            pending_resolves.push(first_fut);

                            let mut base_cursor = 0usize;
                            let mut bases_iter = bases.iter_mut();
                            let mut cur_result_map = Some(result_map);
                            let mut cur_item_bubbled = item_bubbled;

                            for (cur_item_idx, cur_parent_val) in
                                parent_items.iter().enumerate().skip(item_idx)
                            {
                                let start_f = if cur_item_idx == item_idx {
                                    first_f_idx + 1
                                } else {
                                    0
                                };
                                if cur_item_idx != item_idx && cur_parent_val.is_null() {
                                    if item_non_null {
                                        let list_node = PathNode::Saved(list_borrowed);
                                        let item_path = PathNode::Index(&list_node, cur_item_idx);
                                        push_non_null_error(
                                            ctx,
                                            parent_type_name,
                                            field_name,
                                            field_span,
                                            item_path.to_vec(),
                                        );
                                        list_bubbled = true;
                                    }
                                    out.push(Value::Null);
                                    continue;
                                }

                                let cur_item_local = resolved_item_locals
                                    .as_ref()
                                    .and_then(|v| v.get(cur_item_idx))
                                    .and_then(Option::as_ref)
                                    .unwrap_or(&owned_local);
                                let mut rmap = cur_result_map
                                    .take()
                                    .unwrap_or_else(|| OrderedMap::with_capacity(n));
                                let mut ibubbled = if cur_item_idx == item_idx {
                                    cur_item_bubbled
                                } else {
                                    false
                                };
                                cur_item_bubbled = false;

                                for (cf_idx, ctpl) in templates.iter().enumerate().skip(start_f) {
                                    let Some(cfield_def) = ctpl.field_def else {
                                        continue;
                                    };
                                    if ctpl.bypass_default {
                                        resolve_bypass_default_list_field(
                                            ctx,
                                            item_obj,
                                            list_borrowed,
                                            cur_item_idx,
                                            cur_parent_val,
                                            cur_item_local,
                                            ctpl,
                                            cfield_def,
                                            &mut hints[cf_idx],
                                            &mut rmap,
                                            &mut ibubbled,
                                            &mut pending_comp_meta,
                                            &mut pending_comps,
                                        );
                                        continue;
                                    }

                                    let flat_idx = base_cursor;
                                    base_cursor += 1;
                                    let cbase = bases_iter
                                        .next()
                                        .expect("bases length matches remaining active fields");
                                    let field_path_slice =
                                        &flat_paths[flat_idx * stride..(flat_idx + 1) * stride];
                                    let carguments: &OrderedMap<String, Value> =
                                        if cfield_def.arguments.is_empty() {
                                            &empty_args
                                        } else if let Some(Some(res)) =
                                            coerced_args.as_ref().and_then(|v| v.get(cf_idx))
                                        {
                                            match res {
                                                Ok(args) => args,
                                                Err(err_template) => {
                                                    let mut err = err_template.clone();
                                                    err.path = field_path_slice.to_vec();
                                                    if err.locations.is_empty()
                                                        && let Some(loc) = ctpl.location
                                                    {
                                                        err.locations.push(loc);
                                                    }
                                                    ctx.push_error(err);
                                                    if cfield_def.ty.is_non_null() {
                                                        ibubbled = true;
                                                    } else if !ibubbled {
                                                        rmap.push_unique(
                                                            ctpl.response_name.to_owned(),
                                                            Value::Null,
                                                        );
                                                    }
                                                    continue;
                                                }
                                            }
                                        } else {
                                            &empty_args
                                        };

                                    let crctx = ResolveContext {
                                        schema: ctx.schema,
                                        parent: cur_parent_val,
                                        parent_type: item_obj,
                                        field_def: cfield_def,
                                        field_node: ctpl.nodes.first(),
                                        field_nodes: ctpl.nodes.as_slice(),
                                        arguments: carguments,
                                        variables: ctx.variables,
                                        path: field_path_slice,
                                        data: ctx.data,
                                        local_context: cur_item_local,
                                        operation: ctx.operation,
                                        fragments: ctx.fragments,
                                        errors: &ctx.errors,
                                        response_headers: &ctx.response_headers,
                                    };
                                    let chas_custom = cbase.resolver.is_some();
                                    let cwrap_ctx = FieldWrapContext {
                                        execution_id: ctx.execution_id,
                                        response_name: ctpl.response_name,
                                        has_custom_resolver: chas_custom,
                                        resolve: crctx,
                                        extensions: ctx.extensions,
                                        request_state: None,
                                    };
                                    match run_field_layer_root(
                                        ctx.instrumentations,
                                        ctx.request_states,
                                        ctx.field_mask,
                                        ctx.field_cb_mask,
                                        ctpl.location,
                                        cwrap_ctx,
                                        cbase,
                                    ) {
                                        (ResolveFuture::Ready(res), _) => {
                                            apply_wrapped_list_ready(
                                                ctx,
                                                item_obj,
                                                list_borrowed,
                                                cur_item_idx,
                                                cur_item_local,
                                                ctpl,
                                                cfield_def,
                                                res,
                                                &mut rmap,
                                                &mut ibubbled,
                                                &mut pending_comp_meta,
                                                &mut pending_comps,
                                            );
                                        }
                                        (ResolveFuture::Pending(fut), deferred) => {
                                            let slot_idx = if ibubbled {
                                                DISCARDED_SLOT
                                            } else {
                                                let s = rmap.len();
                                                rmap.push_unique(
                                                    ctpl.response_name.to_owned(),
                                                    Value::Null,
                                                );
                                                s
                                            };
                                            let end = deferred.map(|ends| PendingFieldEnd {
                                                ends,
                                                location: ctpl.location,
                                                field_def: cfield_def,
                                                response_name: ctpl.response_name,
                                                has_custom_resolver: chas_custom,
                                            });
                                            pending_resolve_meta.push((
                                                cur_item_idx,
                                                slot_idx,
                                                cf_idx,
                                                flat_idx,
                                                end,
                                            ));
                                            pending_resolves.push(fut);
                                        }
                                    }
                                }

                                if ibubbled {
                                    if item_non_null {
                                        list_bubbled = true;
                                    }
                                    out.push(Value::Null);
                                } else {
                                    out.push(Value::Object(rmap));
                                }
                            }
                            debug_assert_eq!(base_cursor, rem_total);
                            debug_assert!(bases_iter.next().is_none());

                            let mut end_field = |i: usize,
                                                 res: &Result<
                                ResolvedValue,
                                crate::error::FieldError,
                            >| {
                                let (e_item_idx, _, _, flat_idx, end) =
                                    &mut pending_resolve_meta[i];
                                if let Some(end) = end.take() {
                                    let field_path_slice: &[PathSegment] = if *flat_idx
                                        == first_sync_path
                                    {
                                        &sync_paths[first_f_idx]
                                    } else {
                                        &flat_paths[*flat_idx * stride..(*flat_idx + 1) * stride]
                                    };
                                    let e_item_local = resolved_item_locals
                                        .as_ref()
                                        .and_then(|v| v.get(*e_item_idx))
                                        .and_then(Option::as_ref)
                                        .unwrap_or(&owned_local);
                                    end.ends.finish(
                                        ctx.instrumentations,
                                        ctx.request_states,
                                        ctx.field_cb_mask,
                                        end.location,
                                        ctx.execution_id,
                                        item_obj,
                                        end.field_def,
                                        end.response_name,
                                        end.has_custom_resolver,
                                        field_path_slice,
                                        ctx.data,
                                        e_item_local,
                                        ctx.extensions,
                                        res,
                                    );
                                }
                            };
                            if pending_comps.is_empty() {
                                let mut res_join = JoinAll::new(pending_resolves);
                                std::future::poll_fn(|cx| res_join.poll_with(cx, &mut end_field))
                                    .await
                            } else {
                                let mut res_join = JoinAll::new(pending_resolves);
                                let mut comp_join =
                                    JoinAll::new(std::mem::take(&mut pending_comps));
                                let mut res_out = None;
                                let mut comp_out = None;
                                std::future::poll_fn(|cx| {
                                    if res_out.is_none()
                                        && let std::task::Poll::Ready(v) =
                                            res_join.poll_with(cx, &mut end_field)
                                    {
                                        res_out = Some(v);
                                    }
                                    if comp_out.is_none()
                                        && let std::task::Poll::Ready(v) =
                                            std::pin::Pin::new(&mut comp_join).poll(cx)
                                    {
                                        comp_out = Some(v);
                                    }
                                    if res_out.is_some() && comp_out.is_some() {
                                        std::task::Poll::Ready(())
                                    } else {
                                        std::task::Poll::Pending
                                    }
                                })
                                .await;
                                apply_list_comp_outcomes(
                                    &mut out,
                                    item_non_null,
                                    &mut list_bubbled,
                                    std::mem::take(&mut pending_comp_meta),
                                    comp_out.unwrap(),
                                );
                                res_out.unwrap()
                            }
                        };

                        for ((r_item_idx, slot_idx, rf_idx, _, end), res) in
                            pending_resolve_meta.into_iter().zip(resolved_vals)
                        {
                            debug_assert!(
                                end.is_none(),
                                "every field end ran when its field completed"
                            );
                            let rtpl = &templates[rf_idx];
                            let rfield_def = rtpl.field_def.expect("checked above");
                            match res {
                                Ok(rv)
                                    if !matches!(rtpl.leaf_kind, LeafKind::NotLeaf)
                                        && is_valid_leaf_fast(rtpl.leaf_kind, &rv.value) =>
                                {
                                    if slot_idx != DISCARDED_SLOT
                                        && let Value::Object(map) = &mut out[r_item_idx]
                                    {
                                        map.set_value_at(slot_idx, rv.value);
                                    }
                                }
                                res => {
                                    let list_node = PathNode::Saved(list_borrowed);
                                    let item_node = PathNode::Index(&list_node, r_item_idx);
                                    let mut field_path = ExecPath::Lazy(PathNode::Field(
                                        &item_node,
                                        rtpl.response_name,
                                    ));
                                    let r_item_local = resolved_item_locals
                                        .as_ref()
                                        .and_then(|v| v.get(r_item_idx))
                                        .and_then(Option::as_ref)
                                        .unwrap_or(&owned_local);
                                    let step = complete_wrapped_field_result(
                                        ctx,
                                        item_obj,
                                        rfield_def,
                                        rtpl.field_name,
                                        &rtpl.nodes,
                                        rtpl.named_return_type,
                                        rtpl.leaf_kind,
                                        rtpl.child_selection.as_deref(),
                                        rtpl.location,
                                        &mut field_path,
                                        r_item_local,
                                        res,
                                    );
                                    match step {
                                        StepResult::Ready(FieldOutcome::Value(val)) => {
                                            if slot_idx != DISCARDED_SLOT
                                                && let Value::Object(map) = &mut out[r_item_idx]
                                            {
                                                map.set_value_at(slot_idx, val);
                                            }
                                        }
                                        StepResult::Ready(FieldOutcome::Omit) => {}
                                        StepResult::Ready(FieldOutcome::NullBubble) => {
                                            out[r_item_idx] = Value::Null;
                                            if item_non_null {
                                                list_bubbled = true;
                                            }
                                        }
                                        StepResult::Pending(fut) => {
                                            pending_comp_meta.push((r_item_idx, slot_idx));
                                            pending_comps.push(fut);
                                        }
                                    }
                                }
                            }
                        }

                        if !pending_comps.is_empty() {
                            let outcomes = JoinAll::new(pending_comps).await;
                            apply_list_comp_outcomes(
                                &mut out,
                                item_non_null,
                                &mut list_bubbled,
                                pending_comp_meta,
                                outcomes,
                            );
                        }

                        return if list_bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::List(out))
                        };
                    }
                }
            }

            if item_bubbled {
                if item_non_null {
                    list_bubbled = true;
                }
                out.push(Value::Null);
            } else {
                out.push(Value::Object(result_map));
            }
        }

        if !pending_comps.is_empty() {
            let outcomes = JoinAll::new(pending_comps).await;
            apply_list_comp_outcomes(
                &mut out,
                item_non_null,
                &mut list_bubbled,
                pending_comp_meta,
                outcomes,
            );
        }

        if list_bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        }
    }))
}

#[allow(clippy::too_many_arguments)]
fn complete_wrapped_field_result<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    field_name: &'a str,
    nodes: &FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    location: Option<SourceLocation>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
) -> StepResult<'a, FieldOutcome> {
    let field_node = nodes.first();
    match resolved {
        Err(field_err) => {
            let gql_err = field_err.into_graphql_error(location, path.to_vec());
            ctx.push_error(gql_err);
            StepResult::Ready(if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            })
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if !matches!(leaf_kind, LeafKind::NotLeaf) {
                if is_valid_leaf_fast(leaf_kind, &raw_value) {
                    return StepResult::Ready(FieldOutcome::Value(raw_value));
                }
                if raw_value.is_null() {
                    if field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &parent_type.name,
                            field_name,
                            field_node.span,
                            path.to_vec(),
                        );
                        return StepResult::Ready(FieldOutcome::NullBubble);
                    }
                    return StepResult::Ready(FieldOutcome::Value(Value::Null));
                }
                let type_def = named_return_type.expect("leaf_kind implies named_return_type");
                return StepResult::Ready(match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err = err.into_graphql_error(location, path.to_vec());
                        ctx.push_error(gql_err);
                        if field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                });
            }
            match complete_value_step(
                ctx,
                &field_def.ty,
                &parent_type.name,
                field_name,
                nodes.as_slice(),
                named_return_type,
                precompiled_children,
                path,
                local,
                local_tree,
                ValueInput::Owned(raw_value),
            ) {
                StepResult::Ready(Ok(val)) => StepResult::Ready(FieldOutcome::Value(val)),
                StepResult::Ready(Err(NullBubble)) => StepResult::Ready(FieldOutcome::NullBubble),
                StepResult::Pending(fut) => StepResult::Pending(Box::pin(async move {
                    match fut.await {
                        Ok(val) => FieldOutcome::Value(val),
                        Err(NullBubble) => FieldOutcome::NullBubble,
                    }
                })),
            }
        }
    }
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn execute_field_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &Value,
    cf: &CollectedField<'a>,
    field_def: &'a FieldDef,
    arguments: OrderedMap<String, Value>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> FieldStep<'a> {
    let field_node = cf.nodes.first();
    let field_name = cf.field_name;
    let response_name = cf.response_name;
    let owned_parent = parent_value.clone();
    let owned_local = local.clone();
    let owned_path = path.to_vec();
    let saved_path = path.to_saved();
    let owned_nodes = cf.nodes.clone_ref();
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let is_introspection = cf.is_introspection;
    let resolver = cf.resolver;
    let location = ctx.location(field_node.span);
    FieldStep::PendingFuture(Box::pin(async move {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: &owned_parent,
            parent_type,
            field_def,
            field_node: owned_nodes.first(),
            field_nodes: owned_nodes.as_slice(),
            arguments: &arguments,
            variables: ctx.variables,
            path: &owned_path,
            data: ctx.data,
            local_context: &owned_local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        let has_custom_resolver = resolver.is_some();
        let wrap_ctx = FieldWrapContext {
            execution_id: ctx.execution_id,
            response_name,
            has_custom_resolver,
            resolve: rctx,
            extensions: ctx.extensions,
            request_state: None,
        };
        let mut base = WrappedFieldBase {
            field_name,
            is_introspection,
            resolver,
            root_field_local: ctx.root_field_local,
        };
        let (fut, deferred) = run_field_layer_root(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            ctx.field_cb_mask,
            location,
            wrap_ctx,
            &mut base,
        );
        let field_result = fut.await;
        if let Some(deferred) = deferred {
            deferred.finish(
                ctx.instrumentations,
                ctx.request_states,
                ctx.field_cb_mask,
                location,
                ctx.execution_id,
                parent_type,
                field_def,
                response_name,
                has_custom_resolver,
                &owned_path,
                ctx.data,
                &owned_local,
                ctx.extensions,
                &field_result,
            );
        }
        finish_resolved_saved_async(
            ctx,
            parent_type,
            field_def,
            response_name,
            field_name,
            owned_nodes,
            named_return_type,
            child_selection.as_deref(),
            saved_path,
            &owned_local,
            InstStates::None,
            field_result,
        )
        .await
    }))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn finish_resolved_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    inst_states: InstStates,
    resolved: Result<(ValueInput<'_>, Option<Box<LocalContextTree>>), crate::error::FieldError>,
) -> StepResult<'a, FieldOutcome> {
    let field_node = cf.nodes.first();
    match resolved {
        Err(field_err) => {
            let err_path = path.to_vec();
            let gql_err = field_err.into_graphql_error(ctx.location(field_node.span), err_path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: cf.response_name,
                    path: &gql_err.path,
                    has_custom_resolver: cf.resolver.is_some(),
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Err(&gql_err),
                );
            }
            ctx.push_error(gql_err);
            StepResult::Ready(if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            })
        }
        Ok((raw_value, local_tree)) => {
            if !matches!(inst_states, InstStates::None) {
                let p = path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: cf.resolver.is_some(),
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Ok(raw_value.as_ref()),
                );
            }

            // Ultra-fast path for leaf scalars & enums (most fields in any query!).
            if !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                if is_valid_leaf_fast(cf.leaf_kind, raw_value.as_ref()) {
                    return StepResult::Ready(FieldOutcome::Value(match raw_value {
                        ValueInput::Owned(v) => v,
                        ValueInput::Borrowed(v) => v.clone(),
                    }));
                }
                if raw_value.is_null() {
                    if field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &parent_type.name,
                            cf.field_name,
                            field_node.span,
                            path.to_vec(),
                        );
                        return StepResult::Ready(FieldOutcome::NullBubble);
                    }
                    return StepResult::Ready(FieldOutcome::Value(Value::Null));
                }
                let type_def = cf
                    .named_return_type
                    .expect("leaf_kind implies named_return_type");
                let serialized = match raw_value {
                    ValueInput::Owned(v) => serialize_leaf_value_owned(type_def, v),
                    ValueInput::Borrowed(v) => serialize_leaf_value(type_def, v),
                };
                return StepResult::Ready(match serialized {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err =
                            err.into_graphql_error(ctx.location(field_node.span), path.to_vec());
                        ctx.push_error(gql_err);
                        if field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                });
            }

            let precompiled_children = cf.child_selection.as_deref();
            match complete_value_step(
                ctx,
                &field_def.ty,
                &parent_type.name,
                cf.field_name,
                cf.nodes.as_slice(),
                cf.named_return_type,
                precompiled_children,
                path,
                local,
                local_tree,
                raw_value,
            ) {
                StepResult::Ready(Ok(val)) => StepResult::Ready(FieldOutcome::Value(val)),
                StepResult::Ready(Err(NullBubble)) => StepResult::Ready(FieldOutcome::NullBubble),
                StepResult::Pending(fut) => StepResult::Pending(Box::pin(async move {
                    match fut.await {
                        Ok(val) => FieldOutcome::Value(val),
                        Err(NullBubble) => FieldOutcome::NullBubble,
                    }
                })),
            }
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn finish_resolved_saved_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    response_name: &'a str,
    field_name: &'a str,
    field_nodes: FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    saved_path: SavedPath<'a>,
    local: &LocalContext,
    inst_states: InstStates,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
) -> FieldOutcome {
    let field_node = field_nodes.first();
    match resolved {
        Err(field_err) => {
            let err_path = saved_path.to_vec();
            let gql_err = field_err.into_graphql_error(ctx.location(field_node.span), err_path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name,
                    path: &gql_err.path,
                    has_custom_resolver: true,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Err(&gql_err),
                );
            }
            ctx.push_error(gql_err);
            if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            }
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if !matches!(inst_states, InstStates::None) {
                let path_vec = saved_path.to_vec();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name,
                    path: &path_vec,
                    has_custom_resolver: true,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Ok(&raw_value),
                );
            }

            // Leaf scalar / enum fast path (avoids entering `complete_value_step` & path setup).
            if let Some(type_def @ (TypeDef::Scalar(_) | TypeDef::Enum(_))) = named_return_type {
                if raw_value.is_null() {
                    if field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &parent_type.name,
                            field_name,
                            field_node.span,
                            saved_path.to_vec(),
                        );
                        return FieldOutcome::NullBubble;
                    }
                    return FieldOutcome::Value(Value::Null);
                }
                return match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err = err
                            .into_graphql_error(ctx.location(field_node.span), saved_path.to_vec());
                        ctx.push_error(gql_err);
                        if field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                };
            }

            let step = if ctx.has_field_hooks {
                let mut active = ActivePathBuf::from_saved(&saved_path);
                let mut exec_path = ExecPath::Active(&mut active);
                complete_value_step(
                    ctx,
                    &field_def.ty,
                    &parent_type.name,
                    field_name,
                    field_nodes.as_slice(),
                    named_return_type,
                    precompiled_children,
                    &mut exec_path,
                    local,
                    local_tree,
                    ValueInput::Owned(raw_value),
                )
            } else {
                let mut exec_path = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                complete_value_step(
                    ctx,
                    &field_def.ty,
                    &parent_type.name,
                    field_name,
                    field_nodes.as_slice(),
                    named_return_type,
                    precompiled_children,
                    &mut exec_path,
                    local,
                    local_tree,
                    ValueInput::Owned(raw_value),
                )
            };
            match step {
                StepResult::Ready(Ok(val)) => FieldOutcome::Value(val),
                StepResult::Ready(Err(NullBubble)) => FieldOutcome::NullBubble,
                StepResult::Pending(fut) => match fut.await {
                    Ok(val) => FieldOutcome::Value(val),
                    Err(NullBubble) => FieldOutcome::NullBubble,
                },
            }
        }
    }
}

#[inline]
pub(crate) fn push_non_null_error(
    ctx: &ExecCtx<'_>,
    parent_type_name: &str,
    field_name: &str,
    span: ast::Span,
    path: Vec<PathSegment>,
) {
    let mut err = GraphQLError::new(format!(
        "Cannot return null for non-nullable field {parent_type_name}.{field_name}."
    ))
    .with_path(path);
    if let Some(loc) = ctx.location(span) {
        err = err.with_location(loc);
    }
    ctx.push_error(err);
}

/// GraphQL spec Section 6.4.3 `CompleteValue`.
#[allow(clippy::too_many_arguments)]
fn complete_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    pre_resolved_named: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if let TypeRef::NonNull(inner) = return_type {
        if result.is_null() {
            push_non_null_error(
                ctx,
                parent_type_name,
                field_name,
                field_nodes[0].span,
                path.to_vec(),
            );
            return StepResult::Ready(Err(NullBubble));
        }
        return complete_non_null_value_step(
            ctx,
            inner,
            parent_type_name,
            field_name,
            field_nodes,
            pre_resolved_named,
            precompiled_children,
            path,
            local,
            local_tree,
            result,
        );
    }

    if result.is_null() {
        return StepResult::Ready(Ok(Value::Null));
    }

    match complete_non_null_value_step(
        ctx,
        return_type,
        parent_type_name,
        field_name,
        field_nodes,
        pre_resolved_named,
        precompiled_children,
        path,
        local,
        local_tree,
        result,
    ) {
        StepResult::Ready(Ok(val)) => StepResult::Ready(Ok(val)),
        StepResult::Ready(Err(NullBubble)) => StepResult::Ready(Ok(Value::Null)),
        StepResult::Pending(fut) => StepResult::Pending(Box::pin(async move {
            match fut.await {
                Ok(val) => Ok(val),
                Err(NullBubble) => Ok(Value::Null),
            }
        })),
    }
}

/// Complete a known-non-null runtime `result` against a nullable `List` or `Named`
/// type. Returns `Err(NullBubble)` when an error occurs (already recorded in `ctx`)
/// or when a non-null child bubbles up.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn complete_non_null_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    pre_resolved_named: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match return_type {
        TypeRef::NonNull(inner) => complete_non_null_value_step(
            ctx,
            inner,
            parent_type_name,
            field_name,
            field_nodes,
            pre_resolved_named,
            precompiled_children,
            path,
            local,
            local_tree,
            result,
        ),
        TypeRef::List(inner) => match local_tree {
            None => complete_list_step(
                ctx,
                inner,
                parent_type_name,
                field_name,
                field_nodes,
                precompiled_children,
                path,
                local,
                None,
                result,
            ),
            Some(tree) => {
                let (next_local, item_locals) = tree.split_for_value(local);
                complete_list_step(
                    ctx,
                    inner,
                    parent_type_name,
                    field_name,
                    field_nodes,
                    precompiled_children,
                    path,
                    &next_local,
                    item_locals,
                    result,
                )
            }
        },
        TypeRef::Named(type_name) => {
            let type_def = match pre_resolved_named {
                Some(td) => td,
                None => match ctx.schema.type_def(type_name) {
                    Some(td) => td,
                    None => return StepResult::Ready(Ok(Value::Null)),
                },
            };
            match type_def {
                TypeDef::Scalar(_) | TypeDef::Enum(_) => {
                    let serialized = match result {
                        ValueInput::Owned(v) => serialize_leaf_value_owned(type_def, v),
                        ValueInput::Borrowed(v) => serialize_leaf_value(type_def, v),
                    };
                    match serialized {
                        Ok(s) => StepResult::Ready(Ok(s)),
                        Err(err) => {
                            let gql_err = err.into_graphql_error(
                                ctx.location(field_nodes[0].span),
                                path.to_vec(),
                            );
                            ctx.push_error(gql_err);
                            StepResult::Ready(Err(NullBubble))
                        }
                    }
                }
                TypeDef::Object(obj_ty) => {
                    let owned_local = local_tree.map(|tree| tree.split_for_value(local).0);
                    let child_local = owned_local.as_ref().unwrap_or(local);
                    if let Some(compiled) = precompiled_children {
                        execute_compiled_fields_step(
                            ctx,
                            obj_ty,
                            result,
                            &compiled.fields,
                            compiled.mode,
                            compiled.all_leaves,
                            &mut [],
                            path,
                            child_local,
                            false,
                        )
                    } else {
                        with_sub_selection_sets(field_nodes, |sub_sets| {
                            execute_selection_set_step(
                                ctx,
                                obj_ty,
                                result,
                                sub_sets,
                                path,
                                child_local,
                                false,
                            )
                        })
                    }
                }
                TypeDef::Interface(_) | TypeDef::Union(_) => {
                    let concrete_obj = {
                        let val_ref = result.as_ref();
                        let Some(concrete_name) = ctx.resolve_abstract_type(type_name, val_ref)
                        else {
                            let mut err = GraphQLError::new(format!(
                                "Abstract type \"{type_name}\" must resolve to an Object type at runtime for field \"{parent_type_name}.{field_name}\"."
                            ))
                            .with_path(path.to_vec());
                            if let Some(loc) = ctx.location(field_nodes[0].span) {
                                err = err.with_location(loc);
                            }
                            ctx.push_error(err);
                            return StepResult::Ready(Err(NullBubble));
                        };

                        if !ctx.schema.is_possible_type(type_name, &concrete_name) {
                            let mut err = GraphQLError::new(format!(
                                "Runtime Object type \"{concrete_name}\" is not a possible type for \"{type_name}\"."
                            ))
                            .with_path(path.to_vec());
                            if let Some(loc) = ctx.location(field_nodes[0].span) {
                                err = err.with_location(loc);
                            }
                            ctx.push_error(err);
                            return StepResult::Ready(Err(NullBubble));
                        }

                        let Some(concrete_obj) = ctx
                            .schema
                            .type_def(&concrete_name)
                            .and_then(TypeDef::as_object)
                        else {
                            return StepResult::Ready(Ok(Value::Null));
                        };
                        concrete_obj
                    };

                    let owned_local = local_tree.map(|tree| tree.split_for_value(local).0);
                    let child_local = owned_local.as_ref().unwrap_or(local);
                    with_sub_selection_sets(field_nodes, |sub_sets| {
                        execute_selection_set_step(
                            ctx,
                            concrete_obj,
                            result,
                            sub_sets,
                            path,
                            child_local,
                            false,
                        )
                    })
                }
                TypeDef::InputObject(_) => StepResult::Ready(Ok(Value::Null)),
            }
        }
    }
}

/// Complete a list value, collecting object sub-selection fields ONCE across
/// all elements when the list's item type is a concrete [`ObjectType`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn complete_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    inner: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    precompiled_children: Option<&CompiledSelection<'a>>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let is_list = matches!(result.as_ref(), Value::List(_));
    if !is_list {
        let mut err = GraphQLError::new(format!(
            "Expected Iterable, but did not find one for field \"{parent_type_name}.{field_name}\"."
        ))
        .with_path(path.to_vec());
        if let Some(loc) = ctx.location(field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return StepResult::Ready(Err(NullBubble));
    }

    let len = match result.as_ref() {
        Value::List(items) => items.len(),
        _ => unreachable!(),
    };
    if len == 0 {
        return StepResult::Ready(Ok(Value::List(Vec::new())));
    }

    // Fast path: list of concrete Object items (`[Item]` or `[Item!]`) —
    // reuse precompiled fields when available, or collect & pre-resolve ONCE
    // for all `len` elements.
    let item_non_null = inner.is_non_null();
    let item_nullable_type = inner.nullable_type();
    if let TypeRef::Named(item_type_name) = item_nullable_type
        && let Some(item_type_def) = ctx.schema.type_def(item_type_name)
    {
        if let TypeDef::Object(item_obj) = item_type_def {
            let owned_collected;
            let (collected, mode, all_leaves, has_custom): (
                &[CollectedField<'a>],
                OwnedParentMode,
                bool,
                bool,
            ) = if let Some(compiled) = precompiled_children {
                (
                    &compiled.fields,
                    compiled.mode,
                    compiled.all_leaves,
                    compiled.has_custom,
                )
            } else {
                let mut c = with_sub_selection_sets(field_nodes, |sub_sets| {
                    collect_compiled_fields(ctx, item_obj, sub_sets)
                });
                precompile_object_children(ctx, &mut c, 8);
                let mode = classify_owned_parent_mode(&c, ctx.has_field_hooks);
                let all_leaves = is_all_leaves(&c);
                let has_custom = has_any_custom_resolver(&c);
                owned_collected = c;
                (&owned_collected, mode, all_leaves, has_custom)
            };

            let any_wrapped =
                any_collected_field_wrapped(ctx, item_obj, collected, path.field_depth() + 1);
            if any_wrapped && len > 1 && collected.len() > 1 {
                return execute_list_objects_wrapped(
                    ctx,
                    item_obj,
                    item_non_null,
                    parent_type_name,
                    field_name,
                    field_nodes[0].span,
                    collected,
                    path,
                    local,
                    item_locals,
                    result,
                );
            }
            let list_has_field_work = ctx.has_field_callbacks || any_wrapped;

            // When multiple list elements invoke custom resolvers, promote a lazy
            // path to a single string-pooled `ActivePathBuf` once before the loop so
            // `rctx.path` borrows zero-alloc across all elements. Conversely, when
            // no custom resolver and no instrumentation exist in this subtree,
            // downgrade an outer `ActivePathBuf` to a zero-overhead lazy path so
            // sibling leaf fields never push/pop strings.
            let mut list_active_buf = if len > 1 && has_custom {
                match path {
                    ExecPath::Lazy(node) => Some(ActivePathBuf::from_path_node(*node)),
                    ExecPath::Active(_) => None,
                }
            } else {
                None
            };
            let mut loop_path = if let Some(buf) = list_active_buf.as_mut() {
                ExecPath::Active(buf)
            } else if !has_custom && !list_has_field_work {
                match path {
                    ExecPath::Lazy(node) => ExecPath::Lazy(*node),
                    ExecPath::Active(buf) => {
                        ExecPath::Lazy(PathNode::Saved(buf.as_borrowed_slice()))
                    }
                }
            } else {
                path.reborrow()
            };

            let mut slot_hints = SlotHints::new(collected.len());
            let hints = slot_hints.as_mut_slice(collected.len());

            // Dedicated tight loop for owned lists of pure-leaf objects
            // (zero StepResult / FieldOutcome / InstStates / pending-Vec overhead).
            if matches!(mode, OwnedParentMode::AllDefault)
                && all_leaves
                && !list_has_field_work
                && let ValueInput::Owned(Value::List(mut items)) = result
            {
                let mut bubbled = false;
                let any_alias = collected.iter().any(|cf| cf.is_aliased);
                let has_cancel = ctx.cancellation.is_some();
                for (idx, slot) in items.iter_mut().enumerate() {
                    if has_cancel && idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
                        return StepResult::Ready(Err(NullBubble));
                    }
                    if let Value::Typed(parent_arc) = slot {
                        let res = loop_path.with_index(idx, |item_path| {
                            execute_all_leaf_fields_typed(
                                ctx, item_obj, parent_arc, collected, item_path,
                            )
                        });
                        if let Ok(val) = res {
                            *slot = val;
                        } else {
                            *slot = Value::Null;
                            if item_non_null {
                                bubbled = true;
                            }
                        }
                        continue;
                    }
                    if let Value::Object(parent_map) = slot {
                        let item_bubbled = loop_path.with_index(idx, |item_path| {
                            execute_all_leaf_map_in_place(
                                ctx, item_obj, parent_map, collected, hints, item_path, any_alias,
                            )
                        });
                        if item_bubbled {
                            *slot = Value::Null;
                            if item_non_null {
                                bubbled = true;
                            }
                        }
                        continue;
                    }
                    if slot.is_null() {
                        if item_non_null {
                            loop_path.with_index(idx, |item_path| {
                                push_non_null_error(
                                    ctx,
                                    parent_type_name,
                                    field_name,
                                    field_nodes[0].span,
                                    item_path.to_vec(),
                                );
                            });
                            bubbled = true;
                        }
                        continue;
                    }
                    let res =
                        loop_path.with_index(
                            idx,
                            |item_path| match execute_compiled_fields_borrowed(
                                ctx, item_obj, slot, collected, item_path, local, false,
                            ) {
                                StepResult::Ready(r) => r,
                                StepResult::Pending(_) => {
                                    unreachable!("AllDefault all-leaf objects never suspend")
                                }
                            },
                        );
                    if let Ok(val) = res {
                        *slot = val;
                    } else {
                        *slot = Value::Null;
                        if item_non_null {
                            bubbled = true;
                        }
                    }
                }
                return StepResult::Ready(if bubbled {
                    Err(NullBubble)
                } else {
                    Ok(Value::List(items))
                });
            }

            // Dedicated tight loop for borrowed lists of pure-leaf objects
            // (e.g. a list inside a shared `Value::object` parent): projects
            // `SharedSlice` items with zero per-item heap allocations.
            if matches!(mode, OwnedParentMode::AllDefault)
                && all_leaves
                && !list_has_field_work
                && let ValueInput::Borrowed(Value::List(items_slice)) = result
            {
                return StepResult::Ready(complete_borrowed_all_leaf_list(
                    ctx,
                    item_obj,
                    item_non_null,
                    parent_type_name,
                    field_name,
                    field_nodes[0].span,
                    collected,
                    hints,
                    &mut loop_path,
                    local,
                    items_slice,
                ));
            }

            // Flat list-level async detached field resolution for owned lists of
            // `HybridCustomAndDefault` objects (e.g. DataLoader / async field on
            // every item): avoids allocating one `Box::pin` continuation per item
            // and polls all detached resolver futures in a single `JoinAll`.
            if matches!(mode, OwnedParentMode::HybridCustomAndDefault)
                && !ctx.has_field_hooks
                && !list_has_field_work
                && let ValueInput::Owned(Value::List(mut items)) = result
            {
                let mut bubbled = false;
                let mut detached_futs: Vec<
                    BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
                > = Vec::new();
                let mut detached_meta: Vec<PendingListDetached<'a>> = Vec::new();
                let mut pending_slots: Vec<usize> = Vec::new();
                let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

                for (idx, slot) in items.iter_mut().enumerate() {
                    if ctx.is_cancelled() {
                        return StepResult::Ready(Err(NullBubble));
                    }
                    let item = std::mem::replace(slot, Value::Null);
                    let item_local_owned = item_locals
                        .as_mut()
                        .and_then(|arr| arr.get_mut(idx))
                        .and_then(Option::take)
                        .map(|tree| tree.split_for_value(local).0);
                    let item_local = item_local_owned.as_ref().unwrap_or(local);
                    let hybrid = loop_path.with_index(idx, |item_path| {
                        if let Value::Typed(parent_arc) = item {
                            return execute_compiled_fields_hybrid_typed_raw(
                                ctx, item_obj, parent_arc, collected, item_path, item_local,
                            );
                        }
                        if let Value::Object(parent_map) = item {
                            return execute_compiled_fields_hybrid_owned_raw(
                                ctx, item_obj, parent_map, collected, hints, item_path, item_local,
                            );
                        }
                        if item.is_null() {
                            if item_non_null {
                                push_non_null_error(
                                    ctx,
                                    parent_type_name,
                                    field_name,
                                    field_nodes[0].span,
                                    item_path.to_vec(),
                                );
                                return HybridStep::Ready(Err(NullBubble));
                            }
                            return HybridStep::Ready(Ok(Value::Null));
                        }
                        execute_compiled_fields_borrowed_parallel_raw(
                            ctx, item_obj, &item, collected, item_path, item_local,
                        )
                    });
                    match hybrid {
                        HybridStep::Ready(Ok(val)) => *slot = val,
                        HybridStep::Ready(Err(NullBubble)) => {
                            if item_non_null {
                                bubbled = true;
                            }
                        }
                        HybridStep::OneDetached {
                            result_map,
                            bubbled: item_bubbled,
                            slot_idx,
                            pending,
                        } => {
                            if detached_futs.is_empty() && len > 1 {
                                detached_futs.reserve(len - idx);
                                detached_meta.reserve(len - idx);
                            }
                            let (fut, meta) = PendingListDetached::from_parts(
                                idx,
                                result_map,
                                item_bubbled,
                                slot_idx,
                                pending,
                            );
                            detached_futs.push(fut);
                            detached_meta.push(meta);
                        }
                        HybridStep::Pending(fut) => {
                            pending_slots.push(idx);
                            pending_futs.push(fut);
                        }
                    }
                }

                if detached_futs.is_empty() {
                    return finalize_list_results(
                        items,
                        bubbled,
                        item_non_null,
                        pending_slots,
                        pending_futs,
                    );
                }

                return finalize_list_detached(
                    ctx,
                    items,
                    bubbled,
                    item_non_null,
                    detached_futs,
                    detached_meta,
                    pending_slots,
                    pending_futs,
                );
            }

            let mut bubbled = false;
            let mut pending_slots: Vec<usize> = Vec::new();
            let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

            match result {
                ValueInput::Owned(Value::List(mut items)) => {
                    // Reuse the owned `Vec<Value>` in place (zero list buffer allocation).
                    for (idx, slot) in items.iter_mut().enumerate() {
                        if ctx.is_cancelled() {
                            return StepResult::Ready(Err(NullBubble));
                        }
                        let item = std::mem::replace(slot, Value::Null);
                        let item_local_owned = item_locals
                            .as_mut()
                            .and_then(|arr| arr.get_mut(idx))
                            .and_then(Option::take)
                            .map(|tree| tree.split_for_value(local).0);
                        let item_local = item_local_owned.as_ref().unwrap_or(local);
                        let item_step = loop_path.with_index(idx, |item_path| {
                            if item.is_null() {
                                if item_non_null {
                                    push_non_null_error(
                                        ctx,
                                        parent_type_name,
                                        field_name,
                                        field_nodes[0].span,
                                        item_path.to_vec(),
                                    );
                                    return StepResult::Ready(Err(NullBubble));
                                }
                                return StepResult::Ready(Ok(Value::Null));
                            }
                            execute_compiled_fields_step(
                                ctx,
                                item_obj,
                                ValueInput::Owned(item),
                                collected,
                                mode,
                                all_leaves,
                                hints,
                                item_path,
                                item_local,
                                false,
                            )
                        });

                        match item_step {
                            StepResult::Ready(Ok(val)) => *slot = val,
                            StepResult::Ready(Err(NullBubble)) => {
                                if item_non_null {
                                    bubbled = true;
                                }
                            }
                            StepResult::Pending(fut) => {
                                pending_slots.push(idx);
                                pending_futs.push(fut);
                            }
                        }
                    }
                    return finalize_list_results(
                        items,
                        bubbled,
                        item_non_null,
                        pending_slots,
                        pending_futs,
                    );
                }
                ValueInput::Borrowed(Value::List(items_slice)) => {
                    let use_flat_detached = !ctx.has_field_hooks
                        && !list_has_field_work
                        && (matches!(mode, OwnedParentMode::HybridCustomAndDefault)
                            || (collected.len() > 1 && has_custom));
                    return complete_borrowed_object_list(
                        ctx,
                        item_obj,
                        item_non_null,
                        parent_type_name,
                        field_name,
                        field_nodes[0].span,
                        collected,
                        mode,
                        all_leaves,
                        use_flat_detached,
                        hints,
                        &mut loop_path,
                        local,
                        item_locals,
                        items_slice,
                    );
                }
                _ => unreachable!(),
            }
        }

        // Fast path: list of Interface or Union items (e.g. federation `[_Entity]!`) —
        // compile and cache each concrete object type's fields once across the list,
        // reuse the owned `Vec<Value>` in place, and lazily promote `ActivePathBuf`
        // if any seen member has a custom resolver.
        if matches!(item_type_def, TypeDef::Interface(_) | TypeDef::Union(_)) {
            return complete_abstract_list_step(
                ctx,
                item_type_name,
                item_non_null,
                parent_type_name,
                field_name,
                field_nodes,
                path,
                local,
                item_locals,
                result,
            );
        }
    }

    // General list completion (scalars, enums, nested lists, interfaces, unions).
    let pre_resolved_item = match item_nullable_type {
        TypeRef::Named(tname) => ctx.schema.type_def(tname),
        _ => None,
    };
    let mut out = Vec::with_capacity(len);
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    match result {
        ValueInput::Owned(Value::List(items)) => {
            for (idx, item) in items.into_iter().enumerate() {
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(Box::new);
                let item_step = path.with_index(idx, |item_path| {
                    complete_value_step(
                        ctx,
                        inner,
                        parent_type_name,
                        field_name,
                        field_nodes,
                        pre_resolved_item,
                        precompiled_children,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Owned(item),
                    )
                });
                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        bubbled = true;
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
        }
        ValueInput::Borrowed(Value::List(items)) => {
            for (idx, item) in items.iter().enumerate() {
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(Box::new);
                let item_step = path.with_index(idx, |item_path| {
                    complete_value_step(
                        ctx,
                        inner,
                        parent_type_name,
                        field_name,
                        field_nodes,
                        pre_resolved_item,
                        precompiled_children,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Borrowed(item),
                    )
                });
                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        bubbled = true;
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
        }
        _ => unreachable!(),
    }

    finalize_list_results(out, bubbled, true, pending_slots, pending_futs)
}

/// Pre-compiled selection set for one concrete object member of an interface
/// or union list (e.g. federation `[_Entity]!`), built at most once per
/// distinct concrete type in the list.
struct CompiledAbstractMember<'a> {
    object_type: &'a ObjectType,
    collected: Vec<CollectedField<'a>>,
    mode: OwnedParentMode,
    all_leaves: bool,
    has_custom: bool,
    hints: SlotHints,
}

enum AbstractMemberResolution {
    Member(usize),
    Null,
    Error,
}

#[allow(clippy::too_many_arguments)]
fn resolve_abstract_list_member<'a>(
    ctx: &'a ExecCtx<'a>,
    abstract_type_name: &'a str,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    item_path: &ExecPath<'_, '_, 'a>,
    val_ref: &Value,
    cache: &mut Vec<CompiledAbstractMember<'a>>,
    last_idx: &mut usize,
) -> AbstractMemberResolution {
    let Some(concrete_name) = ctx.resolve_abstract_type(abstract_type_name, val_ref) else {
        let mut err = GraphQLError::new(format!(
            "Abstract type \"{abstract_type_name}\" must resolve to an Object type at runtime for field \"{parent_type_name}.{field_name}\"."
        ))
        .with_path(item_path.to_vec());
        if let Some(loc) = ctx.location(field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return AbstractMemberResolution::Error;
    };

    if let Some(last) = cache.get(*last_idx)
        && last.object_type.name == concrete_name.as_ref()
    {
        return AbstractMemberResolution::Member(*last_idx);
    }
    if let Some(idx) = cache
        .iter()
        .position(|m| m.object_type.name == concrete_name.as_ref())
    {
        *last_idx = idx;
        return AbstractMemberResolution::Member(idx);
    }

    if !ctx
        .schema
        .is_possible_type(abstract_type_name, &concrete_name)
    {
        let mut err = GraphQLError::new(format!(
            "Runtime Object type \"{concrete_name}\" is not a possible type for \"{abstract_type_name}\"."
        ))
        .with_path(item_path.to_vec());
        if let Some(loc) = ctx.location(field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return AbstractMemberResolution::Error;
    }

    let Some(concrete_obj) = ctx
        .schema
        .type_def(&concrete_name)
        .and_then(TypeDef::as_object)
    else {
        return AbstractMemberResolution::Null;
    };

    let mut collected = with_sub_selection_sets(field_nodes, |sub_sets| {
        collect_compiled_fields(ctx, concrete_obj, sub_sets)
    });
    precompile_object_children(ctx, &mut collected, 8);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&collected);
    let has_custom = has_any_custom_resolver(&collected);
    let hints = SlotHints::new(collected.len());
    let idx = cache.len();
    cache.push(CompiledAbstractMember {
        object_type: concrete_obj,
        collected,
        mode,
        all_leaves,
        has_custom,
        hints,
    });
    *last_idx = idx;
    AbstractMemberResolution::Member(idx)
}

#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_abstract_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    abstract_type_name: &'a str,
    item_non_null: bool,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let mut cache: Vec<CompiledAbstractMember<'a>> = Vec::new();
    let mut last_idx = 0usize;
    let mut list_active_buf: Option<ActivePathBuf<'_>> = None;
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    match result {
        ValueInput::Owned(Value::List(mut items)) => {
            let len = items.len();
            for (idx, slot) in items.iter_mut().enumerate() {
                let item = std::mem::replace(slot, Value::Null);
                if item.is_null() {
                    if item_non_null {
                        let err_path = if let Some(buf) = list_active_buf.as_mut() {
                            ExecPath::Active(buf).with_index(idx, |p| p.to_vec())
                        } else {
                            path.with_index(idx, |p| p.to_vec())
                        };
                        push_non_null_error(
                            ctx,
                            parent_type_name,
                            field_name,
                            field_nodes[0].span,
                            err_path,
                        );
                        bubbled = true;
                    }
                    continue;
                }

                let resolved = {
                    let mut p = if let Some(buf) = list_active_buf.as_mut() {
                        ExecPath::Active(buf)
                    } else {
                        path.reborrow()
                    };
                    p.with_index(idx, |item_path| {
                        resolve_abstract_list_member(
                            ctx,
                            abstract_type_name,
                            parent_type_name,
                            field_name,
                            field_nodes,
                            item_path,
                            &item,
                            &mut cache,
                            &mut last_idx,
                        )
                    })
                };

                let member_idx = match resolved {
                    AbstractMemberResolution::Member(m) => m,
                    AbstractMemberResolution::Null => continue,
                    AbstractMemberResolution::Error => {
                        if item_non_null {
                            bubbled = true;
                        }
                        continue;
                    }
                };

                if len > 1
                    && list_active_buf.is_none()
                    && cache[member_idx].has_custom
                    && let ExecPath::Lazy(node) = *path
                {
                    list_active_buf = Some(ActivePathBuf::from_path_node(node));
                }

                let member = &mut cache[member_idx];
                let n = member.collected.len();
                let hints = member.hints.as_mut_slice(n);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let item_step = if let Some(buf) = list_active_buf.as_mut() {
                    ExecPath::Active(buf).with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Owned(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                } else {
                    path.with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Owned(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                };

                match item_step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        if item_non_null {
                            bubbled = true;
                        }
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(idx);
                        pending_futs.push(fut);
                    }
                }
            }
            finalize_list_results(items, bubbled, item_non_null, pending_slots, pending_futs)
        }
        ValueInput::Borrowed(Value::List(items_slice)) => {
            let len = items_slice.len();
            let mut out = Vec::with_capacity(len);
            for (idx, item) in items_slice.iter().enumerate() {
                if item.is_null() {
                    if item_non_null {
                        let err_path = if let Some(buf) = list_active_buf.as_mut() {
                            ExecPath::Active(buf).with_index(idx, |p| p.to_vec())
                        } else {
                            path.with_index(idx, |p| p.to_vec())
                        };
                        push_non_null_error(
                            ctx,
                            parent_type_name,
                            field_name,
                            field_nodes[0].span,
                            err_path,
                        );
                        bubbled = true;
                    }
                    out.push(Value::Null);
                    continue;
                }

                let resolved = {
                    let mut p = if let Some(buf) = list_active_buf.as_mut() {
                        ExecPath::Active(buf)
                    } else {
                        path.reborrow()
                    };
                    p.with_index(idx, |item_path| {
                        resolve_abstract_list_member(
                            ctx,
                            abstract_type_name,
                            parent_type_name,
                            field_name,
                            field_nodes,
                            item_path,
                            item,
                            &mut cache,
                            &mut last_idx,
                        )
                    })
                };

                let member_idx = match resolved {
                    AbstractMemberResolution::Member(m) => m,
                    AbstractMemberResolution::Null => {
                        out.push(Value::Null);
                        continue;
                    }
                    AbstractMemberResolution::Error => {
                        if item_non_null {
                            bubbled = true;
                        }
                        out.push(Value::Null);
                        continue;
                    }
                };

                if len > 1
                    && list_active_buf.is_none()
                    && cache[member_idx].has_custom
                    && let ExecPath::Lazy(node) = *path
                {
                    list_active_buf = Some(ActivePathBuf::from_path_node(node));
                }

                let member = &mut cache[member_idx];
                let n = member.collected.len();
                let hints = member.hints.as_mut_slice(n);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let item_step = if let Some(buf) = list_active_buf.as_mut() {
                    ExecPath::Active(buf).with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Borrowed(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                } else {
                    path.with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Borrowed(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                };

                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        if item_non_null {
                            bubbled = true;
                        }
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
            finalize_list_results(out, bubbled, item_non_null, pending_slots, pending_futs)
        }
        _ => unreachable!(),
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_borrowed_all_leaf_list<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    item_non_null: bool,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_span: ast::Span,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    items_slice: &[Value],
) -> Result<Value, NullBubble> {
    let mut out = Vec::with_capacity(items_slice.len());
    let mut bubbled = false;
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    let has_cancel = ctx.cancellation.is_some();
    for (idx, item) in items_slice.iter().enumerate() {
        if has_cancel && idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
            return Err(NullBubble);
        }
        if let Value::Object(parent_map) = item {
            let res = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_fields_borrowed(
                    ctx, item_obj, parent_map, collected, hints, item_path, any_alias,
                )
            });
            if let Ok(val) = res {
                out.push(val);
            } else {
                out.push(Value::Null);
                if item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if let Value::Typed(parent_arc) = item {
            let mut arc_clone = Arc::clone(parent_arc);
            let res = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_fields_typed(ctx, item_obj, &mut arc_clone, collected, item_path)
            });
            if let Ok(val) = res {
                out.push(val);
            } else {
                out.push(Value::Null);
                if item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if item.is_null() {
            if item_non_null {
                loop_path.with_index(idx, |item_path| {
                    push_non_null_error(
                        ctx,
                        parent_type_name,
                        field_name,
                        field_span,
                        item_path.to_vec(),
                    );
                });
                bubbled = true;
            }
            out.push(Value::Null);
            continue;
        }
        let res = loop_path.with_index(idx, |item_path| {
            match execute_compiled_fields_borrowed(
                ctx, item_obj, item, collected, item_path, local, false,
            ) {
                StepResult::Ready(r) => r,
                StepResult::Pending(_) => {
                    unreachable!("AllDefault all-leaf objects never suspend")
                }
            }
        });
        if let Ok(val) = res {
            out.push(val);
        } else {
            out.push(Value::Null);
            if item_non_null {
                bubbled = true;
            }
        }
    }
    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(out))
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_borrowed_object_list<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    item_non_null: bool,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_span: ast::Span,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    use_flat_detached: bool,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    items_slice: &[Value],
) -> StepResult<'a, Result<Value, NullBubble>> {
    let len = items_slice.len();
    let mut out = Vec::with_capacity(len);
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();
    let mut detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>> =
        Vec::new();
    let mut detached_meta: Vec<PendingListDetached<'a>> = Vec::new();

    for (idx, item) in items_slice.iter().enumerate() {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let item_local_owned = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(idx))
            .and_then(Option::take)
            .map(|tree| tree.split_for_value(local).0);
        let item_local = item_local_owned.as_ref().unwrap_or(local);
        if use_flat_detached && !item.is_null() {
            let hybrid = loop_path.with_index(idx, |item_path| {
                if matches!(mode, OwnedParentMode::HybridCustomAndDefault) {
                    if let Value::Object(parent_map) = item {
                        return execute_compiled_fields_hybrid_borrowed_raw(
                            ctx, item_obj, item, parent_map, collected, hints, item_path,
                            item_local,
                        );
                    }
                    if let Value::Typed(parent_arc) = item {
                        return execute_compiled_fields_hybrid_typed_raw(
                            ctx,
                            item_obj,
                            Arc::clone(parent_arc),
                            collected,
                            item_path,
                            item_local,
                        );
                    }
                }
                execute_compiled_fields_borrowed_parallel_raw(
                    ctx, item_obj, item, collected, item_path, item_local,
                )
            });
            match hybrid {
                HybridStep::Ready(Ok(val)) => out.push(val),
                HybridStep::Ready(Err(NullBubble)) => {
                    if item_non_null {
                        bubbled = true;
                    }
                    out.push(Value::Null);
                }
                HybridStep::OneDetached {
                    result_map,
                    bubbled: item_bubbled,
                    slot_idx,
                    pending,
                } => {
                    if detached_futs.is_empty() && len > 1 {
                        detached_futs.reserve(len - idx);
                        detached_meta.reserve(len - idx);
                    }
                    let (fut, meta) = PendingListDetached::from_parts(
                        out.len(),
                        result_map,
                        item_bubbled,
                        slot_idx,
                        pending,
                    );
                    out.push(Value::Null);
                    detached_futs.push(fut);
                    detached_meta.push(meta);
                }
                HybridStep::Pending(fut) => {
                    pending_slots.push(out.len());
                    out.push(Value::Null);
                    pending_futs.push(fut);
                }
            }
            continue;
        }
        let item_step = loop_path.with_index(idx, |item_path| {
            if item.is_null() {
                if item_non_null {
                    push_non_null_error(
                        ctx,
                        parent_type_name,
                        field_name,
                        field_span,
                        item_path.to_vec(),
                    );
                    return StepResult::Ready(Err(NullBubble));
                }
                return StepResult::Ready(Ok(Value::Null));
            }
            execute_compiled_fields_step(
                ctx,
                item_obj,
                ValueInput::Borrowed(item),
                collected,
                mode,
                all_leaves,
                hints,
                item_path,
                item_local,
                false,
            )
        });

        match item_step {
            StepResult::Ready(Ok(val)) => out.push(val),
            StepResult::Ready(Err(NullBubble)) => {
                if item_non_null {
                    bubbled = true;
                }
                out.push(Value::Null);
            }
            StepResult::Pending(fut) => {
                pending_slots.push(out.len());
                out.push(Value::Null);
                pending_futs.push(fut);
            }
        }
    }
    if !detached_futs.is_empty() {
        return finalize_list_detached(
            ctx,
            out,
            bubbled,
            item_non_null,
            detached_futs,
            detached_meta,
            pending_slots,
            pending_futs,
        );
    }
    finalize_list_results(out, bubbled, item_non_null, pending_slots, pending_futs)
}

/// Cold fallback for lists that mix 1-detached items with multi-pending items:
/// merges both into a single list-index-ordered [`JoinAll`] so error order
/// matches [`finalize_list_results`] regardless of parent representation.
#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn finalize_list_mixed_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    items: Vec<Value>,
    bubbled: bool,
    item_non_null: bool,
    detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>>,
    detached_meta: Vec<PendingListDetached<'a>>,
    pending_slots: Vec<usize>,
    pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let total = detached_futs.len() + pending_futs.len();
    let mut merged_slots = Vec::with_capacity(total);
    let mut merged_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::with_capacity(total);

    let mut det_iter = detached_meta.into_iter().zip(detached_futs).peekable();
    let mut pen_iter = pending_slots.into_iter().zip(pending_futs).peekable();

    while det_iter.peek().is_some() || pen_iter.peek().is_some() {
        let take_det = match (det_iter.peek(), pen_iter.peek()) {
            (Some((meta, _)), Some((slot, _))) => meta.list_idx < *slot,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if take_det {
            let (mut meta, fut) = det_iter.next().expect("peeked Some");
            merged_slots.push(meta.list_idx);
            merged_futs.push(Box::pin(async move {
                let res = fut.await;
                let mut path_buf: Option<ActivePathBuf<'a>> = None;
                let step = complete_detached_field_step(ctx, &meta, res, &mut path_buf);
                drop(path_buf);
                let outcome = match step {
                    StepResult::Ready(r) => r,
                    StepResult::Pending(child_fut) => child_fut.await,
                };
                match outcome {
                    Ok(val) => {
                        if meta.bubbled {
                            Err(NullBubble)
                        } else {
                            meta.result_map.set_value_at(meta.slot_idx, val);
                            Ok(Value::Object(meta.result_map))
                        }
                    }
                    Err(NullBubble) => Err(NullBubble),
                }
            }));
        } else {
            let (slot, fut) = pen_iter.next().expect("peeked Some");
            merged_slots.push(slot);
            merged_futs.push(fut);
        }
    }

    finalize_list_results(items, bubbled, item_non_null, merged_slots, merged_futs)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[inline(never)]
fn finalize_list_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    mut items: Vec<Value>,
    mut bubbled: bool,
    item_non_null: bool,
    mut detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>>,
    mut detached_meta: Vec<PendingListDetached<'a>>,
    pending_slots: Vec<usize>,
    pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if !pending_futs.is_empty() {
        return finalize_list_mixed_detached(
            ctx,
            items,
            bubbled,
            item_non_null,
            detached_futs,
            detached_meta,
            pending_slots,
            pending_futs,
        );
    }
    StepResult::Pending(Box::pin(async move {
        let resolved = if detached_futs.len() == 1 {
            vec![detached_futs.pop().expect("len == 1").await]
        } else {
            JoinAll::new(detached_futs).await
        };

        let total_detached = detached_meta.len();
        let mut child_meta: Vec<(usize, OrderedMap<String, Value>, bool, usize)> = Vec::new();
        let mut child_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();
        let mut shared_path_buf: Option<ActivePathBuf<'a>> = None;

        for (i, (mut meta, res)) in detached_meta.drain(..).zip(resolved).enumerate() {
            match complete_detached_field_step(ctx, &meta, res, &mut shared_path_buf) {
                StepResult::Ready(Ok(val)) => {
                    if meta.bubbled {
                        if item_non_null {
                            bubbled = true;
                        }
                    } else {
                        meta.result_map.set_value_at(meta.slot_idx, val);
                        items[meta.list_idx] = Value::Object(meta.result_map);
                    }
                }
                StepResult::Ready(Err(NullBubble)) => {
                    if item_non_null {
                        bubbled = true;
                    }
                }
                StepResult::Pending(fut) => {
                    if child_futs.is_empty() && total_detached - i > 1 {
                        child_meta.reserve(total_detached - i);
                        child_futs.reserve(total_detached - i);
                    }
                    child_meta.push((meta.list_idx, meta.result_map, meta.bubbled, meta.slot_idx));
                    child_futs.push(fut);
                }
            }
        }
        drop(shared_path_buf);

        if !child_futs.is_empty() {
            let child_outcomes = JoinAll::new(child_futs).await;
            for ((list_idx, mut result_map, item_bubbled, slot_idx), outcome) in
                child_meta.into_iter().zip(child_outcomes)
            {
                match outcome {
                    Ok(val) => {
                        if item_bubbled {
                            if item_non_null {
                                bubbled = true;
                            }
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            items[list_idx] = Value::Object(result_map);
                        }
                    }
                    Err(NullBubble) => {
                        if item_non_null {
                            bubbled = true;
                        }
                    }
                }
            }
        }

        if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(items))
        }
    }))
}

#[inline]
fn finalize_list_results(
    mut out: Vec<Value>,
    mut bubbled: bool,
    bubble_on_err: bool,
    pending_slots: Vec<usize>,
    mut pending_futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>>,
) -> StepResult<'_, Result<Value, NullBubble>> {
    if pending_futs.is_empty() {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        });
    }

    if pending_futs.len() == 1 {
        let slot = pending_slots[0];
        let fut = pending_futs.pop().expect("len == 1");
        return StepResult::Pending(Box::pin(async move {
            match fut.await {
                Ok(val) => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        out[slot] = val;
                        Ok(Value::List(out))
                    }
                }
                Err(NullBubble) => {
                    if bubble_on_err || bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::List(out))
                    }
                }
            }
        }));
    }

    StepResult::Pending(Box::pin(async move {
        let completed = JoinAll::new(pending_futs).await;
        for (slot, res) in pending_slots.into_iter().zip(completed) {
            match res {
                Ok(val) => out[slot] = val,
                Err(NullBubble) => {
                    if bubble_on_err {
                        bubbled = true;
                    }
                }
            }
        }
        if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        }
    }))
}

// ---------------------------------------------------------------------------
// Zero-allocation borrowed introspection execution fast path
// ---------------------------------------------------------------------------

fn execute_root_type_introspection<'a>(
    ctx: &'a ExecCtx<'a>,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> FieldOutcome {
    let field_node = cf.nodes.first();
    // Fast path for `__type(name: "TypeName")` without allocating an arguments map.
    let fast_name =
        if field_node.arguments.len() == 1 && field_node.arguments[0].name.as_str() == "name" {
            match &field_node.arguments[0].value.kind {
                ast::ValueKind::String(s) => Some(s.value.as_str()),
                _ => None,
            }
        } else {
            None
        };

    let target_def = if let Some(name) = fast_name {
        ctx.schema.introspectable_type_def(name)
    } else {
        let args = match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &field_node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => args,
            Err(mut err) => {
                err.path = path.to_vec();
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(field_node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(*err);
                return FieldOutcome::Value(Value::Null);
            }
        };
        args.get("name")
            .and_then(Value::as_str)
            .and_then(|n| ctx.schema.introspectable_type_def(n))
    };

    let Some(td) = target_def else {
        return FieldOutcome::Value(Value::Null);
    };
    let Some(objs) = IntroSchemaObjs::from_schema(ctx.schema) else {
        return FieldOutcome::Value(Value::Null);
    };

    let mut plan = IntrospectionPlan::new(objs);
    let root_set = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
        plan.compile(ctx, IntroObjKind::Type, sub_sets)
    });
    let path_node = match path {
        ExecPath::Lazy(node) => *node,
        ExecPath::Active(buf) => PathNode::Saved(buf.as_borrowed_slice()),
    };
    let res = execute_introspection_plan_node(
        ctx,
        &plan,
        root_set,
        IntrospectionTarget::NamedType(td),
        path_node,
    );
    match res {
        Ok(val) => FieldOutcome::Value(val),
        // `__type` is nullable, so a NullBubble inside `__Type` resolves `__type` to `null`.
        Err(NullBubble) => FieldOutcome::Value(Value::Null),
    }
}

/// Pre-evaluated `includeDeprecated` argument for an introspection field.
#[derive(Clone, Copy)]
enum IncludeDeprecatedPlan<'a> {
    Static(bool),
    Dynamic(&'a FieldDef, &'a ast::Field),
}

/// Pre-compiled introspection field plan node (built once per unique
/// `(SelectionSet, IntroObjKind)` pair in the query).
struct CompiledIntroField<'a> {
    response_name: &'a str,
    field_name: &'a str,
    op: IntroFieldOp,
    is_non_null: bool,
    span: ast::Span,
    include_deprecated: IncludeDeprecatedPlan<'a>,
    child_plan: Option<usize>,
}

/// Flat arena of pre-compiled introspection selection sets for one `__schema` or
/// `__type` execution. Eliminates per-object field-cache lookups, `Rc` refcount
/// traffic, `schema.type_def("__Type")` lookups, `CompactStr::as_str()` UTF-8
/// checks, string-matched field dispatch, and temporary target list `Vec`s.
struct IntrospectionPlan<'a> {
    objs: IntroSchemaObjs<'a>,
    sets: Vec<Vec<CompiledIntroField<'a>>>,
    index: OrderedMap<(usize, u8), usize>,
}

impl<'a> IntrospectionPlan<'a> {
    fn new(objs: IntroSchemaObjs<'a>) -> Self {
        Self {
            objs,
            sets: Vec::with_capacity(12),
            index: OrderedMap::with_capacity(12),
        }
    }

    fn compile(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        obj_kind: IntroObjKind,
        selection_sets: &[&'a ast::SelectionSet],
    ) -> usize {
        if selection_sets.len() == 1 {
            let key = (
                std::ptr::from_ref(selection_sets[0]) as usize,
                obj_kind as u8,
            );
            if let Some(&cached_idx) = self.index.get(&key) {
                return cached_idx;
            }
            let slot_idx = self.sets.len();
            self.sets.push(Vec::new());
            self.index.push_unique(key, slot_idx);
            let fields = self.compile_fields(ctx, obj_kind, selection_sets);
            self.sets[slot_idx] = fields;
            slot_idx
        } else {
            let slot_idx = self.sets.len();
            self.sets.push(Vec::new());
            let fields = self.compile_fields(ctx, obj_kind, selection_sets);
            self.sets[slot_idx] = fields;
            slot_idx
        }
    }

    fn compile_fields(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        obj_kind: IntroObjKind,
        selection_sets: &[&'a ast::SelectionSet],
    ) -> Vec<CompiledIntroField<'a>> {
        let obj_type = self.objs.get(obj_kind);
        let collected = collect_compiled_fields(ctx, obj_type, selection_sets);
        let mut out = Vec::with_capacity(collected.len());
        for cf in collected {
            let Some(field_def) = cf.field_def else {
                continue;
            };
            let field_node = cf.nodes.first();
            let op = IntroFieldOp::resolve(obj_kind, cf.field_name);
            let include_deprecated = precompile_include_deprecated(ctx, field_def, field_node);
            let child_plan = op.child_obj_kind().map(|child_kind| {
                with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                    self.compile(ctx, child_kind, sub_sets)
                })
            });
            out.push(CompiledIntroField {
                response_name: cf.response_name,
                field_name: cf.field_name,
                op,
                is_non_null: field_def.ty.is_non_null(),
                span: field_node.span,
                include_deprecated,
                child_plan,
            });
        }
        out
    }
}

fn precompile_include_deprecated<'a>(
    ctx: &ExecCtx<'a>,
    field_def: &'a FieldDef,
    field_node: &'a ast::Field,
) -> IncludeDeprecatedPlan<'a> {
    if field_def.arguments.is_empty() || field_node.arguments.is_empty() {
        return IncludeDeprecatedPlan::Static(false);
    }
    if field_node.arguments.len() == 1
        && field_node.arguments[0].name.as_str() == "includeDeprecated"
    {
        match &field_node.arguments[0].value.kind {
            ast::ValueKind::Boolean(b) => return IncludeDeprecatedPlan::Static(*b),
            ast::ValueKind::Variable(v) => match ctx.variables.get(v.as_str()) {
                None => return IncludeDeprecatedPlan::Static(false),
                Some(Value::Boolean(b)) => return IncludeDeprecatedPlan::Static(*b),
                Some(_) => {}
            },
            _ => {}
        }
    }
    IncludeDeprecatedPlan::Dynamic(field_def, field_node)
}

#[cold]
#[inline(never)]
fn eval_dynamic_include_deprecated(
    ctx: &ExecCtx<'_>,
    field_def: &FieldDef,
    field_node: &ast::Field,
    path: PathNode<'_, '_>,
) -> Result<bool, Option<NullBubble>> {
    match coerce_argument_values(
        ctx.schema,
        &field_def.arguments,
        &field_node.arguments,
        ctx.variables,
        ctx.source,
    ) {
        Ok(args) => Ok(args
            .get("includeDeprecated")
            .and_then(Value::as_bool)
            .unwrap_or(false)),
        Err(mut err) => {
            err.path = path.to_vec();
            if err.locations.is_empty()
                && let Some(loc) = ctx.location(field_node.span)
            {
                err.locations.push(loc);
            }
            ctx.push_error(*err);
            if field_def.ty.is_non_null() {
                Err(Some(NullBubble))
            } else {
                Err(None)
            }
        }
    }
}

#[inline]
fn finish_intro_child(
    res: Result<Value, NullBubble>,
    is_non_null: bool,
) -> Result<Value, NullBubble> {
    match res {
        Ok(v) => Ok(v),
        Err(NullBubble) => {
            if is_non_null {
                Err(NullBubble)
            } else {
                Ok(Value::Null)
            }
        }
    }
}

#[inline]
fn exec_intro_list<'a, I>(
    ctx: &'a ExecCtx<'a>,
    plan: &IntrospectionPlan<'a>,
    child_set: usize,
    is_non_null: bool,
    path: PathNode<'_, 'a>,
    cap_hint: usize,
    iter: I,
) -> Result<Value, NullBubble>
where
    I: Iterator<Item = IntrospectionTarget<'a>>,
{
    let mut list_out = Vec::with_capacity(cap_hint);
    let mut list_bubbled = false;
    for (idx, child_target) in iter.enumerate() {
        let elem_path = PathNode::Index(&path, idx);
        match execute_introspection_plan_node(ctx, plan, child_set, child_target, elem_path) {
            Ok(v) => list_out.push(v),
            Err(NullBubble) => list_bubbled = true,
        }
    }
    if list_bubbled {
        if is_non_null {
            Err(NullBubble)
        } else {
            Ok(Value::Null)
        }
    } else {
        Ok(Value::List(list_out))
    }
}

#[allow(clippy::too_many_lines)]
fn execute_introspection_plan_node<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &IntrospectionPlan<'a>,
    set_idx: usize,
    target: IntrospectionTarget<'a>,
    path: PathNode<'_, 'a>,
) -> Result<Value, NullBubble> {
    let fields = &plan.sets[set_idx];
    let mut entries: Vec<(String, Value)> = Vec::with_capacity(fields.len());
    let mut bubbled = false;

    for cf in fields {
        let field_path = PathNode::Field(&path, cf.response_name);
        let include_deprecated = match cf.include_deprecated {
            IncludeDeprecatedPlan::Static(b) => b,
            IncludeDeprecatedPlan::Dynamic(fdef, fnode) => {
                match eval_dynamic_include_deprecated(ctx, fdef, fnode, field_path) {
                    Ok(b) => b,
                    Err(Some(NullBubble)) => {
                        bubbled = true;
                        continue;
                    }
                    Err(None) => {
                        entries.push((cf.response_name.to_owned(), Value::Null));
                        continue;
                    }
                }
            }
        };

        let field_res: Result<Value, NullBubble> = match (target, cf.op) {
            (_, IntroFieldOp::Typename(tname)) => Ok(Value::String(tname.to_owned())),

            // ---- __Schema ----
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaDescription) => Ok(ctx
                .schema
                .description()
                .map_or(Value::Null, |d| Value::String(d.to_owned()))),
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaTypes) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                exec_intro_list(
                    ctx,
                    plan,
                    child_set,
                    cf.is_non_null,
                    field_path,
                    ctx.schema.introspectable_type_count(),
                    ctx.schema
                        .types()
                        .values()
                        .filter(|td| ctx.schema.is_type_visible_to_introspection(td))
                        .map(IntrospectionTarget::NamedType),
                )
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaQueryType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema.type_def(ctx.schema.query_type_name()),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaMutationType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema
                        .mutation_type_name()
                        .and_then(|n| ctx.schema.type_def(n)),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaSubscriptionType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema
                        .subscription_type_name()
                        .and_then(|n| ctx.schema.type_def(n)),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaDirectives) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                let cap = if include_deprecated {
                    ctx.schema.directives().len()
                } else {
                    ctx.schema
                        .directives()
                        .values()
                        .filter(|d| d.deprecation.is_none())
                        .count()
                };
                exec_intro_list(
                    ctx,
                    plan,
                    child_set,
                    cf.is_non_null,
                    field_path,
                    cap,
                    ctx.schema
                        .directives()
                        .values()
                        .filter(|d| include_deprecated || d.deprecation.is_none())
                        .map(IntrospectionTarget::Directive),
                )
            }

            // ---- __Type (wrapper TypeRef: LIST / NON_NULL) ----
            (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeKind) => match ty {
                TypeRef::List(_) => Ok(Value::Enum("LIST".to_owned())),
                TypeRef::NonNull(_) => Ok(Value::Enum("NON_NULL".to_owned())),
                TypeRef::Named(_) => Ok(Value::Null),
            },
            (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeOfType) => {
                if let (TypeRef::List(inner) | TypeRef::NonNull(inner), Some(child_set)) =
                    (ty, cf.child_plan)
                    && let Some(next) = IntrospectionTarget::from_type_ref(ctx.schema, inner)
                {
                    finish_intro_child(
                        execute_introspection_plan_node(ctx, plan, child_set, next, field_path),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }

            // ---- __Type (NamedType) ----
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeKind) => {
                Ok(Value::Enum(ty.kind_name().to_owned()))
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeName) => {
                Ok(Value::String(ty.name().to_owned()))
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeDescription) => Ok(ty
                .description()
                .map_or(Value::Null, |d| Value::String(d.to_owned()))),
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeSpecifiedByUrl) => {
                Ok(match ty {
                    TypeDef::Scalar(s) => s
                        .specified_by_url
                        .as_ref()
                        .map_or(Value::Null, |u| Value::String(u.clone())),
                    _ => Value::Null,
                })
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeIsOneOf) => Ok(match ty {
                TypeDef::InputObject(io) => Value::Boolean(io.is_one_of),
                _ => Value::Null,
            }),
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeFields) => {
                match (ty, cf.child_plan) {
                    (TypeDef::Object(o), Some(child_set)) => {
                        let cap = if include_deprecated {
                            o.fields.len()
                        } else {
                            o.fields
                                .values()
                                .filter(|f| f.deprecation.is_none())
                                .count()
                        };
                        exec_intro_list(
                            ctx,
                            plan,
                            child_set,
                            cf.is_non_null,
                            field_path,
                            cap,
                            o.fields
                                .values()
                                .filter(|f| include_deprecated || f.deprecation.is_none())
                                .map(IntrospectionTarget::Field),
                        )
                    }
                    (TypeDef::Interface(i), Some(child_set)) => {
                        let cap = if include_deprecated {
                            i.fields.len()
                        } else {
                            i.fields
                                .values()
                                .filter(|f| f.deprecation.is_none())
                                .count()
                        };
                        exec_intro_list(
                            ctx,
                            plan,
                            child_set,
                            cf.is_non_null,
                            field_path,
                            cap,
                            i.fields
                                .values()
                                .filter(|f| include_deprecated || f.deprecation.is_none())
                                .map(IntrospectionTarget::Field),
                        )
                    }
                    _ => Ok(Value::Null),
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeInterfaces) => {
                match (ty, cf.child_plan) {
                    (TypeDef::Object(o), Some(child_set)) => exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        o.interfaces.len(),
                        o.interfaces
                            .iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    ),
                    (TypeDef::Interface(i), Some(child_set)) => exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        i.interfaces.len(),
                        i.interfaces
                            .iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    ),
                    _ => Ok(Value::Null),
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypePossibleTypes) => {
                if ty.is_abstract_type()
                    && let Some(child_set) = cf.child_plan
                {
                    let pts = ctx.schema.possible_types(ty.name());
                    exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        pts.len(),
                        pts.iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeEnumValues) => {
                if let (TypeDef::Enum(e), Some(child_set)) = (ty, cf.child_plan) {
                    let cap = if include_deprecated {
                        e.values.len()
                    } else {
                        e.values
                            .values()
                            .filter(|v| v.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        e.values
                            .values()
                            .filter(|v| include_deprecated || v.deprecation.is_none())
                            .map(IntrospectionTarget::EnumValue),
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeInputFields) => {
                if let (TypeDef::InputObject(io), Some(child_set)) = (ty, cf.child_plan) {
                    let cap = if include_deprecated {
                        io.fields.len()
                    } else {
                        io.fields
                            .values()
                            .filter(|f| f.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        io.fields
                            .values()
                            .filter(|f| include_deprecated || f.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                } else {
                    Ok(Value::Null)
                }
            }

            // ---- __Field ----
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldArgs) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                if def.arguments.is_empty() {
                    Ok(Value::List(Vec::new()))
                } else {
                    let cap = if include_deprecated {
                        def.arguments.len()
                    } else {
                        def.arguments
                            .values()
                            .filter(|a| a.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        def.arguments
                            .values()
                            .filter(|a| include_deprecated || a.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                }
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldType) => {
                if let (Some(next), Some(child_set)) = (
                    IntrospectionTarget::from_type_ref(ctx.schema, &def.ty),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(ctx, plan, child_set, next, field_path),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldDeprecationReason) => Ok(def
                .deprecation
                .as_ref()
                .and_then(|d| d.reason.as_ref())
                .map_or(Value::Null, |r| Value::String(r.clone()))),

            // ---- __InputValue ----
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueType) => {
                if let (Some(next), Some(child_set)) = (
                    IntrospectionTarget::from_type_ref(ctx.schema, &def.ty),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(ctx, plan, child_set, next, field_path),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDefaultValue) => {
                Ok(format_input_default_value(def))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            // ---- __EnumValue ----
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            // ---- __Directive ----
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveIsRepeatable) => {
                Ok(Value::Boolean(def.is_repeatable))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveLocations) => {
                Ok(Value::List(
                    def.locations
                        .iter()
                        .map(|loc| Value::Enum(loc.as_str().to_owned()))
                        .collect(),
                ))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveArgs) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                if def.arguments.is_empty() {
                    Ok(Value::List(Vec::new()))
                } else {
                    let cap = if include_deprecated {
                        def.arguments.len()
                    } else {
                        def.arguments
                            .values()
                            .filter(|a| a.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        def.arguments
                            .values()
                            .filter(|a| include_deprecated || a.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                }
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            _ => Ok(Value::Null),
        };

        match field_res {
            Ok(val) => {
                if val.is_null() && cf.is_non_null {
                    let parent_type_name = match target {
                        IntrospectionTarget::Schema => "__Schema",
                        IntrospectionTarget::NamedType(_) | IntrospectionTarget::TypeRef(_) => {
                            "__Type"
                        }
                        IntrospectionTarget::Field(_) => "__Field",
                        IntrospectionTarget::InputValue(_) => "__InputValue",
                        IntrospectionTarget::EnumValue(_) => "__EnumValue",
                        IntrospectionTarget::Directive(_) => "__Directive",
                    };
                    push_non_null_error(
                        ctx,
                        parent_type_name,
                        cf.field_name,
                        cf.span,
                        field_path.to_vec(),
                    );
                    bubbled = true;
                } else {
                    entries.push((cf.response_name.to_owned(), val));
                }
            }
            Err(NullBubble) => bubbled = true,
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(entries)))
    }
}

// ---------------------------------------------------------------------------
// Entry points for incremental delivery (`crate::incremental`)
// ---------------------------------------------------------------------------

/// Borrowed response path segments for an owned path (the field names are
/// borrowed from `path`).
fn borrowed_segments(path: &[PathSegment]) -> Vec<BorrowedPathSeg<'_>> {
    path.iter()
        .map(|seg| match seg {
            PathSegment::Field(name) => BorrowedPathSeg::Field(name.as_str()),
            PathSegment::Index(idx) => BorrowedPathSeg::Index(*idx),
        })
        .collect()
}

/// Zero-allocation saved path for depths `<= SAVED_PATH_INLINE_CAP`, spilling
/// to the heap only for deeper paths.
fn saved_segments(path: &[PathSegment]) -> SavedPath<'_> {
    if path.len() <= SAVED_PATH_INLINE_CAP {
        let mut segs = [BorrowedPathSeg::Index(0); SAVED_PATH_INLINE_CAP];
        for (slot, seg) in segs.iter_mut().zip(path) {
            *slot = match seg {
                PathSegment::Field(name) => BorrowedPathSeg::Field(name.as_str()),
                PathSegment::Index(idx) => BorrowedPathSeg::Index(*idx),
            };
        }
        #[allow(clippy::cast_possible_truncation)]
        SavedPath::Inline {
            len: path.len() as u8,
            segs,
        }
    } else {
        SavedPath::Heap(borrowed_segments(path))
    }
}

/// Pre-compiled item completion plan for a streamed list whose item subtrees
/// contain no active `@defer` / `@stream`. Built once when the stream is
/// created and reused across the initial items and every subsequent batch
/// (sharing `complete_list_step`'s compiled fields and owned-parent paths).
pub(crate) struct CompiledItemPlan<'a>(CompiledItemPlanInner<'a>);

enum CompiledItemPlanInner<'a> {
    Object {
        item_non_null: bool,
        object_type: &'a ObjectType,
        collected: Vec<CollectedField<'a>>,
        mode: OwnedParentMode,
        all_leaves: bool,
        has_custom: bool,
    },
    Leaf {
        item_non_null: bool,
        type_def: &'a TypeDef,
    },
    General {
        pre_resolved: Option<&'a TypeDef>,
    },
}

impl<'a> CompiledItemPlan<'a> {
    pub(crate) fn new(
        ctx: &ExecCtx<'a>,
        item_type: &'a TypeRef,
        field_nodes: &[&'a ast::Field],
    ) -> Self {
        let item_non_null = item_type.is_non_null();
        let nullable = item_type.nullable_type();
        if let TypeRef::Named(type_name) = nullable
            && let Some(type_def) = ctx.schema.type_def(type_name)
        {
            return Self(match type_def {
                TypeDef::Object(object_type) => {
                    let mut collected = with_sub_selection_sets(field_nodes, |sub_sets| {
                        collect_compiled_fields(ctx, object_type, sub_sets)
                    });
                    precompile_object_children(ctx, &mut collected, 8);
                    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
                    let all_leaves = is_all_leaves(&collected);
                    let has_custom = has_any_custom_resolver(&collected);
                    CompiledItemPlanInner::Object {
                        item_non_null,
                        object_type,
                        collected,
                        mode,
                        all_leaves,
                        has_custom,
                    }
                }
                TypeDef::Scalar(_) | TypeDef::Enum(_) => CompiledItemPlanInner::Leaf {
                    item_non_null,
                    type_def,
                },
                _ => CompiledItemPlanInner::General {
                    pre_resolved: Some(type_def),
                },
            });
        }
        Self(CompiledItemPlanInner::General { pre_resolved: None })
    }

    /// `true` when completing items with this plan is statically guaranteed
    /// never to suspend (no custom resolvers, abstract types, or nested lists).
    pub(crate) fn is_always_sync(&self) -> bool {
        match &self.0 {
            CompiledItemPlanInner::Leaf { .. } => true,
            CompiledItemPlanInner::Object { collected, .. } => fields_always_sync(collected),
            CompiledItemPlanInner::General { .. } => false,
        }
    }

    /// `true` when this plan completes leaf items directly without an `ExecCtx`.
    #[inline]
    pub(crate) const fn is_leaf(&self) -> bool {
        matches!(self.0, CompiledItemPlanInner::Leaf { .. })
    }

    /// Complete a batch of leaf items without constructing an `ExecCtx` or
    /// `ErrorSink` (zero mutex init/drop on the hot stream path).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn complete_leaf_items(
        &self,
        source: Option<&str>,
        parent_type_name: &str,
        field_name: &str,
        span: ast::Span,
        path: &[PathSegment],
        start_index: usize,
        mut raw: Vec<Value>,
        errors: &mut Vec<GraphQLError>,
    ) -> StreamItemsCompleted {
        let CompiledItemPlanInner::Leaf {
            item_non_null,
            type_def,
        } = &self.0
        else {
            unreachable!("complete_leaf_items called on non-leaf plan");
        };
        if raw.is_empty() {
            return StreamItemsCompleted {
                items: raw,
                failed_at: None,
            };
        }
        let make_path = |abs_idx: usize| {
            let mut out = Vec::with_capacity(path.len() + 1);
            out.extend_from_slice(path);
            out.push(PathSegment::Index(abs_idx));
            out
        };
        // Every item is completed even after a non-null one failed, as the
        // general executor does (its errors are reported).
        let mut first_failed: Option<usize> = None;
        for (i, slot) in raw.iter_mut().enumerate() {
            let item = std::mem::replace(slot, Value::Null);
            let abs_idx = start_index + i;
            if item.is_null() {
                if *item_non_null {
                    let mut err = GraphQLError::new(format!(
                        "Cannot return null for non-nullable field {parent_type_name}.{field_name}."
                    ))
                    .with_path(make_path(abs_idx));
                    if let Some(src) = source {
                        err = err.with_location(crate::error::SourceLocation::from_span(src, span));
                    }
                    errors.push(err);
                    first_failed.get_or_insert(i);
                }
                continue;
            }
            match serialize_leaf_value_owned(type_def, item) {
                Ok(val) => *slot = val,
                Err(err) => {
                    let loc = source.map(|src| crate::error::SourceLocation::from_span(src, span));
                    errors.push(err.into_graphql_error(loc, make_path(abs_idx)));
                    if *item_non_null {
                        first_failed.get_or_insert(i);
                    }
                }
            }
        }
        if let Some(i) = first_failed {
            raw.truncate(i);
        }
        StreamItemsCompleted {
            items: raw,
            failed_at: first_failed.map(|i| start_index + i),
        }
    }
}

fn fields_always_sync(collected: &[CollectedField<'_>]) -> bool {
    collected.iter().all(|cf| {
        if cf.resolver.is_some() {
            return false;
        }
        if cf.is_introspection {
            return cf.field_name == "__typename";
        }
        let Some(fd) = cf.field_def else {
            return true;
        };
        match fd.ty.nullable_type() {
            TypeRef::Named(_) => match cf.named_return_type {
                Some(TypeDef::Scalar(_) | TypeDef::Enum(_) | TypeDef::InputObject(_)) | None => {
                    true
                }
                Some(TypeDef::Object(_)) => cf
                    .child_selection
                    .as_deref()
                    .is_some_and(|c| fields_always_sync(&c.fields)),
                Some(TypeDef::Interface(_) | TypeDef::Union(_)) => false,
            },
            TypeRef::List(_) | TypeRef::NonNull(_) => false,
        }
    })
}

/// Completed items of one non-spine stream batch (or initial list prefix).
pub(crate) struct StreamItemsCompleted {
    pub(crate) items: Vec<Value>,
    /// Absolute list index of the first item that failed with a non-null error
    /// bubbling out of it (`items` holds every item before it).
    pub(crate) failed_at: Option<usize>,
}

enum PendingStreamItems<'a> {
    None,
    One {
        slot: usize,
        fut: BoxFuture<'a, Result<Value, NullBubble>>,
    },
    OneDetached {
        fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        meta: PendingListDetached<'a>,
    },
    ManyDetached {
        detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>>,
        detached_meta: Vec<PendingListDetached<'a>>,
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
    },
}

impl<'a> PendingStreamItems<'a> {
    #[inline]
    fn push(&mut self, slot: usize, fut: BoxFuture<'a, Result<Value, NullBubble>>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One { slot, fut },
            Self::One { slot: s0, fut: f0 } => {
                *self = Self::Many {
                    slots: vec![s0, slot],
                    futs: vec![f0, fut],
                };
            }
            Self::OneDetached {
                fut: df0,
                meta: dm0,
            } => {
                *self = Self::ManyDetached {
                    detached_futs: vec![df0],
                    detached_meta: vec![dm0],
                    slots: vec![slot],
                    futs: vec![fut],
                };
            }
            Self::ManyDetached {
                detached_futs,
                detached_meta,
                mut slots,
                mut futs,
            } => {
                slots.push(slot);
                futs.push(fut);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }

    #[inline]
    fn push_detached(
        &mut self,
        dfut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        dmeta: PendingListDetached<'a>,
        rem_hint: usize,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => {
                *self = Self::OneDetached {
                    fut: dfut,
                    meta: dmeta,
                };
            }
            Self::OneDetached {
                fut: df0,
                meta: dm0,
            } => {
                let cap = (rem_hint + 1).max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(df0);
                detached_meta.push(dm0);
                detached_futs.push(dfut);
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots: Vec::new(),
                    futs: Vec::new(),
                };
            }
            Self::One { slot, fut } => {
                let cap = rem_hint.max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(dfut);
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots: vec![slot],
                    futs: vec![fut],
                };
            }
            Self::Many { slots, futs } => {
                let cap = rem_hint.max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(dfut);
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
            Self::ManyDetached {
                mut detached_futs,
                mut detached_meta,
                slots,
                futs,
            } => {
                detached_futs.push(dfut);
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
        }
    }
}

struct StreamItemsPending<'a> {
    ctx: &'a ExecCtx<'a>,
    raw: Vec<Value>,
    start_index: usize,
    first_failed: Option<usize>,
    fail_on_bubble: bool,
    pending: PendingStreamItems<'a>,
}

#[allow(clippy::large_enum_variant)]
enum StreamItemsStep<'a> {
    Ready(StreamItemsCompleted),
    Pending(StreamItemsPending<'a>),
}

/// Complete a batch of non-spine streamed list items starting at `start_index`,
/// returning either an immediately finished batch or the pending item future(s)
/// without allocating a wrapper `BoxFuture`.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_stream_items_inner<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    mut item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    mut raw: Vec<Value>,
) -> StreamItemsStep<'a> {
    if raw.is_empty() {
        return StreamItemsStep::Ready(StreamItemsCompleted {
            items: raw,
            failed_at: None,
        });
    }

    let saved = saved_segments(path);
    let mut active_buf = if ctx.has_field_hooks
        || (raw.len() > 1
            && matches!(
                plan.0,
                CompiledItemPlanInner::Object {
                    has_custom: true,
                    ..
                }
            )) {
        Some(ActivePathBuf::from_saved(&saved))
    } else {
        None
    };
    let mut loop_path = if let Some(buf) = active_buf.as_mut() {
        ExecPath::Active(buf)
    } else {
        ExecPath::Lazy(PathNode::Saved(saved.as_slice()))
    };

    match &plan.0 {
        CompiledItemPlanInner::Leaf {
            item_non_null,
            type_def,
        } => {
            // Every item is completed even after a non-null one failed, as
            // the general executor does (its errors are reported).
            let mut first_failed: Option<usize> = None;
            for (i, slot) in raw.iter_mut().enumerate() {
                let item = std::mem::replace(slot, Value::Null);
                let abs_idx = start_index + i;
                if item.is_null() {
                    if *item_non_null {
                        loop_path.with_index(abs_idx, |item_path| {
                            push_non_null_error(
                                ctx,
                                parent_type_name,
                                field_name,
                                field_nodes[0].span,
                                item_path.to_vec(),
                            );
                        });
                        first_failed.get_or_insert(i);
                    }
                    continue;
                }
                match serialize_leaf_value_owned(type_def, item) {
                    Ok(val) => *slot = val,
                    Err(err) => {
                        loop_path.with_index(abs_idx, |item_path| {
                            ctx.push_error(err.into_graphql_error(
                                ctx.location(field_nodes[0].span),
                                item_path.to_vec(),
                            ));
                        });
                        if *item_non_null {
                            first_failed.get_or_insert(i);
                        }
                    }
                }
            }
            if let Some(i) = first_failed {
                raw.truncate(i);
            }
            StreamItemsStep::Ready(StreamItemsCompleted {
                items: raw,
                failed_at: first_failed.map(|i| start_index + i),
            })
        }
        CompiledItemPlanInner::Object {
            item_non_null,
            object_type,
            collected,
            mode,
            all_leaves,
            ..
        } => {
            let mut slot_hints = SlotHints::new(collected.len());
            let hints = slot_hints.as_mut_slice(collected.len());
            let mut first_failed: Option<usize> = None;
            let mut pending = PendingStreamItems::None;
            let use_flat_detached =
                matches!(mode, OwnedParentMode::HybridCustomAndDefault) && !ctx.has_field_hooks;
            let raw_len = raw.len();
            for (i, slot) in raw.iter_mut().enumerate() {
                let item = std::mem::replace(slot, Value::Null);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(i))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let abs_idx = start_index + i;
                if use_flat_detached && matches!(item, Value::Object(_) | Value::Typed(_)) {
                    let hybrid = loop_path.with_index(abs_idx, |item_path| match item {
                        Value::Object(parent_map) => execute_compiled_fields_hybrid_owned_raw(
                            ctx,
                            object_type,
                            parent_map,
                            collected,
                            hints,
                            item_path,
                            item_local,
                        ),
                        Value::Typed(parent_arc) => execute_compiled_fields_hybrid_typed_raw(
                            ctx,
                            object_type,
                            parent_arc,
                            collected,
                            item_path,
                            item_local,
                        ),
                        _ => unreachable!(),
                    });
                    match hybrid {
                        HybridStep::Ready(Ok(val)) => *slot = val,
                        HybridStep::Ready(Err(NullBubble)) => {
                            if *item_non_null {
                                first_failed.get_or_insert(i);
                            }
                        }
                        HybridStep::OneDetached {
                            result_map,
                            bubbled: item_bubbled,
                            slot_idx,
                            pending: pd,
                        } => {
                            let (dfut, dmeta) = PendingListDetached::from_parts(
                                i,
                                result_map,
                                item_bubbled,
                                slot_idx,
                                pd,
                            );
                            pending.push_detached(dfut, dmeta, raw_len - i);
                        }
                        HybridStep::Pending(fut) => pending.push(i, fut),
                    }
                    continue;
                }
                let step = loop_path.with_index(abs_idx, |item_path| {
                    if item.is_null() {
                        if *item_non_null {
                            push_non_null_error(
                                ctx,
                                parent_type_name,
                                field_name,
                                field_nodes[0].span,
                                item_path.to_vec(),
                            );
                            return StepResult::Ready(Err(NullBubble));
                        }
                        return StepResult::Ready(Ok(Value::Null));
                    }
                    execute_compiled_fields_step(
                        ctx,
                        object_type,
                        ValueInput::Owned(item),
                        collected,
                        *mode,
                        *all_leaves,
                        hints,
                        item_path,
                        item_local,
                        false,
                    )
                });
                match step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        if *item_non_null {
                            first_failed.get_or_insert(i);
                        }
                    }
                    StepResult::Pending(fut) => pending.push(i, fut),
                }
            }
            if matches!(pending, PendingStreamItems::None) {
                if let Some(fail_i) = first_failed {
                    raw.truncate(fail_i);
                }
                StreamItemsStep::Ready(StreamItemsCompleted {
                    items: raw,
                    failed_at: first_failed.map(|i| start_index + i),
                })
            } else {
                StreamItemsStep::Pending(StreamItemsPending {
                    ctx,
                    raw,
                    start_index,
                    first_failed,
                    fail_on_bubble: *item_non_null,
                    pending,
                })
            }
        }
        CompiledItemPlanInner::General { pre_resolved } => {
            let mut first_failed: Option<usize> = None;
            let mut pending = PendingStreamItems::None;
            for (i, slot) in raw.iter_mut().enumerate() {
                let item = std::mem::replace(slot, Value::Null);
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(i))
                    .and_then(Option::take)
                    .map(Box::new);
                let abs_idx = start_index + i;
                let step = loop_path.with_index(abs_idx, |item_path| {
                    complete_value_step(
                        ctx,
                        item_type,
                        parent_type_name,
                        field_name,
                        field_nodes,
                        *pre_resolved,
                        None,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Owned(item),
                    )
                });
                match step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        first_failed.get_or_insert(i);
                    }
                    StepResult::Pending(fut) => pending.push(i, fut),
                }
            }
            // `complete_value_step` already turns nullable item bubbles into `Ok(Value::Null)`.
            if matches!(pending, PendingStreamItems::None) {
                if let Some(fail_i) = first_failed {
                    raw.truncate(fail_i);
                }
                StreamItemsStep::Ready(StreamItemsCompleted {
                    items: raw,
                    failed_at: first_failed.map(|i| start_index + i),
                })
            } else {
                StreamItemsStep::Pending(StreamItemsPending {
                    ctx,
                    raw,
                    start_index,
                    first_failed,
                    fail_on_bubble: true,
                    pending,
                })
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn await_stream_items_pending(pending: StreamItemsPending<'_>) -> StreamItemsCompleted {
    let StreamItemsPending {
        ctx,
        mut raw,
        start_index,
        first_failed,
        fail_on_bubble,
        pending,
    } = pending;
    let mut fail_rel = first_failed;
    match pending {
        PendingStreamItems::None => {}
        PendingStreamItems::One { slot, fut } => match fut.await {
            Ok(val) => raw[slot] = val,
            Err(NullBubble) => {
                if fail_on_bubble {
                    fail_rel = Some(fail_rel.map_or(slot, |cur| cur.min(slot)));
                } else {
                    raw[slot] = Value::Null;
                }
            }
        },
        PendingStreamItems::OneDetached { fut, mut meta } => {
            let res = fut.await;
            let mut no_buf = None;
            let outcome = match complete_detached_field_step(ctx, &meta, res, &mut no_buf) {
                StepResult::Ready(o) => o,
                StepResult::Pending(child_fut) => {
                    drop(no_buf);
                    child_fut.await
                }
            };
            match outcome {
                Ok(val) => {
                    if meta.bubbled {
                        if fail_on_bubble {
                            fail_rel =
                                Some(fail_rel.map_or(meta.list_idx, |cur| cur.min(meta.list_idx)));
                        } else {
                            raw[meta.list_idx] = Value::Null;
                        }
                    } else {
                        meta.result_map.set_value_at(meta.slot_idx, val);
                        raw[meta.list_idx] = Value::Object(meta.result_map);
                    }
                }
                Err(NullBubble) => {
                    if fail_on_bubble {
                        fail_rel =
                            Some(fail_rel.map_or(meta.list_idx, |cur| cur.min(meta.list_idx)));
                    } else {
                        raw[meta.list_idx] = Value::Null;
                    }
                }
            }
        }
        PendingStreamItems::ManyDetached {
            detached_futs,
            mut detached_meta,
            slots,
            futs,
        } => {
            let resolved = if futs.is_empty() {
                JoinAll::new(detached_futs).await
            } else {
                let mut det_join = JoinAll::new(detached_futs);
                let mut pen_join = JoinAll::new(futs);
                let mut det_out = None;
                let mut pen_out = None;
                std::future::poll_fn(|cx| {
                    if det_out.is_none()
                        && let std::task::Poll::Ready(v) =
                            std::pin::Pin::new(&mut det_join).poll(cx)
                    {
                        det_out = Some(v);
                    }
                    if pen_out.is_none()
                        && let std::task::Poll::Ready(v) =
                            std::pin::Pin::new(&mut pen_join).poll(cx)
                    {
                        pen_out = Some(v);
                    }
                    if det_out.is_some() && pen_out.is_some() {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                })
                .await;
                for (slot_i, res) in slots.into_iter().zip(pen_out.unwrap()) {
                    match res {
                        Ok(val) => raw[slot_i] = val,
                        Err(NullBubble) => {
                            if fail_on_bubble {
                                fail_rel = Some(fail_rel.map_or(slot_i, |cur| cur.min(slot_i)));
                            } else {
                                raw[slot_i] = Value::Null;
                            }
                        }
                    }
                }
                det_out.unwrap()
            };

            let total_detached = detached_meta.len();
            let mut child_meta: Vec<(usize, OrderedMap<String, Value>, bool, usize)> = Vec::new();
            let mut child_futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>> = Vec::new();
            let mut shared_path_buf: Option<ActivePathBuf<'_>> = None;

            for (i, (mut meta, res)) in detached_meta.drain(..).zip(resolved).enumerate() {
                match complete_detached_field_step(ctx, &meta, res, &mut shared_path_buf) {
                    StepResult::Ready(Ok(val)) => {
                        if meta.bubbled {
                            if fail_on_bubble {
                                fail_rel = Some(
                                    fail_rel.map_or(meta.list_idx, |cur| cur.min(meta.list_idx)),
                                );
                            } else {
                                raw[meta.list_idx] = Value::Null;
                            }
                        } else {
                            meta.result_map.set_value_at(meta.slot_idx, val);
                            raw[meta.list_idx] = Value::Object(meta.result_map);
                        }
                    }
                    StepResult::Ready(Err(NullBubble)) => {
                        if fail_on_bubble {
                            fail_rel =
                                Some(fail_rel.map_or(meta.list_idx, |cur| cur.min(meta.list_idx)));
                        } else {
                            raw[meta.list_idx] = Value::Null;
                        }
                    }
                    StepResult::Pending(child_fut) => {
                        if child_futs.is_empty() && total_detached - i > 1 {
                            child_meta.reserve(total_detached - i);
                            child_futs.reserve(total_detached - i);
                        }
                        child_meta.push((
                            meta.list_idx,
                            meta.result_map,
                            meta.bubbled,
                            meta.slot_idx,
                        ));
                        child_futs.push(child_fut);
                    }
                }
            }
            drop(shared_path_buf);

            if !child_futs.is_empty() {
                let child_outcomes = JoinAll::new(child_futs).await;
                for ((list_idx, mut result_map, item_bubbled, slot_idx), outcome) in
                    child_meta.into_iter().zip(child_outcomes)
                {
                    match outcome {
                        Ok(val) => {
                            if item_bubbled {
                                if fail_on_bubble {
                                    fail_rel =
                                        Some(fail_rel.map_or(list_idx, |cur| cur.min(list_idx)));
                                } else {
                                    raw[list_idx] = Value::Null;
                                }
                            } else {
                                result_map.set_value_at(slot_idx, val);
                                raw[list_idx] = Value::Object(result_map);
                            }
                        }
                        Err(NullBubble) => {
                            if fail_on_bubble {
                                fail_rel = Some(fail_rel.map_or(list_idx, |cur| cur.min(list_idx)));
                            } else {
                                raw[list_idx] = Value::Null;
                            }
                        }
                    }
                }
            }
        }
        PendingStreamItems::Many { slots, futs } => {
            let results = JoinAll::new(futs).await;
            for (slot_i, res) in slots.into_iter().zip(results) {
                match res {
                    Ok(val) => raw[slot_i] = val,
                    Err(NullBubble) => {
                        if fail_on_bubble {
                            fail_rel = Some(fail_rel.map_or(slot_i, |cur| cur.min(slot_i)));
                        } else {
                            raw[slot_i] = Value::Null;
                        }
                    }
                }
            }
        }
    }
    if let Some(fail_i) = fail_rel {
        raw.truncate(fail_i);
        StreamItemsCompleted {
            items: raw,
            failed_at: Some(start_index + fail_i),
        }
    } else {
        StreamItemsCompleted {
            items: raw,
            failed_at: None,
        }
    }
}

/// Async entry point for completing streamed items without boxing an outer
/// `finalize_stream_items` wrapper future.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn complete_stream_items_async<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    raw: Vec<Value>,
) -> StreamItemsCompleted {
    match complete_stream_items_inner(
        ctx,
        plan,
        item_type,
        parent_type_name,
        field_name,
        field_nodes,
        path,
        local,
        item_locals,
        start_index,
        raw,
    ) {
        StreamItemsStep::Ready(done) => done,
        StreamItemsStep::Pending(pending) => await_stream_items_pending(pending).await,
    }
}

/// Complete a batch of non-spine streamed list items starting at `start_index`,
/// reusing `plan` across items and batches and avoiding per-item future boxing
/// and path allocations when items complete synchronously.
#[allow(clippy::too_many_arguments)]
pub(crate) fn complete_stream_items_step<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    raw: Vec<Value>,
) -> StepResult<'a, StreamItemsCompleted> {
    match complete_stream_items_inner(
        ctx,
        plan,
        item_type,
        parent_type_name,
        field_name,
        field_nodes,
        path,
        local,
        item_locals,
        start_index,
        raw,
    ) {
        StreamItemsStep::Ready(done) => StepResult::Ready(done),
        StreamItemsStep::Pending(pending) => {
            StepResult::Pending(Box::pin(await_stream_items_pending(pending)))
        }
    }
}

/// Synchronous-first counterpart of [`delegate_field`]: runs
/// `execute_field_step` for `response_name` at `[parent_path..., response_name]`
/// with zero path `Vec` allocation (for depths `<= 3`) and zero `BoxFuture`
/// allocation when the field completes synchronously.
#[allow(clippy::too_many_arguments)]
pub(crate) fn delegate_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &'a Value,
    response_name: &'a str,
    nodes: &[&'a ast::Field],
    parent_path: &'a [PathSegment],
    local: &LocalContext,
) -> StepResult<'a, FieldOutcome> {
    let type_resolvers = ctx.get_type_resolvers(&parent_type.name);
    let is_intro_obj = is_introspection_type(&parent_type.name);
    let is_query_root = parent_type.name == ctx.schema.query_type_name();
    let mut cf = build_collected_field(
        ctx,
        parent_type,
        type_resolvers,
        is_intro_obj,
        is_query_root,
        response_name,
        nodes[0],
    );
    for node in &nodes[1..] {
        cf.nodes.push(node);
    }
    let saved = saved_segments(parent_path);
    let mut detached: Option<PendingDetachedField<'a>> = None;
    let step = if ctx.has_field_hooks {
        let mut active = ActivePathBuf::from_saved(&saved);
        active.push_field(response_name);
        let mut exec_path = ExecPath::Active(&mut active);
        execute_field_step(
            ctx,
            parent_type,
            parent_value,
            &cf,
            &mut exec_path,
            local,
            &mut detached,
        )
    } else {
        let parent_node = PathNode::Saved(saved.as_slice());
        let mut exec_path = ExecPath::Lazy(PathNode::Field(&parent_node, response_name));
        execute_field_step(
            ctx,
            parent_type,
            parent_value,
            &cf,
            &mut exec_path,
            local,
            &mut detached,
        )
    };
    match step {
        FieldStep::Ready(outcome) => StepResult::Ready(outcome),
        FieldStep::PendingDetached => StepResult::Pending(
            detached
                .take()
                .expect("PendingDetached always populates the slot")
                .into_boxed(ctx),
        ),
        FieldStep::PendingFuture(fut) => StepResult::Pending(fut),
    }
}

/// `CompleteValue` of `value` against `return_type` with the general
/// executor, at response `path` (a streamed or spine list item): the value
/// counterpart of [`delegate_field`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn delegate_complete_value<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    nodes: &[&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    value: Value,
) -> Result<Value, NullBubble> {
    match delegate_complete_value_step(
        ctx,
        return_type,
        parent_type_name,
        field_name,
        nodes,
        path,
        local,
        local_tree,
        value,
    ) {
        StepResult::Ready(result) => result,
        StepResult::Pending(fut) => fut.await,
    }
}

/// Synchronous-first [`delegate_complete_value`]: completes `value` as far
/// as it goes without waiting.
#[allow(clippy::too_many_arguments)]
pub(crate) fn delegate_complete_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    nodes: &[&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    value: Value,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let saved = saved_segments(path);
    if ctx.has_field_hooks {
        let mut active = ActivePathBuf::from_saved(&saved);
        let mut exec_path = ExecPath::Active(&mut active);
        complete_value_step(
            ctx,
            return_type,
            parent_type_name,
            field_name,
            nodes,
            None,
            None,
            &mut exec_path,
            local,
            local_tree,
            ValueInput::Owned(value),
        )
    } else {
        let mut exec_path = ExecPath::Lazy(PathNode::Saved(saved.as_slice()));
        complete_value_step(
            ctx,
            return_type,
            parent_type_name,
            field_name,
            nodes,
            None,
            None,
            &mut exec_path,
            local,
            local_tree,
            ValueInput::Owned(value),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TaggedHook {
        tag: &'static str,
        phases: InstrumentationPhases,
        panic_on_start: bool,
        cancelled: AtomicUsize,
    }

    impl TaggedHook {
        fn new(tag: &'static str) -> Arc<Self> {
            Arc::new(Self {
                tag,
                phases: InstrumentationPhases::VALIDATE,
                panic_on_start: false,
                cancelled: AtomicUsize::new(0),
            })
        }

        fn req(tag: &'static str, panic_on_start: bool) -> Arc<Self> {
            Arc::new(Self {
                tag,
                phases: InstrumentationPhases::REQUEST,
                panic_on_start,
                cancelled: AtomicUsize::new(0),
            })
        }
    }

    impl Instrumentation for TaggedHook {
        fn phases(&self) -> InstrumentationPhases {
            self.phases
        }

        fn on_request_start(&self, _ctx: &mut crate::RequestContext<'_>) -> crate::RequestAction {
            assert!(
                !self.panic_on_start,
                "boom in on_request_start ({})",
                self.tag
            );
            crate::RequestAction::Continue
        }

        fn on_request_cancelled(&self, _ctx: &crate::RequestEndContext<'_>) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn hook_tags(
        slice: &[Arc<dyn Instrumentation>],
        known: &[&Arc<TaggedHook>],
    ) -> Vec<&'static str> {
        slice
            .iter()
            .map(|inst| {
                known
                    .iter()
                    .find(|k| Arc::as_ptr(k).cast::<()>() == Arc::as_ptr(inst).cast::<()>())
                    .expect("known hook")
                    .tag
            })
            .collect()
    }

    /// Pins every one of the 24 `(InstrumentationStoragePhase,
    /// InstrumentationStorageEvent)` pairs of [`storage_transition`] against
    /// `StorageTransition(p, ev)` in
    /// `crates/artemis-core/spec/RequestInstrumentations.tla`, and executes
    /// each pair on a real [`ExecutionRequest`] to verify that actual storage
    /// phase and canonical `[shared..., owned...]` order agree with the table.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn storage_transition_agrees_with_spec_on_every_pair() {
        use InstrumentationStorageAction as A;
        use InstrumentationStorageEvent as E;
        use InstrumentationStoragePhase as P;

        let table: &[(P, E, P, A)] = &[
            (P::Empty, E::WithOwned, P::OwnedOnly, A::PushOwned),
            (
                P::SharedOnly,
                E::WithOwned,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenPush,
            ),
            (P::OwnedOnly, E::WithOwned, P::OwnedOnly, A::PushOwned),
            (
                P::Split,
                E::WithOwned,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenPush,
            ),
            (
                P::Empty,
                E::WithSharedNonEmpty,
                P::SharedOnly,
                A::StoreShared,
            ),
            (
                P::SharedOnly,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenExtend,
            ),
            (
                P::OwnedOnly,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::ExtendOwnedWithShared,
            ),
            (
                P::Split,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenExtend,
            ),
            (P::Empty, E::WithSharedEmpty, P::Empty, A::Noop),
            (P::SharedOnly, E::WithSharedEmpty, P::SharedOnly, A::Noop),
            (P::OwnedOnly, E::WithSharedEmpty, P::OwnedOnly, A::Noop),
            (P::Split, E::WithSharedEmpty, P::Split, A::Noop),
            (P::Empty, E::Normalize, P::Empty, A::Noop),
            (P::SharedOnly, E::Normalize, P::SharedOnly, A::Noop),
            (P::OwnedOnly, E::Normalize, P::OwnedOnly, A::Noop),
            (
                P::Split,
                E::Normalize,
                P::OwnedOnly,
                A::MergeSharedBeforeOwned,
            ),
            (P::Empty, E::ResolveRef, P::Empty, A::BorrowEmpty),
            (P::SharedOnly, E::ResolveRef, P::SharedOnly, A::BorrowShared),
            (P::OwnedOnly, E::ResolveRef, P::OwnedOnly, A::BorrowOwned),
            (P::Split, E::ResolveRef, P::Split, A::MaterializeSplit),
            (P::Empty, E::TakeOwned, P::Empty, A::TakeEmpty),
            (P::SharedOnly, E::TakeOwned, P::Empty, A::TakeShared),
            (P::OwnedOnly, E::TakeOwned, P::Empty, A::TakeOwnedVec),
            (P::Split, E::TakeOwned, P::Empty, A::TakeMergedSplit),
        ];

        assert_eq!(table.len(), 24, "4 phases x 6 events");

        let s = TaggedHook::new("S");
        let o = TaggedHook::new("O");
        let x = TaggedHook::new("X");
        let known = [&s, &o, &x];

        let make_phase = |phase: P| -> (ExecutionRequest, Vec<&'static str>) {
            let mut req = ExecutionRequest::new("{ a }");
            let tags = match phase {
                P::Empty => vec![],
                P::SharedOnly => {
                    req = req.shared_instrumentations(Arc::from([
                        s.clone() as Arc<dyn Instrumentation>
                    ]));
                    vec!["S"]
                }
                P::OwnedOnly => {
                    req.instrumentations.push(o.clone());
                    vec!["O"]
                }
                P::Split => {
                    req = req.shared_instrumentations(Arc::from([
                        s.clone() as Arc<dyn Instrumentation>
                    ]));
                    req.instrumentations.push(o.clone());
                    vec!["S", "O"]
                }
            };
            assert_eq!(req.storage_phase(), phase);
            (req, tags)
        };

        for &(phase, event, expected_next, expected_action) in table {
            assert_eq!(
                storage_transition(phase, event),
                (expected_next, expected_action),
                "table mismatch for ({phase:?}, {event:?})"
            );

            let (mut req, mut expected_tags) = make_phase(phase);
            match event {
                E::WithOwned => {
                    req = req.instrumentation(x.clone());
                    expected_tags.push("X");
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::WithSharedNonEmpty => {
                    req = req.shared_instrumentations(Arc::from([
                        x.clone() as Arc<dyn Instrumentation>
                    ]));
                    expected_tags.push("X");
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::WithSharedEmpty => {
                    req = req.shared_instrumentations(Arc::from([]));
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::Normalize => {
                    let slice = req.normalize_instrumentations();
                    assert_eq!(hook_tags(slice, &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
                E::ResolveRef => {
                    let resolved = req.resolve_instrumentations();
                    assert_eq!(
                        matches!(resolved, ResolvedInstrumentations::Merged(_)),
                        phase == P::Split
                    );
                    assert_eq!(hook_tags(resolved.as_slice(), &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
                E::TakeOwned => {
                    let taken = req.take_owned_instrumentations();
                    assert_eq!(
                        matches!(taken, OwnedInstrumentations::Shared(_)),
                        phase == P::SharedOnly
                    );
                    assert_eq!(hook_tags(taken.as_slice(), &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
            }
        }
    }

    /// Bug 4 (`StoragePreservedOnUnwind`): a panic unwinding out of
    /// `on_request_start` inside `start_request_mut` must leave `request`'s
    /// instrumentations intact (and cancel any outer hooks that already started).
    #[test]
    fn start_request_mut_preserves_instrumentations_on_unwind() {
        let schema = crate::SchemaBuilder::new()
            .add_sdl("type Query { a: String }")
            .build()
            .unwrap();

        // Case 1: SharedOnly storage
        let h1 = TaggedHook::req("S1", false);
        let h2 = TaggedHook::req("S2", true);
        let mut req_shared = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([
            h1.clone() as Arc<dyn Instrumentation>,
            h2.clone() as Arc<dyn Instrumentation>,
        ]));
        let masks = PhaseMasks::from_slice(req_shared.normalize_instrumentations());
        let mut states = RequestStates::EMPTY;
        let res = catch_unwind(AssertUnwindSafe(|| {
            let _ = start_request_mut(&schema, &mut req_shared, &mut states, masks.request);
        }));
        assert!(res.is_err(), "expected panic from S2");
        assert_eq!(h1.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(
            req_shared.storage_phase(),
            InstrumentationStoragePhase::SharedOnly
        );
        assert_eq!(req_shared.effective_instrumentations().len(), 2);

        // Case 2: Split storage normalized before start_request_mut
        let s1 = TaggedHook::req("S", false);
        let o1 = TaggedHook::req("O", true);
        let mut req_split = ExecutionRequest::new("{ a }")
            .shared_instrumentations(Arc::from([s1.clone() as Arc<dyn Instrumentation>]));
        req_split.instrumentations.push(o1.clone());
        let masks2 = PhaseMasks::from_slice(req_split.normalize_instrumentations());
        let mut states2 = RequestStates::EMPTY;
        let res2 = catch_unwind(AssertUnwindSafe(|| {
            let _ = start_request_mut(&schema, &mut req_split, &mut states2, masks2.request);
        }));
        assert!(res2.is_err(), "expected panic from O");
        assert_eq!(s1.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(
            req_split.storage_phase(),
            InstrumentationStoragePhase::OwnedOnly
        );
        assert_eq!(req_split.effective_instrumentations().len(), 2);
    }
}
