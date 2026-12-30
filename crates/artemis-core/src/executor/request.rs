//! Request/response types, parse defaults, operation-type filters, and
//! instrumentation storage state transitions.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use artemis_parser as ast;

use crate::dispatch::BatchDispatcher;
use crate::error::{GraphQLError, codes};
use crate::headers::ResponseHeaders;
use crate::incremental::IncrementalParts;
use crate::instrumentation::{Instrumentation, OwnedInstrumentations};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{RequestData, ResolverRegistry};
use crate::subscription::EventScope;
use crate::timeout::Timer;
use crate::types::Schema;
use crate::value::{JsonSink, Value};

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
    /// GraphQL document source text (ignored when calling [`super::execute_document`] directly).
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
    pub(super) shared_instrumentations: Option<Arc<[Arc<dyn Instrumentation>]>>,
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
    /// [`super::execute`], [`super::execute_document`], [`crate::subscribe`] and
    /// [`crate::execute_incremental`], whatever document a hook resolved or
    /// a cache supplied, with validation on or off. Instrumentation hooks
    /// cannot change it. A transport sets it for requests that must not
    /// change state, such as GraphQL over HTTP's GET
    /// (`OperationTypes::ALL.without(OperationTypes::MUTATION)`).
    pub allowed_operations: OperationTypes,
    /// Whether GraphQL introspection (`__schema` and `__type` on the query
    /// root type) is enabled for this request (default `true`).
    ///
    /// When `false`, any operation selecting `__schema` or `__type` (directly,
    /// aliased, inside inline fragments, or via reachable named fragments) is
    /// rejected before execution with [`codes::INTROSPECTION_DISABLED`]
    /// (one error per offending selection, located at the field, and
    /// [`RequestOutcome::ValidationFailed`](crate::RequestOutcome::ValidationFailed)).
    /// Only the selected operation is checked, and the check is static:
    /// `@skip` / `@include` do not exempt a selection. `__typename` is always
    /// allowed.
    ///
    /// Enforced across [`super::execute`], [`super::execute_document`],
    /// [`crate::subscribe`], and [`crate::execute_incremental`], including on
    /// [`DocumentCache`](crate::DocumentCache) hits and when
    /// [`validate`](Self::validate) is `false`, with zero overhead when `true`.
    pub introspection: bool,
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
    ///
    /// If `data` also carries an active [`crate::Cancellation`] inherited from
    /// an enclosing request, the stricter (earlier) deadline wins. That choice
    /// is made once, when this request starts: it holds even if the enclosing
    /// request completes first. Remove [`crate::Cancellation`] from `data` to
    /// run detached nested work.
    ///
    /// For a subscription, the inherited deadline bounds only the setup; each
    /// event execution gets a fresh `timeout`.
    pub timeout: Option<Duration>,
    /// Optional absolute deadline (default `None`). When both `deadline` and
    /// `timeout` (or an active inherited [`crate::Cancellation`] in `data`) are
    /// set, the earlier (stricter) deadline wins.
    pub deadline: Option<Instant>,
    /// Optional custom [`Timer`] driving async timeouts (default `None`: uses
    /// the built-in lazy `std` timer thread). It drives this request's own
    /// `timeout` / `deadline`; an incremental stream bounded only by an
    /// inherited [`crate::Cancellation`] waits on the built-in timer.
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
pub(super) fn operation_not_allowed(ty: ast::OperationType) -> ExecutionResponse {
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
pub(super) fn refuse_operation(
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn storage_transition(
    phase: InstrumentationStoragePhase,
    event: InstrumentationStorageEvent,
) -> (InstrumentationStoragePhase, InstrumentationStorageAction) {
    use InstrumentationStorageAction as A;
    use InstrumentationStorageEvent as E;
    use InstrumentationStoragePhase as P;

    match phase {
        P::Empty => match event {
            E::WithOwned => (P::OwnedOnly, A::PushOwned),
            E::WithSharedNonEmpty => (P::SharedOnly, A::StoreShared),
            E::WithSharedEmpty | E::Normalize => (P::Empty, A::Noop),
            E::ResolveRef => (P::Empty, A::BorrowEmpty),
            E::TakeOwned => (P::Empty, A::TakeEmpty),
        },
        P::SharedOnly => match event {
            E::WithOwned => (P::OwnedOnly, A::MergeSharedBeforeOwnedThenPush),
            E::WithSharedNonEmpty => (P::OwnedOnly, A::MergeSharedBeforeOwnedThenExtend),
            E::WithSharedEmpty | E::Normalize => (P::SharedOnly, A::Noop),
            E::ResolveRef => (P::SharedOnly, A::BorrowShared),
            E::TakeOwned => (P::Empty, A::TakeShared),
        },
        P::OwnedOnly => match event {
            E::WithOwned => (P::OwnedOnly, A::PushOwned),
            E::WithSharedNonEmpty => (P::OwnedOnly, A::ExtendOwnedWithShared),
            E::WithSharedEmpty | E::Normalize => (P::OwnedOnly, A::Noop),
            E::ResolveRef => (P::OwnedOnly, A::BorrowOwned),
            E::TakeOwned => (P::Empty, A::TakeOwnedVec),
        },
        P::Split => match event {
            E::WithOwned => (P::OwnedOnly, A::MergeSharedBeforeOwnedThenPush),
            E::WithSharedNonEmpty => (P::OwnedOnly, A::MergeSharedBeforeOwnedThenExtend),
            E::WithSharedEmpty => (P::Split, A::Noop),
            E::Normalize => (P::OwnedOnly, A::MergeSharedBeforeOwned),
            E::ResolveRef => (P::Split, A::MaterializeSplit),
            E::TakeOwned => (P::Empty, A::TakeMergedSplit),
        },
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
            introspection: true,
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
    ///
    /// Passing an `Arc<T>` is transparently found by
    /// [`RequestData::get::<T>()`], [`RequestData::get_arc::<T>()`],
    /// `data_opt::<T>()`, and `data_arc::<T>()`; prefer
    /// [`ExecutionRequest::data_arc`] to avoid the extra outer `Arc` wrapper.
    /// Direct `T` entries take precedence over wrapped `Arc<T>` entries.
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.data.insert(value);
        self
    }

    /// Insert an `Arc`-wrapped request-scoped context value without an extra
    /// outer `Arc` wrapper. Keyed by the inner type `T`, not `Arc<T>`.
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
    ///
    /// Passing an `Arc<T>` is transparently found by `local_opt::<T>()` and
    /// `local_arc::<T>()`; prefer [`ExecutionRequest::local_arc`] to avoid
    /// the extra outer `Arc` wrapper.
    pub fn local<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.local_context.insert(value);
        self
    }

    /// Layer an `Arc`-wrapped value onto the initial subtree-scoped
    /// [`LocalContext`] without an extra outer `Arc` wrapper. Keyed by `T`,
    /// not `Arc<T>`.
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

    /// Exhaustively move every non-`Copy` field out of `self` without running
    /// any user-controlled `Drop` impls, for atomic transfer into
    /// [`OwnedRequestHooks`](crate::instrumentation::OwnedRequestHooks)
    /// (`spec/HookClose.tla`).
    pub(crate) fn into_handoff_parts(
        mut self,
    ) -> (
        RequestData,
        OrderedMap<String, Value>,
        OwnedInstrumentations,
        crate::stream_setup::RequestHandoffParts,
        Option<String>,
    ) {
        let owned_instrumentations = self.take_owned_instrumentations();
        let Self {
            query,
            document_id,
            operation_name,
            variables: raw_variables,
            extensions,
            root_value,
            data,
            local_context,
            resolvers,
            dispatcher,
            instrumentations: empty_insts,
            shared_instrumentations: empty_shared,
            validate: _,
            parse_options: _,
            max_depth: _,
            allowed_operations: _,
            introspection: _,
            event_scope,
            timeout: _,
            deadline: _,
            timer,
        } = self;
        debug_assert!(empty_insts.is_empty());
        debug_assert!(empty_shared.is_none());
        let parts = crate::stream_setup::RequestHandoffParts {
            query,
            operation_name,
            root_value,
            raw_variables,
            local_context,
            resolvers,
            dispatcher,
            event_scope,
            timer,
        };
        (data, extensions, owned_instrumentations, parts, document_id)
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

    /// Enable or disable GraphQL introspection (`__schema` and `__type` on the
    /// query root type) for this request (default `true`; see
    /// [`ExecutionRequest::introspection`]).
    pub fn introspection(mut self, enabled: bool) -> Self {
        self.introspection = enabled;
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
                sink.push_rbrace();
            } else {
                sink.push_str("{}");
            }
            return;
        }
        sink.push_lbrace();
        let mut first = true;
        if !self.errors.is_empty() {
            first = false;
            sink.push_str("\"errors\":[");
            for (i, err) in self.errors.iter().enumerate() {
                if i > 0 {
                    sink.push_comma();
                }
                err.write_json_into(sink);
            }
            sink.push_rbracket();
        }
        if let Some(data) = &self.data {
            if !first {
                sink.push_comma();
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
                sink.push_comma();
            }
            sink.push_str("\"extensions\":{");
            for (i, (k, v)) in self.extensions.iter().enumerate() {
                if i > 0 {
                    sink.push_comma();
                }
                sink.write_json_key_colon(k);
                sink.write_value(v);
            }
            sink.push_rbrace();
        }
        sink.push_rbrace();
    }
}
