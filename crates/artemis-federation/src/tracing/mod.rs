//! Apollo federated inline tracing (`ftv1`).
//!
//! When an Apollo Router or Gateway sends the HTTP header
//! `apollo-federation-include-trace: ftv1` to a subgraph, the subgraph records
//! per-field timing and errors into a protobuf `Trace` message (defined by
//! Apollo's `reports.proto`), base64-encodes it, and returns it in
//! `extensions.ftv1`.
//!
//! [`FederatedTracingInstrumentation`] implements [`artemis_core::Instrumentation`]
//! using only the public wrapping hooks:
//!
//! - **Zero cost when the header is absent.** [`Instrumentation::on_request_start`]
//!   returns [`RequestAction::Skip`], opting out of every remaining phase and
//!   per-field hook so requests without the header incur zero allocations and
//!   stay on `artemis-core`'s uninstrumented fast path.
//! - **No runtime protobuf or base64 dependencies.** The inline-trace subset of
//!   `reports.proto` (`Trace`, `Trace.Node`, `Trace.Error`, `Trace.Location`,
//!   and `google.protobuf.Timestamp`) and standard base64 encoding are written
//!   directly in this crate and verified in tests against independent decoders.
//! - **Subscriptions and `@defer`/`@stream`.** Inline `ftv1` traces belong to
//!   single subgraph HTTP responses (`extensions.ftv1`). For streaming responses
//!   (active `@defer`/`@stream` incremental delivery and subscriptions),
//!   [`Instrumentation::on_request_end`] receives `None` and no `ftv1` extension
//!   is emitted (matching Apollo Server's `ApolloServerPluginInlineTrace`).
//!   Subscriptions also stop per-field recording once the stream starts (or,
//!   if another instrumentation answered `wrap_subscribe`, at the first
//!   event) so long-lived event streams pay no tracing cost, and a source
//!   error response mid-stream carries no trace. Request errors before
//!   streaming begins (parse, validation, or subscribe failures) still receive a
//!   normal single error response with `extensions.ftv1` when the header was
//!   sent. Incremental delivery records fields until the stream ends and then
//!   discards the trace.
//!
//! Each request's trace goes through one explicit lifecycle
//! (`lifecycle::transition`, model-checked in `spec/TraceLifecycle.tla`):
//! `Recording`, then `Streaming` for subscriptions, then `Finished` after
//! exactly one emission or discard.

mod base64;
mod decode;
mod lifecycle;
mod proto;

pub use self::decode::{
    Ftv1DecodeError, Ftv1Error, Ftv1Location, Ftv1Node, Ftv1NodeId, Ftv1Timestamp, Ftv1Trace,
    decode_ftv1, decode_ftv1_bytes,
};

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Instant, SystemTime};

use artemis_core::{
    BoxFuture, EventStream, ExecutionResponse, FieldInstrumentationContext, GraphQLError,
    Instrumentation, InstrumentationPhases, NextSubscribe, OrderedMap, PathSegment, RequestAction,
    RequestContext, RequestEndContext, SubscribeContext, TypeRef, ValidationCacheability, Value,
};

use crate::transform::FnvBuildHasher;

use self::lifecycle::{
    FieldFilterPolicy, FieldStartStep, TraceAction, TraceEvent, TracePhase, classify_field_end,
    decide_field_start, transition,
};
use self::proto::{
    MAX_NODE_CHILDREN, NONE, NodeId, SpanState, StrId, StringTable, Timestamp, TraceError,
    TraceErrorEntry, TraceLocation, TraceNode, bytes_eq, encode_trace, str_eq,
};

/// HTTP header name sent by Apollo Router / Gateway to request an inline trace.
pub const FEDERATED_TRACING_HEADER_NAME: &str = "apollo-federation-include-trace";

/// Expected value of [`FEDERATED_TRACING_HEADER_NAME`] for federated tracing v1.
pub const FEDERATED_TRACING_HEADER_VALUE: &str = "ftv1";

/// Response `extensions` key holding the base64-encoded protobuf `Trace`.
pub const FEDERATED_TRACING_EXTENSION_KEY: &str = "ftv1";

/// Typed request-context value indicating that the caller requested an Apollo
/// federated inline trace for this GraphQL request.
///
/// Instrumentations do not read HTTP headers directly; instead, the transport
/// parses the `apollo-federation-include-trace` header and places
/// `FederatedTracingRequest::Ftv1` into [`artemis_core::RequestData`] (or
/// `artemis_server::Request::data`). `artemis-axum`'s `GraphQL` service does
/// this automatically when federated tracing is enabled on the server, and
/// also exposes a helper for custom handlers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FederatedTracingRequest {
    /// Federated tracing v1 (`apollo-federation-include-trace: ftv1`).
    #[default]
    Ftv1,
}

impl FederatedTracingRequest {
    /// Parse an `apollo-federation-include-trace` header value.
    ///
    /// Returns `Some(FederatedTracingRequest::Ftv1)` when `value` (ignoring
    /// surrounding ASCII whitespace) equals [`FEDERATED_TRACING_HEADER_VALUE`],
    /// and `None` otherwise.
    #[inline]
    pub fn from_header_value(value: &str) -> Option<Self> {
        (value.trim() == FEDERATED_TRACING_HEADER_VALUE).then_some(Self::Ftv1)
    }
}

/// Function transforming or filtering a [`GraphQLError`] before it is written
/// into an `ftv1` trace. Returning `None` omits the error from the trace.
pub type ErrorTransformFn = Arc<dyn Fn(&GraphQLError) -> Option<GraphQLError> + Send + Sync>;

/// Predicate deciding whether a request should produce an `ftv1` trace.
pub type ShouldTraceFn = Arc<dyn Fn(&RequestContext<'_>) -> bool + Send + Sync>;

/// Predicate deciding whether an individual field resolution should be
/// recorded as a `Trace.Node` in an `ftv1` trace.
pub type ShouldTraceFieldFn = Arc<dyn Fn(&FieldInstrumentationContext<'_>) -> bool + Send + Sync>;

/// Controls how GraphQL errors are recorded inside an `ftv1` trace.
#[derive(Clone, Default)]
pub enum FederatedTracingErrorPolicy {
    /// Record errors as they appear in the GraphQL response (default, matching
    /// `federation-jvm`; `artemis-server`'s `ErrorPolicy` has already masked
    /// internal resolver errors before they reach the response).
    #[default]
    Unmodified,
    /// Replace every error message with `"<masked>"` and replace extensions
    /// with `{"maskedBy": "artemis-federation"}`, preserving error locations
    /// and response paths (matching Apollo Server's masked mode).
    Masked,
    /// Transform or drop each error before recording it in the trace. The
    /// error is attached to the node at the transformed error's `path`.
    Transform(ErrorTransformFn),
}

impl fmt::Debug for FederatedTracingErrorPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unmodified => f.write_str("Unmodified"),
            Self::Masked => f.write_str("Masked"),
            Self::Transform(_) => f.write_str("Transform(..)"),
        }
    }
}

/// Configuration for [`FederatedTracingInstrumentation`].
#[derive(Clone)]
pub struct FederatedTracingOptions {
    errors: FederatedTracingErrorPolicy,
    include_error_json: bool,
    include_trivial_fields: bool,
    should_trace: Option<ShouldTraceFn>,
    should_trace_field: Option<ShouldTraceFieldFn>,
}

impl Default for FederatedTracingOptions {
    fn default() -> Self {
        Self {
            errors: FederatedTracingErrorPolicy::Unmodified,
            include_error_json: true,
            include_trivial_fields: true,
            should_trace: None,
            should_trace_field: None,
        }
    }
}

impl fmt::Debug for FederatedTracingOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FederatedTracingOptions")
            .field("errors", &self.errors)
            .field("include_error_json", &self.include_error_json)
            .field("include_trivial_fields", &self.include_trivial_fields)
            .field("custom_should_trace", &self.should_trace.is_some())
            .field(
                "custom_should_trace_field",
                &self.should_trace_field.is_some(),
            )
            .finish()
    }
}

impl FederatedTracingOptions {
    /// Default options: trace when [`FederatedTracingRequest::Ftv1`] is present
    /// in [`artemis_core::RequestData`], trace all fields
    /// (`include_trivial_fields = true`), and include response errors
    /// unmodified with their JSON payload.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set how errors are recorded in the trace.
    pub fn errors(mut self, errors: FederatedTracingErrorPolicy) -> Self {
        self.errors = errors;
        self
    }

    /// Mask all error messages and extensions in traces (`"<masked>"`).
    pub fn mask_errors(mut self) -> Self {
        self.errors = FederatedTracingErrorPolicy::Masked;
        self
    }

    /// Set a custom error transformer/filter for traces.
    pub fn transform_errors<F>(mut self, f: F) -> Self
    where
        F: Fn(&GraphQLError) -> Option<GraphQLError> + Send + Sync + 'static,
    {
        self.errors = FederatedTracingErrorPolicy::Transform(Arc::new(f));
        self
    }

    /// Whether to populate `Trace.Error.json` with the JSON serialization of
    /// each error (default `true`, matching Apollo Server).
    pub const fn include_error_json(mut self, include: bool) -> Self {
        self.include_error_json = include;
        self
    }

    /// Whether to record trivial fields without a custom resolver (default
    /// property lookups and built-in introspection, where
    /// [`FieldInstrumentationContext::has_custom_resolver`] is `false`),
    /// defaulting to `true` for full backwards compatibility.
    ///
    /// When `false`:
    /// - Successful trivial fields are omitted from `Trace.Node` with zero
    ///   per-field tree mutations.
    /// - Custom-resolved fields remain traced; if a custom-resolved child
    ///   sits beneath skipped trivial parent objects or list elements, bare
    ///   intermediate container nodes (empty `parent_type`, `type`, and
    ///   `original_field_name`, with zero timestamps) are created lazily to
    ///   preserve the response path.
    /// - Errors on skipped or coerced trivial fields are still recorded at
    ///   their exact response paths in the trace.
    pub const fn include_trivial_fields(mut self, include: bool) -> Self {
        self.include_trivial_fields = include;
        self
    }

    /// Override the predicate that decides whether a request is traced.
    ///
    /// By default, tracing runs only when [`FederatedTracingRequest::Ftv1`] is
    /// present in [`artemis_core::RequestData`].
    pub fn should_trace<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&RequestContext<'_>) -> bool + Send + Sync + 'static,
    {
        self.should_trace = Some(Arc::new(predicate));
        self
    }

    /// Set a field-level predicate deciding whether an individual field
    /// resolution is recorded in the `ftv1` trace.
    ///
    /// When unset (`None`, the default), there is zero closure overhead. When
    /// set, it runs at most once per field in [`Instrumentation::on_field_start`]
    /// outside the trace-tree lock (so a panic or re-entrant work in the
    /// predicate cannot poison or deadlock the trace tree). Once a request
    /// transitions to streaming (subscriptions) or finishes and publishes that
    /// phase, no newly started `on_field_start` invokes the predicate; if a
    /// transition happens concurrently while an in-flight predicate is running,
    /// the subsequent locked commit discards the result so no node is recorded
    /// and no per-field token is returned. When combined with
    /// [`Self::include_trivial_fields`] set to `false`, trivial fields
    /// (`!ctx.has_custom_resolver`) are skipped before invoking this predicate.
    /// Errors on skipped fields are still recorded at their response paths.
    pub fn should_trace_field<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&FieldInstrumentationContext<'_>) -> bool + Send + Sync + 'static,
    {
        self.should_trace_field = Some(Arc::new(predicate));
        self
    }

    fn matches(&self, ctx: &RequestContext<'_>) -> bool {
        if let Some(pred) = &self.should_trace {
            return pred(ctx);
        }
        matches!(
            ctx.data().get::<FederatedTracingRequest>(),
            Some(FederatedTracingRequest::Ftv1)
        )
    }

    #[inline]
    fn field_filter_policy(&self) -> FieldFilterPolicy {
        FieldFilterPolicy::from_options(
            self.include_trivial_fields,
            self.should_trace_field.is_some(),
        )
    }

    #[inline]
    fn eval_field_predicate(&self, ctx: &FieldInstrumentationContext<'_>) -> bool {
        self.should_trace_field
            .as_ref()
            .is_none_or(|pred| pred(ctx))
    }

    /// Map `err` for the trace, returning the response path it is recorded
    /// at (the transformed error's path for [`FederatedTracingErrorPolicy::Transform`],
    /// so the node agrees with the error's `json`) and the trace error.
    fn map_error<'e>(&self, err: &'e GraphQLError) -> Option<(Cow<'e, [PathSegment]>, TraceError)> {
        let mapped = match &self.errors {
            FederatedTracingErrorPolicy::Unmodified => {
                return Some((Cow::Borrowed(&err.path), self.trace_error(err)));
            }
            FederatedTracingErrorPolicy::Masked => {
                let mut extensions = OrderedMap::with_capacity(1);
                extensions.insert("maskedBy".to_owned(), Value::from("artemis-federation"));
                GraphQLError {
                    message: "<masked>".to_owned(),
                    locations: err.locations.clone(),
                    path: err.path.clone(),
                    extensions,
                }
            }
            FederatedTracingErrorPolicy::Transform(f) => {
                let mapped = f(err)?;
                let error = self.trace_error(&mapped);
                return Some((Cow::Owned(mapped.path), error));
            }
        };
        Some((Cow::Borrowed(&err.path), self.trace_error(&mapped)))
    }

    fn trace_error(&self, mapped: &GraphQLError) -> TraceError {
        let locations = mapped
            .locations
            .iter()
            .map(|loc| TraceLocation {
                line: u32::try_from(loc.line).unwrap_or(u32::MAX),
                column: u32::try_from(loc.column).unwrap_or(u32::MAX),
            })
            .collect();
        let json = if self.include_error_json {
            mapped.to_value().to_json_string()
        } else {
            String::new()
        };
        TraceError {
            message: mapped.message.clone(),
            locations,
            time_ns: 0,
            json,
        }
    }
}

/// [`artemis_core::Instrumentation`] producing Apollo federated inline traces
/// (`extensions.ftv1`).
///
/// Enable on a server with `ServerBuilder::federated_tracing(true)` (or attach
/// directly via `ExecutionRequest::instrumentation`). When the
/// `apollo-federation-include-trace: ftv1` header is absent, the
/// instrumentation returns [`RequestAction::Skip`] from
/// [`Instrumentation::on_request_start`], incurring zero per-request
/// allocations and zero per-field work.
#[derive(Debug, Default, Clone)]
pub struct FederatedTracingInstrumentation {
    options: FederatedTracingOptions,
}

impl FederatedTracingInstrumentation {
    /// Create a new instrumentation with default [`FederatedTracingOptions`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a new instrumentation with custom [`FederatedTracingOptions`].
    pub const fn with_options(options: FederatedTracingOptions) -> Self {
        Self { options }
    }

    /// Active options.
    pub const fn options(&self) -> &FederatedTracingOptions {
        &self.options
    }
}

/// Cached interned schema metadata for a `(parent_type, field_def)` pair.
#[derive(Clone, Copy, Default)]
struct CachedFieldMeta {
    parent_ptr: usize,
    field_ptr: usize,
    parent_type: StrId,
    field_name: StrId,
    return_type: StrId,
}

const FIELD_CACHE_SET_BITS: u32 = 4;
const FIELD_CACHE_SETS: usize = 1 << FIELD_CACHE_SET_BITS;
#[cfg(test)]
const FIELD_CACHE_SIZE: usize = FIELD_CACHE_SETS * 2;

/// Arena-backed `Trace.Node` tree accumulated during a single traced request.
struct TraceTree {
    nodes: Vec<TraceNode>,
    strings: StringTable,
    errors: Vec<TraceErrorEntry>,
    /// Lazily populated when a wide parent (`>= INDEX_THRESHOLD` children) sees
    /// a lookup that misses both `last_child` and sequential-index fast paths.
    child_index: Option<HashMap<(u32, NodeId), u32, FnvBuildHasher>>,
    /// Lazily populated tail pointers for nodes with `>= 2` errors so
    /// `record_error` appends in O(1) while preserving exact error order and
    /// keeping `TraceNode` at 64 bytes (boxed so error-free traces pay 8B).
    #[allow(clippy::box_collection)]
    error_tails: Option<Box<HashMap<u32, u32, FnvBuildHasher>>>,
    /// 2-way set-associative cache (16 sets x 2 ways = 32 entries) avoiding
    /// repeated `StringTable::intern` and `TypeRef` formatting for the same
    /// schema field across list/entity items without direct-mapped thrashing.
    field_cache: [[CachedFieldMeta; 2]; FIELD_CACHE_SETS],
    /// Most recently started field node, used as an O(depth) hint in
    /// `end_field` so synchronous fields avoid re-walking from root.
    last_started: u32,
}

impl TraceTree {
    const INDEX_THRESHOLD: u32 = 16;

    fn new() -> Self {
        let mut nodes = Vec::with_capacity(32);
        nodes.push(TraceNode::new(NodeId::Root, NONE));
        Self {
            nodes,
            strings: StringTable::new(),
            errors: Vec::new(),
            child_index: None,
            error_tails: None,
            field_cache: [[CachedFieldMeta::default(); 2]; FIELD_CACHE_SETS],
            last_started: NONE,
        }
    }

    #[inline]
    fn resolve_field_meta(
        &mut self,
        parent_ptr: usize,
        field_ptr: usize,
        parent_type: &str,
        field_name: &str,
        return_type: &TypeRef,
    ) -> CachedFieldMeta {
        // Fibonacci multiplicative mix spreads aligned `FieldDef`/`ObjectType`
        // pointers uniformly across all 16 2-way sets. Within a single request
        // `&Schema` (and static introspection `&FieldDef`s) is immovable, so
        // `(parent_ptr, field_ptr)` uniquely identifies the field and non-zero
        // `field_ptr` distinguishes populated slots from empty.
        #[allow(clippy::cast_possible_truncation)]
        const FIB_MUL: usize = if usize::BITS == 64 {
            0x9E37_79B9_7F4A_7C15_u64 as usize
        } else {
            0x9E37_79B9_u32 as usize
        };
        debug_assert!(field_ptr != 0);
        let set_idx = (field_ptr ^ parent_ptr.rotate_left(17)).wrapping_mul(FIB_MUL)
            >> (usize::BITS - FIELD_CACHE_SET_BITS);
        let set = &self.field_cache[set_idx];
        if set[0].field_ptr == field_ptr && set[0].parent_ptr == parent_ptr {
            return set[0];
        }
        if set[1].field_ptr == field_ptr && set[1].parent_ptr == parent_ptr {
            return set[1];
        }
        self.resolve_field_meta_miss(
            set_idx,
            parent_ptr,
            field_ptr,
            parent_type,
            field_name,
            return_type,
        )
    }

    #[cold]
    #[inline(never)]
    fn resolve_field_meta_miss(
        &mut self,
        set_idx: usize,
        parent_ptr: usize,
        field_ptr: usize,
        parent_type: &str,
        field_name: &str,
        return_type: &TypeRef,
    ) -> CachedFieldMeta {
        let meta = CachedFieldMeta {
            parent_ptr,
            field_ptr,
            parent_type: self.strings.intern(parent_type),
            field_name: self.strings.intern(field_name),
            return_type: self.strings.intern_type_ref(return_type),
        };
        let set = &mut self.field_cache[set_idx];
        set[1] = set[0];
        set[0] = meta;
        meta
    }

    /// Look up an existing child of `parent_idx` matching `seg` without
    /// mutating the tree or interning strings.
    #[cfg(test)]
    fn find_child(&self, parent_idx: u32, seg: &PathSegment) -> Option<u32> {
        let parent = &self.nodes[parent_idx as usize];
        let last_child = parent.last_child;
        match seg {
            PathSegment::Index(idx) => {
                let idx_u32 = u32::try_from(*idx).unwrap_or(u32::MAX);
                if last_child != NONE
                    && self.nodes[last_child as usize].id == NodeId::Index(idx_u32)
                {
                    return Some(last_child);
                }
                if parent.is_indexed() {
                    return self
                        .child_index
                        .as_ref()
                        .and_then(|m| m.get(&(parent_idx, NodeId::Index(idx_u32))).copied());
                }
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if node.id == NodeId::Index(idx_u32) {
                        return Some(cur);
                    }
                    cur = node.next_sibling;
                }
                None
            }
            PathSegment::Field(name) => {
                let name_bytes = name.as_bytes();
                if last_child != NONE
                    && let NodeId::ResponseName(name_id) = self.nodes[last_child as usize].id
                    && bytes_eq(self.strings.get_bytes(name_id), name_bytes)
                {
                    return Some(last_child);
                }
                if parent.is_indexed() {
                    let name_id = self.strings.lookup(name)?;
                    return self.child_index.as_ref().and_then(|m| {
                        m.get(&(parent_idx, NodeId::ResponseName(name_id))).copied()
                    });
                }
                let spans = self.strings.spans_slice();
                let text = self.strings.text().as_bytes();
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if let NodeId::ResponseName(name_id) = node.id {
                        let span = spans[name_id.0 as usize];
                        let start = span.offset as usize;
                        if bytes_eq(&text[start..start + span.len as usize], name_bytes) {
                            return Some(cur);
                        }
                    }
                    cur = node.next_sibling;
                }
                None
            }
        }
    }

    /// Look up an existing node at `path` without creating nodes or interning
    /// strings.
    #[cfg(test)]
    fn find_node(&self, path: &[PathSegment]) -> Option<u32> {
        let mut cur = 0u32;
        for seg in path {
            cur = self.find_child(cur, seg)?;
        }
        Some(cur)
    }

    /// Look up an existing child of `parent_idx` matching `seg`, lazily
    /// indexing wide parents (`>= INDEX_THRESHOLD` children) when `last_child`
    /// misses so async/DataLoader completions stay O(1) instead of walking
    /// long sibling chains. Never creates nodes or interns strings.
    fn find_child_mut(&mut self, parent_idx: u32, seg: &PathSegment) -> Option<u32> {
        let parent = &self.nodes[parent_idx as usize];
        let last_child = parent.last_child;
        match seg {
            PathSegment::Index(idx) => {
                let idx_u32 = u32::try_from(*idx).unwrap_or(u32::MAX);
                if last_child != NONE
                    && self.nodes[last_child as usize].id == NodeId::Index(idx_u32)
                {
                    return Some(last_child);
                }
                let child_count = parent.child_count();
                if parent.sequential_indices() && idx_u32 >= child_count {
                    return None;
                }
                if parent.is_indexed() || child_count >= Self::INDEX_THRESHOLD {
                    if !parent.is_indexed() {
                        self.index_children(parent_idx);
                    }
                    return self
                        .child_index
                        .as_ref()
                        .and_then(|m| m.get(&(parent_idx, NodeId::Index(idx_u32))).copied());
                }
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if node.id == NodeId::Index(idx_u32) {
                        return Some(cur);
                    }
                    cur = node.next_sibling;
                }
                None
            }
            PathSegment::Field(name) => {
                let name_bytes = name.as_bytes();
                if last_child != NONE
                    && let NodeId::ResponseName(name_id) = self.nodes[last_child as usize].id
                    && bytes_eq(self.strings.get_bytes(name_id), name_bytes)
                {
                    return Some(last_child);
                }
                if parent.is_indexed() || parent.child_count() >= Self::INDEX_THRESHOLD {
                    let name_id = self.strings.lookup(name)?;
                    if !self.nodes[parent_idx as usize].is_indexed() {
                        self.index_children(parent_idx);
                    }
                    return self.child_index.as_ref().and_then(|m| {
                        m.get(&(parent_idx, NodeId::ResponseName(name_id))).copied()
                    });
                }
                let spans = self.strings.spans_slice();
                let text = self.strings.text().as_bytes();
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if let NodeId::ResponseName(name_id) = node.id {
                        let span = spans[name_id.0 as usize];
                        let start = span.offset as usize;
                        if bytes_eq(&text[start..start + span.len as usize], name_bytes) {
                            return Some(cur);
                        }
                    }
                    cur = node.next_sibling;
                }
                None
            }
        }
    }

    /// Look up an existing node at `path`, lazily indexing wide parents without
    /// creating nodes or interning strings.
    fn find_node_mut(&mut self, path: &[PathSegment]) -> Option<u32> {
        let mut cur = 0u32;
        for seg in path {
            cur = self.find_child_mut(cur, seg)?;
        }
        Some(cur)
    }

    /// Find or create the node at `path` (creating any intermediate field or
    /// list-index nodes as needed) and return its arena index.
    #[inline]
    fn ensure_node(&mut self, path: &[PathSegment]) -> u32 {
        let mut cur = 0u32;
        let mut matched = 0usize;
        {
            let nodes = self.nodes.as_slice();
            let spans = self.strings.spans_slice();
            let text = self.strings.text().as_bytes();
            for seg in path {
                let last_child = nodes[cur as usize].last_child;
                if last_child == NONE {
                    break;
                }
                let hit = match (seg, nodes[last_child as usize].id) {
                    (PathSegment::Index(idx), NodeId::Index(existing)) => {
                        u32::try_from(*idx).unwrap_or(u32::MAX) == existing
                    }
                    (PathSegment::Field(name), NodeId::ResponseName(name_id)) => {
                        let span = spans[name_id.0 as usize];
                        let start = span.offset as usize;
                        bytes_eq(&text[start..start + span.len as usize], name.as_bytes())
                    }
                    _ => false,
                };
                if !hit {
                    break;
                }
                cur = last_child;
                matched += 1;
            }
        }
        for seg in &path[matched..] {
            cur = self.ensure_child(cur, seg);
        }
        cur
    }

    /// Find or create a child node for an already-interned field response name.
    #[inline]
    fn ensure_field_child_id(&mut self, parent_idx: u32, name_id: StrId) -> u32 {
        let id = NodeId::ResponseName(name_id);
        let parent = &self.nodes[parent_idx as usize];
        let last_child = parent.last_child;
        if last_child != NONE && self.nodes[last_child as usize].id == id {
            return last_child;
        }
        if parent.is_indexed() || parent.child_count() >= Self::INDEX_THRESHOLD {
            if !parent.is_indexed() {
                self.index_children(parent_idx);
            }
            if let Some(&child_idx) = self
                .child_index
                .as_ref()
                .and_then(|m| m.get(&(parent_idx, id)))
            {
                return child_idx;
            }
            return self.push_child(parent_idx, id);
        }
        let mut cur = parent.first_child;
        while cur != NONE {
            let node = &self.nodes[cur as usize];
            if node.id == id {
                return cur;
            }
            cur = node.next_sibling;
        }
        self.push_child(parent_idx, id)
    }

    fn ensure_child(&mut self, parent_idx: u32, seg: &PathSegment) -> u32 {
        let parent = &self.nodes[parent_idx as usize];
        let last_child = parent.last_child;

        match seg {
            PathSegment::Index(idx) => {
                let idx_u32 = u32::try_from(*idx).unwrap_or(u32::MAX);
                // Fast path A: repeated fields on the active list item hit `last_child`.
                if last_child != NONE
                    && self.nodes[last_child as usize].id == NodeId::Index(idx_u32)
                {
                    return last_child;
                }
                // Fast path B: advancing sequentially through list items `0, 1, 2, ...`
                // cannot collide with any existing child.
                if parent.sequential_indices() && idx_u32 == parent.child_count() {
                    return self.push_child(parent_idx, NodeId::Index(idx_u32));
                }
                if parent.is_indexed() || parent.child_count() >= Self::INDEX_THRESHOLD {
                    if !parent.is_indexed() {
                        self.index_children(parent_idx);
                    }
                    if let Some(&child_idx) = self
                        .child_index
                        .as_ref()
                        .and_then(|m| m.get(&(parent_idx, NodeId::Index(idx_u32))))
                    {
                        return child_idx;
                    }
                    return self.push_child(parent_idx, NodeId::Index(idx_u32));
                }
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if node.id == NodeId::Index(idx_u32) {
                        return cur;
                    }
                    cur = node.next_sibling;
                }
                self.push_child(parent_idx, NodeId::Index(idx_u32))
            }
            PathSegment::Field(name) => {
                let name_bytes = name.as_bytes();
                // Fast path A: descending into the most recently created/visited field child.
                if last_child != NONE
                    && let NodeId::ResponseName(name_id) = self.nodes[last_child as usize].id
                    && bytes_eq(self.strings.get_bytes(name_id), name_bytes)
                {
                    return last_child;
                }
                if parent.is_indexed() || parent.child_count() >= Self::INDEX_THRESHOLD {
                    if !parent.is_indexed() {
                        self.index_children(parent_idx);
                    }
                    let name_id = self.strings.intern(name);
                    let id = NodeId::ResponseName(name_id);
                    if let Some(&child_idx) = self
                        .child_index
                        .as_ref()
                        .and_then(|m| m.get(&(parent_idx, id)))
                    {
                        return child_idx;
                    }
                    return self.push_child(parent_idx, id);
                }
                let spans = self.strings.spans_slice();
                let text = self.strings.text().as_bytes();
                let mut cur = parent.first_child;
                while cur != NONE {
                    let node = &self.nodes[cur as usize];
                    if let NodeId::ResponseName(name_id) = node.id {
                        let span = spans[name_id.0 as usize];
                        let start = span.offset as usize;
                        if bytes_eq(&text[start..start + span.len as usize], name_bytes) {
                            return cur;
                        }
                    }
                    cur = node.next_sibling;
                }
                let name_id = self.strings.intern(name);
                self.push_child(parent_idx, NodeId::ResponseName(name_id))
            }
        }
    }

    #[inline]
    fn push_child(&mut self, parent_idx: u32, id: NodeId) -> u32 {
        let new_idx = u32::try_from(self.nodes.len()).expect("ftv1 node arena overflow");
        let (is_indexed, child_count) = {
            let parent = &self.nodes[parent_idx as usize];
            (parent.is_indexed(), parent.child_count())
        };
        assert!(
            child_count < MAX_NODE_CHILDREN,
            "ftv1 node child count overflow"
        );
        if is_indexed && let Some(map) = &mut self.child_index {
            map.reserve(1);
        }
        self.nodes.push(TraceNode::new(id, parent_idx));

        let was_last = self.nodes[parent_idx as usize].last_child;
        if was_last == NONE {
            self.nodes[parent_idx as usize].first_child = new_idx;
        } else {
            self.nodes[was_last as usize].next_sibling = new_idx;
        }
        let parent = &mut self.nodes[parent_idx as usize];
        parent.last_child = new_idx;
        if parent.sequential_indices() && id != NodeId::Index(child_count) {
            parent.clear_sequential_indices();
        }
        parent.inc_child_count();
        if is_indexed && let Some(map) = &mut self.child_index {
            map.insert((parent_idx, id), new_idx);
        }
        new_idx
    }

    #[cold]
    fn index_children(&mut self, parent_idx: u32) {
        let (is_indexed, first, count) = {
            let parent = &self.nodes[parent_idx as usize];
            (
                parent.is_indexed(),
                parent.first_child,
                parent.child_count() as usize,
            )
        };
        if is_indexed {
            return;
        }
        let map = self
            .child_index
            .get_or_insert_with(|| HashMap::with_capacity_and_hasher(count * 2, FnvBuildHasher));
        let mut cur = first;
        while cur != NONE {
            let node = &self.nodes[cur as usize];
            map.insert((parent_idx, node.id), cur);
            cur = node.next_sibling;
        }
        // Only publish the indexed bit after every existing child is in `child_index`.
        self.nodes[parent_idx as usize].mark_indexed();
    }

    #[inline]
    fn node_matches_path(&self, mut idx: u32, path: &[PathSegment]) -> bool {
        let spans = self.strings.spans_slice();
        let text = self.strings.text().as_bytes();
        for seg in path.iter().rev() {
            if idx == 0 || idx == NONE {
                return false;
            }
            let node = &self.nodes[idx as usize];
            let ok = match (seg, node.id) {
                (PathSegment::Field(name), NodeId::ResponseName(name_id)) => {
                    let span = spans[name_id.0 as usize];
                    let start = span.offset as usize;
                    bytes_eq(&text[start..start + span.len as usize], name.as_bytes())
                }
                (PathSegment::Index(i), NodeId::Index(existing)) => {
                    u32::try_from(*i).unwrap_or(u32::MAX) == existing
                }
                _ => false,
            };
            if !ok {
                return false;
            }
            idx = node.parent;
        }
        idx == 0
    }

    /// Start the field node at `path`, returning whether this call started it.
    ///
    /// `false` (nothing recorded) for a non-field path or a node that was
    /// already started or ended.
    #[allow(clippy::too_many_arguments)]
    fn start_field(
        &mut self,
        path: &[PathSegment],
        response_name: &str,
        original_field_name: &str,
        parent_type: &str,
        return_type: &TypeRef,
        parent_ptr: usize,
        field_ptr: usize,
        start_time: u64,
    ) -> bool {
        let Some((PathSegment::Field(_), parent_path)) = path.split_last() else {
            return false;
        };
        let meta = self.resolve_field_meta(
            parent_ptr,
            field_ptr,
            parent_type,
            original_field_name,
            return_type,
        );
        let (response_id, orig_id) = if str_eq(original_field_name, response_name) {
            (meta.field_name, StrId::EMPTY)
        } else {
            (self.strings.intern(response_name), meta.field_name)
        };
        let parent_idx = self.ensure_node(parent_path);
        let idx = self.ensure_field_child_id(parent_idx, response_id);
        let node = &mut self.nodes[idx as usize];
        if node.span_state() != SpanState::Bare {
            return false;
        }
        node.parent_type = meta.parent_type;
        node.return_type = meta.return_type;
        if !orig_id.is_empty() {
            node.original_field_name = orig_id;
        }
        node.start_time = start_time;
        node.end_time = start_time;
        node.set_span_state(SpanState::Started);
        self.last_started = idx;
        true
    }

    fn end_field(&mut self, path: &[PathSegment], end_time: u64) {
        let idx = if self.last_started != NONE && self.node_matches_path(self.last_started, path) {
            self.last_started
        } else {
            let Some(found) = self.find_node_mut(path) else {
                return;
            };
            found
        };
        let node = &mut self.nodes[idx as usize];
        if node.span_state() != SpanState::Started {
            return;
        }
        node.end_time = end_time.max(node.start_time);
        node.set_span_state(SpanState::Ended);
        self.last_started = node.parent;
    }

    fn record_error(&mut self, path: &[PathSegment], error: TraceError) {
        let node_idx = self.ensure_node(path);
        let idx = node_idx as usize;
        let err_idx = u32::try_from(self.errors.len()).expect("ftv1 error arena overflow");
        self.errors.push(TraceErrorEntry {
            error,
            next_error: NONE,
        });
        let first = self.nodes[idx].first_error;
        if first == NONE {
            self.nodes[idx].first_error = err_idx;
        } else {
            let tails = self
                .error_tails
                .get_or_insert_with(|| Box::new(HashMap::with_hasher(FnvBuildHasher)));
            match tails.entry(node_idx) {
                Entry::Occupied(mut entry) => {
                    let prev_tail = *entry.get();
                    self.errors[prev_tail as usize].next_error = err_idx;
                    entry.insert(err_idx);
                }
                Entry::Vacant(entry) => {
                    let mut cur = first;
                    while self.errors[cur as usize].next_error != NONE {
                        cur = self.errors[cur as usize].next_error;
                    }
                    self.errors[cur as usize].next_error = err_idx;
                    entry.insert(err_idx);
                }
            }
        }
    }
}

/// Zero-sized marker returned from [`Instrumentation::on_field_start`] when a
/// custom [`FederatedTracingOptions::should_trace_field`] predicate admitted
/// the field, so `on_field_end` records completion without invoking the
/// predicate a second time (`Box::new(TracedField)` allocates 0 bytes).
struct TracedField;

struct TraceState {
    start_wall: Timestamp,
    start_instant: Instant,
    /// The request's [`TracePhase`].
    ///
    /// Written under `self.tree`'s lock via `Ordering::Release` in
    /// [`Self::step_locked`], or atomically via `compare_exchange_weak`
    /// (`AcqRel` / `Acquire`) when `self.tree` is poisoned. Read lock-free via
    /// `Ordering::Acquire` in [`Self::phase`], [`Self::ignores`], and
    /// `on_field_start` so published `Streaming`/`Finished` transitions
    /// synchronize with lock-free readers on weakly ordered architectures.
    phase: AtomicU8,
    /// Address of the schema's subscription root type (0 when it has none),
    /// to recognise a subscription event's root field.
    subscription_root: usize,
    tree: Mutex<TraceTree>,
}

impl TraceState {
    fn new(subscription_root: usize) -> Self {
        Self {
            start_wall: Timestamp::from_system_time(SystemTime::now()),
            start_instant: Instant::now(),
            phase: AtomicU8::new(TracePhase::Recording as u8),
            subscription_root,
            tree: Mutex::new(TraceTree::new()),
        }
    }

    #[inline]
    fn elapsed_ns(&self) -> u64 {
        u64::try_from(self.start_instant.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Lock-free `Acquire` read of the published [`TracePhase`].
    ///
    /// Used as a fast pre-check before reading the clock or running user
    /// field predicates; mutating transitions always re-validate the phase
    /// under `self.tree`'s lock in [`Self::step_locked`].
    #[inline]
    fn phase(&self) -> TracePhase {
        TracePhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    /// Whether `event` would be ignored without changing the phase (checked
    /// lock-free via [`Self::phase`] before reading the clock, so ignored
    /// field events cost one `Acquire` load).
    #[inline]
    fn ignores(&self, event: TraceEvent) -> bool {
        let seen = self.phase();
        transition(seen, event) == (seen, TraceAction::Ignore)
    }

    /// Lock the tree and step `event` through the lifecycle, returning the tree
    /// when the action needs it ([`TraceAction::Record`] or
    /// [`TraceAction::Emit`]).
    ///
    /// Callers that already performed a lock-free pre-check ([`Self::ignores`]
    /// or [`decide_field_start`]) call this to commit atomically: the phase is
    /// re-read under `self.tree`'s lock, so any concurrent transition to
    /// `Streaming` or `Finished` during the pre-check / predicate window causes
    /// `Record` events to be discarded (`None`).
    ///
    /// If `self.tree` is poisoned, `phase` is atomically advanced through
    /// `transition(_, TraceEvent::Poisoned)` (`-> Finished`) via
    /// `compare_exchange_weak` (`AcqRel` / `Acquire`) without holding the
    /// poisoned lock, failing closed.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn step_locked(&self, event: TraceEvent) -> Option<(TraceAction, MutexGuard<'_, TraceTree>)> {
        let Ok(tree) = self.tree.lock() else {
            let mut current = self.phase.load(Ordering::Acquire);
            loop {
                let prev = TracePhase::from_u8(current);
                let (next, _) = transition(prev, TraceEvent::Poisoned);
                if next == prev {
                    break;
                }
                match self.phase.compare_exchange_weak(
                    current,
                    next as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(observed) => current = observed,
                }
            }
            return None;
        };
        let prev = self.phase();
        let (next, action) = transition(prev, event);
        if next != prev {
            self.phase.store(next as u8, Ordering::Release);
        }
        match action {
            TraceAction::Record | TraceAction::Emit => Some((action, tree)),
            TraceAction::Ignore | TraceAction::Discard => None,
        }
    }

    /// Send `event` through the lifecycle and return the tree when the
    /// action needs it ([`TraceAction::Record`] or [`TraceAction::Emit`]).
    ///
    /// An event that leaves the phase unchanged and is ignored returns
    /// without taking the lock (one `Acquire` load, as on a subscription
    /// event's fields). Otherwise the transition is decided again under the
    /// lock, so a phase change and the record or emit it allows are atomic.
    #[inline]
    fn step(&self, event: TraceEvent) -> Option<(TraceAction, MutexGuard<'_, TraceTree>)> {
        if self.ignores(event) {
            return None;
        }
        self.step_locked(event)
    }
}

impl Instrumentation for FederatedTracingInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::SUBSCRIBE)
            .union(InstrumentationPhases::FIELD)
    }

    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if !self.options.matches(ctx) {
            return RequestAction::Skip;
        }
        let subscription_root = ctx
            .schema()
            .subscription_type()
            .map_or(0, |ty| std::ptr::from_ref(ty) as usize);
        ctx.set_state(TraceState::new(subscription_root));
        RequestAction::Continue
    }

    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        let state = ctx.state::<TraceState>();
        Box::pin(async move {
            let res = next.run(ctx).await;
            if res.is_ok()
                && let Some(state) = state
            {
                // Subscription stream started: `ftv1` only applies to single
                // HTTP subgraph responses, so stop recording.
                let _ = state.step(TraceEvent::Subscribed);
            }
            res
        })
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        let state = ctx.state::<TraceState>()?;
        let parent_ptr = std::ptr::from_ref(ctx.parent_type) as usize;
        let is_subscription_root = ctx.path.len() == 1 && parent_ptr == state.subscription_root;
        // Two-step protocol:
        // 1. Lock-free `Acquire` pre-check via `decide_field_start`. Once
        //    `Streaming` or `Finished` is published, newly started calls
        //    return `None` without invoking `should_trace_field` or locking
        //    `TraceTree`.
        // 2. When `EvaluatePredicate`, run `should_trace_field` *outside*
        //    `Mutex<TraceTree>` so a panic or re-entrant callback cannot
        //    poison or deadlock the tree lock.
        // 3. Re-check and commit atomically under `Mutex<TraceTree>` in
        //    `step_locked(FieldStart)`. If another thread transitioned `phase`
        //    to `Streaming` or `Finished` (or poisoned the mutex) while the
        //    predicate was running, `step_locked` returns `None`, so zero
        //    nodes are recorded and no `TracedField` token is returned.
        let emit_token = match decide_field_start(
            state.phase(),
            is_subscription_root,
            self.options.field_filter_policy(),
            ctx.has_custom_resolver,
        ) {
            FieldStartStep::Ignore => return None,
            FieldStartStep::TransitionToStreaming => {
                let _ = state.step_locked(TraceEvent::SubscriptionField);
                return None;
            }
            FieldStartStep::RecordWithoutToken => false,
            FieldStartStep::EvaluatePredicate => {
                if !self.options.eval_field_predicate(ctx) {
                    return None;
                }
                true
            }
        };
        let start_ns = state.elapsed_ns();
        if let Some((_, mut tree)) = state.step_locked(TraceEvent::FieldStart) {
            let started = tree.start_field(
                ctx.path,
                ctx.response_name,
                &ctx.field_def.name,
                &ctx.parent_type.name,
                &ctx.field_def.ty,
                parent_ptr,
                std::ptr::from_ref(ctx.field_def) as usize,
                start_ns,
            );
            // A duplicate start gets no token, so its `on_field_end` cannot end
            // the span the first start owns.
            if started && emit_token {
                return Some(Box::new(TracedField));
            }
        }
        None
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        field_state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        let has_valid_token = field_state
            .as_deref()
            .is_some_and(<dyn Any + Send>::is::<TracedField>);
        let event = classify_field_end(
            self.options.field_filter_policy(),
            ctx.has_custom_resolver,
            has_valid_token,
        );
        let Some(state) = ctx.state::<TraceState>() else {
            return;
        };
        if state.ignores(event) {
            return;
        }
        let end_ns = state.elapsed_ns();
        if let Some((_, mut tree)) = state.step_locked(event) {
            tree.end_field(ctx.path, end_ns);
        }
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        let Some(state) = ctx.state::<TraceState>() else {
            return;
        };
        let event = if response.is_some() {
            TraceEvent::Respond
        } else {
            TraceEvent::EndStream
        };
        let duration_ns = state.elapsed_ns();
        let Some((TraceAction::Emit, mut tree)) = state.step(event) else {
            return;
        };
        let Some(resp) = response else {
            unreachable!("only `Respond` (a response) can emit");
        };
        let end_wall = Timestamp::from_system_time(SystemTime::now());

        let encoded = {
            for err in &resp.errors {
                if let Some((path, proto_err)) = self.options.map_error(err) {
                    tree.record_error(&path, proto_err);
                }
            }
            let TraceTree {
                nodes,
                strings,
                errors,
                ..
            } = &mut *tree;
            let (bytes, proto_len) = encode_trace(
                state.start_wall,
                end_wall,
                duration_ns,
                nodes,
                strings,
                errors,
            );
            drop(tree);
            base64::encode_in_place(bytes, proto_len)
        };

        resp.extensions.insert(
            FEDERATED_TRACING_EXTENSION_KEY.to_owned(),
            Value::String(encoded),
        );
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        if let Some(state) = ctx.state::<TraceState>() {
            let _ = state.step(TraceEvent::Cancel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field_path(names: &[&str]) -> Vec<PathSegment> {
        names
            .iter()
            .map(|n| PathSegment::Field((*n).to_owned()))
            .collect()
    }

    /// Reproduces TF-1 (`spec/TraceLifecycle.tla`: `NoUnstartedFieldEnd`,
    /// `spec/TraceTree.tla`: `NoBareNodeTimed` / `NoDanglingBareNode`):
    /// calling `end_field` on an unstarted path (or an existing bare container
    /// node) must NOT create a bare node or stamp `end_time` onto a bare node.
    #[test]
    fn unpaired_end_field_does_not_create_or_time_bare_nodes() {
        let mut tree = TraceTree::new();
        let unstarted = field_path(&["ghost"]);
        tree.end_field(&unstarted, 500);
        assert_eq!(
            tree.nodes.len(),
            1,
            "unpaired end_field must not create a dangling bare node"
        );

        // Start a child beneath a skipped parent (`profile.score`), creating a
        // bare intermediate container node for `profile`.
        let child_path = field_path(&["profile", "score"]);
        tree.start_field(
            &child_path,
            "score",
            "score",
            "Profile",
            &TypeRef::Named("Int".to_owned()),
            1,
            2,
            100,
        );
        tree.end_field(&child_path, 150);

        let profile_path = field_path(&["profile"]);
        let profile_idx = tree.ensure_node(&profile_path) as usize;
        assert_eq!(tree.nodes[profile_idx].parent_type, StrId::EMPTY);
        assert_eq!(tree.nodes[profile_idx].start_time, 0);
        assert_eq!(tree.nodes[profile_idx].end_time, 0);

        // An unpaired end_field targeting the bare container node must be ignored.
        tree.end_field(&profile_path, 999);
        assert_eq!(
            tree.nodes[profile_idx].end_time, 0,
            "unpaired end_field must not stamp end_time onto a bare container node"
        );
    }

    /// Reproduces TF-2 (`spec/TraceLifecycle.tla`: `NoDoubleFieldEnd`,
    /// `spec/TraceTree.tla`: `EndOnItsNode`): a second `end_field` on an already-ended
    /// field must not overwrite its `end_time`.
    #[test]
    fn duplicate_end_field_does_not_overwrite_end_time() {
        let mut tree = TraceTree::new();
        let path = field_path(&["user"]);
        tree.start_field(
            &path,
            "user",
            "user",
            "Query",
            &TypeRef::Named("User".to_owned()),
            1,
            2,
            100,
        );
        tree.end_field(&path, 250);
        tree.end_field(&path, 999);

        let idx = tree.ensure_node(&path) as usize;
        assert_eq!(
            tree.nodes[idx].end_time, 250,
            "duplicate end_field must not overwrite recorded end_time"
        );
    }

    /// Reproduces TT-1 (`spec/TraceTree.tla`: `NoDuplicateIndexedChild` / poison
    /// recovery): if `TraceState::tree` is poisoned by a panic while holding
    /// the lock, subsequent lifecycle steps must fail closed (transition to
    /// `Finished` and return `None`) rather than exposing torn `TraceTree`
    /// state via `PoisonError::into_inner`.
    #[test]
    fn poisoned_trace_tree_fails_closed_without_emitting() {
        let state = Arc::new(TraceState::new(0));
        let state_clone = Arc::clone(&state);
        let _ = std::panic::catch_unwind(move || {
            let mut guard = state_clone.tree.lock().unwrap();
            // Simulate a panic after mutating internal state (e.g., mid-index_children).
            guard.nodes[0].mark_indexed();
            panic!("simulated panic while mutating TraceTree");
        });
        assert!(state.tree.is_poisoned());

        assert!(
            state.step(TraceEvent::Respond).is_none(),
            "poisoned TraceState must fail closed and not emit a torn trace"
        );
        assert_eq!(
            state.phase(),
            TracePhase::Finished,
            "poisoned TraceState must transition to Finished"
        );
    }

    /// Pins `TraceState::step` emit-once and post-close silence (`TL-2`/`TL-3`).
    #[test]
    fn step_emits_once_and_records_nothing_after_the_end() {
        let state = TraceState::new(0);
        assert!(matches!(
            state.step(TraceEvent::FieldStart),
            Some((TraceAction::Record, _))
        ));
        assert!(matches!(
            state.step(TraceEvent::Respond),
            Some((TraceAction::Emit, _))
        ));
        assert_eq!(state.phase(), TracePhase::Finished);
        assert!(state.step(TraceEvent::Respond).is_none());
        assert!(state.step(TraceEvent::FieldStart).is_none());
        assert!(state.step(TraceEvent::FieldEnd).is_none());
    }

    /// Verifies `start_field` upgrades a pre-existing `Bare` node in place,
    /// ignores duplicate starts on `Started`/`Ended` nodes, and ignores
    /// non-field paths (empty root or list index).
    #[test]
    fn start_field_upgrades_bare_and_ignores_duplicate_or_non_field_paths() {
        let mut tree = TraceTree::new();
        let ty = TypeRef::Named("String".to_owned());

        // Non-field paths must not mark Root or Index nodes as Started.
        assert!(!tree.start_field(&[], "root", "root", "Query", &ty, 1, 2, 10));
        assert_eq!(tree.nodes[0].span_state(), SpanState::Bare);
        let idx_path = vec![PathSegment::Field("l".to_owned()), PathSegment::Index(0)];
        assert!(!tree.start_field(&idx_path, "0", "0", "Query", &ty, 1, 2, 10));
        assert!(tree.find_node(&idx_path).is_none());

        // Create a bare node via record_error, then start & end it.
        let p = field_path(&["a"]);
        tree.record_error(
            &p,
            TraceError {
                message: "boom".to_owned(),
                locations: Vec::new(),
                time_ns: 0,
                json: String::new(),
            },
        );
        let idx = tree.find_node(&p).expect("bare error node") as usize;
        assert_eq!(tree.nodes[idx].span_state(), SpanState::Bare);

        assert!(tree.start_field(&p, "a", "a", "Query", &ty, 1, 3, 50));
        assert_eq!(tree.nodes[idx].span_state(), SpanState::Started);
        assert_eq!(tree.nodes[idx].start_time, 50);
        // Duplicate start while Started must not overwrite start_time.
        assert!(!tree.start_field(&p, "a", "a", "Query", &ty, 1, 3, 90));
        assert_eq!(tree.nodes[idx].start_time, 50);

        tree.end_field(&p, 120);
        assert_eq!(tree.nodes[idx].span_state(), SpanState::Ended);
        assert_eq!(tree.nodes[idx].end_time, 120);
        // Duplicate start after Ended must not reset end_time or span_state.
        assert!(!tree.start_field(&p, "a", "a", "Query", &ty, 1, 3, 200));
        assert_eq!(tree.nodes[idx].span_state(), SpanState::Ended);
        assert_eq!(tree.nodes[idx].start_time, 50);
        assert_eq!(tree.nodes[idx].end_time, 120);
    }

    /// Drives the real `TraceTree` across concurrent sibling/list interleavings
    /// of `{ a l { x y } }` both with `l` traced and with `l` skipped (bare
    /// container) plus errors, verifying `TraceTree.tla`'s invariants.
    #[test]
    fn end_field_matches_every_interleaving() {
        let path_a = field_path(&["a"]);
        let path_l = field_path(&["l"]);
        let item0_first = vec![
            PathSegment::Field("l".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("x".to_owned()),
        ];
        let item0_second = vec![
            PathSegment::Field("l".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("y".to_owned()),
        ];
        let item1_first = vec![
            PathSegment::Field("l".to_owned()),
            PathSegment::Index(1),
            PathSegment::Field("x".to_owned()),
        ];
        let ty = TypeRef::Named("Int".to_owned());

        for trace_l in [true, false] {
            for second_item_first in [false, true] {
                let mut tree = TraceTree::new();
                tree.start_field(&path_a, "a", "a", "Query", &ty, 1, 10, 1);
                if trace_l {
                    tree.start_field(&path_l, "l", "l", "Query", &ty, 1, 11, 2);
                    tree.end_field(&path_l, 3);
                }
                if second_item_first {
                    tree.start_field(&item1_first, "x", "x", "Item", &ty, 2, 12, 4);
                    tree.start_field(&item0_first, "x", "x", "Item", &ty, 2, 12, 5);
                    tree.start_field(&item0_second, "y", "y", "Item", &ty, 2, 13, 6);
                    tree.end_field(&item0_first, 7);
                    tree.end_field(&item1_first, 8);
                    tree.end_field(&item0_second, 9);
                } else {
                    tree.start_field(&item0_first, "x", "x", "Item", &ty, 2, 12, 4);
                    tree.start_field(&item0_second, "y", "y", "Item", &ty, 2, 13, 5);
                    tree.start_field(&item1_first, "x", "x", "Item", &ty, 2, 12, 6);
                    tree.end_field(&item0_second, 7);
                    tree.end_field(&item0_first, 8);
                    tree.end_field(&item1_first, 9);
                }
                tree.end_field(&path_a, 10);
                // Hostile unpaired end on `l` when skipped, and duplicate end on `a`.
                tree.end_field(&path_l, 999);
                tree.end_field(&path_a, 999);

                // Every child index strictly exceeds its parent index.
                for (i, n) in tree.nodes.iter().enumerate().skip(1) {
                    assert!(
                        (n.parent as usize) < i,
                        "child index {i} must exceed parent {}",
                        n.parent
                    );
                }
                let l_idx = tree.find_node(&path_l).expect("l node") as usize;
                if trace_l {
                    assert_eq!(tree.nodes[l_idx].span_state(), SpanState::Ended);
                    assert_eq!(tree.nodes[l_idx].end_time, 3);
                } else {
                    assert_eq!(tree.nodes[l_idx].span_state(), SpanState::Bare);
                    assert_eq!(tree.nodes[l_idx].start_time, 0);
                    assert_eq!(tree.nodes[l_idx].end_time, 0);
                }
                let a_idx = tree.find_node(&path_a).expect("a node") as usize;
                assert_eq!(tree.nodes[a_idx].end_time, 10);
            }
        }
    }

    /// Verifies `ensure_node` and lookup-only `find_node` agree across linear,
    /// sequential-index, and indexed (`>= 16` children) modes without
    /// mutating the tree or interning strings on misses.
    #[test]
    fn ensure_node_agrees_with_a_map_in_every_lookup_mode() {
        let mut tree = TraceTree::new();
        let mut expected_fields = HashMap::new();
        // > 16 field children on root triggers `index_children`.
        for i in 0..24 {
            let name = format!("f{i}");
            let path = vec![PathSegment::Field(name.clone())];
            assert!(tree.find_node(&path).is_none());
            let idx = tree.ensure_node(&path);
            expected_fields.insert(name, idx);
        }
        // Trigger index lookup on existing children and verify `is_indexed()` is set.
        for (name, &want) in &expected_fields {
            let path = vec![PathSegment::Field(name.clone())];
            assert_eq!(tree.ensure_node(&path), want);
            assert_eq!(tree.find_node(&path), Some(want));
        }
        assert!(tree.nodes[0].is_indexed());

        // Misses in indexed mode must not create nodes.
        let nodes_before = tree.nodes.len();
        assert!(tree.find_node(&field_path(&["never_existed"])).is_none());
        assert_eq!(tree.nodes.len(), nodes_before);

        // Sequential indices 0..24 on a list parent, then out-of-order lookup.
        let list_path = field_path(&["items"]);
        let mut expected_indices = HashMap::new();
        for i in 0..24 {
            let path = vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(i),
            ];
            let idx = tree.ensure_node(&path);
            expected_indices.insert(i, idx);
        }
        let list_idx = tree.find_node(&list_path).unwrap() as usize;
        assert!(tree.nodes[list_idx].sequential_indices());
        for (i, &want) in &expected_indices {
            let path = vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(*i),
            ];
            assert_eq!(tree.ensure_node(&path), want);
            assert_eq!(tree.find_node(&path), Some(want));
        }
        assert!(tree.nodes[list_idx].is_indexed());
        assert!(
            tree.find_node(&[
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(999),
            ])
            .is_none()
        );
    }

    /// Verifies the 32-slot (16×2, `FIELD_CACHE_SIZE`) 2-way set-associative
    /// metadata cache never conflates colliding `(parent_ptr, field_ptr)` slots.
    #[test]
    fn field_cache_collisions_keep_names_and_types_apart() {
        let mut tree = TraceTree::new();
        let ty_int = TypeRef::Named("Int".to_owned());
        let ty_str = TypeRef::Named("String".to_owned());
        let mut entries = Vec::new();
        for i in 0..(FIELD_CACHE_SIZE * 3) {
            let parent = format!("Type{}", i % 7);
            let field = format!("field{i}");
            let ty = if i % 2 == 0 { &ty_int } else { &ty_str };
            let meta = tree.resolve_field_meta(i * 16 + 8, i * 32 + 16, &parent, &field, ty);
            entries.push((parent, field, ty, meta));
        }
        for (parent, field, ty, meta) in entries {
            assert_eq!(tree.strings.get(meta.parent_type), parent);
            assert_eq!(tree.strings.get(meta.field_name), field);
            let want_ty = match ty {
                TypeRef::Named(n) => n.as_str(),
                _ => unreachable!(),
            };
            assert_eq!(tree.strings.get(meta.return_type), want_ty);
        }
    }

    /// Forwarding wrapper around [`FederatedTracingInstrumentation`] that
    /// exposes the exact `on_field_start` return tokens, final `TraceTree`
    /// node count, and optional panic interception around `on_field_start`
    /// without altering the real `TraceState` lifecycle.
    struct SpyTracer {
        inner: FederatedTracingInstrumentation,
        returned_tokens: Arc<std::sync::atomic::AtomicUsize>,
        recorded_field_nodes: Arc<std::sync::atomic::AtomicUsize>,
        caught_panics: Arc<std::sync::atomic::AtomicUsize>,
        catch_field_start_panic: bool,
    }

    impl Instrumentation for SpyTracer {
        fn phases(&self) -> InstrumentationPhases {
            self.inner.phases()
        }

        fn validation_cacheability(&self) -> ValidationCacheability {
            self.inner.validation_cacheability()
        }

        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            self.inner.on_request_start(ctx)
        }

        fn wrap_subscribe<'a>(
            &'a self,
            ctx: SubscribeContext<'a>,
            next: NextSubscribe<'a>,
        ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
            self.inner.wrap_subscribe(ctx, next)
        }

        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn Any + Send>> {
            let tok = if self.catch_field_start_panic {
                if let Ok(tok) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.inner.on_field_start(ctx)
                })) {
                    tok
                } else {
                    self.caught_panics.fetch_add(1, Ordering::Relaxed);
                    None
                }
            } else {
                self.inner.on_field_start(ctx)
            };
            if tok.is_some() {
                self.returned_tokens.fetch_add(1, Ordering::Relaxed);
            }
            tok
        }

        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            field_state: Option<Box<dyn Any + Send>>,
            result: Result<&Value, &GraphQLError>,
        ) {
            self.inner.on_field_end(ctx, field_state, result);
        }

        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            response: Option<&mut ExecutionResponse>,
        ) {
            if let Some(state) = ctx.state::<TraceState>()
                && let Ok(tree) = state.tree.lock()
            {
                // Root node is index 0; any recorded field/container adds nodes.
                self.recorded_field_nodes
                    .store(tree.nodes.len().saturating_sub(1), Ordering::Relaxed);
            }
            self.inner.on_request_end(ctx, response);
        }

        fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
            self.inner.on_request_cancelled(ctx);
        }
    }

    fn two_field_schema() -> artemis_core::Schema {
        artemis_core::SchemaBuilder::new()
            .add_sdl("type Query { racing: String! after: String! }")
            .sync_resolver("Query", "racing", |_| Ok(Value::from("r")))
            .sync_resolver("Query", "after", |_| Ok(Value::from("a")))
            .build()
            .expect("valid schema")
    }

    fn assert_concurrent_transition_during_predicate_discards(
        schema: &artemis_core::Schema,
        label: &'static str,
        event: TraceEvent,
        expected_phase: TracePhase,
        expect_emit_on_concurrent_step: bool,
    ) {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        let pred_calls = Arc::new(AtomicUsize::new(0));
        let pred_calls_cb = Arc::clone(&pred_calls);
        let emitted_in_concurrent_thread = Arc::new(AtomicBool::new(false));
        let emitted_cb = Arc::clone(&emitted_in_concurrent_thread);

        let tracer = FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new().should_trace_field(move |ctx| {
                pred_calls_cb.fetch_add(1, Ordering::Relaxed);
                let state = ctx
                    .state::<TraceState>()
                    .expect("TraceState installed by on_request_start");
                // Fail here rather than deadlock below if the lock is ever held
                // across the predicate.
                assert!(
                    state.tree.try_lock().is_ok(),
                    "{label}: should_trace_field must run outside Mutex<TraceTree>"
                );
                // The scope joins the thread, so the transition lands inside
                // the predicate window and a panic there fails the test.
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        let outcome = if event == TraceEvent::SubscriptionField {
                            state.step_locked(event)
                        } else {
                            state.step(event)
                        };
                        if matches!(outcome, Some((TraceAction::Emit, _))) {
                            emitted_cb.store(true, Ordering::Relaxed);
                        }
                    });
                });
                assert_eq!(
                    state.phase(),
                    expected_phase,
                    "{label}: phase must be published after concurrent transition"
                );
                true
            }),
        );

        let returned_tokens = Arc::new(AtomicUsize::new(0));
        let recorded_field_nodes = Arc::new(AtomicUsize::new(usize::MAX));
        let spy = Arc::new(SpyTracer {
            inner: tracer,
            returned_tokens: Arc::clone(&returned_tokens),
            recorded_field_nodes: Arc::clone(&recorded_field_nodes),
            caught_panics: Arc::new(AtomicUsize::new(0)),
            catch_field_start_panic: false,
        });

        let resp = artemis_test::block_on(artemis_core::execute(
            schema,
            artemis_core::ExecutionRequest::new("{ racing after }")
                .data(FederatedTracingRequest::Ftv1)
                .instrumentation(spy),
        ));
        assert!(resp.errors.is_empty(), "{label}: {:?}", resp.errors);
        assert_eq!(
            emitted_in_concurrent_thread.load(Ordering::Relaxed),
            expect_emit_on_concurrent_step,
            "{label}: concurrent step Emit mismatch"
        );
        assert_eq!(
            pred_calls.load(Ordering::Relaxed),
            1,
            "{label}: newly started `after` must not invoke should_trace_field once {expected_phase:?} is published"
        );
        assert_eq!(
            returned_tokens.load(Ordering::Relaxed),
            0,
            "{label}: discarded in-flight on_field_start must return None (zero TracedField tokens)"
        );
        assert_eq!(
            recorded_field_nodes.load(Ordering::Relaxed),
            0,
            "{label}: zero nodes may be recorded after {expected_phase:?}"
        );
        assert!(
            !resp
                .extensions
                .contains_key(FEDERATED_TRACING_EXTENSION_KEY),
            "{label}: on_request_end must not emit ftv1 after concurrent {event:?}"
        );
    }

    /// Deterministically exercises the two-step `on_field_start` TOCTOU window
    /// (`spec/TraceLifecycle.tla`: `NoNewPredicateAfterNonRecording`,
    /// `NoCommitAfterNonRecording`, `NoTokenAfterNonRecording`):
    /// while `should_trace_field` is running on field `racing` *outside*
    /// `Mutex<TraceTree>`, another OS thread, joined before the predicate returns,
    /// transitions `TraceState` via every non-recording event (`Subscribed`,
    /// `SubscriptionField`, `Respond`, `EndStream`, `Cancel`). Proves:
    /// 1. Zero deadlock (the mutex is never held across `should_trace_field`).
    /// 2. Zero nodes are recorded and `None` (no `TracedField` token) is
    ///    returned even though `should_trace_field` returned `true`.
    /// 3. Once `Streaming`/`Finished` is published, the subsequent field
    ///    `after` never invokes `should_trace_field` at all.
    #[test]
    fn concurrent_transition_during_field_predicate_discards_without_deadlock_or_token() {
        let schema = two_field_schema();
        for (label, event, expected_phase, expect_emit) in [
            (
                "Subscribed",
                TraceEvent::Subscribed,
                TracePhase::Streaming,
                false,
            ),
            (
                "SubscriptionField",
                TraceEvent::SubscriptionField,
                TracePhase::Streaming,
                false,
            ),
            ("Respond", TraceEvent::Respond, TracePhase::Finished, true),
            (
                "EndStream",
                TraceEvent::EndStream,
                TracePhase::Finished,
                false,
            ),
            ("Cancel", TraceEvent::Cancel, TracePhase::Finished, false),
        ] {
            assert_concurrent_transition_during_predicate_discards(
                &schema,
                label,
                event,
                expected_phase,
                expect_emit,
            );
        }
    }

    /// Deterministically proves `PredicatePanicNeverPoisons`
    /// (`spec/TraceLifecycle.tla`): a panic inside `should_trace_field`
    /// unwinds without holding `Mutex<TraceTree>`, leaving the mutex
    /// unpoisoned so subsequent fields still record and `on_request_end` still
    /// emits a valid `extensions.ftv1` trace containing only the healthy field.
    #[test]
    fn predicate_panic_leaves_trace_tree_unpoisoned_and_subsequent_fields_record() {
        use std::sync::atomic::AtomicUsize;

        let schema = two_field_schema();
        let tracer = FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new().should_trace_field(|ctx| {
                assert!(
                    ctx.field_def.name != "racing",
                    "simulated user panic inside should_trace_field"
                );
                // Verify the mutex was NOT poisoned by the earlier predicate panic.
                let state = ctx.state::<TraceState>().expect("TraceState installed");
                assert!(!state.tree.is_poisoned());
                assert_eq!(state.phase(), TracePhase::Recording);
                true
            }),
        );

        let returned_tokens = Arc::new(AtomicUsize::new(0));
        let recorded_field_nodes = Arc::new(AtomicUsize::new(0));
        let caught_panics = Arc::new(AtomicUsize::new(0));
        let spy = Arc::new(SpyTracer {
            inner: tracer,
            returned_tokens: Arc::clone(&returned_tokens),
            recorded_field_nodes: Arc::clone(&recorded_field_nodes),
            caught_panics: Arc::clone(&caught_panics),
            catch_field_start_panic: true,
        });

        let resp = artemis_test::block_on(artemis_core::execute(
            &schema,
            artemis_core::ExecutionRequest::new("{ racing after }")
                .data(FederatedTracingRequest::Ftv1)
                .instrumentation(spy),
        ));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(caught_panics.load(Ordering::Relaxed), 1);
        assert_eq!(
            returned_tokens.load(Ordering::Relaxed),
            1,
            "only `after` should return a TracedField token"
        );
        assert_eq!(
            recorded_field_nodes.load(Ordering::Relaxed),
            1,
            "only `after` should be recorded in TraceTree"
        );

        let encoded = resp
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .and_then(Value::as_str)
            .expect("unpoisoned trace must still emit extensions.ftv1");
        let trace = decode_ftv1(encoded).expect("valid ftv1 trace");
        let root = trace.root.as_ref().expect("root node");
        assert!(
            root.child_field("racing").is_none(),
            "panicking predicate field must not be recorded"
        );
        let after = root
            .child_field("after")
            .expect("subsequent field after predicate panic must still record");
        assert_eq!(after.parent_type, "Query");
        assert!(after.start_time <= after.end_time);
    }

    /// Calls the inner `on_field_start` twice per field and ends the duplicate
    /// first, as a caller breaking the one-start-per-field contract would.
    struct DuplicateStartTracer(FederatedTracingInstrumentation);

    impl Instrumentation for DuplicateStartTracer {
        fn phases(&self) -> InstrumentationPhases {
            self.0.phases()
        }

        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            self.0.on_request_start(ctx)
        }

        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn Any + Send>> {
            let first = self.0.on_field_start(ctx);
            assert!(first.is_some(), "the first start owns the span");
            let duplicate = self.0.on_field_start(ctx);
            assert!(duplicate.is_none(), "a duplicate start must get no token");
            self.0.on_field_end(ctx, duplicate, Ok(&Value::Null));

            let state = ctx.state::<TraceState>().expect("TraceState installed");
            let tree = state.tree.lock().expect("unpoisoned tree");
            let idx = tree.find_node(ctx.path).expect("started node") as usize;
            assert_eq!(
                tree.nodes[idx].span_state(),
                SpanState::Started,
                "the duplicate's end must not close the first start's span"
            );
            drop(tree);
            first
        }

        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            field_state: Option<Box<dyn Any + Send>>,
            result: Result<&Value, &GraphQLError>,
        ) {
            self.0.on_field_end(ctx, field_state, result);
            let state = ctx.state::<TraceState>().expect("TraceState installed");
            let tree = state.tree.lock().expect("unpoisoned tree");
            let idx = tree.find_node(ctx.path).expect("ended node") as usize;
            assert_eq!(tree.nodes[idx].span_state(), SpanState::Ended);
        }

        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            response: Option<&mut ExecutionResponse>,
        ) {
            self.0.on_request_end(ctx, response);
        }
    }

    /// A duplicate `on_field_start` under `should_trace_field` returns no
    /// `TracedField` token, so only the first start's end closes the span.
    #[test]
    fn duplicate_field_start_returns_no_token_and_cannot_end_the_span() {
        let tracer = DuplicateStartTracer(FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new().should_trace_field(|_| true),
        ));
        let resp = artemis_test::block_on(artemis_core::execute(
            &two_field_schema(),
            artemis_core::ExecutionRequest::new("{ racing after }")
                .data(FederatedTracingRequest::Ftv1)
                .instrumentation(Arc::new(tracer)),
        ));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        let encoded = resp
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .and_then(Value::as_str)
            .expect("extensions.ftv1");
        let trace = decode_ftv1(encoded).expect("valid ftv1 trace");
        let root = trace.root.as_ref().expect("root node");
        assert!(root.child_field("racing").is_some());
        assert!(root.child_field("after").is_some());
    }

    /// Deterministically exercises concurrent mutex poison during
    /// `should_trace_field` (`ProbeInFlightCommitPoisonDiscarded`) and
    /// multi-thread concurrent callers hitting the `Err(PoisonError)` path
    /// (`ProbePoisonSecondHit`), verifying atomic fail-closed transition to
    /// `TracePhase::Finished`, zero recorded nodes, zero returned tokens, and
    /// zero emitted traces.
    #[test]
    fn poisoned_mutex_during_predicate_and_concurrent_callers_fail_closed() {
        use std::sync::Barrier;
        use std::sync::atomic::AtomicUsize;

        // 1. Mutex gets poisoned on another thread *while `phase` is still
        //    `Recording`* and `on_field_start` is inside `should_trace_field`.
        let schema = two_field_schema();
        let pred_calls = Arc::new(AtomicUsize::new(0));
        let pred_calls_cb = Arc::clone(&pred_calls);
        let tracer = FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new().should_trace_field(move |ctx| {
                pred_calls_cb.fetch_add(1, Ordering::Relaxed);
                let state = ctx.state::<TraceState>().expect("TraceState installed");
                assert!(
                    state.tree.try_lock().is_ok(),
                    "should_trace_field must run outside Mutex<TraceTree>"
                );
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _guard = state.tree.lock().unwrap();
                            panic!("simulated panic while holding TraceTree lock");
                        }));
                        assert!(state.tree.is_poisoned());
                        // `phase` has NOT been updated yet until `step_locked` observes poison.
                        assert_eq!(state.phase(), TracePhase::Recording);
                    });
                });
                true
            }),
        );

        let returned_tokens = Arc::new(AtomicUsize::new(0));
        let spy = Arc::new(SpyTracer {
            inner: tracer,
            returned_tokens: Arc::clone(&returned_tokens),
            recorded_field_nodes: Arc::new(AtomicUsize::new(0)),
            caught_panics: Arc::new(AtomicUsize::new(0)),
            catch_field_start_panic: false,
        });

        let resp = artemis_test::block_on(artemis_core::execute(
            &schema,
            artemis_core::ExecutionRequest::new("{ racing after }")
                .data(FederatedTracingRequest::Ftv1)
                .instrumentation(spy),
        ));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            pred_calls.load(Ordering::Relaxed),
            1,
            "after `racing`'s step_locked publishes Finished on poison, `after` must not invoke predicate"
        );
        assert_eq!(
            returned_tokens.load(Ordering::Relaxed),
            0,
            "poisoned step_locked must return None (zero TracedField tokens)"
        );
        assert!(
            !resp
                .extensions
                .contains_key(FEDERATED_TRACING_EXTENSION_KEY),
            "poisoned TraceState must fail closed and emit no extensions.ftv1"
        );

        // 2. Concurrent callers simultaneously hitting `Err(PoisonError)` on a
        //    freshly poisoned `TraceState` all fail closed and publish `Finished`.
        let events = [
            TraceEvent::FieldStart,
            TraceEvent::FieldEnd,
            TraceEvent::SubscriptionField,
            TraceEvent::Subscribed,
            TraceEvent::Respond,
            TraceEvent::EndStream,
            TraceEvent::Cancel,
            TraceEvent::FieldSkipped,
        ];
        let state = Arc::new(TraceState::new(0));
        let s_poison = Arc::clone(&state);
        let _ = std::panic::catch_unwind(move || {
            let _guard = s_poison.tree.lock().unwrap();
            panic!("poison mutex");
        });
        assert!(state.tree.is_poisoned());
        assert_eq!(state.phase(), TracePhase::Recording);

        let start = Barrier::new(events.len());
        std::thread::scope(|scope| {
            for ev in events {
                let state_ref = &state;
                let start_ref = &start;
                scope.spawn(move || {
                    start_ref.wait();
                    assert!(
                        state_ref.step_locked(ev).is_none(),
                        "poisoned step_locked({ev:?}) must return None"
                    );
                    assert_eq!(state_ref.phase(), TracePhase::Finished);
                });
            }
        });
        assert_eq!(state.phase(), TracePhase::Finished);
        for ev in events {
            assert!(
                state.ignores(ev),
                "Finished phase must ignore {ev:?} lock-free"
            );
            assert!(state.step(ev).is_none());
        }
    }

    /// Verifies `end_field` lazily indexes wide sequentially-added lists
    /// (`>= INDEX_THRESHOLD` items) on async/DataLoader FIFO completion without
    /// creating nodes or interning strings on misses.
    #[test]
    fn end_field_lazily_indexes_wide_async_lists() {
        const N: usize = 64;
        let mut tree = TraceTree::new();
        let ty = TypeRef::Named("String".to_owned());

        // Start all N items sequentially (hits fast path B, so `items` stays unindexed).
        for i in 0..N {
            let path = vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(i),
                PathSegment::Field("name".to_owned()),
            ];
            let ts = u64::try_from(i).unwrap() + 1;
            tree.start_field(&path, "name", "name", "Item", &ty, 1, 2, ts);
        }
        let items_idx = tree.find_node(&field_path(&["items"])).unwrap() as usize;
        assert!(tree.nodes[items_idx].sequential_indices());
        assert!(!tree.nodes[items_idx].is_indexed());

        // Out-of-bounds index miss must not trigger indexing or create nodes.
        let nodes_before = tree.nodes.len();
        tree.end_field(
            &[
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(N + 10),
                PathSegment::Field("name".to_owned()),
            ],
            9999,
        );
        assert_eq!(tree.nodes.len(), nodes_before);
        assert!(!tree.nodes[items_idx].is_indexed());

        // End items in FIFO order (0..N): item 0 misses `last_started` and lazily indexes `items`.
        for i in 0..N {
            let path = vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(i),
                PathSegment::Field("name".to_owned()),
            ];
            let end_ts = 1000 + u64::try_from(i).unwrap();
            tree.end_field(&path, end_ts);
        }
        assert!(tree.nodes[items_idx].is_indexed());
        assert_eq!(tree.nodes.len(), nodes_before);

        for i in 0..N {
            let path = vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(i),
                PathSegment::Field("name".to_owned()),
            ];
            let idx = tree.find_node(&path).unwrap() as usize;
            let i_u64 = u64::try_from(i).unwrap();
            assert_eq!(tree.nodes[idx].span_state(), SpanState::Ended);
            assert_eq!(tree.nodes[idx].start_time, i_u64 + 1);
            assert_eq!(tree.nodes[idx].end_time, 1000 + i_u64);
        }
    }

    /// Verifies `record_error` preserves exact insertion order across many
    /// errors on the same node and interleaved across distinct nodes.
    #[test]
    fn record_error_preserves_order_with_tail_cache() {
        let mut tree = TraceTree::new();
        let p_a = field_path(&["a"]);
        let p_b = field_path(&["b"]);

        for i in 0u64..20 {
            let path = if i % 3 == 0 { &p_b } else { &p_a };
            tree.record_error(
                path,
                TraceError {
                    message: format!("err-{i}"),
                    locations: Vec::new(),
                    time_ns: i,
                    json: String::new(),
                },
            );
        }

        let collect_msgs = |node_idx: usize| -> Vec<String> {
            let mut out = Vec::new();
            let mut cur = tree.nodes[node_idx].first_error;
            while cur != NONE {
                let entry = &tree.errors[cur as usize];
                out.push(entry.error.message.clone());
                cur = entry.next_error;
            }
            out
        };

        let a_idx = tree.find_node(&p_a).unwrap() as usize;
        let b_idx = tree.find_node(&p_b).unwrap() as usize;
        let expected_a: Vec<String> = (0..20)
            .filter(|i| i % 3 != 0)
            .map(|i| format!("err-{i}"))
            .collect();
        let expected_b: Vec<String> = (0..20)
            .filter(|i| i % 3 == 0)
            .map(|i| format!("err-{i}"))
            .collect();
        assert_eq!(collect_msgs(a_idx), expected_a);
        assert_eq!(collect_msgs(b_idx), expected_b);
    }
}
