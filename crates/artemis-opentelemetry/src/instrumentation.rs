//! [`OpenTelemetryInstrumentation`] and its configuration types.

use std::borrow::Cow;
use std::cell::RefCell;
use std::fmt;
use std::sync::{Arc, OnceLock, Weak};

use artemis_core::{
    BoxFuture, EventStream, ExecuteAction, ExecuteContext, ExecutionId, ExecutionResponse,
    FieldDef, FieldError, FieldWrapContext, FieldWrapper, GraphQLError, Instrumentation,
    InstrumentationPhases, NextExecute, NextField, NextParse, NextSubscribe, NextValidate,
    ObjectType, ParseContext, ParseResult, PathSegment, RequestAction, RequestContext, RequestData,
    RequestEndContext, ResolveFuture, ResolvedValue, SubscribeContext, TypeRef, ValidateContext,
    ValidateResult, Value,
};
use artemis_parser as ast;
use opentelemetry::global::{self, BoxedTracer};
use opentelemetry::trace::{FutureExt, Span, SpanKind, Status, TraceContextExt, Tracer};
use opentelemetry::{Context, Key, KeyValue, StringValue};

use crate::lifecycle::{
    RequestFacts, RequestMode, SharedSpanGuard, SpanGuard, SpanHandle, SpanSlot, request_mode,
};
use crate::propagation::{RequestTraceContext, resolve_parent_context};
use crate::sanitize::{sanitize_document, sanitize_document_into};
use crate::semconv;

/// Metadata for a field considered by a [`FieldSpans::Filter`] predicate or
/// passed to an [`OpenTelemetryOptions::field_attributes`] hook.
#[derive(Clone, Copy)]
pub struct FieldSpanCandidate<'a> {
    /// Concrete parent object type.
    pub parent_type: &'a ObjectType,
    /// Schema field definition.
    pub field_def: &'a FieldDef,
    /// `true` when this field has a registered custom resolver (not the default
    /// property lookup or introspection).
    pub has_custom_resolver: bool,
    /// GraphQL field nesting depth (`1` for root fields, ignoring list indices).
    pub depth: usize,
}

/// Predicate deciding whether a field gets its own OpenTelemetry span.
pub type FieldSpanFilter = Arc<dyn Fn(&FieldSpanCandidate<'_>) -> bool + Send + Sync>;

/// Hook adding custom OpenTelemetry attributes to a GraphQL root request span
/// at span creation time (see [`OpenTelemetryOptions::request_attributes`]).
pub type RequestAttributesFn = Arc<dyn Fn(&RequestContext<'_>, &mut Vec<KeyValue>) + Send + Sync>;

/// Hook adding custom OpenTelemetry attributes to a GraphQL root request span
/// when the request finishes (see [`OpenTelemetryOptions::response_attributes`]).
pub type ResponseAttributesFn = Arc<
    dyn Fn(&RequestEndContext<'_>, Option<&ExecutionResponse>, &mut Vec<KeyValue>) + Send + Sync,
>;

/// Hook adding custom OpenTelemetry attributes to a GraphQL field span at span
/// creation time (see [`OpenTelemetryOptions::field_attributes`]).
pub type FieldAttributesFn =
    Arc<dyn Fn(&FieldSpanCandidate<'_>, &RequestData, &mut Vec<KeyValue>) + Send + Sync>;

struct OpaqueFn;

impl fmt::Debug for OpaqueFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("..")
    }
}

/// Controls which GraphQL fields receive child spans under `graphql.execute` /
/// `graphql.subscription.event`.
///
/// Field spans are **off by default** ([`FieldSpans::Off`]) because
/// creating a span per resolved field adds significant overhead on list-heavy
/// queries. When off, `artemis-core` keeps its zero-overhead per-field
/// fast paths completely intact.
#[derive(Clone, Default)]
pub enum FieldSpans {
    /// Emit no per-field spans (default).
    #[default]
    Off,
    /// Emit spans only for fields backed by a custom registered resolver
    /// (skipping default property lookups and introspection).
    Resolvers,
    /// Emit spans for all fields at nesting depth `<= max_depth` (root fields
    /// have depth `1`; list indices do not increase depth).
    MaxDepth(usize),
    /// Emit spans only for custom-resolved fields at nesting depth `<= max_depth`.
    ResolversMaxDepth(usize),
    /// Emit a span for every resolved field.
    All,
    /// Emit spans for fields matching a user-supplied predicate.
    Filter(FieldSpanFilter),
}

impl fmt::Debug for FieldSpans {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Off => f.write_str("Off"),
            Self::Resolvers => f.write_str("Resolvers"),
            Self::MaxDepth(d) => f.debug_tuple("MaxDepth").field(d).finish(),
            Self::ResolversMaxDepth(d) => f.debug_tuple("ResolversMaxDepth").field(d).finish(),
            Self::All => f.write_str("All"),
            Self::Filter(_) => f.write_str("Filter(..)"),
        }
    }
}

impl FieldSpans {
    #[inline]
    const fn is_enabled(&self) -> bool {
        !matches!(
            self,
            Self::Off | Self::MaxDepth(0) | Self::ResolversMaxDepth(0)
        )
    }

    #[inline]
    fn matches(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        has_custom_resolver: bool,
        depth: usize,
    ) -> bool {
        match self {
            Self::Off => false,
            Self::Resolvers => has_custom_resolver,
            Self::MaxDepth(max) => depth <= *max,
            Self::ResolversMaxDepth(max) => has_custom_resolver && depth <= *max,
            Self::All => true,
            Self::Filter(pred) => pred(&FieldSpanCandidate {
                parent_type,
                field_def,
                has_custom_resolver,
                depth,
            }),
        }
    }
}

/// Controls whether and how the `graphql.document` span attribute is recorded.
///
/// Defaults to [`DocumentRecording::Off`] because raw GraphQL documents can
/// carry sensitive literal arguments (passwords, emails, IDs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DocumentRecording {
    /// Do not record `graphql.document` (default).
    #[default]
    Off,
    /// Record `graphql.document` after redacting string, integer, and float
    /// literal values to `?` via AST printing (omitted on parse errors).
    Sanitized,
    /// Record the raw GraphQL document source text verbatim.
    Raw,
}

/// Configuration options for [`OpenTelemetryInstrumentation`].
#[derive(Clone, Default)]
pub struct OpenTelemetryOptions {
    field_spans: FieldSpans,
    document_recording: DocumentRecording,
    include_operation_name_in_span_name: bool,
    request_attributes: Option<RequestAttributesFn>,
    response_attributes: Option<ResponseAttributesFn>,
    field_attributes: Option<FieldAttributesFn>,
}

impl fmt::Debug for OpenTelemetryOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenTelemetryOptions")
            .field("field_spans", &self.field_spans)
            .field("document_recording", &self.document_recording)
            .field(
                "include_operation_name_in_span_name",
                &self.include_operation_name_in_span_name,
            )
            .field(
                "request_attributes",
                &self.request_attributes.as_ref().map(|_| OpaqueFn),
            )
            .field(
                "response_attributes",
                &self.response_attributes.as_ref().map(|_| OpaqueFn),
            )
            .field(
                "field_attributes",
                &self.field_attributes.as_ref().map(|_| OpaqueFn),
            )
            .finish()
    }
}

impl OpenTelemetryOptions {
    /// Default options: no field spans, document recording off, semantic
    /// convention span names (`{graphql.operation.type}`), and no custom
    /// attribute hooks.
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure opt-in field spans.
    pub fn field_spans(mut self, field_spans: FieldSpans) -> Self {
        self.field_spans = field_spans;
        self
    }

    /// Configure `graphql.document` recording (default [`DocumentRecording::Off`]).
    pub const fn document_recording(mut self, recording: DocumentRecording) -> Self {
        self.document_recording = recording;
        self
    }

    /// When `true` and `graphql.operation.name` is present, name the request
    /// span `{graphql.operation.type} {graphql.operation.name}` instead of
    /// `{graphql.operation.type}`.
    ///
    /// Defaults to `false` per the OpenTelemetry GraphQL semantic conventions
    /// (operation names are client-supplied and can increase span-name
    /// cardinality).
    pub const fn include_operation_name_in_span_name(mut self, include: bool) -> Self {
        self.include_operation_name_in_span_name = include;
        self
    }

    /// Attach custom attributes to every GraphQL root request span at span
    /// creation time.
    ///
    /// The callback runs in [`Instrumentation::on_request_start`] **before**
    /// the request span is started, appending into the creation-time
    /// attribute list (after `graphql.operation.name` and, when recorded raw,
    /// `graphql.document`). Supplying attributes at span creation time lets
    /// head-based OpenTelemetry samplers inspect them when deciding whether to
    /// sample the trace, so the callback runs for every request whose parent
    /// context does not suppress telemetry, **including** requests the
    /// sampler then drops. A panic in the callback unwinds before any span is
    /// started.
    ///
    /// When unset (the default), no extra work or allocation is performed.
    pub fn request_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&RequestContext<'_>, &mut Vec<KeyValue>) + Send + Sync + 'static,
    {
        self.request_attributes = Some(Arc::new(f));
        self
    }

    /// Attach custom attributes to the GraphQL root request span when the
    /// request finishes.
    ///
    /// The callback runs at most once, in [`Instrumentation::on_request_end`],
    /// and only when that call ends a recording request span: it is skipped
    /// for unsampled, skipped, pass-through, and cancelled requests, and for
    /// duplicate or late close hooks. It receives `None` for the response
    /// when a subscription stream ends. On failed requests it runs after the
    /// error attributes are recorded. If it panics, the request span still
    /// ends exactly once, marked `graphql.cancelled = true`.
    ///
    /// When unset (the default), no extra work or allocation is performed.
    pub fn response_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&RequestEndContext<'_>, Option<&ExecutionResponse>, &mut Vec<KeyValue>)
            + Send
            + Sync
            + 'static,
    {
        self.response_attributes = Some(Arc::new(f));
        self
    }

    /// Attach custom attributes to child field spans at span creation time.
    ///
    /// The callback is invoked **only** for fields selected by
    /// [`Self::field_spans`] on recording requests, right before their span is
    /// started, appending into the creation-time attribute list. When
    /// [`FieldSpans::Off`] (the default) is active, when a field does not
    /// match [`FieldSpans`], or when the request emits no spans (unsampled,
    /// suppressed, skipped, or pass-through telemetry), this callback is never
    /// called. [`FieldSpanCandidate::depth`] matches the depth seen by
    /// [`FieldSpans`] (root fields are depth 1).
    ///
    /// When unset (the default), no extra work or allocation is performed.
    pub fn field_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&FieldSpanCandidate<'_>, &RequestData, &mut Vec<KeyValue>) + Send + Sync + 'static,
    {
        self.field_attributes = Some(Arc::new(f));
        self
    }
}

/// [`artemis_core::Instrumentation`] emitting OpenTelemetry spans for GraphQL
/// requests, phases, subscriptions, and optional field resolutions.
///
/// Generic over any [`opentelemetry::trace::Tracer`] (defaulting to
/// [`opentelemetry::global::BoxedTracer`] via
/// [`OpenTelemetryInstrumentation::global`]).
pub struct OpenTelemetryInstrumentation<T = BoxedTracer> {
    tracer: T,
    options: OpenTelemetryOptions,
}

impl<T: fmt::Debug> fmt::Debug for OpenTelemetryInstrumentation<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenTelemetryInstrumentation")
            .field("tracer", &self.tracer)
            .field("options", &self.options)
            .finish()
    }
}

impl OpenTelemetryInstrumentation<BoxedTracer> {
    /// Create an instrumentation backed by the global OpenTelemetry tracer
    /// (`opentelemetry::global::tracer("artemis-opentelemetry")`).
    pub fn global() -> Self {
        Self::new(global::tracer("artemis-opentelemetry"))
    }

    /// Create an instrumentation backed by the global OpenTelemetry tracer
    /// with custom [`OpenTelemetryOptions`].
    pub fn global_with_options(options: OpenTelemetryOptions) -> Self {
        Self::with_options(global::tracer("artemis-opentelemetry"), options)
    }
}

impl<T> OpenTelemetryInstrumentation<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    /// Create an instrumentation backed by `tracer` with default options.
    pub fn new(tracer: T) -> Self {
        Self {
            tracer,
            options: OpenTelemetryOptions::default(),
        }
    }

    /// Create an instrumentation backed by `tracer` with explicit `options`.
    pub const fn with_options(tracer: T, options: OpenTelemetryOptions) -> Self {
        Self { tracer, options }
    }

    /// Configure opt-in field spans.
    pub fn field_spans(mut self, field_spans: FieldSpans) -> Self {
        self.options.field_spans = field_spans;
        self
    }

    /// Configure `graphql.document` recording (default [`DocumentRecording::Off`]).
    pub const fn document_recording(mut self, recording: DocumentRecording) -> Self {
        self.options.document_recording = recording;
        self
    }

    /// Configure whether the request span name includes `graphql.operation.name`.
    pub const fn include_operation_name_in_span_name(mut self, include: bool) -> Self {
        self.options.include_operation_name_in_span_name = include;
        self
    }

    /// Attach custom attributes to every GraphQL root request span at span
    /// creation time (see [`OpenTelemetryOptions::request_attributes`]).
    pub fn request_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&RequestContext<'_>, &mut Vec<KeyValue>) + Send + Sync + 'static,
    {
        self.options = self.options.request_attributes(f);
        self
    }

    /// Attach custom attributes to the GraphQL root request span when the
    /// request finishes (see [`OpenTelemetryOptions::response_attributes`]).
    pub fn response_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&RequestEndContext<'_>, Option<&ExecutionResponse>, &mut Vec<KeyValue>)
            + Send
            + Sync
            + 'static,
    {
        self.options = self.options.response_attributes(f);
        self
    }

    /// Attach custom attributes to child field spans selected by
    /// [`Self::field_spans`] (see [`OpenTelemetryOptions::field_attributes`]).
    pub fn field_attributes<F>(mut self, f: F) -> Self
    where
        F: Fn(&FieldSpanCandidate<'_>, &RequestData, &mut Vec<KeyValue>) + Send + Sync + 'static,
    {
        self.options = self.options.field_attributes(f);
        self
    }

    /// Active configuration options.
    pub const fn options(&self) -> &OpenTelemetryOptions {
        &self.options
    }

    /// Apply the operation's metadata to the request span: called once per
    /// request through `operation_name`.
    fn apply_operation_metadata(
        &self,
        request: &TracedRequest,
        document: &ast::Document,
        resolution: OperationResolution<'_>,
    ) -> Option<StringValue> {
        let want_sanitized = self.options.document_recording == DocumentRecording::Sanitized;

        let (operation_type, operation_name_val, sanitized_doc) = match resolution {
            OperationResolution::FromDocument {
                document_arc: Some(doc_arc),
                requested_name,
            } => cached_doc_metadata(doc_arc, requested_name, want_sanitized),
            OperationResolution::FromDocument {
                document_arc: None,
                requested_name,
            } => {
                let selected = selected_operation(document, requested_name);
                let op_type = selected.map(|op| op.operation_type);
                let op_name = requested_name
                    .or_else(|| selected.and_then(|op| op.name.as_ref().map(ast::Name::as_str)))
                    .map(|name| StringValue::from(Arc::<str>::from(name)));
                let sanitized = want_sanitized
                    .then(|| StringValue::from(Arc::<str>::from(sanitize_document(document))));
                (op_type, op_name, sanitized)
            }
            OperationResolution::Resolved {
                operation_type,
                operation_name,
            } => {
                let op_name = operation_name.map(|name| StringValue::from(Arc::<str>::from(name)));
                let sanitized = want_sanitized
                    .then(|| StringValue::from(Arc::<str>::from(sanitize_document(document))));
                (Some(operation_type), op_name, sanitized)
            }
        };

        let span = request.request_cx().span();
        let doc_attr = sanitized_doc.map(|doc| KeyValue::new(semconv::GRAPHQL_DOCUMENT, doc));

        if let Some(ty) = operation_type {
            let ty_str = ty.as_str();
            let ty_attr = KeyValue::new(semconv::GRAPHQL_OPERATION_TYPE, ty_str);
            if let Some(name_val) = operation_name_val.as_ref() {
                let name = name_val.as_str();
                let name_attr = KeyValue::new(semconv::GRAPHQL_OPERATION_NAME, name_val.clone());
                if let Some(doc_attr) = doc_attr {
                    span.set_attributes([ty_attr, name_attr, doc_attr]);
                } else {
                    span.set_attributes([ty_attr, name_attr]);
                }
                if self.options.include_operation_name_in_span_name {
                    let mut full = String::with_capacity(ty_str.len() + 1 + name.len());
                    full.push_str(ty_str);
                    full.push(' ');
                    full.push_str(name);
                    span.update_name(full);
                } else {
                    span.update_name(ty_str);
                }
            } else {
                if let Some(doc_attr) = doc_attr {
                    span.set_attributes([ty_attr, doc_attr]);
                } else {
                    span.set_attribute(ty_attr);
                }
                span.update_name(ty_str);
            }
        } else if let Some(name_val) = operation_name_val.as_ref() {
            let name_attr = KeyValue::new(semconv::GRAPHQL_OPERATION_NAME, name_val.clone());
            if let Some(doc_attr) = doc_attr {
                span.set_attributes([name_attr, doc_attr]);
            } else {
                span.set_attribute(name_attr);
            }
        } else if let Some(doc_attr) = doc_attr {
            span.set_attribute(doc_attr);
        }
        operation_name_val
    }

    /// The operation name shared by the request span and its phase spans,
    /// applying the metadata on the first call of the request.
    fn operation_name(
        &self,
        request: &TracedRequest,
        document: &ast::Document,
        resolution: OperationResolution<'_>,
    ) -> Option<StringValue> {
        request
            .operation_name
            .get_or_init(|| self.apply_operation_metadata(request, document, resolution))
            .clone()
    }

    /// Start a phase span (child of the request span) with no context attach.
    fn start_detached(
        &self,
        request: &TracedRequest,
        name: &'static str,
    ) -> SpanGuard<SpanHandle<T::Span>> {
        let mut builder = self.tracer.span_builder(name);
        builder.span_kind = Some(SpanKind::Internal);
        let span = self
            .tracer
            .build_with_context(builder, request.request_cx());
        SpanGuard::open(SpanHandle::Detached(span))
    }
}

#[derive(Clone, Copy)]
enum OperationResolution<'a> {
    FromDocument {
        document_arc: Option<&'a Arc<ast::Document>>,
        requested_name: Option<&'a str>,
    },
    Resolved {
        operation_type: ast::OperationType,
        operation_name: Option<&'a str>,
    },
}

const FIELD_META_CACHE_SIZE: usize = 64;
const FIELD_META_CACHE_MASK: usize = FIELD_META_CACHE_SIZE - 1;

struct CachedFieldMeta {
    execution_id: ExecutionId,
    parent_ptr: usize,
    field_ptr: usize,
    span_name: Box<str>,
    parent_type: StringValue,
    field_name: StringValue,
    return_type: StringValue,
    /// Cached dot-joined path for index-free paths (e.g., `"item.id"` or an
    /// aliased root field), reused across requests without re-allocating.
    cached_path: Option<StringValue>,
}

const DOC_CACHE_SIZE: usize = 16;
const DOC_CACHE_MASK: usize = DOC_CACHE_SIZE - 1;

struct CachedDoc {
    doc: Weak<ast::Document>,
    /// Populated when the document has exactly one operation definition.
    sole_op_type: Option<ast::OperationType>,
    sole_op_name: Option<StringValue>,
    sanitized: Option<StringValue>,
}

struct ThreadLocalCache {
    field_meta: [Option<CachedFieldMeta>; FIELD_META_CACHE_SIZE],
    doc_meta: [Option<CachedDoc>; DOC_CACHE_SIZE],
    path_buf: String,
}

impl ThreadLocalCache {
    const fn new() -> Self {
        Self {
            field_meta: [const { None }; FIELD_META_CACHE_SIZE],
            doc_meta: [const { None }; DOC_CACHE_SIZE],
            path_buf: String::new(),
        }
    }
}

fn cached_doc_metadata(
    doc_arc: &Arc<ast::Document>,
    requested_operation_name: Option<&str>,
    want_sanitized: bool,
) -> (
    Option<ast::OperationType>,
    Option<StringValue>,
    Option<StringValue>,
) {
    let ptr = Arc::as_ptr(doc_arc);
    let addr = ptr as usize;
    let idx = (addr.wrapping_shr(4) ^ addr.wrapping_shr(10)) & DOC_CACHE_MASK;

    TL_CACHE.with(|cell| {
        let mut tl = cell.borrow_mut();
        let is_hit = tl.doc_meta[idx]
            .as_ref()
            .is_some_and(|e| e.doc.strong_count() > 0 && std::ptr::eq(e.doc.as_ptr(), ptr));

        if !is_hit {
            let sole = selected_operation(doc_arc, None);
            let sole_op_type = sole.map(|op| op.operation_type);
            let sole_op_name = sole
                .and_then(|op| op.name.as_ref())
                .map(|n| StringValue::from(Arc::<str>::from(n.as_str())));
            tl.doc_meta[idx] = Some(CachedDoc {
                doc: Arc::downgrade(doc_arc),
                sole_op_type,
                sole_op_name,
                sanitized: None,
            });
        }

        let sanitized = if want_sanitized {
            let existing = tl.doc_meta[idx].as_ref().and_then(|e| e.sanitized.clone());
            if let Some(s) = existing {
                Some(s)
            } else {
                tl.path_buf.clear();
                sanitize_document_into(doc_arc, &mut tl.path_buf);
                let val = StringValue::from(Arc::<str>::from(tl.path_buf.as_str()));
                if let Some(entry) = tl.doc_meta[idx].as_mut() {
                    entry.sanitized = Some(val.clone());
                }
                Some(val)
            }
        } else {
            None
        };

        let entry = tl.doc_meta[idx].as_ref().expect("populated above");
        let (op_type, op_name) = match requested_operation_name {
            None => (entry.sole_op_type, entry.sole_op_name.clone()),
            Some(req_name)
                if entry
                    .sole_op_name
                    .as_ref()
                    .is_some_and(|n| n.as_str() == req_name) =>
            {
                (entry.sole_op_type, entry.sole_op_name.clone())
            }
            Some(req_name) => {
                let selected = selected_operation(doc_arc, Some(req_name));
                (
                    selected.map(|op| op.operation_type),
                    Some(StringValue::from(Arc::<str>::from(req_name))),
                )
            }
        };
        (op_type, op_name, sanitized)
    })
}

thread_local! {
    static TL_CACHE: RefCell<ThreadLocalCache> = const { RefCell::new(ThreadLocalCache::new()) };
}

fn type_ref_matches(ty: &TypeRef, s: &str) -> bool {
    match ty {
        TypeRef::Named(name) => s == name.as_str(),
        TypeRef::NonNull(inner) => s
            .strip_suffix('!')
            .is_some_and(|rest| type_ref_matches(inner, rest)),
        TypeRef::List(inner) => s
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
            .is_some_and(|rest| type_ref_matches(inner, rest)),
    }
}

#[inline]
fn path_matches_str(path: &[PathSegment], s: &str) -> bool {
    let mut rest = s;
    for (i, seg) in path.iter().enumerate() {
        if i > 0 {
            let Some(after_dot) = rest.strip_prefix('.') else {
                return false;
            };
            rest = after_dot;
        }
        match seg {
            PathSegment::Field(name) => {
                let Some(after) = rest.strip_prefix(name.as_str()) else {
                    return false;
                };
                rest = after;
            }
            PathSegment::Index(_) => return false,
        }
    }
    rest.is_empty()
}

#[cold]
fn lookup_cross_request_or_insert_field_meta<'a>(
    cache: &'a mut [Option<CachedFieldMeta>; FIELD_META_CACHE_SIZE],
    indices: [usize; 2],
    execution_id: ExecutionId,
    parent_ptr: usize,
    field_ptr: usize,
    parent_type: &ObjectType,
    field_def: &FieldDef,
) -> &'a mut CachedFieldMeta {
    let [idx0, idx1] = indices;
    for idx in indices {
        if let Some(entry) = &cache[idx]
            && entry.parent_type.as_str() == parent_type.name
            && entry.field_name.as_str() == field_def.name
            && type_ref_matches(&field_def.ty, entry.return_type.as_str())
        {
            let entry = cache[idx].as_mut().expect("checked Some above");
            entry.execution_id = execution_id;
            entry.parent_ptr = parent_ptr;
            entry.field_ptr = field_ptr;
            return entry;
        }
    }

    let parent_name = parent_type.name.as_str();
    let field_name = field_def.name.as_str();
    let mut span_name = String::with_capacity(parent_name.len() + 1 + field_name.len());
    span_name.push_str(parent_name);
    span_name.push('.');
    span_name.push_str(field_name);

    let parent_val = StringValue::from(Arc::<str>::from(parent_name));
    let field_val = StringValue::from(Arc::<str>::from(field_name));
    let return_val = StringValue::from(format_type_ref_arc(&field_def.ty));

    let slot = if cache[idx0]
        .as_ref()
        .is_none_or(|e| e.execution_id != execution_id)
    {
        idx0
    } else {
        idx1
    };
    cache[slot].insert(CachedFieldMeta {
        execution_id,
        parent_ptr,
        field_ptr,
        span_name: span_name.into_boxed_str(),
        parent_type: parent_val,
        field_name: field_val,
        return_type: return_val,
        cached_path: None,
    })
}

#[inline]
fn field_span_name_and_attrs(
    execution_id: ExecutionId,
    parent_type: &ObjectType,
    field_def: &FieldDef,
    path: &[PathSegment],
    has_field_attrs: bool,
) -> (String, Vec<KeyValue>) {
    const KEY_PARENT_TYPE: Key = Key::from_static_str(semconv::GRAPHQL_FIELD_PARENT_TYPE);
    const KEY_FIELD_NAME: Key = Key::from_static_str(semconv::GRAPHQL_FIELD_NAME);
    const KEY_RETURN_TYPE: Key = Key::from_static_str(semconv::GRAPHQL_FIELD_RETURN_TYPE);
    const KEY_FIELD_PATH: Key = Key::from_static_str(semconv::GRAPHQL_FIELD_PATH);

    let parent_ptr = std::ptr::from_ref(parent_type) as usize;
    let field_ptr = std::ptr::from_ref(field_def) as usize;
    let idx0 =
        (field_ptr.wrapping_shr(4) ^ field_ptr.wrapping_shr(10) ^ field_ptr.wrapping_shr(16))
            & FIELD_META_CACHE_MASK;
    let idx1 = (idx0 + 1) & FIELD_META_CACHE_MASK;

    TL_CACHE.with(|cell| {
        let tl = &mut *cell.borrow_mut();
        let cache = &mut tl.field_meta;
        let hit_idx = if let Some(entry) = &cache[idx0]
            && entry.execution_id == execution_id
            && entry.field_ptr == field_ptr
            && entry.parent_ptr == parent_ptr
        {
            Some(idx0)
        } else if let Some(entry) = &cache[idx1]
            && entry.execution_id == execution_id
            && entry.field_ptr == field_ptr
            && entry.parent_ptr == parent_ptr
        {
            Some(idx1)
        } else {
            None
        };
        let entry = match hit_idx {
            Some(idx) => cache[idx].as_mut().expect("checked Some above"),
            None => lookup_cross_request_or_insert_field_meta(
                cache,
                [idx0, idx1],
                execution_id,
                parent_ptr,
                field_ptr,
                parent_type,
                field_def,
            ),
        };

        let path_val = match path {
            [] => StringValue::from(""),
            [PathSegment::Field(name)] if name.as_str() == field_def.name.as_str() => {
                entry.field_name.clone()
            }
            [
                PathSegment::Field(root),
                PathSegment::Index(idx),
                PathSegment::Field(leaf),
            ] => {
                let buf = &mut tl.path_buf;
                buf.clear();
                buf.push_str(root);
                buf.push('.');
                push_usize(buf, *idx);
                buf.push('.');
                buf.push_str(leaf);
                StringValue::from(Arc::<str>::from(buf.as_str()))
            }
            _ => {
                if let Some(cached) = &entry.cached_path
                    && path_matches_str(path, cached.as_str())
                {
                    cached.clone()
                } else {
                    let buf = &mut tl.path_buf;
                    buf.clear();
                    write_path(buf, path);
                    let val = StringValue::from(Arc::<str>::from(buf.as_str()));
                    if !path.iter().any(|seg| matches!(seg, PathSegment::Index(_))) {
                        entry.cached_path = Some(val.clone());
                    }
                    val
                }
            }
        };

        let span_name = entry.span_name.as_ref().to_owned();
        let attrs = if has_field_attrs {
            let mut attrs = Vec::with_capacity(8);
            attrs.push(KeyValue::new(KEY_PARENT_TYPE, entry.parent_type.clone()));
            attrs.push(KeyValue::new(KEY_FIELD_NAME, entry.field_name.clone()));
            attrs.push(KeyValue::new(KEY_RETURN_TYPE, entry.return_type.clone()));
            attrs.push(KeyValue::new(KEY_FIELD_PATH, path_val));
            attrs
        } else {
            vec![
                KeyValue::new(KEY_PARENT_TYPE, entry.parent_type.clone()),
                KeyValue::new(KEY_FIELD_NAME, entry.field_name.clone()),
                KeyValue::new(KEY_RETURN_TYPE, entry.return_type.clone()),
                KeyValue::new(KEY_FIELD_PATH, path_val),
            ]
        };
        (span_name, attrs)
    })
}

/// Per-request state, set in `on_request_start` for the
/// [`RequestMode::Traced`] and [`RequestMode::PassThrough`] modes (none for
/// [`RequestMode::Skip`], which opts out of every hook).
enum RequestState {
    Traced(TracedRequest),
    /// The caller's context, attached while resolvers run.
    PassThrough(Context),
}

struct TracedRequest {
    /// RAII owner of `parent.with_span(request span)`: guarantees the request
    /// span ends once even if dropped without `on_request_end` or
    /// `on_request_cancelled`, and ignores duplicate close hooks. Only created
    /// when `RequestMode::Traced` (the request span is recording).
    span: SharedSpanGuard,
    /// `graphql.operation.name`, set (and the request span's metadata
    /// applied) by the first hook that knows the document; later callers
    /// wait for it.
    operation_name: OnceLock<Option<StringValue>>,
}

impl TracedRequest {
    const fn new(request_cx: Context) -> Self {
        Self {
            span: SharedSpanGuard::open(request_cx),
            operation_name: OnceLock::new(),
        }
    }

    #[inline]
    const fn request_cx(&self) -> &Context {
        self.span.context()
    }

    /// Parent of a field span: the span current while the field resolves
    /// (the execute / event span, attached by `wrap_execute`), or the request
    /// span if nothing valid is current.
    fn field_parent<R>(&self, f: impl FnOnce(&Context) -> R) -> R {
        Context::map_current(|cx| {
            if cx.span().span_context().is_valid() {
                f(cx)
            } else {
                f(self.request_cx())
            }
        })
    }
}

/// End a field span for `res`.
#[inline]
fn finish_field<H: SpanSlot>(
    mut guard: SpanGuard<H>,
    res: &Result<ResolvedValue, FieldError>,
    path: &[PathSegment],
) {
    match res {
        Ok(_) => guard.complete(),
        Err(err) => {
            record_field_error(guard.slot_mut(), err, path);
            guard.fail();
        }
    }
}

/// End a phase span for `errors`.
fn finish_with_errors<H: SpanSlot>(
    mut guard: SpanGuard<H>,
    error_type: &'static str,
    errors: &[GraphQLError],
) {
    if errors.is_empty() {
        guard.complete();
    } else {
        record_errors(guard.slot_mut(), error_type, errors);
        guard.fail();
    }
}

impl<T> FieldWrapper for OpenTelemetryInstrumentation<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    #[inline]
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        has_custom_resolver: bool,
        depth: usize,
    ) -> bool {
        self.options
            .field_spans
            .matches(parent_type, field_def, has_custom_resolver, depth)
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let Some(RequestState::Traced(state)) = ctx.state::<RequestState>() else {
            return next.resolve(ctx);
        };

        let path = ctx.resolve.path;
        let field_attrs_hook = self.options.field_attributes.as_ref();
        let (span_name, mut attrs) = field_span_name_and_attrs(
            ctx.execution_id,
            ctx.resolve.parent_type,
            ctx.resolve.field_def,
            path,
            field_attrs_hook.is_some(),
        );
        if let Some(hook) = field_attrs_hook {
            let candidate = FieldSpanCandidate {
                parent_type: ctx.resolve.parent_type,
                field_def: ctx.resolve.field_def,
                has_custom_resolver: ctx.has_custom_resolver,
                depth: field_depth_of_path(path),
            };
            hook(&candidate, ctx.resolve.data, &mut attrs);
        }
        let mut builder = self.tracer.span_builder(span_name);
        builder.span_kind = Some(SpanKind::Internal);
        builder.attributes = Some(attrs);

        // Route A. Default property lookups and built-in introspection run no
        // user resolver code: keep the span detached (no `BoxedSpan` +
        // `Arc<Mutex>` in a `Context`, no thread-local `attach`), and move it
        // into a context only if an inner wrapper returns `Pending`.
        // Route B. A custom resolver sees the field span as current, both
        // while `next.resolve` runs and on every poll of its future.
        // Either way the guard exists before any code that can unwind runs.
        if !ctx.has_custom_resolver {
            let span =
                state.field_parent(|parent| builder.start_with_context(&self.tracer, parent));
            let mut guard = SpanGuard::open(SpanHandle::Detached(span));
            return match next.resolve(ctx) {
                ResolveFuture::Ready(res) => {
                    finish_field(guard, &res, path);
                    ResolveFuture::Ready(res)
                }
                ResolveFuture::Pending(inner) => {
                    let field_cx = state.field_parent(|parent| guard.slot_mut().attach_to(parent));
                    ResolveFuture::Pending(Box::pin(async move {
                        let res = inner.with_context(field_cx).await;
                        finish_field(guard, &res, path);
                        res
                    }))
                }
            };
        }

        let field_cx = state.field_parent(|parent| {
            let span = builder.start_with_context(&self.tracer, parent);
            parent.with_span(span)
        });
        let guard = SpanGuard::open(field_cx.clone());
        let fut = {
            let _attach = field_cx.attach();
            next.resolve(ctx)
        };
        match fut {
            ResolveFuture::Ready(res) => {
                finish_field(guard, &res, path);
                ResolveFuture::Ready(res)
            }
            ResolveFuture::Pending(inner) => {
                let field_cx = guard.slot().clone();
                ResolveFuture::Pending(Box::pin(async move {
                    let res = inner.with_context(field_cx).await;
                    finish_field(guard, &res, path);
                    res
                }))
            }
        }
    }
}

impl<T> Instrumentation for OpenTelemetryInstrumentation<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    #[inline]
    fn phases(&self) -> InstrumentationPhases {
        if self.options.field_spans.is_enabled() {
            InstrumentationPhases::ALL
        } else {
            InstrumentationPhases::ALL.without(InstrumentationPhases::FIELD)
        }
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        let parent_cx = resolve_parent_context(ctx.data());
        let mut builder = self.tracer.span_builder(semconv::SPAN_REQUEST_FALLBACK);
        builder.span_kind = Some(SpanKind::Server);

        let has_operation_name = ctx.operation_name().is_some();
        let has_raw_doc =
            self.options.document_recording == DocumentRecording::Raw && !ctx.query().is_empty();
        let parent_suppressed = parent_cx.is_telemetry_suppressed();
        let request_attrs_hook = if parent_suppressed {
            None
        } else {
            self.options.request_attributes.as_ref()
        };
        if has_operation_name || has_raw_doc || request_attrs_hook.is_some() {
            let initial_cap = if has_operation_name || has_raw_doc {
                // Reserve space for `graphql.operation.type` and
                // `graphql.operation.name` added in `apply_operation_metadata`
                // so `SdkSpan::set_attributes` does not reallocate.
                usize::from(has_operation_name) + usize::from(has_raw_doc) + 2
            } else {
                0
            };
            let mut attrs = Vec::with_capacity(initial_cap);
            if let Some(operation_name) = ctx.operation_name() {
                attrs.push(KeyValue::new(
                    semconv::GRAPHQL_OPERATION_NAME,
                    operation_name.to_owned(),
                ));
            }
            if has_raw_doc {
                attrs.push(KeyValue::new(
                    semconv::GRAPHQL_DOCUMENT,
                    ctx.query().to_owned(),
                ));
            }
            if let Some(hook) = request_attrs_hook {
                hook(ctx, &mut attrs);
            }
            if !attrs.is_empty() {
                builder.attributes = Some(attrs);
            }
        }

        let span = self.tracer.build_with_context(builder, &parent_cx);
        let facts = RequestFacts {
            span_valid: span.span_context().is_valid(),
            span_recording: span.is_recording(),
            parent_valid: parent_cx.span().span_context().is_valid(),
            parent_suppressed,
        };
        match request_mode(facts) {
            RequestMode::Traced => {
                let traced = TracedRequest::new(parent_cx.with_span(span));
                // Expose the request span's context via `RequestData` as an
                // explicit fallback for resolvers that cannot use task-local
                // `Context::current()`.
                ctx.data_mut()
                    .insert(RequestTraceContext(traced.request_cx().clone()));
                ctx.set_state(RequestState::Traced(traced));
                RequestAction::Continue
            }
            RequestMode::PropagateSpan => {
                // Non-recording span (sampled out or no-op tracer) with a valid
                // `SpanContext`: propagate that context without starting child
                // spans or boxing the non-recording span in a `Mutex`. Reuse
                // `parent_cx` directly when `NoopTracer` echoed the parent's
                // `SpanContext`.
                let propagate_cx = if span.span_context() == parent_cx.span().span_context() {
                    drop(span);
                    parent_cx
                } else {
                    let sc = span.span_context().clone();
                    drop(span);
                    parent_cx.with_remote_span_context(sc)
                };
                ctx.data_mut()
                    .insert(RequestTraceContext(propagate_cx.clone()));
                ctx.set_state(RequestState::PassThrough(propagate_cx));
                RequestAction::Continue
            }
            RequestMode::PassThrough => {
                // The span carries nothing (`end()` on an invalid,
                // non-recording span exports nothing); the caller's context
                // does.
                drop(span);
                ctx.data_mut()
                    .insert(RequestTraceContext(parent_cx.clone()));
                ctx.set_state(RequestState::PassThrough(parent_cx));
                RequestAction::Continue
            }
            RequestMode::Skip => {
                // A no-op tracer and nothing to carry: opt out of the
                // remaining hooks so `artemis-core` stays on its
                // uninstrumented fast path.
                ctx.data_mut().insert(RequestTraceContext(parent_cx));
                RequestAction::Skip
            }
        }
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        let Some(RequestState::Traced(state)) = ctx.state::<RequestState>() else {
            return next.run(ctx);
        };
        let guard = self.start_detached(state, semconv::SPAN_PARSE);
        let res = next.run(ctx);
        match &res.result {
            Ok(doc) => {
                // If validation will be skipped (e.g. cached validated doc or
                // `validate: false`), apply the metadata now.
                if res.validated {
                    let _ = self.operation_name(
                        state,
                        doc,
                        OperationResolution::FromDocument {
                            document_arc: Some(doc),
                            requested_name: ctx.operation_name,
                        },
                    );
                }
                guard.complete();
            }
            Err(errs) => finish_with_errors(guard, semconv::ERROR_TYPE_PARSE, errs),
        }
        res
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        let Some(RequestState::Traced(state)) = ctx.state::<RequestState>() else {
            return next.run(ctx);
        };
        let _ = self.operation_name(
            state,
            ctx.document,
            OperationResolution::FromDocument {
                document_arc: ctx.document_arc(),
                requested_name: ctx.operation_name,
            },
        );
        let guard = self.start_detached(state, semconv::SPAN_VALIDATE);
        let res = next.run(ctx);
        finish_with_errors(guard, semconv::ERROR_TYPE_VALIDATE, &res.errors);
        res
    }

    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        const KEY_OP_TYPE: Key = Key::from_static_str(semconv::GRAPHQL_OPERATION_TYPE);
        const KEY_OP_NAME: Key = Key::from_static_str(semconv::GRAPHQL_OPERATION_NAME);
        let state = match ctx.state::<RequestState>() {
            Some(RequestState::Traced(state)) => state,
            Some(RequestState::PassThrough(parent_cx)) => {
                let parent_cx = parent_cx.clone();
                return Box::pin(async move { next.run(ctx).with_context(parent_cx).await });
            }
            None => return next.run(ctx),
        };
        let resolved_name = ctx
            .operation
            .name
            .as_ref()
            .map(ast::Name::as_str)
            .or(ctx.operation_name);
        let operation_name_val = self.operation_name(
            state,
            ctx.document,
            OperationResolution::Resolved {
                operation_type: ctx.operation.operation_type,
                operation_name: resolved_name,
            },
        );
        let attrs = match operation_name_val {
            Some(name_val) => vec![
                KeyValue::new(KEY_OP_TYPE, ctx.operation.operation_type.as_str()),
                KeyValue::new(KEY_OP_NAME, name_val),
            ],
            None => vec![KeyValue::new(
                KEY_OP_TYPE,
                ctx.operation.operation_type.as_str(),
            )],
        };

        let mut builder = self.tracer.span_builder(semconv::SPAN_SUBSCRIBE);
        builder.span_kind = Some(SpanKind::Internal);
        builder.attributes = Some(attrs);
        let span = self.tracer.build_with_context(builder, state.request_cx());
        let sub_cx = state.request_cx().with_span(span);
        let guard = SpanGuard::open(sub_cx.clone());

        Box::pin(async move {
            let res = next.run(ctx).with_context(sub_cx).await;
            match &res {
                Ok(_) => guard.complete(),
                Err(resp) => finish_with_errors(guard, semconv::ERROR_TYPE_SUBSCRIBE, &resp.errors),
            }
            res
        })
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        const KEY_OP_TYPE: Key = Key::from_static_str(semconv::GRAPHQL_OPERATION_TYPE);
        const KEY_OP_NAME: Key = Key::from_static_str(semconv::GRAPHQL_OPERATION_NAME);
        let state = match ctx.state::<RequestState>() {
            Some(RequestState::Traced(state)) => state,
            Some(RequestState::PassThrough(parent_cx)) => {
                let parent_cx = parent_cx.clone();
                return ExecuteAction::future(async move {
                    next.run(ctx).with_context(parent_cx).await
                });
            }
            None => return ExecuteAction::Continue(ctx, next),
        };
        let operation_name_val = self.operation_name(
            state,
            ctx.info.document,
            OperationResolution::Resolved {
                operation_type: ctx.info.operation_type,
                operation_name: ctx.info.resolved_operation_name(),
            },
        );

        let span_name = if ctx.info.operation_type == ast::OperationType::Subscription {
            semconv::SPAN_SUBSCRIPTION_EVENT
        } else {
            semconv::SPAN_EXECUTE
        };

        let attrs = match operation_name_val {
            Some(name_val) => vec![
                KeyValue::new(KEY_OP_TYPE, ctx.info.operation_type.as_str()),
                KeyValue::new(KEY_OP_NAME, name_val),
            ],
            None => vec![KeyValue::new(KEY_OP_TYPE, ctx.info.operation_type.as_str())],
        };

        let mut builder = self.tracer.span_builder(span_name);
        builder.span_kind = Some(SpanKind::Internal);
        builder.attributes = Some(attrs);
        let span = self.tracer.build_with_context(builder, state.request_cx());
        let exec_cx = state.request_cx().with_span(span);
        let guard = SpanGuard::open(exec_cx.clone());

        ExecuteAction::future(async move {
            let resp = next.run(ctx).with_context(exec_cx).await;
            finish_with_errors(guard, semconv::ERROR_TYPE_EXECUTE, &resp.errors);
            resp
        })
    }

    #[inline]
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        self.options.field_spans.is_enabled().then_some(self)
    }

    #[inline]
    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        let Some(RequestState::Traced(state)) = ctx.state::<RequestState>() else {
            return;
        };
        let response_ref = response.as_deref();
        let errors = response_ref.map_or(&[][..], |resp| &resp.errors[..]);
        let response_hook = self.options.response_attributes.as_ref();
        if errors.is_empty() {
            if let Some(hook) = response_hook {
                state.span.complete_with(|slot| {
                    apply_response_attributes(slot, hook, ctx, response_ref);
                });
            } else {
                state.span.complete();
            }
        } else {
            state.span.fail_with(|slot| {
                record_errors(slot, semconv::ERROR_TYPE_REQUEST, errors);
                if let Some(hook) = response_hook {
                    apply_response_attributes(slot, hook, ctx, response_ref);
                }
            });
        }
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        let Some(RequestState::Traced(state)) = ctx.state::<RequestState>() else {
            return;
        };
        state.span.cancel();
    }
}

#[inline]
fn field_depth_of_path(path: &[PathSegment]) -> usize {
    path.iter()
        .filter(|seg| matches!(seg, PathSegment::Field(_)))
        .count()
}

#[inline]
fn apply_response_attributes(
    slot: &mut Context,
    hook: &ResponseAttributesFn,
    ctx: &RequestEndContext<'_>,
    response: Option<&ExecutionResponse>,
) {
    let mut attrs = Vec::new();
    hook(ctx, response, &mut attrs);
    if !attrs.is_empty() {
        slot.span().set_attributes(attrs);
    }
}

fn selected_operation<'a>(
    document: &'a ast::Document,
    requested_name: Option<&str>,
) -> Option<&'a ast::OperationDefinition> {
    if let Some(name) = requested_name {
        document.definitions.iter().find_map(|def| match def {
            ast::Definition::Operation(op)
                if op.name.as_ref().map(ast::Name::as_str) == Some(name) =>
            {
                Some(op)
            }
            _ => None,
        })
    } else {
        let mut ops = document.definitions.iter().filter_map(|def| match def {
            ast::Definition::Operation(op) => Some(op),
            _ => None,
        });
        let first = ops.next()?;
        if ops.next().is_some() {
            None
        } else {
            Some(first)
        }
    }
}

const DIGIT_PAIRS: &str = "00010203040506070809\
    10111213141516171819\
    20212223242526272829\
    30313233343536373839\
    40414243444546474849\
    50515253545556575859\
    60616263646566676869\
    70717273747576777879\
    80818283848586878889\
    90919293949596979899";

#[inline]
const fn usize_decimal_len(n: usize) -> usize {
    if n < 10 {
        1
    } else if n < 100 {
        2
    } else if n < 1_000 {
        3
    } else if n < 10_000 {
        4
    } else {
        let mut len = 4;
        let mut v = n / 10_000;
        while v > 0 {
            len += 1;
            v /= 10;
        }
        len
    }
}

#[cold]
#[allow(clippy::cast_possible_truncation)]
fn push_usize_slow(out: &mut String, mut n: usize) {
    let mut buf = [0u8; 20];
    let mut i = 20;
    while n > 0 {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    for &b in &buf[i..] {
        out.push(b as char);
    }
}

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn push_usize(out: &mut String, n: usize) {
    if n < 10 {
        out.push((b'0' + n as u8) as char);
    } else if n < 100 {
        let i = n * 2;
        out.push_str(&DIGIT_PAIRS[i..i + 2]);
    } else if n < 1_000 {
        out.push((b'0' + (n / 100) as u8) as char);
        let i = (n % 100) * 2;
        out.push_str(&DIGIT_PAIRS[i..i + 2]);
    } else if n < 10_000 {
        let hi = (n / 100) * 2;
        let lo = (n % 100) * 2;
        out.push_str(&DIGIT_PAIRS[hi..hi + 2]);
        out.push_str(&DIGIT_PAIRS[lo..lo + 2]);
    } else {
        push_usize_slow(out, n);
    }
}

#[inline]
fn write_path(out: &mut String, path: &[PathSegment]) {
    for (i, seg) in path.iter().enumerate() {
        if i > 0 {
            out.push('.');
        }
        match seg {
            PathSegment::Field(name) => out.push_str(name),
            PathSegment::Index(idx) => push_usize(out, *idx),
        }
    }
}

fn write_type_ref(out: &mut String, ty: &TypeRef) {
    match ty {
        TypeRef::Named(name) => out.push_str(name),
        TypeRef::List(inner) => {
            out.push('[');
            write_type_ref(out, inner);
            out.push(']');
        }
        TypeRef::NonNull(inner) => {
            write_type_ref(out, inner);
            out.push('!');
        }
    }
}

fn format_type_ref_arc(ty: &TypeRef) -> Arc<str> {
    if let TypeRef::Named(name) = ty {
        return Arc::from(name.as_str());
    }
    let mut out = String::with_capacity(24);
    write_type_ref(&mut out, ty);
    Arc::from(out.as_str())
}

fn format_path(path: &[PathSegment]) -> String {
    if path.is_empty() {
        return String::new();
    }
    let mut cap = path.len() - 1;
    for seg in path {
        cap += match seg {
            PathSegment::Field(name) => name.len(),
            PathSegment::Index(idx) => usize_decimal_len(*idx),
        };
    }
    let mut out = String::with_capacity(cap);
    write_path(&mut out, path);
    out
}

#[cold]
fn error_event_attrs(err: &GraphQLError) -> Vec<KeyValue> {
    let code = err.extensions.get("code").and_then(Value::as_str);
    let cap = 1 + usize::from(!err.path.is_empty()) + usize::from(code.is_some());
    let mut attrs = Vec::with_capacity(cap);
    attrs.push(KeyValue::new(
        semconv::EXCEPTION_MESSAGE,
        err.message.clone(),
    ));
    if !err.path.is_empty() {
        attrs.push(KeyValue::new(
            semconv::GRAPHQL_ERROR_PATH,
            format_path(&err.path),
        ));
    }
    if let Some(code) = code {
        attrs.push(KeyValue::new(semconv::GRAPHQL_ERROR_CODE, code.to_owned()));
    }
    attrs
}

#[cold]
fn record_errors(span: &mut impl SpanSlot, error_type: &'static str, errors: &[GraphQLError]) {
    if errors.is_empty() {
        return;
    }
    span.set_attribute(KeyValue::new(semconv::ERROR_TYPE, error_type));
    span.set_status(Status::error(Cow::Owned(errors[0].message.clone())));
    for err in errors {
        span.add_event(semconv::EVENT_GRAPHQL_ERROR, error_event_attrs(err));
    }
}

#[cold]
fn field_error_event_attrs(err: &FieldError, path: &[PathSegment]) -> Vec<KeyValue> {
    let code = err.extensions.get("code").and_then(Value::as_str);
    let cap = 1 + usize::from(!path.is_empty()) + usize::from(code.is_some());
    let mut attrs = Vec::with_capacity(cap);
    attrs.push(KeyValue::new(
        semconv::EXCEPTION_MESSAGE,
        err.message.clone(),
    ));
    if !path.is_empty() {
        attrs.push(KeyValue::new(
            semconv::GRAPHQL_ERROR_PATH,
            format_path(path),
        ));
    }
    if let Some(code) = code {
        attrs.push(KeyValue::new(semconv::GRAPHQL_ERROR_CODE, code.to_owned()));
    }
    attrs
}

#[cold]
fn record_field_error(span: &mut impl SpanSlot, err: &FieldError, path: &[PathSegment]) {
    span.set_attribute(KeyValue::new(
        semconv::ERROR_TYPE,
        semconv::ERROR_TYPE_FIELD,
    ));
    span.set_status(Status::error(Cow::Owned(err.message.clone())));
    span.add_event(
        semconv::EVENT_GRAPHQL_ERROR,
        field_error_event_attrs(err, path),
    );
}
