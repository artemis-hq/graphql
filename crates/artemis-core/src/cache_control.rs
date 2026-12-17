//! Apollo `@cacheControl` directive support and [`CacheControlInstrumentation`].
//!
//! Implements the [Apollo Cache Control] specification for GraphQL queries:
//!
//! ```graphql
//! enum CacheControlScope {
//!   PUBLIC
//!   PRIVATE
//! }
//!
//! directive @cacheControl(
//!   maxAge: Int
//!   scope: CacheControlScope
//!   inheritMaxAge: Boolean
//! ) on FIELD_DEFINITION | OBJECT | INTERFACE | UNION
//! ```
//!
//! # Calculation rules
//!
//! - **Queries only.** Mutations and subscriptions are ignored and never emit a
//!   cacheable `Cache-Control` header or `extensions.cacheControl`.
//! - **Type hints.** A field returning an `OBJECT`, `INTERFACE`, or `UNION`
//!   (through any list / non-null wrappers) starts from its return type's
//!   `@cacheControl`; scalar and enum types are never consulted.
//! - **Field hints** replace the type's: a field's `maxAge` overrides the
//!   type's `maxAge`, and its `scope` the type's `scope`. A field's
//!   `inheritMaxAge: true` applies only when the type sets no `maxAge` (the
//!   type's `maxAge` wins, as in Apollo Server); `maxAge` is ignored when
//!   given together with `inheritMaxAge: true`. A type's own
//!   `inheritMaxAge: true` makes every field returning it inherit.
//! - **Defaults.** A field still without `maxAge` gets
//!   [`CacheControlOptions::default_max_age`] (`0` unless configured) when it
//!   is a root field, or when it returns a composite type and does not
//!   inherit. Other fields (unannotated non-root scalars and enums, and
//!   inheriting fields) inherit their parent's `maxAge`: they add no
//!   restriction of their own.
//! - **Abstract types & Apollo Federation `_entities`.** For fields returning
//!   an `INTERFACE` or `UNION` (including `Query._entities: [_Entity]!`), the
//!   concrete resolved object type's `@cacheControl` is applied per resolved
//!   item, falling back to the abstract type's (a `null` entity is typed by
//!   its representation's `__typename`). This goes beyond Apollo Server,
//!   which only reads the abstract type's hint (and the subgraph library's
//!   `_entities` resolver, which applies each entity type's hint).
//! - **Aggregation.** Overall `maxAge` is the minimum across all resolved
//!   fields; overall `scope` is [`CacheControlScope::Private`] if any resolved
//!   field or type has `scope: PRIVATE`, otherwise [`CacheControlScope::Public`].
//! - **Emission.** Emits `Cache-Control: max-age=<N>, public|private` via
//!   [`ExecutionResponse::headers`] when [`CacheControlOptions::set_http_header`]
//!   is `true` (omitted on errors, non-queries, streaming/incremental payloads,
//!   or when `maxAge == 0` unless [`CacheControlOptions::allow_zero_max_age`]
//!   is `true`). A `Cache-Control` header already set by a resolver or another
//!   instrumentation is merged when it has this plugin's own
//!   `max-age=<N>, public|private` form (the stricter policy wins) and left
//!   untouched otherwise (for example `no-store`). When
//!   [`CacheControlOptions::include_extension`] is `true`, attaches Apollo v1
//!   hints in `extensions.cacheControl`.
//! - **Unlike Apollo Server 4**, an uncacheable response gets no
//!   `Cache-Control` header rather than `no-store`; set one from
//!   [`Instrumentation::on_execute_end`] or the HTTP layer if needed.
//!
//! # Fast paths
//!
//! - When `CacheControlInstrumentation` is not installed, execution stays on
//!   Artemis's zero-allocation uninstrumented fast path.
//! - When installed, [`Instrumentation::has_field_callbacks`] returns `false`,
//!   [`Instrumentation::validation_cacheability`] returns
//!   [`ValidationCacheability::DocumentOnly`], and [`FieldWrapper::wraps_field`]
//!   skips `__typename` and all unannotated non-root built-in scalar fields so
//!   leaf subtrees stay on the executor's in-place fast path.
//!
//! [Apollo Cache Control]: https://www.apollographql.com/docs/apollo-server/performance/caching/

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use artemis_parser as ast;

use crate::error::PathSegment;
use crate::executor::ExecutionResponse;
use crate::instrumentation::{
    ExecutionInfo, FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases,
    NextField, RequestAction, RequestContext, ValidationCacheability,
};
use crate::map::OrderedMap;
use crate::resolver::{RequestData, ResolveFuture, default_type_resolver};
use crate::types::{AppliedDirective, FieldDef, ObjectType, Schema, TypeDef, is_builtin_scalar};
use crate::value::Value;

/// Schema directive name (`@cacheControl`).
pub const CACHE_CONTROL_DIRECTIVE_NAME: &str = "cacheControl";

/// Response `extensions` key for Apollo Cache Control hints (`extensions.cacheControl`).
pub const CACHE_CONTROL_EXTENSION_KEY: &str = "cacheControl";

/// HTTP response header name (`cache-control`).
pub const CACHE_CONTROL_HEADER_NAME: &str = "cache-control";

/// Standard Apollo `@cacheControl` SDL defining `enum CacheControlScope` and
/// `directive @cacheControl`.
pub const CACHE_CONTROL_DIRECTIVE_SDL: &str = "\
enum CacheControlScope {
  PUBLIC
  PRIVATE
}

directive @cacheControl(
  maxAge: Int
  scope: CacheControlScope
  inheritMaxAge: Boolean
) on FIELD_DEFINITION | OBJECT | INTERFACE | UNION
";

/// Cache visibility scope corresponding to GraphQL `enum CacheControlScope`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum CacheControlScope {
    /// Response may be cached by shared caches (CDNs, proxies, gateways).
    #[default]
    Public,
    /// Response is specific to a single caller and must not be stored in shared
    /// caches.
    Private,
}

impl CacheControlScope {
    /// Lowercase HTTP `Cache-Control` directive token (`"public"` or `"private"`).
    #[inline]
    pub const fn as_http_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
        }
    }

    /// Uppercase GraphQL enum token (`"PUBLIC"` or `"PRIVATE"`).
    #[inline]
    pub const fn as_graphql_str(self) -> &'static str {
        match self {
            Self::Public => "PUBLIC",
            Self::Private => "PRIVATE",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        if s == "PRIVATE" {
            Some(Self::Private)
        } else if s == "PUBLIC" {
            Some(Self::Public)
        } else {
            None
        }
    }
}

/// Overall cache policy computed for a GraphQL query response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CachePolicy {
    /// Effective maximum age in seconds.
    pub max_age: u64,
    /// Effective cache visibility scope.
    pub scope: CacheControlScope,
}

impl CachePolicy {
    /// Format as an HTTP `Cache-Control` header value
    /// (`max-age=<N>, public|private`).
    pub fn to_header_value(self) -> String {
        format!("max-age={}, {}", self.max_age, self.scope.as_http_str())
    }
}

/// Configuration for [`CacheControlInstrumentation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct CacheControlOptions {
    /// Default `maxAge` (in seconds) for root fields, and for fields returning a
    /// composite type that do not inherit, when neither the field nor its
    /// return type sets `maxAge` (default `0`, Apollo's `defaultMaxAge`).
    pub default_max_age: u64,
    /// When `true`, emit `Cache-Control: max-age=0, public|private` even when
    /// the computed overall `maxAge` is `0`. When `false` (default), omit the
    /// HTTP `Cache-Control` header when `maxAge == 0` (Apollo Server 4 sends
    /// `no-store` there instead).
    pub allow_zero_max_age: bool,
    /// When `true` (default), emit the computed `Cache-Control` HTTP response
    /// header onto [`ExecutionResponse::headers`].
    pub set_http_header: bool,
    /// When `true`, include Apollo v1 cache hints in
    /// `extensions.cacheControl` (default `false`).
    pub include_extension: bool,
}

impl Default for CacheControlOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheControlOptions {
    /// Create default options: `default_max_age: 0`, `allow_zero_max_age: false`,
    /// `set_http_header: true`, `include_extension: false`.
    pub const fn new() -> Self {
        Self {
            default_max_age: 0,
            allow_zero_max_age: false,
            set_http_header: true,
            include_extension: false,
        }
    }

    /// Set the default `maxAge` (in seconds); see
    /// [`CacheControlOptions::default_max_age`](field@Self::default_max_age).
    pub const fn default_max_age(mut self, seconds: u64) -> Self {
        self.default_max_age = seconds;
        self
    }

    /// Control whether `Cache-Control: max-age=0, public|private` is emitted
    /// when the computed overall `maxAge` is `0`.
    pub const fn allow_zero_max_age(mut self, allow: bool) -> Self {
        self.allow_zero_max_age = allow;
        self
    }

    /// Control whether the computed `Cache-Control` HTTP header is attached to
    /// [`ExecutionResponse::headers`].
    pub const fn set_http_header(mut self, enabled: bool) -> Self {
        self.set_http_header = enabled;
        self
    }

    /// Control whether Apollo v1 cache hints are attached to
    /// `extensions.cacheControl`.
    pub const fn include_extension(mut self, enabled: bool) -> Self {
        self.include_extension = enabled;
        self
    }
}

/// [`Instrumentation`] computing Apollo `@cacheControl` policies for GraphQL
/// queries and emitting `Cache-Control` response headers and/or
/// `extensions.cacheControl` hints.
#[derive(Debug, Default, Clone, Copy)]
pub struct CacheControlInstrumentation {
    options: CacheControlOptions,
}

impl CacheControlInstrumentation {
    /// Create an instrumentation with default [`CacheControlOptions`].
    pub const fn new() -> Self {
        Self {
            options: CacheControlOptions::new(),
        }
    }

    /// Create an instrumentation with custom [`CacheControlOptions`].
    pub const fn with_options(options: CacheControlOptions) -> Self {
        Self { options }
    }

    /// Active options.
    pub const fn options(&self) -> &CacheControlOptions {
        &self.options
    }
}

/// Parsed `@cacheControl` directive arguments on a single schema definition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct DirectiveHint {
    max_age: Option<u64>,
    scope: Option<CacheControlScope>,
    inherit_max_age: bool,
}

#[inline]
fn has_cache_control_directive(directives: &[AppliedDirective]) -> bool {
    directives
        .iter()
        .any(|d| d.name == CACHE_CONTROL_DIRECTIVE_NAME)
}

fn parse_cache_control(directives: &[AppliedDirective]) -> DirectiveHint {
    let mut hint = DirectiveHint::default();
    for d in directives {
        if d.name != CACHE_CONTROL_DIRECTIVE_NAME {
            continue;
        }
        if let Some(val) = d.arguments.get("maxAge")
            && let Some(n) = val.as_i64()
        {
            hint.max_age = Some(u64::try_from(n).unwrap_or(0));
        }
        if let Some(val) = d.arguments.get("scope") {
            let parsed = match val {
                Value::Enum(s) | Value::String(s) => CacheControlScope::parse(s),
                _ => None,
            };
            if parsed.is_some() {
                hint.scope = parsed;
            }
        }
        if let Some(val) = d.arguments.get("inheritMaxAge")
            && let Some(b) = val.as_bool()
        {
            hint.inherit_max_age = b;
        }
    }
    // As in Apollo Server, `maxAge` is ignored when `inheritMaxAge: true`.
    if hint.inherit_max_age {
        hint.max_age = None;
    }
    hint
}

fn type_cache_control(ty: &TypeDef) -> DirectiveHint {
    let directives = match ty {
        TypeDef::Object(t) => &t.directives,
        TypeDef::Interface(t) => &t.directives,
        TypeDef::Union(t) => &t.directives,
        TypeDef::Scalar(t) => &t.directives,
        TypeDef::Enum(t) => &t.directives,
        TypeDef::InputObject(_) => return DirectiveHint::default(),
    };
    parse_cache_control(directives)
}

fn resolve_concrete_type<'v>(
    schema: &Schema,
    data: &RequestData,
    abstract_type: &str,
    value: &'v Value,
) -> Option<Cow<'v, str>> {
    if let Some(tr) = schema.resolvers().type_resolver(abstract_type)
        && let Some(name) = tr.resolve_type(value, abstract_type, data)
    {
        return Some(Cow::Owned(name));
    }
    default_type_resolver(value).map(Cow::Borrowed)
}

/// The cache policy of one resolved field, before it restricts the overall
/// policy (Apollo's per-field `CachePolicy`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FieldPolicy {
    max_age: Option<u64>,
    scope: Option<CacheControlScope>,
}

/// Compute a field's policy exactly as Apollo Server's `willResolveField`:
///
/// 1. A composite return type's hint is applied first (`type_dir` is `None`
///    for scalar and enum fields, whose types are never consulted).
/// 2. The field's own hint replaces it, except that a field's
///    `inheritMaxAge: true` only takes effect when the type set no `maxAge`
///    (a type `maxAge` wins over a field's `inheritMaxAge`).
/// 3. A field still without `maxAge` that is a root field, or that returns a
///    composite type and does not inherit, gets `default_max_age`.
///
/// An inheriting field keeps `max_age: None`: its parent already restricted
/// the overall policy to the parent's `maxAge`, so it adds no restriction.
fn field_policy(
    field_dir: DirectiveHint,
    type_dir: Option<DirectiveHint>,
    is_root: bool,
    default_max_age: u64,
) -> FieldPolicy {
    let mut policy = FieldPolicy::default();
    let mut inherit = false;
    if let Some(t) = type_dir {
        policy.max_age = t.max_age;
        policy.scope = t.scope;
        inherit = t.inherit_max_age;
    }
    if field_dir.inherit_max_age && policy.max_age.is_none() {
        inherit = true;
    } else if field_dir.max_age.is_some() {
        policy.max_age = field_dir.max_age;
    }
    if field_dir.scope.is_some() {
        policy.scope = field_dir.scope;
    }
    if policy.max_age.is_none() && ((type_dir.is_some() && !inherit) || is_root) {
        policy.max_age = Some(default_max_age);
    }
    policy
}

/// The type hint for one resolved item of an abstract field: the concrete
/// object type's hint where it sets `maxAge` or `inheritMaxAge`, otherwise
/// the abstract type's; the concrete type's `scope` wins over the abstract
/// type's.
fn merge_type_hints(abstract_dir: DirectiveHint, concrete_dir: DirectiveHint) -> DirectiveHint {
    let scope = concrete_dir.scope.or(abstract_dir.scope);
    if concrete_dir.max_age.is_some() || concrete_dir.inherit_max_age {
        DirectiveHint {
            scope,
            ..concrete_dir
        }
    } else {
        DirectiveHint {
            scope,
            ..abstract_dir
        }
    }
}

struct RecordedHint {
    path: Vec<PathSegment>,
    max_age: Option<u64>,
    scope: Option<CacheControlScope>,
}

impl RecordedHint {
    fn into_value(self) -> Value {
        let cap = 1 + usize::from(self.max_age.is_some()) + usize::from(self.scope.is_some());
        let mut obj = OrderedMap::with_capacity(cap);
        let path_vals = self
            .path
            .into_iter()
            .map(|seg| match seg {
                PathSegment::Field(name) => Value::String(name),
                PathSegment::Index(idx) => Value::Int(i64::try_from(idx).unwrap_or(i64::MAX)),
            })
            .collect();
        obj.push_unique("path".to_owned(), Value::List(path_vals));
        if let Some(max_age) = self.max_age {
            obj.push_unique(
                "maxAge".to_owned(),
                Value::Int(i64::try_from(max_age).unwrap_or(i64::MAX)),
            );
        }
        if let Some(scope) = self.scope {
            obj.push_unique(
                "scope".to_owned(),
                Value::String(scope.as_graphql_str().to_owned()),
            );
        }
        Value::Object(obj)
    }
}

#[derive(Default)]
struct CacheControlTracker {
    overall_max_age: Option<u64>,
    overall_scope: CacheControlScope,
    hints: Vec<RecordedHint>,
}

impl CacheControlTracker {
    fn reset(&mut self) {
        self.overall_max_age = None;
        self.overall_scope = CacheControlScope::Public;
        self.hints.clear();
    }

    #[inline]
    fn restrict(&mut self, max_age: Option<u64>, scope: Option<CacheControlScope>) {
        if let Some(ma) = max_age {
            self.overall_max_age = Some(self.overall_max_age.map_or(ma, |cur| cur.min(ma)));
        }
        if scope == Some(CacheControlScope::Private) {
            self.overall_scope = CacheControlScope::Private;
        }
    }

    /// Restrict the overall policy by `policy` and, when hints are collected,
    /// record it at `path` (built only then).
    #[inline]
    fn record(
        &mut self,
        policy: FieldPolicy,
        include_extension: bool,
        path: impl FnOnce() -> Vec<PathSegment>,
    ) {
        self.restrict(policy.max_age, policy.scope);
        if include_extension && (policy.max_age.is_some() || policy.scope.is_some()) {
            self.hints.push(RecordedHint {
                path: path(),
                max_age: policy.max_age,
                scope: policy.scope,
            });
        }
    }
}

struct CacheControlState {
    active: AtomicBool,
    tracker: Mutex<CacheControlTracker>,
}

impl CacheControlState {
    fn new() -> Self {
        Self {
            active: AtomicBool::new(false),
            tracker: Mutex::new(CacheControlTracker::default()),
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    /// Lock the tracker. A panic elsewhere never leaves it half-updated
    /// (every critical section is a handful of field writes), so a poisoned
    /// lock is recovered rather than propagated into the request.
    #[inline]
    fn tracker(&self) -> MutexGuard<'_, CacheControlTracker> {
        self.tracker.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Static inputs for recording an abstract (interface / union) field's
/// resolved value.
struct AbstractField<'s> {
    schema: &'s Schema,
    data: &'s RequestData,
    options: CacheControlOptions,
    is_root: bool,
    abstract_type_name: &'s str,
    field_dir: DirectiveHint,
    abstract_dir: DirectiveHint,
}

impl AbstractField<'_> {
    fn record_item(
        &self,
        tracker: &mut CacheControlTracker,
        concrete_dir: DirectiveHint,
        path: &[PathSegment],
    ) {
        let policy = field_policy(
            self.field_dir,
            Some(merge_type_hints(self.abstract_dir, concrete_dir)),
            self.is_root,
            self.options.default_max_age,
        );
        tracker.record(policy, self.options.include_extension, || path.to_vec());
    }

    /// Record `value` resolved at `path`: every non-list item is checked
    /// against its concrete object type. `representations` are `_entities`'
    /// argument, used to type a `null` entity by its `__typename`.
    fn record_value(
        &self,
        tracker: &mut CacheControlTracker,
        representations: Option<&[Value]>,
        path: &[PathSegment],
        value: &Value,
    ) {
        let Value::List(items) = value else {
            let concrete_dir = self.concrete_hint(value, None);
            self.record_item(tracker, concrete_dir, path);
            return;
        };
        if items.is_empty() {
            self.record_item(tracker, DirectiveHint::default(), path);
            return;
        }
        let mut item_path = Vec::with_capacity(path.len() + 1);
        item_path.extend_from_slice(path);
        item_path.push(PathSegment::Index(0));
        for (idx, item) in items.iter().enumerate() {
            if let Some(PathSegment::Index(last)) = item_path.last_mut() {
                *last = idx;
            }
            if matches!(item, Value::List(_)) {
                self.record_value(tracker, None, &item_path, item);
            } else {
                let rep = representations.and_then(|reps| reps.get(idx));
                let concrete_dir = self.concrete_hint(item, rep);
                self.record_item(tracker, concrete_dir, &item_path);
            }
        }
    }

    fn concrete_hint(&self, item: &Value, representation: Option<&Value>) -> DirectiveHint {
        let schema = self.schema;
        if !matches!(item, Value::Null) {
            if let Some(name) =
                resolve_concrete_type(schema, self.data, self.abstract_type_name, item)
                && let Some(obj) = schema.type_def(&name).and_then(TypeDef::as_object)
            {
                return parse_cache_control(&obj.directives);
            }
            return DirectiveHint::default();
        }
        if let Some(rep) = representation
            && let Some(name) = rep
                .as_object()
                .and_then(|m| m.get("__typename"))
                .and_then(Value::as_str)
            && let Some(obj) = schema.type_def(name).and_then(TypeDef::as_object)
        {
            return parse_cache_control(&obj.directives);
        }
        DirectiveHint::default()
    }
}

/// Parse an existing `Cache-Control` value this plugin could have produced
/// (`max-age=<N>, public|private`), as Apollo Server does.
fn parse_cache_control_header(value: &str) -> Option<CachePolicy> {
    let rest = value.strip_prefix("max-age=")?;
    let (digits, scope) = rest.split_once(", ")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let max_age = digits.parse().ok()?;
    let scope = match scope {
        "public" => CacheControlScope::Public,
        "private" => CacheControlScope::Private,
        _ => return None,
    };
    Some(CachePolicy { max_age, scope })
}

impl FieldWrapper for CacheControlInstrumentation {
    #[inline]
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        depth: usize,
    ) -> bool {
        if field_def.name == "__typename" {
            return false;
        }
        if depth <= 1 {
            return true;
        }
        if has_cache_control_directive(&field_def.directives) {
            return true;
        }
        !is_builtin_scalar(field_def.ty.type_name())
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let Some(state) = ctx.state::<CacheControlState>() else {
            return next.resolve(ctx);
        };
        if !state.is_active() {
            return next.resolve(ctx);
        }

        let schema = ctx.resolve.schema;
        let field_def = ctx.resolve.field_def;
        let path = ctx.resolve.path;
        let is_root = path.len() == 1;
        let field_dir = parse_cache_control(&field_def.directives);
        let return_type_name = field_def.ty.type_name();
        let options = self.options;

        match schema.type_def(return_type_name) {
            // Leaf types (Scalar / Enum): the type is never consulted; a
            // non-root leaf without a hint inherits its parent's `maxAge`.
            Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {
                let policy = field_policy(field_dir, None, is_root, options.default_max_age);
                if policy != FieldPolicy::default() {
                    state
                        .tracker()
                        .record(policy, options.include_extension, || path.to_vec());
                }
                next.resolve(ctx)
            }
            // Concrete object return type: statically known, so no need to
            // wrap the returned future.
            Some(TypeDef::Object(obj)) => {
                let type_dir = parse_cache_control(&obj.directives);
                let policy =
                    field_policy(field_dir, Some(type_dir), is_root, options.default_max_age);
                if policy != FieldPolicy::default() {
                    state
                        .tracker()
                        .record(policy, options.include_extension, || path.to_vec());
                }
                next.resolve(ctx)
            }
            // Abstract return types (`Interface` / `Union`, including Apollo
            // Federation's `_Entity`): inspect concrete resolved object types
            // once the resolver completes, before child fields execute.
            Some(ty @ (TypeDef::Interface(_) | TypeDef::Union(_))) => {
                let field = AbstractField {
                    schema,
                    data: ctx.resolve.data,
                    options,
                    is_root,
                    abstract_type_name: return_type_name,
                    field_dir,
                    abstract_dir: type_cache_control(ty),
                };
                let representations = (is_root && field_def.name == "_entities")
                    .then(|| ctx.resolve.arguments.get("representations"))
                    .flatten()
                    .and_then(Value::as_list);
                next.resolve(ctx).map(move |res| {
                    // A failed field still restricts by its static hints.
                    let (reps, value) = match &res {
                        Ok(resolved) => (representations, &resolved.value),
                        Err(_) => (None, &Value::Null),
                    };
                    field.record_value(&mut state.tracker(), reps, path, value);
                    res
                })
            }
            // Defensive fallback for unknown or input types (unreachable on a
            // valid schema).
            Some(TypeDef::InputObject(_)) | None => next.resolve(ctx),
        }
    }
}

impl Instrumentation for CacheControlInstrumentation {
    #[inline]
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD)
    }

    #[inline]
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    #[inline]
    fn has_field_callbacks(&self) -> bool {
        false
    }

    #[inline]
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        ctx.set_state(CacheControlState::new());
        RequestAction::Continue
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        let Some(state) = info.state::<CacheControlState>() else {
            return;
        };
        if info.operation_type == ast::OperationType::Query {
            state.tracker().reset();
            state.active.store(true, Ordering::Relaxed);
        } else {
            state.active.store(false, Ordering::Relaxed);
        }
    }

    fn on_execute_cancelled(&self, info: &ExecutionInfo<'_>) {
        if let Some(state) = info.state::<CacheControlState>() {
            state.active.store(false, Ordering::Relaxed);
        }
    }

    fn on_execute_end(&self, info: &ExecutionInfo<'_>, response: &mut ExecutionResponse) {
        let Some(state) = info.state::<CacheControlState>() else {
            return;
        };
        if !state.active.swap(false, Ordering::Relaxed) {
            return;
        }
        // Incremental streaming payloads and error-only responses without data
        // are not single cacheable responses.
        if response.incremental.is_some() || response.data.is_none() {
            return;
        }

        let (overall_max_age, overall_scope, hints) = {
            let mut tracker = state.tracker();
            (
                tracker.overall_max_age,
                tracker.overall_scope,
                std::mem::take(&mut tracker.hints),
            )
        };

        if self.options.set_http_header
            && response.errors.is_empty()
            && let Some(mut max_age) = overall_max_age
        {
            // As in Apollo Server: a `Cache-Control` value this plugin could
            // have produced (set by a resolver or another instrumentation)
            // further restricts the computed policy; any other value is left
            // untouched.
            let mut scope = overall_scope;
            let existing = response.headers.get(CACHE_CONTROL_HEADER_NAME);
            let mergeable = match existing {
                None => true,
                Some(value) => match parse_cache_control_header(value) {
                    Some(policy) => {
                        max_age = max_age.min(policy.max_age);
                        if policy.scope == CacheControlScope::Private {
                            scope = CacheControlScope::Private;
                        }
                        true
                    }
                    None => false,
                },
            };
            let has_existing = existing.is_some();
            if mergeable {
                if max_age > 0 || self.options.allow_zero_max_age {
                    let policy = CachePolicy { max_age, scope };
                    response
                        .headers
                        .insert(CACHE_CONTROL_HEADER_NAME, policy.to_header_value());
                } else if has_existing {
                    response.headers.remove(CACHE_CONTROL_HEADER_NAME);
                }
            }
        }

        if self.options.include_extension {
            let mut cc = OrderedMap::with_capacity(2);
            cc.push_unique("version".to_owned(), Value::Int(1));
            cc.push_unique(
                "hints".to_owned(),
                Value::List(hints.into_iter().map(RecordedHint::into_value).collect()),
            );
            response
                .extensions
                .insert(CACHE_CONTROL_EXTENSION_KEY.to_owned(), Value::Object(cc));
        }
    }
}
