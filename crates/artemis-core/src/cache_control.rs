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
//! - **Dynamic per-resolver hints.** Field resolvers can override a field's
//!   static hint (or attach a hint on an unannotated field) via
//!   [`ResolveContext::set_cache_hint`](crate::ResolveContext::set_cache_hint)
//!   (and `Ctx::set_cache_hint`, `EntityContext::set_cache_hint`,
//!   `EntityCtx::set_cache_hint`) using [`CacheHint`]. Matching Apollo Server's
//!   `info.cacheControl.setCacheHint`, each `Some` component (`max_age`,
//!   `scope`) *replaces* that field's static (or default) component while
//!   `None` leaves it intact, so a dynamic hint may raise the field's `maxAge`
//!   or relax its `scope` to `PUBLIC`; the overridden field policy then
//!   restricts the overall policy like any other field, so it can never loosen
//!   the response past another field's hint. Repeated calls on the same field
//!   path are last-write-wins per provided component. Each list item is its
//!   own response path (`["posts", 0, "price"]`); a hint set by the resolver of
//!   an interface / union list field applies to every resolved item. Entity
//!   resolver hints apply to every `_entities` item of the batch's type under
//!   that response key, and repeated calls within one batch combine
//!   conservatively (`min` `maxAge`, `PRIVATE` wins over `PUBLIC`). Dynamic
//!   hints recorded on fields [`FieldWrapper::wraps_field`] skips (unannotated
//!   non-root built-in scalars) are still folded into the final
//!   [`CachePolicy`] and `extensions.cacheControl.hints` in
//!   [`Instrumentation::on_execute_end`]. Hints set during mutations,
//!   subscriptions, or incremental (`@defer` / `@stream`) executions are ignored.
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
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use artemis_parser as ast;

use crate::error::PathSegment;
use crate::executor::ExecutionResponse;
use crate::instrumentation::{
    ExecutionId, ExecutionInfo, FieldWrapContext, FieldWrapper, Instrumentation,
    InstrumentationPhases, NextField, RequestAction, RequestContext, ValidationCacheability,
};
use crate::map::OrderedMap;
use crate::resolver::{RequestData, ResolveFuture, ResolverRegistry};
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

/// Dynamic per-resolver cache control hint passed to
/// [`ResolveContext::set_cache_hint`](crate::ResolveContext::set_cache_hint)
/// (and `Ctx::set_cache_hint`, `EntityContext::set_cache_hint`,
/// `EntityCtx::set_cache_hint`).
///
/// Mirrors Apollo Server's `info.cacheControl.setCacheHint({ maxAge, scope })`.
/// Any `Some` component replaces the field's static `@cacheControl` (or
/// default) component — so it may raise `maxAge` as well as lower it — or sets
/// a hint on an unannotated field, while `None` leaves the corresponding
/// component unchanged. See the [module docs](self) for how overridden field
/// policies aggregate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct CacheHint {
    /// Effective maximum age in seconds (`None` leaves the field's existing
    /// `maxAge` unchanged).
    pub max_age: Option<u64>,
    /// Effective cache visibility scope (`None` leaves the field's existing
    /// `scope` unchanged).
    pub scope: Option<CacheControlScope>,
}

impl CacheHint {
    /// Create an empty hint with neither `max_age` nor `scope` set.
    #[inline]
    pub const fn new() -> Self {
        Self {
            max_age: None,
            scope: None,
        }
    }

    /// Set `max_age` in seconds, returning the updated hint.
    #[inline]
    pub const fn max_age(mut self, max_age: u64) -> Self {
        self.max_age = Some(max_age);
        self
    }

    /// Set `scope`, returning the updated hint.
    #[inline]
    pub const fn scope(mut self, scope: CacheControlScope) -> Self {
        self.scope = Some(scope);
        self
    }

    /// Create a hint marking the field [`CacheControlScope::Private`] without
    /// changing its `max_age`.
    #[inline]
    pub const fn private() -> Self {
        Self {
            max_age: None,
            scope: Some(CacheControlScope::Private),
        }
    }

    /// Create a hint marking the field [`CacheControlScope::Public`] without
    /// changing its `max_age`.
    #[inline]
    pub const fn public() -> Self {
        Self {
            max_age: None,
            scope: Some(CacheControlScope::Public),
        }
    }

    /// Create a hint disabling caching (`max_age: Some(0)`, `scope: None`).
    #[inline]
    pub const fn no_cache() -> Self {
        Self {
            max_age: Some(0),
            scope: None,
        }
    }

    /// Create a hint setting only `max_age` in seconds (`scope: None`).
    #[inline]
    pub const fn max_age_only(max_age: u64) -> Self {
        Self {
            max_age: Some(max_age),
            scope: None,
        }
    }

    /// Return `true` when neither `max_age` nor `scope` is set.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.max_age.is_none() && self.scope.is_none()
    }

    /// Overwrite any component set in `other`, leaving `None` components
    /// unchanged (Apollo Server's per-field `setCacheHint` / `replace` rule).
    #[inline]
    fn replace(&mut self, other: Self) {
        if let Some(ma) = other.max_age {
            self.max_age = Some(ma);
        }
        if let Some(sc) = other.scope {
            self.scope = Some(sc);
        }
    }

    /// Combine two hints conservatively: take the smaller `max_age` and let
    /// [`CacheControlScope::Private`] win over [`CacheControlScope::Public`].
    /// Used when multiple representations in one entity batch share an
    /// `EntityContext`.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn restrict(&mut self, other: Self) {
        if let Some(ma) = other.max_age {
            self.max_age = Some(self.max_age.map_or(ma, |cur| cur.min(ma)));
        }
        if let Some(sc) = other.scope {
            self.scope = Some(match self.scope {
                Some(CacheControlScope::Private) => CacheControlScope::Private,
                Some(CacheControlScope::Public) | None => sc,
            });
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
        if let Some(val) = d.arguments.get_str("maxAge")
            && let Some(n) = val.as_i64()
        {
            hint.max_age = Some(u64::try_from(n).unwrap_or(0));
        }
        if let Some(val) = d.arguments.get_str("scope") {
            let parsed = match val {
                Value::Enum(s) | Value::String(s) => CacheControlScope::parse(s),
                _ => None,
            };
            if parsed.is_some() {
                hint.scope = parsed;
            }
        }
        if let Some(val) = d.arguments.get_str("inheritMaxAge")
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

#[inline]
fn resolve_concrete_type<'v>(
    schema: &Schema,
    request_resolvers: Option<&ResolverRegistry>,
    data: &RequestData,
    abstract_type: &str,
    value: &'v Value,
) -> Option<Cow<'v, str>> {
    schema
        .resolvers()
        .resolve_abstract_type(request_resolvers, abstract_type, value, data)
}

/// The cache policy of one resolved field, before it restricts the overall
/// policy (Apollo's per-field `CachePolicy`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FieldPolicy {
    max_age: Option<u64>,
    scope: Option<CacheControlScope>,
}

impl From<CacheHint> for FieldPolicy {
    #[inline]
    fn from(hint: CacheHint) -> Self {
        Self {
            max_age: hint.max_age,
            scope: hint.scope,
        }
    }
}

impl FieldPolicy {
    /// Replace each component `hint` provides (Apollo's `setCacheHint`).
    #[inline]
    fn apply_override(&mut self, hint: CacheHint) {
        if let Some(ma) = hint.max_age {
            self.max_age = Some(ma);
        }
        if let Some(sc) = hint.scope {
            self.scope = Some(sc);
        }
    }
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

/// Whether a recorded dynamic hint has already been folded into a wrapped
/// field's policy, or must still be folded on its own in
/// [`CacheControlTracker::finish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HintUse {
    /// Not yet applied to any wrapped field's policy.
    Pending,
    /// Applied to a wrapped field's policy (which already restricted the
    /// overall policy and recorded its extension hint).
    Applied,
}

#[derive(Clone, Copy)]
struct DynamicHintEntry {
    hint: CacheHint,
    usage: HintUse,
}

struct EntityHintEntry {
    response_name: String,
    type_name: String,
    hint: CacheHint,
    usage: HintUse,
}

#[derive(Default)]
struct CacheControlTracker {
    overall_max_age: Option<u64>,
    overall_scope: CacheControlScope,
    hints: Vec<RecordedHint>,
    dynamic_hints: OrderedMap<Vec<PathSegment>, DynamicHintEntry>,
    entity_hints: Vec<EntityHintEntry>,
}

impl CacheControlTracker {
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

    /// Record a dynamic hint at `path`: last-write-wins per provided
    /// component, leaving `None` components of an earlier call intact.
    fn record_dynamic_hint(&mut self, path: &[PathSegment], hint: CacheHint) {
        if let Some(entry) = self.dynamic_hints.get_mut(path) {
            entry.hint.replace(hint);
        } else {
            self.dynamic_hints.insert(
                path.to_vec(),
                DynamicHintEntry {
                    hint,
                    usage: HintUse::Pending,
                },
            );
        }
    }

    /// Record a dynamic hint from an Apollo Federation entity resolver for
    /// `(response_name, type_name)`. Multiple calls for the same batch combine
    /// conservatively via [`CacheHint::restrict`].
    fn record_entity_hint(&mut self, response_name: &str, type_name: &str, hint: CacheHint) {
        for entry in &mut self.entity_hints {
            if entry.response_name == response_name && entry.type_name == type_name {
                entry.hint.restrict(hint);
                return;
            }
        }
        self.entity_hints.push(EntityHintEntry {
            response_name: response_name.to_owned(),
            type_name: type_name.to_owned(),
            hint,
            usage: HintUse::Pending,
        });
    }

    /// The entity hint for `(response_name, type_name)`, if any, marked
    /// applied (it stays available for the batch's other items).
    fn entity_hint(&mut self, response_name: &str, type_name: &str) -> Option<CacheHint> {
        if self.entity_hints.is_empty() {
            return None;
        }
        let entry = self
            .entity_hints
            .iter_mut()
            .find(|e| e.response_name == response_name && e.type_name == type_name)?;
        entry.usage = HintUse::Applied;
        Some(entry.hint)
    }

    /// The dynamic hint recorded at `path`, if any, marked applied.
    #[inline]
    fn take_dynamic_hint(&mut self, path: &[PathSegment]) -> Option<CacheHint> {
        if self.dynamic_hints.is_empty() {
            return None;
        }
        let entry = self.dynamic_hints.get_mut(path)?;
        entry.usage = HintUse::Applied;
        Some(entry.hint)
    }

    /// Fold every dynamic and entity hint not applied to a wrapped field
    /// (fields [`FieldWrapper::wraps_field`] skips, wrapped fields with an
    /// empty static policy, or entity batches without a matching resolved
    /// item) into the overall policy, returning the final
    /// `(max_age, scope, extensions hints)`.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn finish(
        mut self,
        include_extension: bool,
    ) -> (Option<u64>, CacheControlScope, Vec<RecordedHint>) {
        let dynamic_hints = std::mem::take(&mut self.dynamic_hints);
        for (path, entry) in dynamic_hints {
            match entry.usage {
                HintUse::Applied => {}
                HintUse::Pending => {
                    let policy = FieldPolicy::from(entry.hint);
                    self.record(policy, include_extension, || path);
                }
            }
        }
        let entity_hints = std::mem::take(&mut self.entity_hints);
        for entry in entity_hints {
            match entry.usage {
                HintUse::Applied => {}
                HintUse::Pending => {
                    let policy = FieldPolicy::from(entry.hint);
                    self.record(policy, include_extension, || {
                        vec![PathSegment::Field(entry.response_name)]
                    });
                }
            }
        }
        (self.overall_max_age, self.overall_scope, self.hints)
    }
}

// ---------------------------------------------------------------------------
// Explicit CacheControl session & Cache-Control header merge state machines
// (model-checked in crates/artemis-core/spec/CacheControl.tla)
// ---------------------------------------------------------------------------

/// Lifecycle phase of one execution's [`CacheControlInstrumentation`] session.
///
/// Model-checked in `spec/CacheControl.tla`; [`cache_control_transition`]
/// decides all 12 `(CacheControlPhase, CacheControlEvent)` pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheControlPhase {
    /// No active recording session exists for this [`ExecutionId`].
    Absent,
    /// Actively recording field cache hints for this [`ExecutionId`].
    Recording,
}

/// Event observed for one [`ExecutionId`] by [`CacheControlInstrumentation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheControlEvent {
    /// `on_execute_start` for a trackable query (not a mutation, subscription,
    /// or follow-up incremental unit).
    ExecuteStartTrackable,
    /// `on_execute_start` for a non-query or follow-up incremental unit.
    ExecuteStartIgnored,
    /// Field resolution (sync/concrete or post-`.await` abstract completion).
    RecordField,
    /// `on_execute_end` with `response.incremental.is_none() && response.data.is_some()`.
    ExecuteEndEligible,
    /// `on_execute_end` with `response.incremental.is_some() || response.data.is_none()`.
    ExecuteEndSuppressed,
    /// `on_execute_cancelled`.
    ExecuteCancelled,
}

/// Side effect to apply on the session after [`cache_control_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheControlAction {
    /// Open (or reset) a fresh session for this [`ExecutionId`].
    Open,
    /// Record field policy/hints into this [`ExecutionId`]'s session.
    Record,
    /// Remove this [`ExecutionId`]'s session and emit headers / extensions.
    Emit,
    /// Remove this [`ExecutionId`]'s session without emitting.
    Discard,
    /// No-op (execution is not being tracked, or already ended/cancelled).
    Ignore,
}

/// Pure 12-row transition table of one execution's cache-control session.
///
/// Matches `SessionTransition(p, ev)` in `spec/CacheControl.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn cache_control_transition(
    phase: CacheControlPhase,
    event: CacheControlEvent,
) -> (CacheControlPhase, CacheControlAction) {
    use CacheControlAction as A;
    use CacheControlEvent as E;
    use CacheControlPhase as P;
    match phase {
        P::Absent => match event {
            E::ExecuteStartTrackable => (P::Recording, A::Open),
            E::ExecuteStartIgnored
            | E::RecordField
            | E::ExecuteEndEligible
            | E::ExecuteEndSuppressed
            | E::ExecuteCancelled => (P::Absent, A::Ignore),
        },
        P::Recording => match event {
            E::ExecuteStartTrackable => (P::Recording, A::Open),
            E::ExecuteStartIgnored | E::ExecuteEndSuppressed | E::ExecuteCancelled => {
                (P::Absent, A::Discard)
            }
            E::RecordField => (P::Recording, A::Record),
            E::ExecuteEndEligible => (P::Absent, A::Emit),
        },
    }
}

/// Accumulation phase while scanning all existing `Cache-Control` response
/// header entries on [`ExecutionResponse::headers`].
///
/// Model-checked in `spec/CacheControl.tla`; [`header_merge_transition`] and
/// [`header_emit_decision`] decide every pair / triple of that spec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderMergePhase {
    /// No existing `Cache-Control` header entry seen yet.
    NoExisting,
    /// One or more existing `Cache-Control` entries seen, all in this plugin's
    /// `max-age=<N>, public|private` form.
    Mergeable,
    /// At least one existing `Cache-Control` entry had a non-plugin form (such
    /// as `no-store`); absorbing state that leaves all existing entries untouched.
    Custom,
}

/// Classification of one existing `Cache-Control` header entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderMergeEvent {
    /// Parsed as `max-age=<N>, public|private`.
    PluginForm,
    /// Any other `Cache-Control` directive/value (e.g. `no-store`).
    NonPluginForm,
}

/// Side effect while folding existing `Cache-Control` entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderMergeAction {
    /// Restrict accumulated `(max_age, scope)` with the parsed plugin-form entry.
    Restrict,
    /// Leave all existing headers untouched.
    Preserve,
}

/// Pure 6-row transition table for folding existing `Cache-Control` header
/// entries. Matches `HeaderMergeTransition(p, ev)` in `spec/CacheControl.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn header_merge_transition(
    phase: HeaderMergePhase,
    event: HeaderMergeEvent,
) -> (HeaderMergePhase, HeaderMergeAction) {
    use HeaderMergeAction as A;
    use HeaderMergeEvent as E;
    use HeaderMergePhase as P;
    match phase {
        P::NoExisting | P::Mergeable => match event {
            E::PluginForm => (P::Mergeable, A::Restrict),
            E::NonPluginForm => (P::Custom, A::Preserve),
        },
        P::Custom => match event {
            E::PluginForm | E::NonPluginForm => (P::Custom, A::Preserve),
        },
    }
}

/// Final header-emission action chosen after folding all existing
/// `Cache-Control` entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderEmitAction {
    /// Replace all existing `Cache-Control` entries (if any) with the merged
    /// `max-age=<N>, public|private` value.
    WriteMerged,
    /// Remove existing plugin-form `Cache-Control` entries because the merged
    /// policy restricted `max_age` to `0` and `allow_zero_max_age` is `false`.
    RemoveExisting,
    /// Leave `response.headers` untouched.
    LeaveUntouched,
}

/// Pure 12-row decision table for emitting or clearing `Cache-Control`.
///
/// Matches `HeaderEmitDecision(phase, isZero, allowZero)` in
/// `spec/CacheControl.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn header_emit_decision(
    phase: HeaderMergePhase,
    max_age_is_zero: bool,
    allow_zero_max_age: bool,
) -> HeaderEmitAction {
    use HeaderEmitAction as A;
    use HeaderMergePhase as P;
    match phase {
        P::Custom => A::LeaveUntouched,
        P::NoExisting => {
            if max_age_is_zero && !allow_zero_max_age {
                A::LeaveUntouched
            } else {
                A::WriteMerged
            }
        }
        P::Mergeable => {
            if max_age_is_zero && !allow_zero_max_age {
                A::RemoveExisting
            } else {
                A::WriteMerged
            }
        }
    }
}

/// Zero-`HashMap` inline storage for the common 0–1 active execution case,
/// promoting to a `HashMap` keyed by [`ExecutionId`] when multiple executions
/// overlap within the same request.
#[derive(Default)]
enum CacheControlSessions {
    #[default]
    Empty,
    One(ExecutionId, CacheControlTracker),
    Many(HashMap<ExecutionId, CacheControlTracker>),
}

impl CacheControlSessions {
    #[inline]
    fn phase(&self, id: ExecutionId) -> CacheControlPhase {
        let present = match self {
            Self::Empty => false,
            Self::One(cur, _) => *cur == id,
            Self::Many(map) => map.contains_key(&id),
        };
        if present {
            CacheControlPhase::Recording
        } else {
            CacheControlPhase::Absent
        }
    }

    #[inline]
    fn open(&mut self, id: ExecutionId) {
        match std::mem::take(self) {
            Self::Empty => {
                *self = Self::One(id, CacheControlTracker::default());
            }
            Self::One(cur, tracker) => {
                if cur == id {
                    *self = Self::One(id, CacheControlTracker::default());
                } else {
                    let mut map = HashMap::with_capacity(4);
                    map.insert(cur, tracker);
                    map.insert(id, CacheControlTracker::default());
                    *self = Self::Many(map);
                }
            }
            Self::Many(mut map) => {
                map.insert(id, CacheControlTracker::default());
                *self = Self::Many(map);
            }
        }
    }

    #[inline]
    fn get_mut(&mut self, id: ExecutionId) -> Option<&mut CacheControlTracker> {
        match self {
            Self::Empty => None,
            Self::One(cur, tracker) => (*cur == id).then_some(tracker),
            Self::Many(map) => map.get_mut(&id),
        }
    }

    #[inline]
    fn remove(&mut self, id: ExecutionId) -> Option<CacheControlTracker> {
        match self {
            Self::Empty => None,
            Self::One(cur, _) => {
                if *cur == id {
                    match std::mem::take(self) {
                        Self::One(_, tracker) => Some(tracker),
                        _ => unreachable!(),
                    }
                } else {
                    None
                }
            }
            Self::Many(map) => map.remove(&id),
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_dynamic_target(&self, exec_id: Option<ExecutionId>) -> Option<ExecutionId> {
        match self {
            Self::Empty => None,
            Self::One(cur, _) => match exec_id {
                None => Some(*cur),
                Some(id) => (*cur == id).then_some(*cur),
            },
            Self::Many(map) => match exec_id {
                Some(id) => map.contains_key(&id).then_some(id),
                None => {
                    if map.len() == 1 {
                        map.keys().next().copied()
                    } else {
                        None
                    }
                }
            },
        }
    }
}

pub(crate) struct CacheControlState {
    sessions: Mutex<CacheControlSessions>,
}

impl CacheControlState {
    fn new() -> Self {
        Self {
            sessions: Mutex::new(CacheControlSessions::Empty),
        }
    }

    /// Lock session storage. Every critical section is a handful of field or
    /// map writes, so a lock poisoned by an unrelated panic is recovered rather
    /// than propagated into the request.
    #[inline]
    fn lock(&self) -> MutexGuard<'_, CacheControlSessions> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[inline]
    fn is_recording(&self, id: ExecutionId) -> bool {
        self.lock().phase(id) == CacheControlPhase::Recording
    }

    #[inline]
    fn apply_lifecycle(
        &self,
        id: ExecutionId,
        event: CacheControlEvent,
    ) -> Option<CacheControlTracker> {
        let mut sessions = self.lock();
        let (_, action) = cache_control_transition(sessions.phase(id), event);
        match action {
            CacheControlAction::Open => {
                sessions.open(id);
                None
            }
            CacheControlAction::Emit => sessions.remove(id),
            CacheControlAction::Discard => {
                sessions.remove(id);
                None
            }
            CacheControlAction::Ignore => None,
            CacheControlAction::Record => {
                unreachable!("apply_lifecycle does not accept RecordField")
            }
        }
    }

    #[inline]
    fn record_with(&self, id: ExecutionId, f: impl FnOnce(&mut CacheControlTracker)) {
        Self::record_locked(&mut self.lock(), id, f);
    }

    /// Record into the session of `exec_id`, or (for `None`, from contexts
    /// that do not carry an [`ExecutionId`]) of the request's only active
    /// session. An ambiguous `None` while several executions overlap is
    /// dropped rather than attributed to the wrong execution.
    #[inline]
    fn record_dynamic_with(
        &self,
        exec_id: Option<ExecutionId>,
        f: impl FnOnce(&mut CacheControlTracker),
    ) {
        let mut sessions = self.lock();
        if let Some(id) = sessions.resolve_dynamic_target(exec_id) {
            Self::record_locked(&mut sessions, id, f);
        }
    }

    #[inline]
    fn record_locked(
        sessions: &mut CacheControlSessions,
        id: ExecutionId,
        f: impl FnOnce(&mut CacheControlTracker),
    ) {
        let (_, action) =
            cache_control_transition(sessions.phase(id), CacheControlEvent::RecordField);
        if action == CacheControlAction::Record
            && let Some(tracker) = sessions.get_mut(id)
        {
            f(tracker);
        }
    }
}

/// Record a dynamic cache hint for the field at `path` into the active
/// [`CacheControlInstrumentation`] session stored in `data`, if any.
#[cfg(test)]
#[inline]
fn record_dynamic_cache_hint_at(
    data: &RequestData,
    exec_id: Option<ExecutionId>,
    path: &[PathSegment],
    hint: CacheHint,
) {
    record_dynamic_cache_hint(data, exec_id, || path, hint);
}

/// Record a dynamic cache hint into the active [`CacheControlInstrumentation`]
/// session stored in `data`, if any, materializing `path` only then.
#[inline]
pub(crate) fn record_dynamic_cache_hint<'a>(
    data: &RequestData,
    exec_id: Option<ExecutionId>,
    path: impl FnOnce() -> &'a [PathSegment],
    hint: CacheHint,
) {
    if hint.is_empty() {
        return;
    }
    let Some(state) = data.get::<CacheControlState>() else {
        return;
    };
    state.record_dynamic_with(exec_id, |tracker| {
        tracker.record_dynamic_hint(path(), hint);
    });
}

/// Record a dynamic cache hint from an Apollo Federation entity resolver
/// (`EntityContext::set_cache_hint`).
///
/// Safe no-op when [`CacheControlInstrumentation`] is not installed or when
/// no trackable query execution is active.
#[doc(hidden)]
#[inline]
pub fn record_entity_cache_hint(
    data: &RequestData,
    response_name: &str,
    type_name: &str,
    hint: CacheHint,
) {
    if hint.is_empty() {
        return;
    }
    let Some(state) = data.get::<CacheControlState>() else {
        return;
    };
    state.record_dynamic_with(None, |tracker| {
        tracker.record_entity_hint(response_name, type_name, hint);
    });
}

/// Static inputs for recording an abstract (interface / union) field's
/// resolved value.
struct AbstractField<'s> {
    schema: &'s Schema,
    request_resolvers: Option<&'s ResolverRegistry>,
    data: &'s RequestData,
    options: CacheControlOptions,
    is_root: bool,
    response_name: &'s str,
    abstract_type_name: &'s str,
    field_dir: DirectiveHint,
    abstract_dir: DirectiveHint,
}

impl AbstractField<'_> {
    /// Record one resolved item's policy at `path`. An entity resolver's
    /// hint for the item's representation type, then the field resolver's own
    /// `field_hint`, override the item's static policy.
    fn record_item(
        &self,
        tracker: &mut CacheControlTracker,
        concrete_dir: DirectiveHint,
        entity_type_name: Option<&str>,
        field_hint: Option<CacheHint>,
        path: &[PathSegment],
    ) {
        let mut policy = field_policy(
            self.field_dir,
            Some(merge_type_hints(self.abstract_dir, concrete_dir)),
            self.is_root,
            self.options.default_max_age,
        );
        if let Some(tn) = entity_type_name
            && let Some(hint) = tracker.entity_hint(self.response_name, tn)
        {
            policy.apply_override(hint);
        }
        if let Some(hint) = field_hint {
            policy.apply_override(hint);
        }
        tracker.record(policy, self.options.include_extension, || path.to_vec());
    }

    /// Record `value` resolved at `path`: every non-list item is checked
    /// against its concrete object type. `representations` are `_entities`'
    /// argument, used to type a `null` entity by its `__typename`.
    /// `field_hint` is the dynamic hint the field's resolver set at the
    /// field's own path, applied to every item.
    fn record_value(
        &self,
        tracker: &mut CacheControlTracker,
        representations: Option<&[Value]>,
        field_hint: Option<CacheHint>,
        path: &[PathSegment],
        value: &Value,
    ) {
        let Value::List(items) = value else {
            let concrete_dir = self.concrete_hint(value, None);
            self.record_item(tracker, concrete_dir, None, field_hint, path);
            return;
        };
        if items.is_empty() {
            self.record_item(tracker, DirectiveHint::default(), None, field_hint, path);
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
                self.record_value(tracker, None, field_hint, &item_path, item);
            } else {
                let rep = representations.and_then(|reps| reps.get(idx));
                let rep_typename = rep
                    .and_then(Value::as_object)
                    .and_then(|m| m.get("__typename"))
                    .and_then(Value::as_str);
                let concrete_dir = self.concrete_hint(item, rep);
                self.record_item(tracker, concrete_dir, rep_typename, field_hint, &item_path);
            }
        }
    }

    fn concrete_hint(&self, item: &Value, representation: Option<&Value>) -> DirectiveHint {
        let schema = self.schema;
        if !matches!(item, Value::Null) {
            if let Some(name) = resolve_concrete_type(
                schema,
                self.request_resolvers,
                self.data,
                self.abstract_type_name,
                item,
            ) && let Some(obj) = schema.type_def(&name).and_then(TypeDef::as_object)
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

/// Record a concrete (scalar, enum, or object) field's static `policy` and
/// resolve it.
///
/// A custom resolver may override that policy with
/// [`ResolveContext::set_cache_hint`](crate::ResolveContext::set_cache_hint)
/// while it runs, so its policy is recorded once it completes (synchronously,
/// without allocating, for a ready result). Fields without a custom resolver,
/// and wrapped fields with an empty static policy (whose dynamic hint, if
/// any, is folded in [`CacheControlTracker::finish`]), are recorded before
/// resolving.
#[inline]
fn record_concrete<'a>(
    state: &'a CacheControlState,
    policy: FieldPolicy,
    options: CacheControlOptions,
    ctx: FieldWrapContext<'a>,
    next: NextField<'a>,
) -> ResolveFuture<'a> {
    if policy == FieldPolicy::default() {
        return next.resolve(ctx);
    }
    let execution_id = ctx.execution_id;
    let path = ctx.resolve.path;
    if !ctx.has_custom_resolver {
        state.record_with(execution_id, |tracker| {
            tracker.record(policy, options.include_extension, || path.to_vec());
        });
        return next.resolve(ctx);
    }
    next.resolve(ctx).map(move |res| {
        // Re-check the session under the lock so a completion after
        // end/cancellation is ignored. A failed field still restricts by its
        // (possibly overridden) policy.
        state.record_with(execution_id, |tracker| {
            let mut policy = policy;
            if let Some(hint) = tracker.take_dynamic_hint(path) {
                policy.apply_override(hint);
            }
            tracker.record(policy, options.include_extension, || path.to_vec());
        });
        res
    })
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
        let Some(state) = ctx.state::<Arc<CacheControlState>>() else {
            return next.resolve(ctx);
        };
        let execution_id = ctx.execution_id;

        let schema = ctx.resolve.schema;
        let field_def = ctx.resolve.field_def;
        let path = ctx.resolve.path;
        let is_root = path.len() == 1;
        let has_custom_resolver = ctx.has_custom_resolver;
        let field_dir = parse_cache_control(&field_def.directives);
        let return_type_name = field_def.ty.type_name();
        let options = self.options;

        match schema.type_def(return_type_name) {
            // Leaf types (Scalar / Enum): the type is never consulted; a
            // non-root leaf without a hint inherits its parent's `maxAge`.
            // `record_concrete` skips locking when `policy` is empty and
            // verifies the session phase under the same single lock when
            // recording.
            Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {
                let policy = field_policy(field_dir, None, is_root, options.default_max_age);
                record_concrete(state, policy, options, ctx, next)
            }
            // Concrete object return type: statically known, so the returned
            // future is wrapped only for a custom resolver (which may set a
            // dynamic hint).
            Some(TypeDef::Object(obj)) => {
                let type_dir = parse_cache_control(&obj.directives);
                let policy =
                    field_policy(field_dir, Some(type_dir), is_root, options.default_max_age);
                record_concrete(state, policy, options, ctx, next)
            }
            // Abstract return types (`Interface` / `Union`, including Apollo
            // Federation's `_Entity`): inspect concrete resolved object types
            // once the resolver completes, before child fields execute.
            Some(ty @ (TypeDef::Interface(_) | TypeDef::Union(_))) => {
                if !state.is_recording(execution_id) {
                    return next.resolve(ctx);
                }
                let field = AbstractField {
                    schema,
                    request_resolvers: ctx.request_resolvers,
                    data: ctx.resolve.data,
                    options,
                    is_root,
                    response_name: ctx.response_name,
                    abstract_type_name: return_type_name,
                    field_dir,
                    abstract_dir: type_cache_control(ty),
                };
                let representations = (is_root && field_def.name == "_entities")
                    .then(|| ctx.resolve.arguments.get_str("representations"))
                    .flatten()
                    .and_then(Value::as_list);
                next.resolve(ctx).map(move |res| {
                    // A failed field still restricts by its static hints.
                    // Re-check session phase for `execution_id` under the lock so
                    // late completions after end/cancellation are ignored.
                    let (reps, value) = match &res {
                        Ok(resolved) => (representations, &resolved.value),
                        Err(_) => (None, &Value::Null),
                    };
                    state.record_with(execution_id, |tracker| {
                        // Only a custom resolver can have set a hint at this path.
                        let field_hint = if has_custom_resolver {
                            tracker.take_dynamic_hint(path)
                        } else {
                            None
                        };
                        field.record_value(tracker, reps, field_hint, path, value);
                    });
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
        let state = Arc::new(CacheControlState::new());
        ctx.set_state(Arc::clone(&state));
        ctx.data_mut().insert_arc(state);
        RequestAction::Continue
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        let Some(state) = info.state::<Arc<CacheControlState>>() else {
            return;
        };
        let event = if info.operation_type == ast::OperationType::Query
            && !info.is_incremental_followup()
        {
            CacheControlEvent::ExecuteStartTrackable
        } else {
            CacheControlEvent::ExecuteStartIgnored
        };
        let _ = state.apply_lifecycle(info.execution_id, event);
    }

    fn on_execute_cancelled(&self, info: &ExecutionInfo<'_>) {
        if let Some(state) = info.state::<Arc<CacheControlState>>() {
            let _ = state.apply_lifecycle(info.execution_id, CacheControlEvent::ExecuteCancelled);
        }
    }

    fn on_execute_end(&self, info: &ExecutionInfo<'_>, response: &mut ExecutionResponse) {
        let Some(state) = info.state::<Arc<CacheControlState>>() else {
            return;
        };
        // Incremental streaming payloads and error-only responses without data
        // are not single cacheable responses.
        let event = if response.incremental.is_some() || response.data.is_none() {
            CacheControlEvent::ExecuteEndSuppressed
        } else {
            CacheControlEvent::ExecuteEndEligible
        };
        let Some(tracker) = state.apply_lifecycle(info.execution_id, event) else {
            return;
        };

        let (overall_max_age, overall_scope, hints) =
            tracker.finish(self.options.include_extension);

        if self.options.set_http_header
            && response.errors.is_empty()
            && let Some(mut max_age) = overall_max_age
        {
            // As in Apollo Server: fold EVERY existing `Cache-Control` entry.
            // If all existing entries have this plugin's `max-age=<N>, public|private`
            // form, the strictest policy wins; if any entry has another form
            // (for example `no-store`), all existing entries are left untouched.
            let mut scope = overall_scope;
            let mut merge_phase = HeaderMergePhase::NoExisting;
            for value in response.headers.get_all(CACHE_CONTROL_HEADER_NAME) {
                let parsed = parse_cache_control_header(value);
                let merge_event = if parsed.is_some() {
                    HeaderMergeEvent::PluginForm
                } else {
                    HeaderMergeEvent::NonPluginForm
                };
                let (next_phase, action) = header_merge_transition(merge_phase, merge_event);
                merge_phase = next_phase;
                if action == HeaderMergeAction::Restrict
                    && let Some(policy) = parsed
                {
                    max_age = max_age.min(policy.max_age);
                    if policy.scope == CacheControlScope::Private {
                        scope = CacheControlScope::Private;
                    }
                }
            }
            match header_emit_decision(merge_phase, max_age == 0, self.options.allow_zero_max_age) {
                HeaderEmitAction::WriteMerged => {
                    let policy = CachePolicy { max_age, scope };
                    response
                        .headers
                        .insert(CACHE_CONTROL_HEADER_NAME, policy.to_header_value());
                }
                HeaderEmitAction::RemoveExisting => {
                    response.headers.remove(CACHE_CONTROL_HEADER_NAME);
                }
                HeaderEmitAction::LeaveUntouched => {}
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::error::{ErrorSink, FieldError};
    use crate::executor::ExecutionRequest;
    use crate::headers::ResponseHeaderSink;
    use crate::instrumentation::{
        DynFieldBase, ExecutionId, ExecutionInfo, FieldLayerStep, FieldWrapContext, PhaseMasks,
        run_field_layer_root, start_request_ref,
    };
    use crate::local_context::{LocalContext, ResolvedValue};
    use crate::resolver::ResolveContext;
    use crate::schema_builder::SchemaBuilder;
    use artemis_parser::parse;

    struct PendingOnceBase(Option<Result<ResolvedValue, FieldError>>);

    impl DynFieldBase for PendingOnceBase {
        fn resolve<'b>(&'b mut self, _ctx: FieldWrapContext<'b>) -> ResolveFuture<'b> {
            let val = self.0.take().expect("resolved once");
            ResolveFuture::Pending(Box::pin(async move {
                tokio::task::yield_now().await;
                val
            }))
        }

        fn resolve_with_parent<'b>(
            &'b mut self,
            ctx: FieldWrapContext<'b>,
            _parent: Value,
        ) -> ResolveFuture<'b> {
            self.resolve(ctx)
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn concurrent_executions_and_late_abstract_wrap_field_are_isolated() {
        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                interface Node { id: ID! }
                type SecretNode implements Node @cacheControl(maxAge: 10, scope: PRIVATE) {
                    id: ID!
                }
                type Query {
                    pubField: String! @cacheControl(maxAge: 60)
                    node: Node
                }
                ",
            )
            .build()
            .expect("valid schema");

        let doc = parse("{ pubField node { id } }").document;
        let ast::Definition::Operation(ref op) = doc.definitions[0] else {
            panic!("expected operation");
        };
        let query_type = schema.query_type();
        let pub_field_def = schema
            .get_object_field_def(query_type, "pubField")
            .expect("pubField");
        let node_field_def = schema
            .get_object_field_def(query_type, "node")
            .expect("node");
        let ast::Selection::Field(pub_node) = &op.selection_set.selections[0] else {
            panic!("expected field");
        };
        let ast::Selection::Field(node_node) = &op.selection_set.selections[1] else {
            panic!("expected field");
        };

        let cc = Arc::new(CacheControlInstrumentation::with_options(
            CacheControlOptions::new().include_extension(true),
        ));
        let insts: [Arc<dyn Instrumentation>; 1] = [Arc::clone(&cc) as Arc<dyn Instrumentation>];
        let req = ExecutionRequest::new("{ pubField node { id } }");
        let masks = PhaseMasks::from_slice(&insts);
        let Ok((_, states, _)) = start_request_ref(&schema, &req, &insts, masks.request) else {
            panic!("unexpected short-circuit");
        };
        let req_state = states.get(0);

        let data = RequestData::new();
        let exts = OrderedMap::new();
        let vars = OrderedMap::new();
        let args = OrderedMap::new();
        let frags = std::collections::HashMap::new();
        let local = LocalContext::default();
        let errors = ErrorSink::new(None);
        let headers = ResponseHeaderSink::new();
        let parent = Value::Null;

        let exec1 = ExecutionId::next();
        let exec2 = ExecutionId::next();

        let make_info = |id: ExecutionId| ExecutionInfo {
            execution_id: id,
            schema: &schema,
            document: &doc,
            operation_name: None,
            operation_type: ast::OperationType::Query,
            operation: op,
            data: &data,
            extensions: &exts,
            request_state: req_state,
            is_incremental_followup: false,
        };

        // Start exec1 and launch an abstract field future (`node`) that has not resolved yet.
        let info1 = make_info(exec1);
        cc.on_execute_start(&info1);

        let node_path = vec![PathSegment::Field("node".to_owned())];
        let node_nodes = [node_node];
        let mut node_base = PendingOnceBase(Some(Ok(ResolvedValue::new(Value::object([
            ("__typename", Value::from("SecretNode")),
            ("id", Value::from("1")),
        ])))));
        let wrap_ctx1 = FieldWrapContext {
            execution_id: exec1,
            response_name: "node",
            has_custom_resolver: false,
            resolve: ResolveContext {
                schema: &schema,
                parent: &parent,
                parent_type: query_type,
                field_def: node_field_def,
                field_node: node_node,
                field_nodes: &node_nodes,
                arguments: &args,
                variables: &vars,
                extensions: &exts,
                path: &node_path,
                data: &data,
                local_context: &local,
                operation: op,
                fragments: &frags,
                errors: &errors,
                response_headers: &headers,
            },
            extensions: &exts,
            request_resolvers: None,
            request_state: req_state,
        };
        let FieldLayerStep::Pending { fut: late_fut, .. } =
            run_field_layer_root(&insts, &states, 1, 0, None, wrap_ctx1, &mut node_base)
        else {
            panic!("expected pending future for PendingOnceBase");
        };

        // Cancel exec1 BEFORE the abstract future resolves, then start exec2!
        cc.on_execute_cancelled(&info1);

        let info2 = make_info(exec2);
        cc.on_execute_start(&info2);

        // Now resolve exec1's late abstract future (SecretNode: maxAge 10, PRIVATE).
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let _ = rt.block_on(late_fut);

        // Resolve exec2's own field (`pubField`: maxAge 60, PUBLIC).
        let pub_path = vec![PathSegment::Field("pubField".to_owned())];
        let pub_nodes = [pub_node];
        let mut pub_base = PendingOnceBase(Some(Ok(ResolvedValue::new(Value::from("ok")))));
        let wrap_ctx2 = FieldWrapContext {
            execution_id: exec2,
            response_name: "pubField",
            has_custom_resolver: false,
            resolve: ResolveContext {
                schema: &schema,
                parent: &parent,
                parent_type: query_type,
                field_def: pub_field_def,
                field_node: pub_node,
                field_nodes: &pub_nodes,
                arguments: &args,
                variables: &vars,
                extensions: &exts,
                path: &pub_path,
                data: &data,
                local_context: &local,
                operation: op,
                fragments: &frags,
                errors: &errors,
                response_headers: &headers,
            },
            extensions: &exts,
            request_resolvers: None,
            request_state: req_state,
        };
        let FieldLayerStep::Pending { fut: fut2, .. } =
            run_field_layer_root(&insts, &states, 1, 0, None, wrap_ctx2, &mut pub_base)
        else {
            panic!("expected pending future for PendingOnceBase");
        };
        let _ = rt.block_on(fut2);

        let mut resp2 = ExecutionResponse::new(Some(Value::Object(OrderedMap::new())), Vec::new());
        cc.on_execute_end(&info2, &mut resp2);

        // exec2 must get ONLY its own policy (`max-age=60, public`), NOT exec1's stale `max-age=10, private`!
        assert_eq!(
            resp2.headers.get(CACHE_CONTROL_HEADER_NAME),
            Some("max-age=60, public"),
            "cancelled exec1's late abstract wrap_field must not contaminate exec2"
        );
    }

    #[test]
    fn cache_hint_builders_and_combinators() {
        let empty = CacheHint::new();
        assert!(empty.is_empty());
        assert_eq!(empty, CacheHint::default());
        assert_eq!(empty.max_age, None);
        assert_eq!(empty.scope, None);

        let h = CacheHint::new()
            .max_age(30)
            .scope(CacheControlScope::Private);
        assert!(!h.is_empty());
        assert_eq!(h.max_age, Some(30));
        assert_eq!(h.scope, Some(CacheControlScope::Private));

        assert_eq!(
            CacheHint::private(),
            CacheHint {
                max_age: None,
                scope: Some(CacheControlScope::Private),
            }
        );
        assert_eq!(
            CacheHint::public(),
            CacheHint {
                max_age: None,
                scope: Some(CacheControlScope::Public),
            }
        );
        assert_eq!(
            CacheHint::no_cache(),
            CacheHint {
                max_age: Some(0),
                scope: None,
            }
        );
        assert_eq!(
            CacheHint::max_age_only(15),
            CacheHint {
                max_age: Some(15),
                scope: None,
            }
        );

        // `replace` overwrites provided components and preserves None components.
        let mut rep = CacheHint::new().max_age(60);
        rep.replace(CacheHint::private());
        assert_eq!(
            rep,
            CacheHint {
                max_age: Some(60),
                scope: Some(CacheControlScope::Private),
            }
        );
        rep.replace(CacheHint::max_age_only(10));
        assert_eq!(
            rep,
            CacheHint {
                max_age: Some(10),
                scope: Some(CacheControlScope::Private),
            }
        );
        rep.replace(CacheHint::public());
        assert_eq!(
            rep,
            CacheHint {
                max_age: Some(10),
                scope: Some(CacheControlScope::Public),
            }
        );

        // `restrict` always takes the stricter max_age and lets Private win.
        let mut res = CacheHint::new()
            .max_age(10)
            .scope(CacheControlScope::Private);
        res.restrict(
            CacheHint::new()
                .max_age(60)
                .scope(CacheControlScope::Public),
        );
        assert_eq!(
            res,
            CacheHint {
                max_age: Some(10),
                scope: Some(CacheControlScope::Private),
            }
        );
        res.restrict(CacheHint::max_age_only(5));
        assert_eq!(res.max_age, Some(5));
        assert_eq!(res.scope, Some(CacheControlScope::Private));
    }

    #[test]
    fn dynamic_hint_post_cancel_and_concurrent_overlap_never_contaminate() {
        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl("type Query { pubField: String! @cacheControl(maxAge: 60) }")
            .build()
            .expect("valid schema");

        let doc = parse("{ pubField }").document;
        let ast::Definition::Operation(ref op) = doc.definitions[0] else {
            panic!("expected operation");
        };

        let cc = Arc::new(CacheControlInstrumentation::with_options(
            CacheControlOptions::new().include_extension(true),
        ));
        let insts: [Arc<dyn Instrumentation>; 1] = [Arc::clone(&cc) as Arc<dyn Instrumentation>];
        let req = ExecutionRequest::new("{ pubField }");
        let masks = PhaseMasks::from_slice(&insts);
        let Ok((_, states, overrides)) = start_request_ref(&schema, &req, &insts, masks.request)
        else {
            panic!("unexpected short-circuit");
        };
        let req_state = states.get(0);
        let data = overrides.data(&req);
        let exts = OrderedMap::new();

        let exec1 = ExecutionId::next();
        let exec2 = ExecutionId::next();
        let make_info = |id: ExecutionId| ExecutionInfo {
            execution_id: id,
            schema: &schema,
            document: &doc,
            operation_name: None,
            operation_type: ast::OperationType::Query,
            operation: op,
            data,
            extensions: &exts,
            request_state: req_state,
            is_incremental_followup: false,
        };

        let info1 = make_info(exec1);
        let info2 = make_info(exec2);

        // 1. Cancelled execution ignores late dynamic hints (explicit exec_id).
        cc.on_execute_start(&info1);
        cc.on_execute_cancelled(&info1);
        record_dynamic_cache_hint_at(
            data,
            Some(exec1),
            &[PathSegment::Field("pubField".to_owned())],
            CacheHint::no_cache().scope(CacheControlScope::Private),
        );

        // 2. Overlapping executions isolate targeted dynamic hints and ignore ambiguous None target.
        cc.on_execute_start(&info1);
        cc.on_execute_start(&info2);
        record_dynamic_cache_hint_at(
            data,
            Some(exec1),
            &[PathSegment::Field("pubField".to_owned())],
            CacheHint::new()
                .max_age(10)
                .scope(CacheControlScope::Private),
        );
        // Ambiguous None while two sessions are active must not leak across executions.
        record_dynamic_cache_hint_at(
            data,
            None,
            &[PathSegment::Field("pubField".to_owned())],
            CacheHint::no_cache(),
        );
        record_dynamic_cache_hint_at(
            data,
            Some(exec2),
            &[PathSegment::Field("pubField".to_owned())],
            CacheHint::new().max_age(45),
        );

        let mut resp1 = ExecutionResponse::new(Some(Value::Object(OrderedMap::new())), Vec::new());
        cc.on_execute_end(&info1, &mut resp1);
        assert_eq!(
            resp1.headers.get(CACHE_CONTROL_HEADER_NAME),
            Some("max-age=10, private")
        );

        let mut resp2 = ExecutionResponse::new(Some(Value::Object(OrderedMap::new())), Vec::new());
        cc.on_execute_end(&info2, &mut resp2);
        assert_eq!(
            resp2.headers.get(CACHE_CONTROL_HEADER_NAME),
            Some("max-age=45, public")
        );
    }

    #[tokio::test]
    async fn cache_control_respects_default_type_resolver_and_resolve_type_cow() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::resolver::TypeResolver;
        use crate::{ExecutionRequest, SchemaBuilder, execute};

        struct KindCowResolver {
            field: &'static str,
            cow_calls: AtomicUsize,
        }

        impl TypeResolver for KindCowResolver {
            fn resolve_type(
                &self,
                _value: &Value,
                _abstract_type: &str,
                _data: &RequestData,
            ) -> Option<String> {
                panic!("cache_control must call resolve_type_cow, not resolve_type");
            }

            fn resolve_type_cow<'v>(
                &self,
                value: &'v Value,
                _abstract_type: &str,
                _data: &RequestData,
            ) -> Option<Cow<'v, str>> {
                self.cow_calls.fetch_add(1, Ordering::SeqCst);
                value
                    .as_object()
                    .and_then(|o| o.get(self.field))
                    .and_then(Value::as_str)
                    .map(Cow::Borrowed)
            }
        }

        let schema_tr = Arc::new(KindCowResolver {
            field: "kind",
            cow_calls: AtomicUsize::new(0),
        });
        let sdl = format!(
            r"
            {CACHE_CONTROL_DIRECTIVE_SDL}
            type Query {{
                item: Item
            }}
            interface Item {{ id: ID! }}
            type PublicItem implements Item @cacheControl(maxAge: 60, scope: PUBLIC) {{ id: ID! }}
            type SecretItem implements Item @cacheControl(maxAge: 15, scope: PRIVATE) {{ id: ID! }}
            "
        );
        let schema = SchemaBuilder::new()
            .add_sdl(&sdl)
            .sync_resolver("Query", "item", |_| {
                Ok(Value::object([
                    ("kind", Value::from("SecretItem")),
                    ("req_kind", Value::from("PublicItem")),
                    ("id", Value::from("1")),
                ]))
            })
            .default_type_resolver_impl(Arc::clone(&schema_tr))
            .build()
            .unwrap();

        let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::new());

        // 1. Schema-level default_type_resolver identifies SecretItem -> max-age=15, private.
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ item { __typename id } }").instrumentation(Arc::clone(&cc)),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.headers.get(CACHE_CONTROL_HEADER_NAME),
            Some("max-age=15, private")
        );
        assert!(schema_tr.cow_calls.load(Ordering::SeqCst) >= 2);

        // 2. Request-level default_type_resolver overrides schema default -> PublicItem (max-age=60, public).
        let req_tr = Arc::new(KindCowResolver {
            field: "req_kind",
            cow_calls: AtomicUsize::new(0),
        });
        let mut req_resolvers = ResolverRegistry::new();
        req_resolvers.register_default_type_resolver_impl(Arc::clone(&req_tr));
        let resp2 = execute(
            &schema,
            ExecutionRequest::new("{ item { __typename id } }")
                .resolvers(Arc::new(req_resolvers))
                .instrumentation(Arc::clone(&cc)),
        )
        .await;
        assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
        assert_eq!(
            resp2.headers.get(CACHE_CONTROL_HEADER_NAME),
            Some("max-age=60, public")
        );
        assert!(req_tr.cow_calls.load(Ordering::SeqCst) >= 2);
    }
}
