//! The `FieldSet` scalar: parsing the selection strings used by `@key`,
//! `@requires`, and `@provides`, validating them against the schema, and
//! projecting representations onto them.

use std::fmt;

use artemis_core::{FieldDef, OrderedMap, Schema, TypeDef, Value};
use artemis_parser as ast;

use crate::error::{Diagnostic, DiagnosticCode};
use crate::metadata::EntityType;

/// Configuration options for Apollo Federation subgraph validation
/// ([`crate::SubgraphBuilder::federation_validation_options`]).
///
/// [`Default::default()`] enforces strict Federation v2 validation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FederationValidationOptions {
    /// Allow `@requires(fields: ...)` to traverse non-`@external`, non-`@key`
    /// composite fields as long as every selected leaf reaches an `@external`
    /// field (or type) along the path. Matches Apollo Rover / `graphql-java`
    /// compatibility for legacy subgraphs. Default: `false` (strict).
    pub allow_nested_external_requires: bool,
}

impl FederationValidationOptions {
    /// Create federation validation options with strict Federation v2 defaults.
    pub const fn new() -> Self {
        Self {
            allow_nested_external_requires: false,
        }
    }

    /// Allow `@requires(fields: ...)` to traverse non-`@external`, non-`@key`
    /// composite fields as long as every selected leaf reaches an `@external`
    /// field (or type) along the path (default `false`).
    #[must_use]
    pub const fn allow_nested_external_requires(mut self, allow: bool) -> Self {
        self.allow_nested_external_requires = allow;
        self
    }

    /// Return `true` if `@requires` may traverse non-`@external`, non-`@key`
    /// composite fields to reach nested `@external` fields.
    #[inline]
    pub const fn allows_nested_external_requires(&self) -> bool {
        self.allow_nested_external_requires
    }
}

/// A parsed field set such as `"sku variation { id }"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSet {
    source: String,
    selections: Vec<FieldSetSelection>,
}

/// One selection in a [`FieldSet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldSetSelection {
    /// A field, with its sub-selections for composite fields.
    Field {
        /// Field name.
        name: String,
        /// `true` if the selection passes arguments (never valid in a field set,
        /// kept so validation can report it precisely).
        has_arguments: bool,
        /// Sub-selections (empty for leaf fields).
        selections: Vec<FieldSetSelection>,
    },
    /// An inline fragment (`... on T { ... }`).
    InlineFragment {
        /// Type condition, if any.
        type_condition: Option<String>,
        /// Sub-selections.
        selections: Vec<FieldSetSelection>,
    },
}

/// Which directive a field set belongs to; selects validation rules and error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldSetUsage {
    /// `@key(fields:)`.
    Key,
    /// `@requires(fields:)`.
    Requires,
    /// `@provides(fields:)`.
    Provides,
}

impl FieldSetUsage {
    const fn invalid_code(self) -> DiagnosticCode {
        match self {
            Self::Key => DiagnosticCode::KeyInvalidFields,
            Self::Requires => DiagnosticCode::RequiresInvalidFields,
            Self::Provides => DiagnosticCode::ProvidesInvalidFields,
        }
    }

    const fn directive(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Requires => "requires",
            Self::Provides => "provides",
        }
    }
}

impl FieldSet {
    /// Parse a field set (a selection set without the outer braces).
    pub fn parse(source: &str) -> Result<Self, String> {
        if let Some(selections) = try_parse_flat_field_set(source) {
            return Ok(Self {
                source: source.to_owned(),
                selections,
            });
        }
        let wrapped = format!("{{{source}}}");
        let doc = ast::parse_executable(&wrapped)
            .into_result()
            .map_err(|errs| {
                let msg = errs
                    .first()
                    .map_or_else(|| "syntax error".to_owned(), |e| e.message.clone());
                format!("Invalid field set \"{source}\": {msg}")
            })?;
        let [ast::Definition::Operation(op)] = doc.definitions.as_slice() else {
            return Err(format!(
                "Invalid field set \"{source}\": expected a single selection set"
            ));
        };
        if !op.shorthand {
            return Err(format!(
                "Invalid field set \"{source}\": expected a single selection set"
            ));
        }
        let selections = convert_selections(&op.selection_set, source)?;
        if selections.is_empty() {
            return Err(format!(
                "Invalid field set \"{source}\": it selects nothing"
            ));
        }
        Ok(Self {
            source: source.to_owned(),
            selections,
        })
    }

    /// The source text.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The top-level selections.
    pub fn selections(&self) -> &[FieldSetSelection] {
        &self.selections
    }

    /// Validate this field set against `parent_type` in `schema`.
    ///
    /// `is_external(parent, field)` decides whether a field counts as
    /// `@external`; when `require_external` is set (federation v2 `@requires`
    /// and `@provides`), every top-level field must be external (without entity
    /// `@key` traversal metadata).
    pub fn validate(
        &self,
        schema: &Schema,
        parent_type: &str,
        usage: FieldSetUsage,
        require_external: bool,
        is_external: &dyn Fn(&TypeDef, &FieldDef) -> bool,
        context: &str,
    ) -> Vec<Diagnostic> {
        self.validate_with_options(
            schema,
            parent_type,
            usage,
            require_external,
            FederationValidationOptions::default(),
            is_external,
            context,
        )
    }

    /// Validate this field set against `parent_type` in `schema` using
    /// explicit [`FederationValidationOptions`].
    #[allow(clippy::too_many_arguments)]
    pub fn validate_with_options(
        &self,
        schema: &Schema,
        parent_type: &str,
        usage: FieldSetUsage,
        require_external: bool,
        options: FederationValidationOptions,
        is_external: &dyn Fn(&TypeDef, &FieldDef) -> bool,
        context: &str,
    ) -> Vec<Diagnostic> {
        let mut out = Vec::new();
        self.validate_into(
            schema,
            parent_type,
            usage,
            require_external,
            options,
            is_external,
            None,
            &context,
            &mut out,
        );
        out
    }

    /// Validate a flat whitespace-separated field set directly from `source`
    /// without allocating a [`FieldSet`] AST. Returns `true` if `source` was a
    /// flat field set and has been validated; returns `false` if the caller
    /// should fall back to [`FieldSet::parse`] + [`FieldSet::validate_into`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_validate_flat_str_into(
        source: &str,
        schema: &Schema,
        parent_type: &str,
        usage: FieldSetUsage,
        require_external: bool,
        options: FederationValidationOptions,
        is_external: &dyn Fn(&TypeDef, &FieldDef) -> bool,
        context: &dyn fmt::Display,
        out: &mut Vec<Diagnostic>,
    ) -> bool {
        if count_flat_field_names(source) == 0 {
            return false;
        }
        let Some(parent) = schema.type_def(parent_type) else {
            out.push(Diagnostic::new(
                usage.invalid_code(),
                format!("{context}: unknown type \"{parent_type}\""),
            ));
            return true;
        };
        let v = Validator {
            schema,
            usage,
            options,
            is_external,
            entities: None,
            context,
            source,
        };
        let ext = ExternalCheck::initial(usage, require_external);
        let bytes = source.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
                i += 1;
            }
            if i == bytes.len() {
                break;
            }
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i] == b'_' || bytes[i].is_ascii_alphanumeric()) {
                i += 1;
            }
            v.field(parent, &source[start..i], false, &[], ext, out);
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn validate_into(
        &self,
        schema: &Schema,
        parent_type: &str,
        usage: FieldSetUsage,
        require_external: bool,
        options: FederationValidationOptions,
        is_external: &dyn Fn(&TypeDef, &FieldDef) -> bool,
        entities: Option<&OrderedMap<String, EntityType>>,
        context: &dyn fmt::Display,
        out: &mut Vec<Diagnostic>,
    ) {
        let Some(parent) = schema.type_def(parent_type) else {
            out.push(Diagnostic::new(
                usage.invalid_code(),
                format!("{context}: unknown type \"{parent_type}\""),
            ));
            return;
        };
        let v = Validator {
            schema,
            usage,
            options,
            is_external,
            entities,
            context,
            source: &self.source,
        };
        let ext = ExternalCheck::initial(usage, require_external);
        v.selections(parent, &self.selections, ext, out);
    }

    /// Project `value` (typically an entity representation) onto this field
    /// set, keeping only the selected fields. Returns `None` if a selected
    /// field is missing.
    ///
    /// This yields a canonical key object, e.g. for use as a dataloader key.
    pub fn select(&self, value: &Value) -> Option<Value> {
        self.select_fields(value.as_object()?)
    }

    /// [`FieldSet::select`] on an object's field map.
    pub fn select_fields(&self, obj: &OrderedMap<String, Value>) -> Option<Value> {
        let mut out = OrderedMap::with_capacity(self.selections.len());
        select_into(&self.selections, obj, &mut out)?;
        Some(Value::Object(out))
    }
}

impl fmt::Display for FieldSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.source)
    }
}

/// Return the number of whitespace-separated GraphQL field names in `source`
/// if it is a flat field set (no punctuation, comments, sub-selections,
/// fragments, directives, or syntax errors), or `0` otherwise.
fn count_flat_field_names(source: &str) -> usize {
    let bytes = source.as_bytes();
    let mut i = 0;
    let mut count = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        if i == bytes.len() {
            break;
        }
        if !matches!(bytes[i], b'_' | b'a'..=b'z' | b'A'..=b'Z') {
            return 0;
        }
        i += 1;
        while i < bytes.len() && (bytes[i] == b'_' || bytes[i].is_ascii_alphanumeric()) {
            i += 1;
        }
        if i < bytes.len() && !matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            return 0;
        }
        count += 1;
    }
    count
}

/// Fast path for flat whitespace-separated GraphQL field names (e.g. `"id"`,
/// `"sku package"`), avoiding allocating a `{source}` wrapper string and
/// invoking the full executable document parser. Any punctuation, comments,
/// sub-selections, fragments, directives, or syntax errors return `None` to
/// fall back to `ast::parse_executable`.
fn try_parse_flat_field_set(source: &str) -> Option<Vec<FieldSetSelection>> {
    let count = count_flat_field_names(source);
    if count == 0 {
        return None;
    }
    let bytes = source.as_bytes();
    let mut selections = Vec::with_capacity(count);
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        if i == bytes.len() {
            break;
        }
        let start = i;
        i += 1;
        while i < bytes.len() && (bytes[i] == b'_' || bytes[i].is_ascii_alphanumeric()) {
            i += 1;
        }
        selections.push(FieldSetSelection::Field {
            name: source[start..i].to_owned(),
            has_arguments: false,
            selections: Vec::new(),
        });
    }
    Some(selections)
}

fn convert_selections(
    set: &ast::SelectionSet,
    source: &str,
) -> Result<Vec<FieldSetSelection>, String> {
    let mut out = Vec::with_capacity(set.selections.len());
    for sel in &set.selections {
        match sel {
            ast::Selection::Field(f) => {
                if f.alias.is_some() {
                    return Err(format!(
                        "Invalid field set \"{source}\": aliases are not allowed"
                    ));
                }
                if !f.directives.is_empty() {
                    return Err(format!(
                        "Invalid field set \"{source}\": directives are not allowed"
                    ));
                }
                let selections = match &f.selection_set {
                    Some(s) => convert_selections(s, source)?,
                    None => Vec::new(),
                };
                out.push(FieldSetSelection::Field {
                    name: f.name.as_str().to_owned(),
                    has_arguments: !f.arguments.is_empty(),
                    selections,
                });
            }
            ast::Selection::InlineFragment(frag) => {
                if !frag.directives.is_empty() {
                    return Err(format!(
                        "Invalid field set \"{source}\": directives are not allowed"
                    ));
                }
                out.push(FieldSetSelection::InlineFragment {
                    type_condition: frag.type_condition.as_ref().map(|n| n.as_str().to_owned()),
                    selections: convert_selections(&frag.selection_set, source)?,
                });
            }
            ast::Selection::FragmentSpread(_) => {
                return Err(format!(
                    "Invalid field set \"{source}\": named fragment spreads are not allowed"
                ));
            }
        }
    }
    Ok(out)
}

fn select_into(
    selections: &[FieldSetSelection],
    obj: &OrderedMap<String, Value>,
    out: &mut OrderedMap<String, Value>,
) -> Option<()> {
    for sel in selections {
        match sel {
            FieldSetSelection::Field {
                name, selections, ..
            } => {
                let v = obj.get(name.as_str())?;
                let projected = if selections.is_empty() {
                    v.clone()
                } else {
                    project(selections, v)?
                };
                out.insert(name.clone(), projected);
            }
            FieldSetSelection::InlineFragment {
                type_condition,
                selections,
            } => {
                let applies = type_condition.as_deref().is_none_or(|cond| {
                    crate::entity::get_typename(obj).and_then(Value::as_str) == Some(cond)
                });
                if applies {
                    select_into(selections, obj, out)?;
                }
            }
        }
    }
    Some(())
}

fn project(selections: &[FieldSetSelection], v: &Value) -> Option<Value> {
    match v {
        Value::Null => Some(Value::Null),
        Value::List(items) => items
            .iter()
            .map(|i| project(selections, i))
            .collect::<Option<Vec<_>>>()
            .map(Value::List),
        Value::Object(obj) => {
            let mut out = OrderedMap::with_capacity(selections.len());
            select_into(selections, obj, &mut out)?;
            Some(Value::Object(out))
        }
        _ => None,
    }
}

/// State machine tracking whether the current selection path must still reach
/// an `@external` field.
///
/// # States
/// - `NotRequired`: `@key` field sets or federation v1 (`require_external == false`).
/// - `ProvidesTopLevel`: federation v2 `@provides` at depth 0; top-level fields
///   must be `@external`, and descendants transition to `Satisfied`.
/// - `RequiresPending`: federation v2 `@requires` before encountering an
///   `@external` field, carrying active inherited composite `@key` sub-selection
///   slices for the current parent type.
/// - `Satisfied`: the `@external` check is already satisfied (or a missing-`@external`
///   diagnostic was already emitted on an ancestor composite field). Descendants
///   still validate field existence, arguments, and selection shape without
///   emitting duplicate missing-`@external` diagnostics.
///
/// # Events
/// - [`FieldExternalEvent::External`]: the field (or its enclosing object) is `@external`,
///   or it is a composite interface field with an `@external` implementation.
/// - [`FieldExternalEvent::CompositeKeyPath`]: not `@external`, composite target
///   whose sub-selections include a field other than `__typename`, and matched at
///   least one composite `@key` path.
/// - [`FieldExternalEvent::NestedCompositePath`]: not `@external`, composite target
///   whose sub-selections include a field other than `__typename`, did not match a
///   composite `@key` path, and [`FederationValidationOptions::allow_nested_external_requires`]
///   is enabled.
/// - [`FieldExternalEvent::Local`]: not `@external` and not a traversable composite
///   path.
/// - [`FieldExternalEvent::EnterFragment`]: an inline fragment was entered; it selects
///   on the same object, so every state is kept and no diagnostic is emitted.
///
/// # Invariants
/// - `NotRequired` and `Satisfied` are absorbing states and never emit diagnostics.
/// - `ProvidesTopLevel` always transitions to `Satisfied` after a depth-0 field, preserving
///   depth-0-only `@provides` validation (never relaxed by
///   [`FederationValidationOptions::allow_nested_external_requires`]).
/// - `RequiresPending` remains pending only along non-`@external` composite `@key`
///   paths (or non-`@key` composite paths with non-`__typename` sub-selections when
///   [`FederationValidationOptions::allow_nested_external_requires`] is enabled);
///   every other field transitions to `Satisfied` (emitting
///   [`DiagnosticCode::RequiresFieldsMissingExternal`] when non-`@external`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalCheck<'k, 'a> {
    /// `@key` or federation v1: `@external` is never required.
    NotRequired,
    /// Federation v2 `@provides` at depth 0.
    ProvidesTopLevel,
    /// Federation v2 `@requires` awaiting an `@external` field along active `@key` paths.
    RequiresPending {
        /// Inherited `@key` sub-selection slices active at the current parent type.
        key_paths: &'k [&'a [FieldSetSelection]],
    },
    /// Requirement satisfied or missing-`@external` already reported on an ancestor.
    Satisfied,
}

/// Event describing how the current field (or inline fragment) relates to `@external` and `@key`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldExternalEvent<'next, 'a> {
    /// The field, its enclosing object type, or (for a composite interface field) one of
    /// its implementations is marked `@external`.
    External,
    /// Non-`@external` composite field selecting more than `__typename` and matching a `@key` path.
    CompositeKeyPath(&'next [&'a [FieldSetSelection]]),
    /// Non-`@external`, non-`@key` composite field selecting more than `__typename`, allowed when
    /// [`FederationValidationOptions::allow_nested_external_requires`] is enabled.
    NestedCompositePath,
    /// Non-`@external` field that cannot continue pending traversal.
    Local,
    /// Inline fragment, with the `@key` paths that apply inside it.
    EnterFragment(&'next [&'a [FieldSetSelection]]),
}

/// Output effect of one [`ExternalCheck::transition`] step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalCheckEffect {
    /// No missing-`@external` diagnostic should be emitted.
    Ok,
    /// Emit a missing-`@external` diagnostic with this code.
    EmitMissingExternal(DiagnosticCode),
}

impl<'a> ExternalCheck<'_, 'a> {
    /// Compute the initial [`ExternalCheck`] state for a field set validation run.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn initial(usage: FieldSetUsage, require_external: bool) -> ExternalCheck<'static, 'a> {
        if !require_external {
            return ExternalCheck::NotRequired;
        }
        match usage {
            FieldSetUsage::Key => ExternalCheck::NotRequired,
            FieldSetUsage::Requires => ExternalCheck::RequiresPending { key_paths: &[] },
            FieldSetUsage::Provides => ExternalCheck::ProvidesTopLevel,
        }
    }

    /// Pure transition table advancing [`ExternalCheck`] for one field.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn transition<'next>(
        self,
        event: FieldExternalEvent<'next, 'a>,
    ) -> (ExternalCheck<'next, 'a>, ExternalCheckEffect) {
        match self {
            Self::NotRequired => match event {
                FieldExternalEvent::External
                | FieldExternalEvent::CompositeKeyPath(_)
                | FieldExternalEvent::NestedCompositePath
                | FieldExternalEvent::Local
                | FieldExternalEvent::EnterFragment(_) => {
                    (ExternalCheck::NotRequired, ExternalCheckEffect::Ok)
                }
            },
            Self::Satisfied => match event {
                FieldExternalEvent::External
                | FieldExternalEvent::CompositeKeyPath(_)
                | FieldExternalEvent::NestedCompositePath
                | FieldExternalEvent::Local
                | FieldExternalEvent::EnterFragment(_) => {
                    (ExternalCheck::Satisfied, ExternalCheckEffect::Ok)
                }
            },
            Self::ProvidesTopLevel => match event {
                FieldExternalEvent::External => (ExternalCheck::Satisfied, ExternalCheckEffect::Ok),
                FieldExternalEvent::CompositeKeyPath(_)
                | FieldExternalEvent::NestedCompositePath
                | FieldExternalEvent::Local => (
                    ExternalCheck::Satisfied,
                    ExternalCheckEffect::EmitMissingExternal(
                        DiagnosticCode::ProvidesFieldsMissingExternal,
                    ),
                ),
                FieldExternalEvent::EnterFragment(_) => {
                    (ExternalCheck::ProvidesTopLevel, ExternalCheckEffect::Ok)
                }
            },
            Self::RequiresPending { key_paths: _ } => match event {
                FieldExternalEvent::External => (ExternalCheck::Satisfied, ExternalCheckEffect::Ok),
                FieldExternalEvent::CompositeKeyPath(next)
                | FieldExternalEvent::EnterFragment(next) => (
                    ExternalCheck::RequiresPending { key_paths: next },
                    ExternalCheckEffect::Ok,
                ),
                FieldExternalEvent::NestedCompositePath => (
                    ExternalCheck::RequiresPending { key_paths: &[] },
                    ExternalCheckEffect::Ok,
                ),
                FieldExternalEvent::Local => (
                    ExternalCheck::Satisfied,
                    ExternalCheckEffect::EmitMissingExternal(
                        DiagnosticCode::RequiresFieldsMissingExternal,
                    ),
                ),
            },
        }
    }
}

/// Collect sub-selection slices for every composite field named `field_name` in
/// `key_selections`, looking through overlapping inline fragments without
/// short-circuiting so all matching key branches are preserved.
#[deny(clippy::wildcard_enum_match_arm)]
fn collect_key_sub_selections<'a>(
    schema: &Schema,
    parent: &TypeDef,
    key_selections: &'a [FieldSetSelection],
    field_name: &str,
    out: &mut Vec<&'a [FieldSetSelection]>,
) -> bool {
    let mut matched = false;
    for sel in key_selections {
        match sel {
            FieldSetSelection::Field {
                name, selections, ..
            } => {
                if name == field_name && !selections.is_empty() {
                    out.push(selections.as_slice());
                    matched = true;
                }
            }
            FieldSetSelection::InlineFragment {
                type_condition,
                selections,
            } => {
                let overlaps = type_condition
                    .as_deref()
                    .is_none_or(|cond| schema.types_overlap(parent.name(), cond));
                if overlaps {
                    matched |=
                        collect_key_sub_selections(schema, parent, selections, field_name, out);
                }
            }
        }
    }
    matched
}

/// `true` if `selections` include a field other than `__typename`, looking
/// through inline fragments.
fn selects_field(selections: &[FieldSetSelection]) -> bool {
    selections.iter().any(|sel| match sel {
        FieldSetSelection::Field { name, .. } => name != "__typename",
        FieldSetSelection::InlineFragment { selections, .. } => selects_field(selections),
    })
}

struct Validator<'a> {
    schema: &'a Schema,
    usage: FieldSetUsage,
    options: FederationValidationOptions,
    is_external: &'a dyn Fn(&TypeDef, &FieldDef) -> bool,
    entities: Option<&'a OrderedMap<String, EntityType>>,
    context: &'a dyn fmt::Display,
    source: &'a str,
}

impl<'a> Validator<'a> {
    fn err(&self, out: &mut Vec<Diagnostic>, code: DiagnosticCode, msg: impl fmt::Display) {
        out.push(Diagnostic::new(
            code,
            format!(
                "{}, for @{}(fields: \"{}\"): {msg}",
                self.context,
                self.usage.directive(),
                self.source
            ),
        ));
    }

    fn collect_composite_key_paths(
        &self,
        parent: &TypeDef,
        field_name: &str,
        key_paths: &[&'a [FieldSetSelection]],
        next_key_paths: &mut Vec<&'a [FieldSetSelection]>,
    ) -> bool {
        let mut matched = false;
        for &path in key_paths {
            matched |=
                collect_key_sub_selections(self.schema, parent, path, field_name, next_key_paths);
        }
        if let Some(entity) = self.entities.and_then(|e| e.get(parent.name())) {
            for key in &entity.keys {
                matched |= collect_key_sub_selections(
                    self.schema,
                    parent,
                    key.fields.selections(),
                    field_name,
                    next_key_paths,
                );
            }
        }
        matched
    }

    /// `true` if `parent` is an interface and one of its object types marks
    /// `field_name` as `@external`. `@external` is not allowed on interface
    /// fields, so this is how a path through one can reach an external field.
    fn has_external_implementation(&self, parent: &TypeDef, field_name: &str) -> bool {
        parent.is_abstract_type()
            && self
                .schema
                .possible_types(parent.name())
                .iter()
                .filter_map(|name| self.schema.type_def(name))
                .any(|ty| {
                    ty.fields()
                        .and_then(|fields| fields.get(field_name))
                        .is_some_and(|field| (self.is_external)(ty, field))
                })
    }

    /// Classify entering an inline fragment on `target` inside `parent`.
    ///
    /// The fragment selects on the same object, so the `@key`s of `parent` keep
    /// applying even when `target` is an interface without them.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn classify_fragment_event<'next>(
        &self,
        ext: ExternalCheck<'next, 'a>,
        parent: &TypeDef,
        target: &TypeDef,
        fragment_key_paths: &'next mut Vec<&'a [FieldSetSelection]>,
    ) -> FieldExternalEvent<'next, 'a> {
        match ext {
            ExternalCheck::NotRequired
            | ExternalCheck::ProvidesTopLevel
            | ExternalCheck::Satisfied => FieldExternalEvent::EnterFragment(&[]),
            ExternalCheck::RequiresPending { key_paths } => {
                if parent.name() == target.name() {
                    return FieldExternalEvent::EnterFragment(key_paths);
                }
                let Some(entity) = self.entities.and_then(|e| e.get(parent.name())) else {
                    return FieldExternalEvent::EnterFragment(key_paths);
                };
                fragment_key_paths.extend_from_slice(key_paths);
                fragment_key_paths.extend(entity.keys.iter().map(|key| key.fields.selections()));
                FieldExternalEvent::EnterFragment(fragment_key_paths.as_slice())
            }
        }
    }

    /// Classify `field`; `sub_selections` is empty unless its type is composite.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn classify_external_event<'next>(
        &self,
        ext: ExternalCheck<'_, 'a>,
        parent: &TypeDef,
        name: &str,
        field: &FieldDef,
        sub_selections: &[FieldSetSelection],
        next_key_paths: &'next mut Vec<&'a [FieldSetSelection]>,
    ) -> FieldExternalEvent<'next, 'a> {
        match ext {
            ExternalCheck::NotRequired | ExternalCheck::Satisfied => FieldExternalEvent::Local,
            ExternalCheck::ProvidesTopLevel => {
                if (self.is_external)(parent, field) {
                    FieldExternalEvent::External
                } else {
                    FieldExternalEvent::Local
                }
            }
            ExternalCheck::RequiresPending { key_paths } => {
                if (self.is_external)(parent, field)
                    || (!sub_selections.is_empty()
                        && self.has_external_implementation(parent, name))
                {
                    FieldExternalEvent::External
                } else if selects_field(sub_selections) {
                    if self.collect_composite_key_paths(parent, name, key_paths, next_key_paths) {
                        FieldExternalEvent::CompositeKeyPath(next_key_paths.as_slice())
                    } else if self.options.allow_nested_external_requires {
                        FieldExternalEvent::NestedCompositePath
                    } else {
                        FieldExternalEvent::Local
                    }
                } else {
                    FieldExternalEvent::Local
                }
            }
        }
    }

    fn selections(
        &self,
        parent: &TypeDef,
        selections: &[FieldSetSelection],
        ext: ExternalCheck<'_, 'a>,
        out: &mut Vec<Diagnostic>,
    ) {
        for sel in selections {
            match sel {
                FieldSetSelection::Field {
                    name,
                    has_arguments,
                    selections,
                } => self.field(parent, name, *has_arguments, selections, ext, out),
                FieldSetSelection::InlineFragment {
                    type_condition,
                    selections,
                } => {
                    let target = match type_condition {
                        None => parent,
                        Some(cond) => match self.schema.type_def(cond) {
                            Some(t) if t.is_composite_type() => {
                                if !self.schema.types_overlap(parent.name(), cond) {
                                    self.err(
                                        out,
                                        self.usage.invalid_code(),
                                        format_args!(
                                            "Fragment on \"{cond}\" can never apply to type \"{}\"",
                                            parent.name()
                                        ),
                                    );
                                    continue;
                                }
                                t
                            }
                            _ => {
                                self.err(
                                    out,
                                    self.usage.invalid_code(),
                                    format_args!("Unknown composite type \"{cond}\""),
                                );
                                continue;
                            }
                        },
                    };
                    let mut fragment_key_paths = Vec::new();
                    let event =
                        self.classify_fragment_event(ext, parent, target, &mut fragment_key_paths);
                    let (fragment_ext, effect) = ext.transition(event);
                    debug_assert_eq!(effect, ExternalCheckEffect::Ok);
                    self.selections(target, selections, fragment_ext, out);
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn field(
        &self,
        parent: &TypeDef,
        name: &str,
        has_arguments: bool,
        selections: &[FieldSetSelection],
        ext: ExternalCheck<'_, 'a>,
        out: &mut Vec<Diagnostic>,
    ) {
        let invalid = self.usage.invalid_code();
        if name == "__typename" {
            if !selections.is_empty() {
                self.err(out, invalid, "\"__typename\" cannot have a selection");
            }
            return;
        }
        let Some(field) = parent.fields().and_then(|f| f.get(name)) else {
            self.err(
                out,
                invalid,
                format_args!(
                    "Cannot query field \"{name}\" on type \"{}\"",
                    parent.name()
                ),
            );
            return;
        };
        if has_arguments {
            let code = match self.usage {
                FieldSetUsage::Key => DiagnosticCode::KeyFieldsHasArgs,
                FieldSetUsage::Requires | FieldSetUsage::Provides => invalid,
            };
            self.err(
                out,
                code,
                format_args!(
                    "field \"{}.{name}\" cannot be included because it has arguments",
                    parent.name()
                ),
            );
        } else if !field.arguments.is_empty() && self.usage == FieldSetUsage::Key {
            self.err(
                out,
                DiagnosticCode::KeyFieldsHasArgs,
                format_args!(
                    "field \"{}.{name}\" cannot be included because it has arguments",
                    parent.name()
                ),
            );
        }
        let target = self.schema.type_def(field.ty.type_name());
        let sub_selections = if target.is_some_and(TypeDef::is_composite_type) {
            selections
        } else {
            &[]
        };
        let mut next_key_paths = Vec::new();
        let event = self.classify_external_event(
            ext,
            parent,
            name,
            field,
            sub_selections,
            &mut next_key_paths,
        );
        let (child_ext, effect) = ext.transition(event);
        match effect {
            ExternalCheckEffect::Ok => {}
            ExternalCheckEffect::EmitMissingExternal(code) => {
                self.err(
                    out,
                    code,
                    format_args!(
                        "field \"{}.{name}\" should not be part of a @{} since it is already \
                         provided by this subgraph (it is not marked @external)",
                        parent.name(),
                        self.usage.directive()
                    ),
                );
            }
        }
        let Some(target) = target else {
            return;
        };
        if self.usage == FieldSetUsage::Key && target.is_abstract_type() {
            self.err(
                out,
                DiagnosticCode::KeyFieldsSelectInvalidType,
                format_args!(
                    "field \"{}.{name}\" is a {} type which is not allowed in @key",
                    parent.name(),
                    if target.as_union().is_some() {
                        "Union"
                    } else {
                        "Interface"
                    }
                ),
            );
        }
        if target.is_composite_type() {
            if selections.is_empty() {
                self.err(
                    out,
                    invalid,
                    format_args!(
                        "Field \"{}.{name}\" of type \"{}\" must have a selection of subfields",
                        parent.name(),
                        field.ty
                    ),
                );
            } else {
                self.selections(target, selections, child_ext, out);
            }
        } else if !selections.is_empty() {
            self.err(
                out,
                invalid,
                format_args!(
                    "Leaf field \"{}.{name}\" of type \"{}\" cannot have a selection",
                    parent.name(),
                    field.ty
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use artemis_core::SchemaBuilder;

    use super::{
        DiagnosticCode, ExternalCheck, ExternalCheckEffect, FederationValidationOptions,
        FieldExternalEvent, FieldSet, FieldSetSelection, FieldSetUsage,
    };

    #[test]
    fn federation_validation_options_defaults_and_const_builders() {
        const DEFAULT_OPTS: FederationValidationOptions = FederationValidationOptions::new();
        const OPT_IN: FederationValidationOptions =
            FederationValidationOptions::new().allow_nested_external_requires(true);

        const {
            assert!(!DEFAULT_OPTS.allow_nested_external_requires);
            assert!(!DEFAULT_OPTS.allows_nested_external_requires());
            assert!(OPT_IN.allow_nested_external_requires);
            assert!(OPT_IN.allows_nested_external_requires());
        }
        assert_eq!(DEFAULT_OPTS, FederationValidationOptions::default());
        assert_eq!(
            OPT_IN.allow_nested_external_requires(false),
            FederationValidationOptions::default()
        );
    }

    #[test]
    fn external_check_initial_states() {
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Key, false),
            ExternalCheck::NotRequired
        );
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Key, true),
            ExternalCheck::NotRequired
        );
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Requires, false),
            ExternalCheck::NotRequired
        );
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Provides, false),
            ExternalCheck::NotRequired
        );
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Requires, true),
            ExternalCheck::RequiresPending { key_paths: &[] }
        );
        assert_eq!(
            ExternalCheck::initial(FieldSetUsage::Provides, true),
            ExternalCheck::ProvidesTopLevel
        );
    }

    #[test]
    fn external_check_transition_table() {
        let leaf = [FieldSetSelection::Field {
            name: "id".to_owned(),
            has_arguments: false,
            selections: Vec::new(),
        }];
        let next_paths: [&[FieldSetSelection]; 1] = [leaf.as_slice()];

        let events = [
            FieldExternalEvent::External,
            FieldExternalEvent::CompositeKeyPath(&next_paths),
            FieldExternalEvent::NestedCompositePath,
            FieldExternalEvent::Local,
            FieldExternalEvent::EnterFragment(&next_paths),
        ];

        for event in events {
            assert_eq!(
                ExternalCheck::NotRequired.transition(event),
                (ExternalCheck::NotRequired, ExternalCheckEffect::Ok)
            );
            assert_eq!(
                ExternalCheck::Satisfied.transition(event),
                (ExternalCheck::Satisfied, ExternalCheckEffect::Ok)
            );
        }

        assert_eq!(
            ExternalCheck::ProvidesTopLevel.transition(FieldExternalEvent::External),
            (ExternalCheck::Satisfied, ExternalCheckEffect::Ok)
        );
        for event in [
            FieldExternalEvent::CompositeKeyPath(&next_paths),
            FieldExternalEvent::NestedCompositePath,
            FieldExternalEvent::Local,
        ] {
            assert_eq!(
                ExternalCheck::ProvidesTopLevel.transition(event),
                (
                    ExternalCheck::Satisfied,
                    ExternalCheckEffect::EmitMissingExternal(
                        DiagnosticCode::ProvidesFieldsMissingExternal
                    )
                )
            );
        }

        assert_eq!(
            ExternalCheck::ProvidesTopLevel
                .transition(FieldExternalEvent::EnterFragment(&next_paths)),
            (ExternalCheck::ProvidesTopLevel, ExternalCheckEffect::Ok)
        );

        let pending = ExternalCheck::RequiresPending {
            key_paths: &next_paths,
        };
        assert_eq!(
            pending.transition(FieldExternalEvent::External),
            (ExternalCheck::Satisfied, ExternalCheckEffect::Ok)
        );
        for event in [
            FieldExternalEvent::CompositeKeyPath(&next_paths),
            FieldExternalEvent::EnterFragment(&next_paths),
        ] {
            assert_eq!(
                pending.transition(event),
                (
                    ExternalCheck::RequiresPending {
                        key_paths: &next_paths
                    },
                    ExternalCheckEffect::Ok
                )
            );
        }
        assert_eq!(
            pending.transition(FieldExternalEvent::NestedCompositePath),
            (
                ExternalCheck::RequiresPending { key_paths: &[] },
                ExternalCheckEffect::Ok
            )
        );
        assert_eq!(
            pending.transition(FieldExternalEvent::Local),
            (
                ExternalCheck::Satisfied,
                ExternalCheckEffect::EmitMissingExternal(
                    DiagnosticCode::RequiresFieldsMissingExternal
                )
            )
        );
    }

    #[test]
    fn field_set_validate_with_options_nested_external_requires() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query { protection: Protection }
                type Protection {
                    serviceId: ID!
                    listingVariant: ListingVariant
                }
                type ListingVariant {
                    id: ID!
                    listing: Listing
                }
                type Listing {
                    classId: Int!
                    localCode: String
                }
                ",
            )
            .build()
            .expect("valid schema");

        let is_external = |parent: &artemis_core::TypeDef, field: &artemis_core::FieldDef| {
            parent.name() == "Listing" && field.name == "classId"
        };

        let fs = FieldSet::parse("listingVariant { listing { classId } }").expect("valid");
        let strict = fs.validate(
            &schema,
            "Protection",
            FieldSetUsage::Requires,
            true,
            &is_external,
            "On field \"Protection.pricing\"",
        );
        assert_eq!(strict.len(), 1);
        assert_eq!(
            strict[0].code,
            DiagnosticCode::RequiresFieldsMissingExternal
        );
        assert!(strict[0].message.contains("Protection.listingVariant"));

        let opt_in = FederationValidationOptions {
            allow_nested_external_requires: true,
        };
        let relaxed = fs.validate_with_options(
            &schema,
            "Protection",
            FieldSetUsage::Requires,
            true,
            opt_in,
            &is_external,
            "On field \"Protection.pricing\"",
        );
        assert!(relaxed.is_empty(), "{relaxed:?}");

        // Non-@external leaf still fails on the offending leaf.
        let bad_leaf =
            FieldSet::parse("listingVariant { listing { classId localCode } }").expect("valid");
        let diags = bad_leaf.validate_with_options(
            &schema,
            "Protection",
            FieldSetUsage::Requires,
            true,
            opt_in,
            &is_external,
            "On field \"Protection.pricing\"",
        );
        assert_eq!(diags.len(), 1, "{diags:?}");
        assert_eq!(diags[0].code, DiagnosticCode::RequiresFieldsMissingExternal);
        assert!(diags[0].message.contains("Listing.localCode"), "{diags:?}");

        // `__typename`-only selection still fails.
        let typename_only = FieldSet::parse("listingVariant { __typename }").expect("valid");
        let diags = typename_only.validate_with_options(
            &schema,
            "Protection",
            FieldSetUsage::Requires,
            true,
            opt_in,
            &is_external,
            "On field \"Protection.pricing\"",
        );
        assert_eq!(diags.len(), 1, "{diags:?}");
        assert_eq!(diags[0].code, DiagnosticCode::RequiresFieldsMissingExternal);
        assert!(
            diags[0].message.contains("Protection.listingVariant"),
            "{diags:?}"
        );

        // `@provides` is never relaxed by `allow_nested_external_requires`.
        let provides_diags = fs.validate_with_options(
            &schema,
            "Protection",
            FieldSetUsage::Provides,
            true,
            opt_in,
            &is_external,
            "On field \"Query.protection\"",
        );
        assert_eq!(provides_diags.len(), 1, "{provides_diags:?}");
        assert_eq!(
            provides_diags[0].code,
            DiagnosticCode::ProvidesFieldsMissingExternal
        );
    }
}
