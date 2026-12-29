//! Federation build diagnostics.
//!
//! Error codes mirror the names Apollo composition uses where one exists
//! (`KEY_INVALID_FIELDS`, `REQUIRES_FIELDS_MISSING_EXTERNAL`, ...), so that
//! a failure reported by Artemis at startup reads the same as the one the
//! router's composition would report later.

use std::fmt;

use artemis_core::SchemaError;

/// Classification of a [`Diagnostic`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DiagnosticCode {
    /// The SDL could not be parsed.
    InvalidGraphQL,
    /// A `@link(url:)` is not a valid link URL.
    InvalidLinkIdentifier,
    /// A `@link` application is malformed (bad `as`, `import`, `for`, ...).
    InvalidLinkDirectiveUsage,
    /// The linked federation version is not supported.
    UnknownFederationLinkVersion,
    /// An `@link(import:)` names an element the linked federation version does not define.
    UnknownFederationImport,
    /// A directive is applied that is not defined (federation v2 only).
    UnknownDirective,
    /// A schema element uses a name reserved for the federation transform
    /// (`_service`, `_entities`, `_Service`, `_Entity`, `_Any`).
    ReservedName,
    /// `@key(fields:)` is not a valid selection of the type's fields.
    KeyInvalidFields,
    /// `@key(fields:)` selects a field that takes arguments.
    KeyFieldsHasArgs,
    /// `@key(fields:)` selects a field of union or interface type.
    KeyFieldsSelectInvalidType,
    /// `@requires(fields:)` is not a valid selection of the parent type's fields.
    RequiresInvalidFields,
    /// `@requires(fields:)` selects a field that is not `@external`.
    RequiresFieldsMissingExternal,
    /// `@provides(fields:)` is not a valid selection of the field's return type.
    ProvidesInvalidFields,
    /// `@provides(fields:)` selects a field that is not `@external`.
    ProvidesFieldsMissingExternal,
    /// `@provides` is applied to a field that does not return a composite type.
    ProvidesOnNonObjectField,
    /// A federation directive argument has the wrong shape (e.g. non-string `fields`).
    InvalidDirectiveArgument,
    /// `@composeDirective` is misused.
    DirectiveCompositionError,
    /// An entity resolver was registered for a type that is not a resolvable entity.
    UnknownEntityType,
    /// A resolvable entity type has no entity resolver (strict mode only).
    MissingEntityResolver,
    /// Conflicting schema sources were added to the same
    /// [`crate::SubgraphBuilder`] (either combining raw SDL via
    /// `add_sdl` / `add_ast` with `add_transformed`, or calling
    /// `add_transformed` more than once).
    ConflictingSchemaSource,
    /// `artemis-core` rejected the transformed schema.
    InvalidSchema,
}

impl DiagnosticCode {
    /// The `SCREAMING_SNAKE_CASE` code string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidGraphQL => "INVALID_GRAPHQL",
            Self::InvalidLinkIdentifier => "INVALID_LINK_IDENTIFIER",
            Self::InvalidLinkDirectiveUsage => "INVALID_LINK_DIRECTIVE_USAGE",
            Self::UnknownFederationLinkVersion => "UNKNOWN_FEDERATION_LINK_VERSION",
            Self::UnknownFederationImport => "UNKNOWN_FEDERATION_IMPORT",
            Self::UnknownDirective => "UNKNOWN_DIRECTIVE",
            Self::ReservedName => "RESERVED_NAME",
            Self::KeyInvalidFields => "KEY_INVALID_FIELDS",
            Self::KeyFieldsHasArgs => "KEY_FIELDS_HAS_ARGS",
            Self::KeyFieldsSelectInvalidType => "KEY_FIELDS_SELECT_INVALID_TYPE",
            Self::RequiresInvalidFields => "REQUIRES_INVALID_FIELDS",
            Self::RequiresFieldsMissingExternal => "REQUIRES_FIELDS_MISSING_EXTERNAL",
            Self::ProvidesInvalidFields => "PROVIDES_INVALID_FIELDS",
            Self::ProvidesFieldsMissingExternal => "PROVIDES_FIELDS_MISSING_EXTERNAL",
            Self::ProvidesOnNonObjectField => "PROVIDES_ON_NON_OBJECT_FIELD",
            Self::InvalidDirectiveArgument => "INVALID_DIRECTIVE_ARGUMENT",
            Self::DirectiveCompositionError => "DIRECTIVE_COMPOSITION_ERROR",
            Self::UnknownEntityType => "UNKNOWN_ENTITY_TYPE",
            Self::MissingEntityResolver => "MISSING_ENTITY_RESOLVER",
            Self::ConflictingSchemaSource => "CONFLICTING_SCHEMA_SOURCE",
            Self::InvalidSchema => "INVALID_SCHEMA",
        }
    }
}

impl fmt::Display for DiagnosticCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A single federation build diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// Error classification.
    pub code: DiagnosticCode,
    /// Human-readable message.
    pub message: String,
}

impl Diagnostic {
    /// Create a diagnostic.
    pub fn new(code: DiagnosticCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

/// Error returned when a subgraph cannot be built. Holds every diagnostic
/// found, not just the first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FederationError {
    /// One or more diagnostics.
    pub diagnostics: Vec<Diagnostic>,
}

impl FederationError {
    /// Create an error from a list of diagnostics.
    pub fn new(diagnostics: Vec<Diagnostic>) -> Self {
        Self { diagnostics }
    }

    /// Create an error holding a single diagnostic.
    pub fn single(code: DiagnosticCode, message: impl Into<String>) -> Self {
        Self::new(vec![Diagnostic::new(code, message)])
    }

    /// Return `true` if any diagnostic has `code`.
    pub fn has(&self, code: DiagnosticCode) -> bool {
        self.diagnostics.iter().any(|d| d.code == code)
    }
}

impl fmt::Display for FederationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, d) in self.diagnostics.iter().enumerate() {
            if i > 0 {
                f.write_str("\n")?;
            }
            fmt::Display::fmt(d, f)?;
        }
        Ok(())
    }
}

impl std::error::Error for FederationError {}

impl From<SchemaError> for FederationError {
    fn from(err: SchemaError) -> Self {
        Self::new(
            err.errors
                .into_iter()
                .map(|e| Diagnostic::new(DiagnosticCode::InvalidSchema, e.message))
                .collect(),
        )
    }
}

impl From<Diagnostic> for FederationError {
    fn from(d: Diagnostic) -> Self {
        Self::new(vec![d])
    }
}
