//! Startup diagnostics: everything [`crate::ServerBuilder::build`] found
//! wrong, reported together.

use std::fmt;

/// What kind of problem a [`Diagnostic`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DiagnosticCode {
    /// No SDL was added.
    NoSchema,
    /// Conflicting schema sources were added (for example combining
    /// [`crate::ServerBuilder::transformed_subgraph`] with SDL sources or
    /// calling it more than once).
    ConflictingSchemaSource,
    /// An SDL file or directory could not be read.
    SdlRead,
    /// An SDL source has a syntax error.
    SdlSyntax,
    /// The SDL does not form a valid schema (reported by `artemis-core`).
    InvalidSchema,
    /// The federation transform or subgraph validation failed (reported by
    /// `artemis-federation`; the federation code is part of the message).
    Federation,
    /// A registration names a type the schema does not define.
    UnknownType,
    /// A field resolver is registered on a type that is not an object type
    /// (resolvers belong on object types; interfaces and unions use type
    /// resolvers).
    NotAnObjectType,
    /// A registration names a field the type does not define.
    UnknownField,
    /// A resolver is registered for a field the server provides itself
    /// (`_service`, `_entities`).
    ReservedField,
    /// Two resolvers are registered for the same field.
    DuplicateResolver,
    /// A field that needs a resolver (see
    /// [`crate::Requirements`]) has none.
    MissingResolver,
    /// A type resolver is registered on a type that is not an interface or
    /// union.
    NotAnAbstractType,
    /// Two type resolvers are registered for the same abstract type, or more
    /// than one default type resolver is registered.
    DuplicateTypeResolver,
    /// A scalar implementation names a type that is not a custom scalar.
    NotACustomScalar,
    /// Two implementations are registered for the same scalar.
    DuplicateScalar,
    /// A custom scalar has no implementation while
    /// [`crate::Requirements::scalars`] is on.
    MissingScalar,
    /// A directive wiring names a directive the schema does not declare.
    UnknownDirective,
    /// Two wirings are registered for the same directive.
    DuplicateDirectiveWiring,
    /// A directive wiring rejected a site it was applied to.
    DirectiveWiringFailed,
    /// A [`crate::ServerBuilder::wire_schema`] /
    /// [`crate::ServerBuilder::try_wire_schema`] callback reported an error.
    SchemaWiringFailed,
    /// An entity resolver names a type that is not a resolvable entity
    /// (no `@key`, or only `resolvable: false` keys).
    NotAnEntityType,
    /// A dataloader-backed entity resolver names a key field that is not
    /// part of any resolvable `@key` of that entity type.
    NotAnEntityKey,
    /// Two entity resolvers are registered for the same type.
    DuplicateEntityResolver,
    /// An entity type with a resolvable `@key` has no entity resolver.
    MissingEntityResolver,
    /// Entity resolvers are registered but the schema is not a federation
    /// subgraph.
    FederationDisabled,
    /// Two dataloaders are registered under the same type or name.
    DuplicateLoader,
    /// A registration needs a dataloader that is not registered.
    MissingLoader,
    /// Two values of the same type are registered as application data.
    DuplicateAppData,
    /// Two error mappers are registered for the same error type.
    DuplicateErrorMapper,
    /// A field resolver (or [`crate::ServerBuilder::property_field`]) is
    /// registered on a root subscription field, whose values come from its
    /// source stream.
    ResolverOnSubscriptionField,
    /// A subscribe resolver or event resolver is registered on a field that
    /// is not a root subscription field.
    NotASubscriptionField,
    /// A root subscription field has no subscribe resolver (it is required
    /// with [`crate::Requirements::root_fields`], and always when an
    /// event resolver is registered for it).
    MissingSubscribeResolver,
    /// A list-stream resolver (a field returning a `Stream` or registered via
    /// [`crate::ServerBuilder::list_stream_impl`]) is registered on a
    /// field whose type is not a list.
    NotAListField,
    /// Invalid or conflicting persisted operations configuration (for example
    /// enabling both allow-list mode and Automatic Persisted Queries).
    InvalidPersistedOperations,
}

impl DiagnosticCode {
    /// A stable `SCREAMING_SNAKE_CASE` name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoSchema => "NO_SCHEMA",
            Self::ConflictingSchemaSource => "CONFLICTING_SCHEMA_SOURCE",
            Self::SdlRead => "SDL_READ",
            Self::SdlSyntax => "SDL_SYNTAX",
            Self::InvalidSchema => "INVALID_SCHEMA",
            Self::Federation => "FEDERATION",
            Self::UnknownType => "UNKNOWN_TYPE",
            Self::NotAnObjectType => "NOT_AN_OBJECT_TYPE",
            Self::UnknownField => "UNKNOWN_FIELD",
            Self::ReservedField => "RESERVED_FIELD",
            Self::DuplicateResolver => "DUPLICATE_RESOLVER",
            Self::MissingResolver => "MISSING_RESOLVER",
            Self::NotAnAbstractType => "NOT_AN_ABSTRACT_TYPE",
            Self::DuplicateTypeResolver => "DUPLICATE_TYPE_RESOLVER",
            Self::NotACustomScalar => "NOT_A_CUSTOM_SCALAR",
            Self::DuplicateScalar => "DUPLICATE_SCALAR",
            Self::MissingScalar => "MISSING_SCALAR",
            Self::UnknownDirective => "UNKNOWN_DIRECTIVE",
            Self::DuplicateDirectiveWiring => "DUPLICATE_DIRECTIVE_WIRING",
            Self::DirectiveWiringFailed => "DIRECTIVE_WIRING_FAILED",
            Self::SchemaWiringFailed => "SCHEMA_WIRING_FAILED",
            Self::NotAnEntityType => "NOT_AN_ENTITY_TYPE",
            Self::NotAnEntityKey => "NOT_AN_ENTITY_KEY",
            Self::DuplicateEntityResolver => "DUPLICATE_ENTITY_RESOLVER",
            Self::MissingEntityResolver => "MISSING_ENTITY_RESOLVER",
            Self::FederationDisabled => "FEDERATION_DISABLED",
            Self::DuplicateLoader => "DUPLICATE_LOADER",
            Self::MissingLoader => "MISSING_LOADER",
            Self::DuplicateAppData => "DUPLICATE_APP_DATA",
            Self::DuplicateErrorMapper => "DUPLICATE_ERROR_MAPPER",
            Self::ResolverOnSubscriptionField => "RESOLVER_ON_SUBSCRIPTION_FIELD",
            Self::NotASubscriptionField => "NOT_A_SUBSCRIPTION_FIELD",
            Self::MissingSubscribeResolver => "MISSING_SUBSCRIBE_RESOLVER",
            Self::NotAListField => "NOT_A_LIST_FIELD",
            Self::InvalidPersistedOperations => "INVALID_PERSISTED_OPERATIONS",
        }
    }
}

impl fmt::Display for DiagnosticCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One startup problem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// What kind of problem this is.
    pub code: DiagnosticCode,
    /// Human-readable explanation, including a hint where one helps.
    pub message: String,
    /// The schema coordinate (`Type.field`, `Type`, `@directive`) or SDL
    /// source the problem is about, when there is one.
    pub coordinate: Option<String>,
}

impl Diagnostic {
    /// A diagnostic without a coordinate.
    pub fn new(code: DiagnosticCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            coordinate: None,
        }
    }

    /// Attach the coordinate the problem is about.
    pub fn at(mut self, coordinate: impl Into<String>) -> Self {
        self.coordinate = Some(coordinate.into());
        self
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] ", self.code)?;
        if let Some(c) = &self.coordinate {
            write!(f, "{c}: ")?;
        }
        f.write_str(&self.message)
    }
}

/// [`crate::ServerBuilder::build`] failed. Holds every problem found, not
/// just the first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildError {
    /// All problems, grouped by stage (SDL, schema, registrations).
    pub diagnostics: Vec<Diagnostic>,
}

impl BuildError {
    /// `true` if any diagnostic has `code`.
    pub fn has(&self, code: DiagnosticCode) -> bool {
        self.diagnostics.iter().any(|d| d.code == code)
    }

    /// Diagnostics with `code`.
    pub fn diagnostics_with_code(&self, code: DiagnosticCode) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics.iter().filter(move |d| d.code == code)
    }
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.diagnostics.len();
        write!(
            f,
            "server build failed with {n} problem{}:",
            if n == 1 { "" } else { "s" }
        )?;
        for d in &self.diagnostics {
            write!(f, "\n  {d}")?;
        }
        Ok(())
    }
}

impl std::error::Error for BuildError {}

/// The closest of `candidates` to `name` by edit distance, if close enough
/// to be a plausible typo.
pub(crate) fn did_you_mean<'a>(
    name: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    let threshold = (name.chars().count() / 3).max(1);
    candidates
        .into_iter()
        .map(|c| (edit_distance(&name.to_lowercase(), &c.to_lowercase()), c))
        .filter(|(d, _)| *d <= threshold)
        .min_by_key(|(d, _)| *d)
        .map(|(_, c)| c)
}

/// Format a "did you mean" suffix.
pub(crate) fn hint<'a>(name: &str, candidates: impl IntoIterator<Item = &'a str>) -> String {
    did_you_mean(name, candidates).map_or_else(String::new, |c| format!(" Did you mean \"{c}\"?"))
}

/// Optimal string alignment distance (Levenshtein plus adjacent
/// transpositions, so `"titel"` is one edit from `"title"`).
fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut d = vec![vec![0usize; b.len() + 1]; a.len() + 1];
    for (i, row) in d.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in d[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut best = (d[i - 1][j] + 1)
                .min(d[i][j - 1] + 1)
                .min(d[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                best = best.min(d[i - 2][j - 2] + 1);
            }
            d[i][j] = best;
        }
    }
    d[a.len()][b.len()]
}
