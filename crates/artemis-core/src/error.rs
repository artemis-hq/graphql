//! GraphQL error types, locations, response paths, and schema build errors.

use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub use artemis_parser::SourceLocation;
use artemis_parser::{ParseError, Span};

use crate::map::OrderedMap;
use crate::value::Value;

/// Well-known values for `extensions.code` produced by `artemis-core`.
pub mod codes {
    /// The request is malformed or specifies conflicting parameters (for
    /// example both `documentId` and `extensions.persistedQuery`).
    pub const BAD_REQUEST: &str = "BAD_REQUEST";
    /// The selected operation type is not allowed for this request
    /// ([`crate::ExecutionRequest::allowed_operations`]).
    pub const OPERATION_NOT_ALLOWED: &str = "OPERATION_NOT_ALLOWED";
    /// GraphQL introspection (`__schema` / `__type`) is disabled for this
    /// request or server ([`crate::ExecutionRequest::introspection`]).
    pub const INTROSPECTION_DISABLED: &str = "INTROSPECTION_DISABLED";
    /// The request exceeded its configured timeout and was aborted.
    pub const REQUEST_TIMEOUT: &str = "REQUEST_TIMEOUT";
    /// An APQ cache miss (triggers client retry with query text).
    pub const PERSISTED_QUERY_NOT_FOUND: &str = "PERSISTED_QUERY_NOT_FOUND";
    /// Persisted queries / APQ are not supported by the server.
    pub const PERSISTED_QUERY_NOT_SUPPORTED: &str = "PERSISTED_QUERY_NOT_SUPPORTED";
    /// A client-supplied `sha256Hash` does not match `query`.
    pub const PERSISTED_QUERY_HASH_MISMATCH: &str = "PERSISTED_QUERY_HASH_MISMATCH";
    /// An allow-list server rejected an arbitrary query document.
    pub const PERSISTED_QUERY_ONLY: &str = "PERSISTED_QUERY_ONLY";
    /// An operation ID was not found in a trusted store (and APQ is disabled).
    pub const PERSISTED_QUERY_NOT_IN_LIST: &str = "PERSISTED_QUERY_NOT_IN_LIST";
    /// Both an operation ID and a query body were sent while APQ is disabled.
    pub const CANNOT_SEND_PQ_ID_AND_BODY: &str = "CANNOT_SEND_PQ_ID_AND_BODY";
}

/// A single segment in a GraphQL execution error `path`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathSegment {
    /// Object field response name (alias if present, otherwise field name).
    Field(String),
    /// 0-based index within a GraphQL list.
    Index(usize),
}

impl fmt::Display for PathSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Field(name) => f.write_str(name),
            Self::Index(idx) => write!(f, "{idx}"),
        }
    }
}

/// A GraphQL error as specified in Section 7.1.2 (Response Format: Errors).
#[derive(Debug, Clone, PartialEq)]
pub struct GraphQLError {
    /// Human-readable error message.
    pub message: String,
    /// Optional 1-based source locations associated with this error.
    pub locations: Vec<SourceLocation>,
    /// Optional response path to the field that produced this error.
    pub path: Vec<PathSegment>,
    /// Optional extensions map (e.g. `code`, custom metadata).
    pub extensions: OrderedMap<String, Value>,
}

impl GraphQLError {
    /// Create a new error with only a message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            locations: Vec::new(),
            path: Vec::new(),
            extensions: OrderedMap::new(),
        }
    }

    /// Attach a source location.
    pub fn with_location(mut self, location: SourceLocation) -> Self {
        self.locations.push(location);
        self
    }

    /// Attach a source location computed from `source` and `span`.
    pub fn with_span(mut self, source: Option<&str>, span: Span) -> Self {
        if let Some(src) = source {
            self.locations.push(SourceLocation::from_span(src, span));
        }
        self
    }

    /// Attach a response path.
    pub fn with_path(mut self, path: Vec<PathSegment>) -> Self {
        self.path = path;
        self
    }

    /// Attach an extension entry.
    pub fn with_extension(mut self, key: impl Into<String>, value: Value) -> Self {
        self.extensions.insert(key.into(), value);
        self
    }

    /// Convert a [`ParseError`] from `artemis-parser` into a [`GraphQLError`].
    pub fn from_parse_error(err: &ParseError) -> Self {
        Self {
            message: err.message.clone(),
            locations: vec![err.location],
            path: Vec::new(),
            extensions: OrderedMap::new(),
        }
    }

    /// Convert this error into its spec-compliant GraphQL JSON [`Value`] representation.
    pub fn to_value(&self) -> Value {
        let mut obj = OrderedMap::with_capacity(4);
        obj.insert("message".to_owned(), Value::String(self.message.clone()));
        if !self.locations.is_empty() {
            let locs = self
                .locations
                .iter()
                .map(|loc| {
                    let mut m = OrderedMap::with_capacity(2);
                    m.insert(
                        "line".to_owned(),
                        Value::Int(i64::try_from(loc.line).unwrap_or(i64::MAX)),
                    );
                    m.insert(
                        "column".to_owned(),
                        Value::Int(i64::try_from(loc.column).unwrap_or(i64::MAX)),
                    );
                    Value::Object(m)
                })
                .collect();
            obj.insert("locations".to_owned(), Value::List(locs));
        }
        if !self.path.is_empty() {
            let path = self
                .path
                .iter()
                .map(|seg| match seg {
                    PathSegment::Field(name) => Value::String(name.clone()),
                    PathSegment::Index(idx) => Value::Int(i64::try_from(*idx).unwrap_or(i64::MAX)),
                })
                .collect();
            obj.insert("path".to_owned(), Value::List(path));
        }
        if !self.extensions.is_empty() {
            obj.insert(
                "extensions".to_owned(),
                Value::Object(self.extensions.clone()),
            );
        }
        Value::Object(obj)
    }

    /// Append this error as compact JSON directly into `sink` without cloning into a [`Value`].
    pub(crate) fn write_json_into<O: crate::value::JsonOut>(
        &self,
        sink: &mut crate::value::JsonSink<'_, O>,
    ) {
        sink.push_str("{\"message\":");
        sink.write_json_string(&self.message);
        if !self.locations.is_empty() {
            sink.push_str(",\"locations\":[");
            for (i, loc) in self.locations.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                sink.push_str("{\"line\":");
                sink.write_usize(loc.line);
                sink.push_str(",\"column\":");
                sink.write_usize(loc.column);
                sink.push_ascii(b'}');
            }
            sink.push_ascii(b']');
        }
        if !self.path.is_empty() {
            sink.push_str(",\"path\":[");
            for (i, seg) in self.path.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                match seg {
                    PathSegment::Field(name) => sink.write_json_string(name),
                    PathSegment::Index(idx) => sink.write_usize(*idx),
                }
            }
            sink.push_ascii(b']');
        }
        if !self.extensions.is_empty() {
            sink.push_str(",\"extensions\":{");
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

impl fmt::Display for GraphQLError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for GraphQLError {}

/// An error returned by a field resolver.
///
/// The executor automatically attaches the field's source location and response
/// path when turning a `FieldError` into a [`GraphQLError`].
#[derive(Debug, Clone, PartialEq)]
pub struct FieldError {
    /// Human-readable error message.
    pub message: String,
    /// Optional structured extensions.
    pub extensions: OrderedMap<String, Value>,
}

impl FieldError {
    /// Create a new field error with a message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            extensions: OrderedMap::new(),
        }
    }

    /// Attach an extension key-value pair.
    pub fn with_extension(mut self, key: impl Into<String>, value: Value) -> Self {
        self.extensions.insert(key.into(), value);
        self
    }

    /// Convert into a [`GraphQLError`] with optional location and response path.
    pub fn into_graphql_error(
        self,
        location: Option<SourceLocation>,
        path: Vec<PathSegment>,
    ) -> GraphQLError {
        let mut locations = Vec::new();
        if let Some(loc) = location {
            locations.push(loc);
        }
        GraphQLError {
            message: self.message,
            locations,
            path,
            extensions: self.extensions,
        }
    }
}

impl fmt::Display for FieldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FieldError {}

impl From<String> for FieldError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<&str> for FieldError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

/// Errors encountered while building or validating a GraphQL [`crate::Schema`].
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaError {
    /// One or more schema validation or SDL build diagnostics.
    pub errors: Vec<GraphQLError>,
}

impl SchemaError {
    /// Create a `SchemaError` containing a single message.
    pub fn single(message: impl Into<String>) -> Self {
        Self {
            errors: vec![GraphQLError::new(message)],
        }
    }

    /// Create a `SchemaError` from a non-empty list of errors.
    pub fn new(errors: Vec<GraphQLError>) -> Self {
        Self { errors }
    }
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, err) in self.errors.iter().enumerate() {
            if i > 0 {
                f.write_str("\n")?;
            }
            f.write_str(&err.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for SchemaError {}

/// Execution-scoped collector for errors that resolvers raise in addition to
/// (or instead of) their own field result.
///
/// The executor owns one sink per execution and exposes it to resolvers via
/// [`crate::ResolveContext::errors`]. A resolver that returns a list can use it
/// to report a per-item failure (for example, one federation entity
/// representation out of a batch) while still returning `null` for that item
/// and real values for its siblings.
#[derive(Debug, Default)]
pub struct ErrorSink<'s> {
    source: Option<&'s str>,
    count: AtomicUsize,
    errors: Mutex<Vec<GraphQLError>>,
}

impl<'s> ErrorSink<'s> {
    /// Create an empty sink. `source` (the request document text) is used to
    /// turn spans into line/column locations.
    pub const fn new(source: Option<&'s str>) -> Self {
        Self {
            source,
            count: AtomicUsize::new(0),
            errors: Mutex::new(Vec::new()),
        }
    }

    /// Record a fully-formed [`GraphQLError`].
    pub fn push(&self, error: GraphQLError) {
        let mut guard = self
            .errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.push(error);
        self.count.store(guard.len(), Ordering::Release);
    }

    /// Record a [`FieldError`] at `path`, located at `span` of the request document.
    pub fn push_field_error(&self, error: FieldError, span: Span, path: Vec<PathSegment>) {
        let location = self.location(span);
        self.push(error.into_graphql_error(location, path));
    }

    /// Translate a request-document span into a line/column location, if the
    /// source text is known.
    pub fn location(&self, span: Span) -> Option<SourceLocation> {
        self.source.map(|s| SourceLocation::from_span(s, span))
    }

    /// Number of errors recorded so far.
    pub fn len(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Lock-free error count for same-thread synchronous phase checks.
    #[inline]
    pub(crate) fn count_fast(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    /// Drain and return all errors recorded at or after index `from`.
    #[cold]
    #[inline(never)]
    pub(crate) fn truncate_and_drain(&self, from: usize) -> Vec<GraphQLError> {
        let mut guard = self
            .errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let drained = if from < guard.len() {
            guard.drain(from..).collect()
        } else {
            Vec::new()
        };
        self.count.store(guard.len(), Ordering::Release);
        drained
    }

    /// Append a batch of previously deferred errors in order.
    #[cold]
    #[inline(never)]
    pub(crate) fn extend(&self, errors: Vec<GraphQLError>) {
        if errors.is_empty() {
            return;
        }
        let mut guard = self
            .errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.extend(errors);
        self.count.store(guard.len(), Ordering::Release);
    }

    /// Return `true` if no errors were recorded.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Consume the sink, returning the recorded errors in insertion order.
    pub fn into_errors(self) -> Vec<GraphQLError> {
        self.errors
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_sink_recovers_after_mutex_poison() {
        let sink = ErrorSink::new(None);
        sink.push(GraphQLError::new("before"));

        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = sink.errors.lock().unwrap();
            panic!("intentional poison");
        }));
        assert!(poisoned.is_err());
        assert!(sink.errors.is_poisoned());

        sink.push(GraphQLError::new("after"));
        assert_eq!(sink.len(), 2);

        sink.extend(vec![GraphQLError::new("ext1"), GraphQLError::new("ext2")]);
        assert_eq!(sink.len(), 4);

        let drained = sink.truncate_and_drain(2);
        let drained_msgs: Vec<&str> = drained.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(drained_msgs, vec!["ext1", "ext2"]);
        assert_eq!(sink.len(), 2);

        let remaining: Vec<String> = sink.into_errors().into_iter().map(|e| e.message).collect();
        assert_eq!(remaining, vec!["before", "after"]);
    }
}
