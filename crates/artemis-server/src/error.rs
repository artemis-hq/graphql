//! Resolver errors and their mapping to GraphQL errors.
//!
//! Resolvers registered through [`crate::ServerBuilder`] return
//! [`Result<T, Error>`](Result). [`Error`] has two flavours:
//!
//! - **public** errors ([`Error::new`]) are meant for the client: their
//!   message and extensions are sent as they are;
//! - **internal** errors wrap any [`std::error::Error`] (`?` converts them
//!   automatically). Their text can contain implementation details (SQL,
//!   hostnames, file paths), so by default the client only sees
//!   `"Internal server error"` with `extensions.code =
//!   "INTERNAL_SERVER_ERROR"`.
//!
//! Internal errors are turned into GraphQL errors by the server's
//! [`ErrorPolicy`], which tries, for the error and then each error in its
//! [`source`](std::error::Error::source) chain:
//!
//! 1. [`FieldError`] and [`GraphQLError`] values (already GraphQL errors, so
//!    they stay public);
//! 2. the mappers registered with [`crate::ServerBuilder::map_error_impl`]
//!    (for types implementing [`ToFieldError`]) and
//!    [`crate::ServerBuilder::map_error`] (a closure, for types you do not
//!    own);
//!
//! and otherwise reports the error to the
//! [`on_internal_error`](crate::ServerBuilder::on_internal_error) hook and
//! delegates to
//! [`fallback_error_mapper`](crate::ServerBuilder::fallback_error_mapper) — or
//! sends the generic message (or the error's `Display` text when
//! [`expose_internal_errors`](crate::ServerBuilder::expose_internal_errors) is
//! on, useful in development) with `extensions.code = "INTERNAL_SERVER_ERROR"`.
//!
//! Finally, any [`transform_field_error`](crate::ServerBuilder::transform_field_error)
//! hooks run in registration order on every [`FieldError`] the policy produces,
//! along with its [`ErrorOrigin`].

use std::any::TypeId;
use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use artemis_core::{FieldError, GraphQLError, OrderedMap, Value};

/// Well-known values for `extensions.code`.
pub mod codes {
    pub use artemis_core::codes::*;
    /// An unexpected server-side failure (the default for internal errors).
    pub const INTERNAL_SERVER_ERROR: &str = "INTERNAL_SERVER_ERROR";
    /// The request's input (arguments, representations) is invalid.
    pub const BAD_USER_INPUT: &str = "BAD_USER_INPUT";
    /// The requested object does not exist.
    pub const NOT_FOUND: &str = "NOT_FOUND";
    /// The request is not authenticated.
    pub const UNAUTHENTICATED: &str = "UNAUTHENTICATED";
    /// The caller may not perform this operation.
    pub const FORBIDDEN: &str = "FORBIDDEN";
}

/// The message clients see for an unmapped internal error.
pub const INTERNAL_ERROR_MESSAGE: &str = "Internal server error";

/// `Result` with [`Error`] as the default error type.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// An error returned by a resolver, entity resolver, or scalar.
///
/// See [`ErrorPolicy`] for how errors reach clients.
///
/// `Error` deliberately does not implement [`std::error::Error`], so that
/// every `std::error::Error` converts into it with `?`.
pub struct Error {
    inner: Box<dyn ErrorInner>,
}

trait ErrorInner: Send + Sync {
    fn is_internal(&self) -> bool;
    fn as_std_error(&self) -> Option<&(dyn StdError + 'static)>;
    fn add_extension(&mut self, key: String, value: Value);
    fn message(&self) -> String;
    /// Which input field failed to convert, when known.
    fn input_fault(&self) -> Option<&InputFault> {
        None
    }
    fn fmt_debug(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;
    fn fmt_display(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;
    fn into_field_error(self: Box<Self>, policy: &ErrorPolicy) -> (FieldError, ErrorOrigin);
}

struct PublicError(FieldError);

impl ErrorInner for PublicError {
    fn is_internal(&self) -> bool {
        false
    }

    fn as_std_error(&self) -> Option<&(dyn StdError + 'static)> {
        None
    }

    fn add_extension(&mut self, key: String, value: Value) {
        self.0.extensions.insert(key, value);
    }

    fn message(&self) -> String {
        self.0.message.clone()
    }

    fn fmt_debug(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Error::Public").field(&self.0).finish()
    }

    fn fmt_display(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }

    fn into_field_error(self: Box<Self>, _policy: &ErrorPolicy) -> (FieldError, ErrorOrigin) {
        (self.0, ErrorOrigin::Public)
    }
}

/// Which field of an input value failed to convert, with a path relative to
/// that value (`"region.code"`).
///
/// Carried next to the rendered message so an outer converter can re-root the
/// path without parsing text, which may come from user code.
#[derive(Debug)]
pub(crate) enum InputFault {
    Missing { path: String },
    Invalid { path: String, message: String },
}

impl InputFault {
    /// The fault of converting `field` when that conversion failed with `error`.
    #[cold]
    pub(crate) fn at_field(field: &str, error: &Error) -> Self {
        match error.inner.input_fault() {
            Some(Self::Missing { path }) => Self::Missing {
                path: format!("{field}.{path}"),
            },
            Some(Self::Invalid { path, message }) => Self::Invalid {
                path: format!("{field}.{path}"),
                message: message.clone(),
            },
            None => Self::Invalid {
                path: field.to_owned(),
                message: error.message(),
            },
        }
    }
}

/// A public `BAD_USER_INPUT` error that knows which input field failed.
struct InputError {
    error: PublicError,
    fault: InputFault,
}

impl ErrorInner for InputError {
    fn is_internal(&self) -> bool {
        self.error.is_internal()
    }

    fn as_std_error(&self) -> Option<&(dyn StdError + 'static)> {
        self.error.as_std_error()
    }

    fn add_extension(&mut self, key: String, value: Value) {
        self.error.add_extension(key, value);
    }

    fn message(&self) -> String {
        self.error.message()
    }

    fn input_fault(&self) -> Option<&InputFault> {
        Some(&self.fault)
    }

    fn fmt_debug(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt_debug(f)
    }

    fn fmt_display(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt_display(f)
    }

    fn into_field_error(self: Box<Self>, _policy: &ErrorPolicy) -> (FieldError, ErrorOrigin) {
        (self.error.0, ErrorOrigin::Public)
    }
}

struct InternalError<E> {
    error: E,
    extensions: Option<Box<OrderedMap<String, Value>>>,
}

impl<E: StdError + Send + Sync + 'static> ErrorInner for InternalError<E> {
    fn is_internal(&self) -> bool {
        true
    }

    fn as_std_error(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.error)
    }

    fn add_extension(&mut self, key: String, value: Value) {
        self.extensions
            .get_or_insert_with(|| Box::new(OrderedMap::new()))
            .insert(key, value);
    }

    fn message(&self) -> String {
        self.error.to_string()
    }

    fn fmt_debug(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let empty = OrderedMap::new();
        let extensions = self.extensions.as_deref().unwrap_or(&empty);
        f.debug_struct("Error::Internal")
            .field("error", &&self.error)
            .field("extensions", extensions)
            .finish()
    }

    fn fmt_display(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }

    fn into_field_error(mut self: Box<Self>, policy: &ErrorPolicy) -> (FieldError, ErrorOrigin) {
        let (mut out, origin) = policy.map_internal(TypeId::of::<E>(), &self.error);
        if let Some(extensions) = self.extensions.take() {
            for (k, v) in *extensions {
                out.extensions.insert(k, v);
            }
        }
        (out, origin)
    }
}

impl Error {
    /// A public error: `message` is sent to the client.
    pub fn new(message: impl Into<String>) -> Self {
        Self::public(FieldError::new(message))
    }

    /// A public error from a prepared [`FieldError`].
    pub fn public(error: FieldError) -> Self {
        Self {
            inner: Box::new(PublicError(error)),
        }
    }

    /// A public `BAD_USER_INPUT` error for an input field that failed to
    /// convert.
    pub(crate) fn input(message: String, fault: InputFault) -> Self {
        Self {
            inner: Box::new(InputError {
                error: PublicError(FieldError::new(message)),
                fault,
            }),
        }
        .with_code(codes::BAD_USER_INPUT)
    }

    /// An internal error. Its text is hidden from clients unless a mapper
    /// claims it or internal errors are exposed.
    #[inline]
    pub fn internal(error: impl StdError + Send + Sync + 'static) -> Self {
        Self {
            inner: Box::new(InternalError {
                error,
                extensions: None,
            }),
        }
    }

    /// An internal error from a message (hidden from clients like any
    /// internal error).
    pub fn internal_message(message: impl Into<String>) -> Self {
        Self::internal(MessageError(message.into()))
    }

    /// Set `extensions.code`.
    pub fn with_code(self, code: impl Into<String>) -> Self {
        self.with_extension("code", Value::String(code.into()))
    }

    /// Add an extension entry. On an internal error it is sent even when the
    /// message is hidden, and overrides what a mapper produced for that key.
    pub fn with_extension(mut self, key: impl Into<String>, value: Value) -> Self {
        self.inner.add_extension(key.into(), value);
        self
    }

    /// `true` for an internal error.
    pub fn is_internal(&self) -> bool {
        self.inner.is_internal()
    }

    /// The wrapped internal error, if it is an `E`.
    pub fn downcast_ref<E: StdError + 'static>(&self) -> Option<&E> {
        self.inner.as_std_error()?.downcast_ref::<E>()
    }

    /// The error text (for an internal error, the wrapped error's `Display`
    /// text — not what the client sees).
    pub fn message(&self) -> String {
        self.inner.message()
    }
}

impl<E: StdError + Send + Sync + 'static> From<E> for Error {
    #[inline]
    fn from(error: E) -> Self {
        Self::internal(error)
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_debug(f)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_display(f)
    }
}

/// A plain-message internal error (see [`Error::internal_message`]).
#[derive(Debug, Clone)]
struct MessageError(String);

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for MessageError {}

/// Implemented by your error types to choose their GraphQL representation.
///
/// Register the type with [`crate::ServerBuilder::map_error_impl`]; resolvers can
/// then return it with `?` and clients see what `to_field_error` produces,
/// wherever it appears in the error's source chain.
///
/// ```
/// use artemis_core::{FieldError, Value};
/// use artemis_server::ToFieldError;
///
/// #[derive(Debug)]
/// enum ShopError {
///     OutOfStock(String),
/// }
/// # impl std::fmt::Display for ShopError {
/// #     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
/// # }
/// # impl std::error::Error for ShopError {}
///
/// impl ToFieldError for ShopError {
///     fn to_field_error(&self) -> FieldError {
///         match self {
///             ShopError::OutOfStock(sku) => FieldError::new(format!("{sku} is out of stock"))
///                 .with_extension("code", Value::from("OUT_OF_STOCK")),
///         }
///     }
/// }
/// ```
pub trait ToFieldError: StdError + Send + Sync + 'static {
    /// The GraphQL error clients see for `self`.
    fn to_field_error(&self) -> FieldError;
}

/// Context passed to a [`FallbackErrorMapper`] (registered via
/// [`crate::ServerBuilder::fallback_error_mapper`]) when no per-type mapper
/// claimed an internal error.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct UnmappedErrorContext<'a> {
    /// The top-level internal error that no mapper claimed.
    pub error: &'a (dyn StdError + 'static),
    /// Whether [`crate::ServerBuilder::expose_internal_errors`] is enabled.
    pub expose_internal_errors: bool,
}

/// Metadata describing how a [`FieldError`] originated before post-processing
/// by [`crate::ServerBuilder::transform_field_error`] hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorOrigin {
    /// Created as a public error ([`Error::new`] or [`Error::public`]),
    /// including those `artemis-server` creates itself, such as invalid
    /// arguments or an entity representation without its key fields.
    Public,
    /// Mapped from an internal error via [`FieldError`] / [`GraphQLError`] in
    /// the source chain or a registered [`crate::ServerBuilder::map_error`] /
    /// [`crate::ServerBuilder::map_error_impl`].
    Mapped,
    /// Produced by the fallback mapper (or default internal error) for an
    /// unmapped internal error.
    UnmappedInternal,
}

/// Callback invoked with each unmapped internal error (see
/// [`crate::ServerBuilder::on_internal_error`]).
pub type InternalErrorHook = dyn Fn(&(dyn StdError + 'static)) + Send + Sync;

/// Callback invoked to construct the client-facing [`FieldError`] for an
/// unmapped internal error (see
/// [`crate::ServerBuilder::fallback_error_mapper`]).
pub type FallbackErrorMapper = dyn Fn(&UnmappedErrorContext<'_>) -> FieldError + Send + Sync;

/// Callback invoked to inspect or transform every [`FieldError`] an
/// [`ErrorPolicy`] produces (see
/// [`crate::ServerBuilder::transform_field_error`]).
pub type FieldErrorTransformer = dyn Fn(&mut FieldError, ErrorOrigin) + Send + Sync;

pub(crate) type MapperFn = dyn Fn(&(dyn StdError + 'static)) -> Option<FieldError> + Send + Sync;

#[derive(Clone)]
pub(crate) struct RegisteredMapper {
    pub(crate) type_id: TypeId,
    pub(crate) map: Arc<MapperFn>,
}

/// How a server turns [`Error`]s into GraphQL errors. Built by
/// [`crate::ServerBuilder`].
///
/// Public errors ([`Error::new`]) are sent as they are. For an internal
/// error, the policy tries the error and then each error in its
/// [`source`](std::error::Error::source) chain: [`FieldError`] and
/// [`GraphQLError`] values stay public, then the mappers registered with
/// [`crate::ServerBuilder::map_error_impl`] and
/// [`crate::ServerBuilder::map_error`] apply. An error nothing claims goes to
/// [`crate::ServerBuilder::on_internal_error`] and then to
/// [`crate::ServerBuilder::fallback_error_mapper`] if set; otherwise it
/// reaches the client as `"Internal server error"` (code
/// `INTERNAL_SERVER_ERROR`), unless
/// [`crate::ServerBuilder::expose_internal_errors`] is on. Finally, any
/// [`crate::ServerBuilder::transform_field_error`] hooks run in registration
/// order on the resulting [`FieldError`].
#[derive(Clone, Default)]
pub struct ErrorPolicy {
    mappers: Vec<RegisteredMapper>,
    expose_internal: bool,
    hook: Option<Arc<InternalErrorHook>>,
    fallback: Option<Arc<FallbackErrorMapper>>,
    transformers: Vec<Arc<FieldErrorTransformer>>,
}

impl fmt::Debug for ErrorPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ErrorPolicy")
            .field("mappers", &self.mappers.len())
            .field("expose_internal", &self.expose_internal)
            .field("hook", &self.hook.is_some())
            .field("fallback", &self.fallback.is_some())
            .field("transformers", &self.transformers.len())
            .finish()
    }
}

impl ErrorPolicy {
    pub(crate) fn new(
        mappers: Vec<RegisteredMapper>,
        expose_internal: bool,
        hook: Option<Arc<InternalErrorHook>>,
        fallback: Option<Arc<FallbackErrorMapper>>,
        transformers: Vec<Arc<FieldErrorTransformer>>,
    ) -> Self {
        Self {
            mappers,
            expose_internal,
            hook,
            fallback,
            transformers,
        }
    }

    /// `true` if internal error messages are sent to clients.
    pub const fn exposes_internal_errors(&self) -> bool {
        self.expose_internal
    }

    /// Apply registered post-mapping transformers in registration order.
    #[inline]
    pub(crate) fn apply_transformers(
        &self,
        mut error: FieldError,
        origin: ErrorOrigin,
    ) -> FieldError {
        for transformer in &self.transformers {
            transformer(&mut error, origin);
        }
        error
    }

    /// Turn `error` into the [`FieldError`] clients see.
    pub fn map(&self, error: Error) -> FieldError {
        let (out, origin) = error.inner.into_field_error(self);
        self.apply_transformers(out, origin)
    }

    fn map_internal(
        &self,
        top_type_id: TypeId,
        error: &(dyn StdError + 'static),
    ) -> (FieldError, ErrorOrigin) {
        // Fast path for the top-level error using its stored `TypeId`: avoids
        // `downcast_ref` virtual calls on `FieldError`, `GraphQLError`, and
        // non-matching mappers.
        if top_type_id == TypeId::of::<FieldError>() {
            if let Some(fe) = error.downcast_ref::<FieldError>() {
                return (fe.clone(), ErrorOrigin::Mapped);
            }
        } else if top_type_id == TypeId::of::<GraphQLError>() {
            if let Some(ge) = error.downcast_ref::<GraphQLError>() {
                return (
                    FieldError {
                        message: ge.message.clone(),
                        extensions: ge.extensions.clone(),
                    },
                    ErrorOrigin::Mapped,
                );
            }
        } else {
            for mapper in &self.mappers {
                if mapper.type_id == top_type_id
                    && let Some(fe) = (mapper.map)(error)
                {
                    return (fe, ErrorOrigin::Mapped);
                }
            }
        }

        let mut current = error.source();
        while let Some(e) = current {
            if let Some(fe) = e.downcast_ref::<FieldError>() {
                return (fe.clone(), ErrorOrigin::Mapped);
            }
            if let Some(ge) = e.downcast_ref::<GraphQLError>() {
                return (
                    FieldError {
                        message: ge.message.clone(),
                        extensions: ge.extensions.clone(),
                    },
                    ErrorOrigin::Mapped,
                );
            }
            for mapper in &self.mappers {
                if let Some(fe) = (mapper.map)(e) {
                    return (fe, ErrorOrigin::Mapped);
                }
            }
            current = e.source();
        }
        if let Some(hook) = &self.hook {
            hook(error);
        }
        let fe = if let Some(fallback) = &self.fallback {
            fallback(&UnmappedErrorContext {
                error,
                expose_internal_errors: self.expose_internal,
            })
        } else {
            let message = if self.expose_internal {
                error.to_string()
            } else {
                INTERNAL_ERROR_MESSAGE.to_owned()
            };
            FieldError::new(message).with_extension(
                "code",
                Value::String(codes::INTERNAL_SERVER_ERROR.to_owned()),
            )
        };
        (fe, ErrorOrigin::UnmappedInternal)
    }
}

/// A mapper for `E` built from a closure.
pub(crate) fn mapper_for<E, F>(f: F) -> RegisteredMapper
where
    E: StdError + 'static,
    F: Fn(&E) -> FieldError + Send + Sync + 'static,
{
    RegisteredMapper {
        type_id: TypeId::of::<E>(),
        map: Arc::new(move |e: &(dyn StdError + 'static)| e.downcast_ref::<E>().map(&f)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[derive(Debug)]
    struct RootCause(&'static str);

    impl fmt::Display for RootCause {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl StdError for RootCause {}

    #[derive(Debug)]
    struct MappedCause(&'static str);

    impl fmt::Display for MappedCause {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl StdError for MappedCause {}

    impl ToFieldError for MappedCause {
        fn to_field_error(&self) -> FieldError {
            FieldError::new(format!("mapped: {}", self.0))
                .with_extension("code", Value::from("MAPPED"))
        }
    }

    #[derive(Debug)]
    struct Wrapper<E>(E);

    impl<E: fmt::Display> fmt::Display for Wrapper<E> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "wrapped: {}", self.0)
        }
    }

    impl<E: StdError + 'static> StdError for Wrapper<E> {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            Some(&self.0)
        }
    }

    fn origin_label(origin: ErrorOrigin) -> &'static str {
        match origin {
            ErrorOrigin::Public => "public",
            ErrorOrigin::Mapped => "mapped",
            ErrorOrigin::UnmappedInternal => "unmapped",
        }
    }

    #[test]
    fn default_policy_preserves_behavior_and_debug_format() {
        let policy = ErrorPolicy::default();
        assert!(!policy.exposes_internal_errors());
        assert_eq!(
            format!("{policy:?}"),
            "ErrorPolicy { mappers: 0, expose_internal: false, hook: false, fallback: false, transformers: 0 }"
        );

        let public = policy.map(Error::new("hello").with_code("HELLO"));
        assert_eq!(public.message, "hello");
        assert_eq!(public.extensions.get("code"), Some(&Value::from("HELLO")));

        let mapped = policy.map(Error::internal(FieldError::new("already public")));
        assert_eq!(mapped.message, "already public");

        let internal = policy.map(Error::internal(RootCause("secret")));
        assert_eq!(internal.message, INTERNAL_ERROR_MESSAGE);
        assert_eq!(
            internal.extensions.get("code"),
            Some(&Value::from(codes::INTERNAL_SERVER_ERROR))
        );
        assert_eq!(internal.extensions.len(), 1);
    }

    #[test]
    fn fallback_mapper_receives_context_runs_after_hook_and_allows_throw_site_override() {
        for expose in [false, true] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let hook_events = Arc::clone(&events);
            let fb_events = Arc::clone(&events);
            let hook: Arc<InternalErrorHook> = Arc::new(move |e| {
                hook_events.lock().unwrap().push(format!("hook:{e}"));
            });
            let fallback: Arc<FallbackErrorMapper> = Arc::new(move |ctx| {
                assert_eq!(ctx.expose_internal_errors, expose);
                let downcast_ok = ctx.error.is::<Wrapper<RootCause>>();
                let source_text = ctx.error.source().map(ToString::to_string);
                assert!(downcast_ok, "expected top-level Wrapper<RootCause>");
                assert_eq!(source_text.as_deref(), Some("db password"));
                fb_events.lock().unwrap().push(format!(
                    "fallback:{}:{}",
                    ctx.error, ctx.expose_internal_errors
                ));
                // Deliberately omit `extensions.code` to confirm none is forced.
                let message = if ctx.expose_internal_errors {
                    ctx.error.to_string()
                } else {
                    "Service unavailable".to_owned()
                };
                FieldError::new(message).with_extension("errorType", Value::from("UNAVAILABLE"))
            });
            let policy =
                ErrorPolicy::new(Vec::new(), expose, Some(hook), Some(fallback), Vec::new());

            assert_eq!(
                format!("{policy:?}"),
                format!(
                    "ErrorPolicy {{ mappers: 0, expose_internal: {expose}, hook: true, fallback: true, transformers: 0 }}"
                )
            );

            let out = policy.map(
                Error::internal(Wrapper(RootCause("db password")))
                    .with_extension("errorType", Value::from("OVERRIDDEN"))
                    .with_extension("retryable", Value::Boolean(true)),
            );
            let expected_msg = if expose {
                "wrapped: db password"
            } else {
                "Service unavailable"
            };
            assert_eq!(out.message, expected_msg);
            assert_eq!(out.extensions.get("code"), None);
            assert_eq!(
                out.extensions.get("errorType"),
                Some(&Value::from("OVERRIDDEN"))
            );
            assert_eq!(out.extensions.get("retryable"), Some(&Value::Boolean(true)));
            assert_eq!(
                *events.lock().unwrap(),
                [
                    "hook:wrapped: db password".to_owned(),
                    format!("fallback:wrapped: db password:{expose}"),
                ]
            );
        }
    }

    #[test]
    fn mapped_and_source_chain_errors_bypass_hook_and_fallback() {
        let hook_calls = Arc::new(Mutex::new(0usize));
        let fallback_calls = Arc::new(Mutex::new(0usize));
        let origins = Arc::new(Mutex::new(Vec::new()));

        let hc = Arc::clone(&hook_calls);
        let fc = Arc::clone(&fallback_calls);
        let oc = Arc::clone(&origins);

        let policy = ErrorPolicy::new(
            vec![mapper_for(|e: &MappedCause| e.to_field_error())],
            false,
            Some(Arc::new(move |_| *hc.lock().unwrap() += 1)),
            Some(Arc::new(move |_| {
                *fc.lock().unwrap() += 1;
                FieldError::new("fallback")
            })),
            vec![Arc::new(move |err, origin| {
                oc.lock().unwrap().push(origin_label(origin));
                err.extensions
                    .insert("origin".to_owned(), Value::from(origin_label(origin)));
            })],
        );

        let cases = [
            Error::internal(FieldError::new("top fe")),
            Error::internal(GraphQLError::new("top gql")),
            Error::internal(MappedCause("top mapped")),
            Error::internal(Wrapper(FieldError::new("src fe"))),
            Error::internal(Wrapper(GraphQLError::new("src gql"))),
            Error::internal(Wrapper(MappedCause("src mapped"))),
        ];
        for err in cases {
            let out = policy.map(err);
            assert_eq!(out.extensions.get("origin"), Some(&Value::from("mapped")));
        }
        assert_eq!(*hook_calls.lock().unwrap(), 0);
        assert_eq!(*fallback_calls.lock().unwrap(), 0);
        assert_eq!(
            *origins.lock().unwrap(),
            ["mapped", "mapped", "mapped", "mapped", "mapped", "mapped"]
        );
    }

    #[test]
    fn transformers_run_in_order_for_all_origins_after_throw_site_extensions() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let l1 = Arc::clone(&log);
        let l2 = Arc::clone(&log);

        let t1: Arc<FieldErrorTransformer> = Arc::new(move |err, origin| {
            let seen_secret = err.extensions.contains_key("secret");
            l1.lock()
                .unwrap()
                .push(format!("t1:{}:secret={seen_secret}", origin_label(origin)));
            if !err.extensions.contains_key("code") {
                err.extensions
                    .insert("code".to_owned(), Value::from("DEFAULT_CODE"));
            }
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_label(origin)));
        });
        let t2: Arc<FieldErrorTransformer> = Arc::new(move |err, origin| {
            l2.lock()
                .unwrap()
                .push(format!("t2:{}", origin_label(origin)));
            err.extensions.shift_remove("secret");
            err.extensions
                .insert("step".to_owned(), Value::from("second"));
        });

        let policy = ErrorPolicy::new(
            vec![mapper_for(|e: &MappedCause| e.to_field_error())],
            false,
            None,
            Some(Arc::new(|_| FieldError::new("custom fallback"))),
            vec![t1, t2],
        );

        let public_new = policy.map(Error::new("pub").with_extension("secret", Value::from("x")));
        assert_eq!(
            public_new.extensions.get("code"),
            Some(&Value::from("DEFAULT_CODE"))
        );
        assert_eq!(
            public_new.extensions.get("origin"),
            Some(&Value::from("public"))
        );
        assert_eq!(public_new.extensions.get("secret"), None);
        assert_eq!(
            public_new.extensions.get("step"),
            Some(&Value::from("second"))
        );

        let public_fe = policy.map(Error::public(
            FieldError::new("pub fe").with_extension("code", Value::from("KEEP")),
        ));
        assert_eq!(public_fe.extensions.get("code"), Some(&Value::from("KEEP")));
        assert_eq!(
            public_fe.extensions.get("origin"),
            Some(&Value::from("public"))
        );

        let mapped = policy
            .map(Error::internal(MappedCause("m")).with_extension("secret", Value::from("y")));
        assert_eq!(mapped.extensions.get("code"), Some(&Value::from("MAPPED")));
        assert_eq!(
            mapped.extensions.get("origin"),
            Some(&Value::from("mapped"))
        );
        assert_eq!(mapped.extensions.get("secret"), None);

        let unmapped =
            policy.map(Error::internal(RootCause("u")).with_extension("secret", Value::from("z")));
        assert_eq!(unmapped.message, "custom fallback");
        assert_eq!(
            unmapped.extensions.get("code"),
            Some(&Value::from("DEFAULT_CODE"))
        );
        assert_eq!(
            unmapped.extensions.get("origin"),
            Some(&Value::from("unmapped"))
        );
        assert_eq!(unmapped.extensions.get("secret"), None);

        assert_eq!(
            *log.lock().unwrap(),
            [
                "t1:public:secret=true",
                "t2:public",
                "t1:public:secret=false",
                "t2:public",
                "t1:mapped:secret=true",
                "t2:mapped",
                "t1:unmapped:secret=true",
                "t2:unmapped",
            ]
        );
    }
}
