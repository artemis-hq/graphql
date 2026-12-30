//! Core GraphQL type system, schema validation, document validation,
//! introspection, instrumentation, and runtime-agnostic async execution engine.
//!
//! `artemis-core` is the `graphql-java` analog in the Artemis stack. It stays
//! free of HTTP/framework concerns and async runtime lock-in, exposing a
//! dynamic [`FieldResolver`] interface and an explicit [`BatchDispatcher`] hook
//! for `artemis-dataloader`.
//!
//! [`execute`] answers queries and mutations with one response;
//! [`subscribe`] answers subscriptions with a [`ResponseStream`] of responses,
//! one per source event (see the [`subscription`] module);
//! [`execute_incremental`] answers queries and mutations using `@defer` and
//! `@stream` (opt-in with [`SchemaBuilder::incremental_delivery`]) with a
//! stream of incremental payloads (see the [`incremental`] module).
//!
//! # Example
//!
//! ```
//! use artemis_core::{ExecutionRequest, Schema, SchemaBuilder, Value, execute};
//!
//! let schema = SchemaBuilder::new()
//!     .add_sdl("type Query { hello(name: String = \"world\"): String! }")
//!     .sync_resolver("Query", "hello", |ctx| {
//!         let name = ctx.arg_value("name").and_then(Value::as_str).unwrap_or("world");
//!         Ok(Value::String(format!("Hello, {name}!")))
//!     })
//!     .build()
//!     .expect("valid schema");
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(execute(&schema, ExecutionRequest::new("{ hello(name: \"Artemis\") }")));
//! assert!(response.is_ok());
//! assert_eq!(
//!     response.data.as_ref().unwrap().to_json_string(),
//!     r#"{"hello":"Hello, Artemis!"}"#
//! );
//! ```

pub mod cache;
pub mod cache_control;
pub mod coerce;
mod depth;
pub mod dispatch;
pub mod error;
pub mod executor;
mod fragment_cycles;
pub mod headers;
pub mod incremental;
pub mod instrumentation;
pub mod introspection;
pub mod json;
mod json_scan;
pub mod local_context;
pub mod lookahead;
pub mod map;
pub mod persisted;
pub mod resolver;
pub mod schema_builder;
mod sdl_print;
#[cfg(feature = "serde-json")]
mod serde_json_interop;
pub mod sha256;
mod stream_setup;
mod sub_plan;
pub mod subscription;
pub mod timeout;
pub mod types;
pub mod validation;
pub mod value;

pub use artemis_parser::ParseOptions;
pub use artemis_parser::SourceLocation;
pub use cache::{
    DEFAULT_DOCUMENT_CACHE_MAX_BYTES, DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES,
    DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES, DocumentCache, DocumentCacheConfig, DocumentCacheObserver,
    DocumentCacheStats, DocumentKey,
};
pub use cache_control::{
    CACHE_CONTROL_DIRECTIVE_NAME, CACHE_CONTROL_DIRECTIVE_SDL, CACHE_CONTROL_EXTENSION_KEY,
    CACHE_CONTROL_HEADER_NAME, CacheControlInstrumentation, CacheControlOptions, CacheControlScope,
    CacheHint, CachePolicy,
};
pub use depth::DEFAULT_MAX_DEPTH;
pub use dispatch::BatchDispatcher;
pub use error::{ErrorSink, FieldError, GraphQLError, PathSegment, SchemaError, codes};
pub use executor::{
    DEFAULT_MAX_COMMENTS, DEFAULT_MAX_SOURCE_LENGTH, DEFAULT_MAX_TOKENS, DEFAULT_PARSE_OPTIONS,
    ExecutionRequest, ExecutionResponse, OperationTypes, collect_fields, execute, execute_document,
};
pub use headers::{
    HeaderOp, ResponseHeader, ResponseHeaderSink, ResponseHeaders, ResponseHeadersHandle,
};
pub use incremental::execute_incremental;
pub use instrumentation::{
    ComplexityConfig, ExecuteAction, ExecuteContext, ExecutionId, ExecutionInfo,
    FieldInstrumentationContext, FieldTiming, FieldTimingInstrumentation, FieldWrapContext,
    FieldWrapper, Instrumentation, InstrumentationPhases, MaxComplexityInstrumentation,
    MaxDepthInstrumentation, NextExecute, NextField, NextParse, NextSubscribe, NextValidate,
    ParseContext, ParseResult, RequestAction, RequestContext, RequestEndContext, RequestOutcome,
    SubscribeContext, ValidateContext, ValidateResult, ValidationCacheability,
    compute_document_complexity, compute_query_complexity,
};
pub use json::JsonError;
pub use local_context::{
    LocalContext, LocalContextTree, LocalContextUpdate, ResolvedListBuilder, ResolvedValue,
};
pub use lookahead::{SelectedField, SelectionSetLookahead};
pub use map::OrderedMap;
pub use persisted::{
    APOLLO_MANIFEST_FORMAT, APOLLO_MANIFEST_VERSION, APQ_VERSION, ApqConfig, ManifestError,
    ManifestOperation, OperationManifest, OperationStore, PersistedOperations, StoredOperation,
    TrustedOperationsConfig, persisted_query_not_found_response,
    persisted_query_not_supported_response,
};
pub use resolver::{
    AsyncFnResolver, AsyncScopedResolver, BoxFuture, DetachedCoreFieldResolver,
    DetachedCoreFieldResolverAdapter, FieldResolver, FnTypeResolver, OwnedResolveContext,
    RequestData, ResolveContext, ResolveFuture, ResolveStep, ResolverRegistry, SyncFieldResolver,
    SyncFieldResolverAdapter, SyncResolver, SyncScopedResolver, TypeResolver,
    default_field_resolver, default_type_resolver,
};
pub use schema_builder::{SchemaBuilder, SchemaValidationOptions};
#[cfg(feature = "serde-json")]
pub use serde_json_interop::JsonConversionError;
pub use sha256::{Sha256, sha256, sha256_hex};
pub use subscription::{
    AsyncSubscriber, EventContext, EventScope, EventStream, ResponseStream, Stream, StreamResult,
    SubscribeFuture, SubscriptionResolver, SyncSubscriber, subscribe,
};
pub use timeout::{
    Cancellation, CancelledFuture, TimedOut, TimeoutBudget, TimeoutFuture, Timer,
    is_timeout_response, request_timeout_error, request_timeout_response, resolve_timeout,
};
pub use types::{
    AppliedDirective, BUILTIN_SCALARS, Deprecation, DirectiveDef, DirectiveScope, EnumType,
    EnumValueDef, FieldDef, InputObjectType, InputValueDef, InterfaceType, ObjectType,
    ScalarCoercer, ScalarType, Schema, TypeDef, TypeRef, UnionType, is_builtin_scalar,
    is_introspection_type,
};
pub use validation::{validate, validate_with_source};
pub use value::{ObjectField, TypedObject, Value};
