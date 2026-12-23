//! Shared GraphQL server runtime for Artemis (the DGS / Spring GraphQL
//! analog).
//!
//! The SDL is the source of truth. A [`ServerBuilder`] loads it (strings,
//! files, directories), and you register code against its type and field
//! names: field resolvers, type resolvers, custom scalars, directive
//! wirings, federation entity resolvers, dataloaders, application data and
//! error mappers. [`ServerBuilder::build`] checks every registration
//! against the schema and fails at startup — listing every problem at once
//! — when a resolver names a type or field that does not exist, when a
//! field that needs a resolver has none (see [`Requirements`]),
//! when something is registered twice, or when a federation entity has no
//! entity resolver.
//!
//! The resulting [`Server`] executes transport-independent [`Request`]s:
//!
//! - **Context, typed outputs and DI.** Resolvers receive a [`Ctx`]: typed
//!   arguments ([`Ctx::arg`]), typed parents ([`Ctx::parent`],
//!   [`Ctx::parent_arc`] for structs implementing [`TypedObject`], e.g. via
//!   `artemis-schema-first`'s `#[derive(SimpleObject)]`, or [`Ctx::parent_field`]
//!   / [`Ctx::parent_field_ref`] for dynamic `Value::Object`s), application data
//!   registered once ([`ServerBuilder::app_data`]) and request data attached by
//!   the transport ([`Request::data`]), both looked up by type
//!   ([`Ctx::data`]).
//! - **Dataloaders.** Loaders are registered once ([`ServerBuilder::loader`])
//!   and created fresh for every request; `artemis-core`'s executor
//!   dispatches them through its batch-dispatch hook whenever the current
//!   level of resolvers has yielded, so an N+1 query becomes one batch per
//!   level — no timers.
//! - **Federation.** When the SDL is a federation subgraph (it links the
//!   federation spec, or uses `@key`), the schema is built by
//!   `artemis-federation` and entity resolvers registered with
//!   [`ServerBuilder::entity`], [`ServerBuilder::entity_batch`], or
//!   [`ServerBuilder::entity_loader`] / [`ServerBuilder::entity_loader_with_key`]
//!   (backed by a dataloader) serve `_entities`. Plain schemas work the same way without it.
//! - **Subscriptions.** A subscription field gets a *subscribe resolver*
//!   ([`ServerBuilder::subscription`]) returning a stream of events, and
//!   optionally an event resolver ([`ServerBuilder::subscription_event`])
//!   mapping each event; [`Server::subscribe`] returns a [`ResponseStream`]
//!   of one response per event, executed like a query with fresh
//!   dataloaders per event. [`Server::execute`] answers a subscription
//!   operation with a request error. Transports (WebSocket, SSE) drive the
//!   response stream and close it by dropping it.
//! - **Incremental delivery.** With
//!   [`ServerBuilder::incremental_delivery`] (off by default), `@defer` and
//!   `@stream` exist and [`Server::execute_incremental`] answers with the
//!   initial result and then one payload per batch of deferred fragments
//!   and streamed items; list fields returning a [`stream::Stream`] from
//!   [`ServerBuilder::query`], [`ServerBuilder::mutation`], or
//!   [`ServerBuilder::resolver`] produce their items as a stream.
//! - **Errors.** Resolvers return [`Result<T, Error>`](Error); internal
//!   errors are hidden from clients unless mapped ([`ToFieldError`],
//!   [`ServerBuilder::map_error`], [`ServerBuilder::map_error_impl`]) or
//!   explicitly exposed.
//!
//! Everything is plain method calls — no macros are needed. Front-end
//! crates such as `artemis-schema-first` (proc macros with compile-time
//! SDL checks), `artemis-codegenerator` (`build.rs` code generation) and
//! `artemis-code-first` generate these same [`ServerBuilder`] calls. Group
//! registrations with [`Registration`] and apply them with
//! [`ServerBuilder::register`]. The crate depends on no async runtime and
//! knows nothing about HTTP.
//!
//! # Built-in scalar mapping
//!
//! Every tier uses the same Rust scalar conversions from this crate
//! ([`FromValue`], [`IntoValue`], [`AsFieldValue`], [`TakeFieldValue`]):
//!
//! | GraphQL scalar | Accepted Rust types | Notes |
//! |---|---|---|
//! | `Boolean` | `bool` | |
//! | `Int` | `i32`, `i64`, `u32`, `u64`, `usize` | 32-bit signed range; negative inputs for unsigned types fail with `BAD_USER_INPUT` (`expected non-negative Int, found Int`), and out-of-range outputs fail leaf serialization (`Int cannot represent non 32-bit signed integer value: <n>`) identically in every tier |
//! | `Float` | `f64` | |
//! | `String` | `String`, `&str`, `Cow<'_, str>` | `&str` via [`FromValueRef`] for zero-copy reads |
//! | `ID` | [`Id`], `String` | [`Id`] is zero-overhead over `String` (re-exported from `artemis-code-first`); accepts string and integer inputs |
//!
//! # Example
//!
//! ```
//! use std::collections::HashMap;
//! use std::future::Future;
//!
//! use artemis_dataloader::BatchLoader;
//! use artemis_server::{Request, Server, Value};
//!
//! #[derive(Clone)]
//! struct AuthorLoader;
//!
//! impl BatchLoader for AuthorLoader {
//!     type Key = i64;
//!     type Value = Value;
//!     type Error = std::convert::Infallible;
//!     fn load_batch(&self, ids: &[i64]) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
//!         let found = ids.iter().map(|&id| (id, Value::object([("name", Value::from(format!("Author {id}")))])));
//!         std::future::ready(Ok(found.collect()))
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl(r#"
//!         type Query { books: [Book!]! }
//!         type Book { title: String! authorId: Int! author: Author! }
//!         type Author { name: String! }
//!     "#)
//!     .loader(AuthorLoader)
//!     .query("books", |_ctx| {
//!         Ok((1..=3_i64)
//!             .map(|i| Value::object([("title", Value::from(format!("Book {i}"))), ("authorId", Value::Int(i % 2))]))
//!             .collect::<Vec<_>>())
//!     })
//!     .resolver("Book", "author", |ctx| {
//!         let loader = ctx.loader::<AuthorLoader>()?;
//!         let id = ctx.parent_field::<i64>("authorId")?;
//!         Ok(async move { Ok(loader.load(id).await?.unwrap_or(Value::Null)) })
//!     })
//!     .build()
//!     .expect("valid server");
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(server.execute(Request::new("{ books { title author { name } } }")));
//! assert!(response.errors.is_empty(), "{:?}", response.errors);
//! ```

mod builder;
mod composite;
mod context;
mod diagnostics;
mod directive;
mod entity;
mod error;
mod handler;
mod id;
mod join;
mod lifecycle;
mod loaders;
mod local;
mod pipeline;
mod registration;
mod resolver;
pub mod scalar;
pub mod schema;
mod scope;
mod sdl;
mod server;
mod subscription;
mod value;

#[cfg(feature = "serde-json")]
pub use artemis_core::JsonConversionError;
pub use artemis_core::{
    APOLLO_MANIFEST_FORMAT, APOLLO_MANIFEST_VERSION, APQ_VERSION, AppliedDirective, ApqConfig,
    BatchDispatcher, CACHE_CONTROL_DIRECTIVE_NAME, CACHE_CONTROL_DIRECTIVE_SDL,
    CACHE_CONTROL_EXTENSION_KEY, CACHE_CONTROL_HEADER_NAME, CacheControlInstrumentation,
    CacheControlOptions, CacheControlScope, CacheHint, CachePolicy, Cancellation, CancelledFuture,
    DEFAULT_DOCUMENT_CACHE_MAX_BYTES, DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES,
    DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES, DEFAULT_MAX_COMMENTS, DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_SOURCE_LENGTH, DEFAULT_MAX_TOKENS, DEFAULT_PARSE_OPTIONS, DocumentCache,
    DocumentCacheConfig, DocumentCacheObserver, DocumentCacheStats, DocumentKey, FieldDef,
    FieldError, HeaderOp, LocalContext, LocalContextTree, LocalContextUpdate, ManifestError,
    ManifestOperation, ObjectField, ObjectType, OperationManifest, OperationStore, OperationTypes,
    OrderedMap, ParseOptions, PathSegment, PersistedOperations, RequestData, RequestOutcome,
    ResolvedValue, ResponseHeader, ResponseHeaderSink, ResponseHeaders, ResponseHeadersHandle,
    ScalarCoercer, Schema, SchemaValidationOptions, SelectedField, SelectionSetLookahead, Sha256,
    StoredOperation, Timer, TrustedOperationsConfig, TypeDef, TypeRef, TypedObject, Value,
    is_timeout_response, persisted_query_not_found_response,
    persisted_query_not_supported_response, request_timeout_error, request_timeout_response,
    sha256, sha256_hex,
};
pub use artemis_dataloader::LoaderRegistry;
pub use artemis_federation::{
    FEDERATED_TRACING_EXTENSION_KEY, FEDERATED_TRACING_HEADER_NAME, FEDERATED_TRACING_HEADER_VALUE,
    FederatedTracingErrorPolicy, FederatedTracingInstrumentation, FederatedTracingOptions,
    FederatedTracingRequest, Ftv1DecodeError, Ftv1Error, Ftv1Location, Ftv1Node, Ftv1NodeId,
    Ftv1Timestamp, Ftv1Trace, Representation, decode_ftv1, decode_ftv1_bytes,
};
pub use builder::{FederationMode, FilteredRequirements, Requirements, ServerBuilder};
pub use composite::CompositeDispatcher;
pub use context::{ContextData, Ctx, EntityCtx, FromCtx, FromEntityCtx, LoaderContext};
pub use diagnostics::{BuildError, Diagnostic, DiagnosticCode};
pub use directive::{DirectiveSite, DirectiveTarget, DirectiveWiring};
pub use entity::AsyncEntityResolver;
pub use error::{
    Error, ErrorPolicy, INTERNAL_ERROR_MESSAGE, InternalErrorHook, Result, ToFieldError, codes,
};
pub use handler::{
    AsyncCtxFn, AsyncEntityBatchCtxFn, AsyncEntityCtxFn, EntityOutput, EventOutput, FieldItem,
    FieldOutput, IntoEntityResolver, IntoFieldResolver, IntoListStreamResolver,
    IntoSubscriptionResolver, SubscriptionOutput, marker,
};
pub use id::Id;
pub use local::{IntoResolvedValue, WithLocal};
pub use registration::Registration;
pub use resolver::{
    AsyncFieldResolver, DetachedFieldResolver, MapResult, PropertyResolver, map_future_err,
    map_future_ok,
};
pub use scalar::{CustomScalar, JsonCoercer};
pub use server::{Request, Response, Server};
pub use subscription::{AsyncStreamResolver, EventStream, IntoEvent, ResponseStream, StreamItem};

/// Streams for subscriptions: the [`Stream`](stream::Stream) trait
/// (`futures-core`'s) and [`iter`](stream::iter), a stream over an
/// iterator, for sources that need no stream library.
pub mod stream {
    pub use artemis_core::Stream;
    pub use artemis_core::subscription::{Iter, iter};
}
pub use value::{
    AsFieldValue, FromValue, FromValueRef, IntoValue, TakeFieldValue, enum_value, input_field,
    input_field_or_else, input_field_ref, input_object, object_field, unknown_enum_value,
};

/// Internal dispatch helpers used by `artemis-schema-first` and
/// `artemis-code-first` proc-macro expansions. Not part of the public API.
#[doc(hidden)]
#[allow(missing_docs)]
pub mod __private {
    use std::future::Future;
    use std::marker::PhantomData;
    use std::ops::{Deref, DerefMut};
    use std::sync::Arc;

    use crate::{
        AsFieldValue, Ctx, Error, FieldError, FromValue, IntoValue, ObjectField, OrderedMap,
        ScalarCoercer, TakeFieldValue, TypedObject, Value,
    };

    // --- Borrowed field dispatch (`AsFieldValue` -> `IntoValue + Clone`) ---

    pub struct Field2<'a, T: ?Sized>(&'a T);
    pub struct Field1<'a, T: ?Sized>(Field2<'a, T>);

    impl<'a, T: ?Sized> Field1<'a, T> {
        #[inline]
        pub const fn new(v: &'a T) -> Self {
            Self(Field2(v))
        }
    }

    impl<'a, T: ?Sized> Deref for Field1<'a, T> {
        type Target = Field2<'a, T>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    pub trait FieldTier1<'a> {
        fn __artemis_field(&self) -> ObjectField<'a>;
    }
    impl<'a, T: AsFieldValue> FieldTier1<'a> for Field1<'a, T> {
        #[inline]
        fn __artemis_field(&self) -> ObjectField<'a> {
            self.0.0.as_field_value()
        }
    }

    pub trait FieldTier2<'a> {
        fn __artemis_field(&self) -> ObjectField<'a>;
    }
    impl<'a, T: IntoValue + Clone> FieldTier2<'a> for Field2<'a, T> {
        #[inline]
        fn __artemis_field(&self) -> ObjectField<'a> {
            ObjectField::Owned(self.0.clone().into_value())
        }
    }

    // --- Owned take_field dispatch (`TakeFieldValue` -> `AsFieldValue` -> `IntoValue + Clone`) ---

    pub struct Take3<'a, T: ?Sized>(&'a mut T);
    pub struct Take2<'a, T: ?Sized>(Take3<'a, T>);
    pub struct Take1<'a, T: ?Sized>(Take2<'a, T>);

    impl<'a, T: ?Sized> Take1<'a, T> {
        #[inline]
        pub const fn new(v: &'a mut T) -> Self {
            Self(Take2(Take3(v)))
        }
    }

    impl<'a, T: ?Sized> Deref for Take1<'a, T> {
        type Target = Take2<'a, T>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }
    impl<T: ?Sized> DerefMut for Take1<'_, T> {
        #[inline]
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }
    impl<'a, T: ?Sized> Deref for Take2<'a, T> {
        type Target = Take3<'a, T>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }
    impl<T: ?Sized> DerefMut for Take2<'_, T> {
        #[inline]
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }

    pub trait TakeTier1 {
        fn __artemis_take(&mut self) -> Value;
    }
    impl<T: TakeFieldValue> TakeTier1 for Take1<'_, T> {
        #[inline]
        fn __artemis_take(&mut self) -> Value {
            self.0.0.0.take_field_value()
        }
    }

    pub trait TakeTier2 {
        fn __artemis_take(&mut self) -> Value;
    }
    impl<T: AsFieldValue> TakeTier2 for Take2<'_, T> {
        #[inline]
        fn __artemis_take(&mut self) -> Value {
            self.0.0.as_field_value().into_value()
        }
    }

    pub trait TakeTier3 {
        fn __artemis_take(&mut self) -> Value;
    }
    impl<T: IntoValue + Clone> TakeTier3 for Take3<'_, T> {
        #[inline]
        fn __artemis_take(&mut self) -> Value {
            self.0.clone().into_value()
        }
    }

    // --- Optional Clone -> Arc<dyn TypedObject> dispatch ---

    pub struct Clone2<'a, T: ?Sized>(&'a T);
    pub struct Clone1<'a, T: ?Sized>(Clone2<'a, T>);

    impl<'a, T: ?Sized> Clone1<'a, T> {
        #[inline]
        pub const fn new(v: &'a T) -> Self {
            Self(Clone2(v))
        }
    }

    impl<'a, T: ?Sized> Deref for Clone1<'a, T> {
        type Target = Clone2<'a, T>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    pub trait CloneTier1 {
        fn __artemis_clone_arc(&self) -> Option<Arc<dyn TypedObject>>;
    }
    impl<T: TypedObject + Clone + 'static> CloneTier1 for Clone1<'_, T> {
        #[inline]
        fn __artemis_clone_arc(&self) -> Option<Arc<dyn TypedObject>> {
            Some(Arc::new(self.0.0.clone()))
        }
    }

    pub trait CloneTier2 {
        fn __artemis_clone_arc(&self) -> Option<Arc<dyn TypedObject>>;
    }
    impl<T: ?Sized> CloneTier2 for Clone2<'_, T> {
        #[inline]
        fn __artemis_clone_arc(&self) -> Option<Arc<dyn TypedObject>> {
            None
        }
    }

    // --- Owned #[parent] p: T extraction (`TypedObject + Clone` -> `FromValue`) ---

    pub struct ParentOwned2<T>(PhantomData<fn() -> T>);
    pub struct ParentOwned1<T>(ParentOwned2<T>);

    impl<T> ParentOwned1<T> {
        #[inline]
        pub const fn new() -> Self {
            Self(ParentOwned2(PhantomData))
        }
    }

    impl<T> Default for ParentOwned1<T> {
        #[inline]
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T> Deref for ParentOwned1<T> {
        type Target = ParentOwned2<T>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    pub trait ParentOwnedTier1<T> {
        fn __artemis_parent_owned(&self, ctx: &Ctx<'_>) -> Result<T, Error>;
    }
    impl<T: TypedObject + Clone + 'static> ParentOwnedTier1<T> for ParentOwned1<T> {
        #[inline]
        fn __artemis_parent_owned(&self, ctx: &Ctx<'_>) -> Result<T, Error> {
            ctx.parent::<T>().cloned()
        }
    }

    pub trait ParentOwnedTier2<T> {
        fn __artemis_parent_owned(&self, ctx: &Ctx<'_>) -> Result<T, Error>;
    }
    impl<T: FromValue> ParentOwnedTier2<T> for ParentOwned2<T> {
        #[inline]
        fn __artemis_parent_owned(&self, ctx: &Ctx<'_>) -> Result<T, Error> {
            T::from_value(ctx.parent_value())
        }
    }

    // --- Zero-clone enum & optional input-field helpers ---

    #[inline]
    pub fn enum_object_field<'a>(
        field: &'a ObjectField<'a>,
        enum_type: &str,
    ) -> Result<&'a str, Error> {
        match field {
            ObjectField::Enum(s) | ObjectField::Str(s) => Ok(s),
            ObjectField::Value(v) => crate::enum_value(v, enum_type),
            ObjectField::Owned(v) => crate::enum_value(v, enum_type),
            other => Err(mismatch_enum_field(enum_type, other)),
        }
    }

    #[cold]
    #[inline(never)]
    fn mismatch_enum_field(enum_type: &str, field: &ObjectField<'_>) -> Error {
        let got = match field {
            ObjectField::Null => "null",
            ObjectField::Boolean(_) => "Boolean",
            ObjectField::Int(_) => "Int",
            ObjectField::Float(_) => "Float",
            ObjectField::Str(_) => "String",
            ObjectField::Enum(_) => "enum value",
            ObjectField::Value(v) => return crate::enum_value(v, enum_type).unwrap_err(),
            ObjectField::Owned(v) => return crate::enum_value(v, enum_type).unwrap_err(),
        };
        Error::new(format!("expected enum {enum_type}, found {got}"))
            .with_code(crate::codes::BAD_USER_INPUT)
    }

    /// Extract a field from an object map as `Option<T>`, returning `None`
    /// without formatting an `Error` when the field is missing or invalid
    /// (used by entity key closures).
    #[inline]
    pub fn input_field_opt<T: FromValue>(
        object: &OrderedMap<String, Value>,
        field: &str,
    ) -> Option<T> {
        match object.get(field) {
            Some(v) => T::from_value(v).ok(),
            None => T::absent(),
        }
    }

    /// Zero-sized pass-through [`ScalarCoercer`] for `#[derive(Scalar)]` types
    /// without a custom coercer.
    #[derive(Debug, Default, Clone, Copy)]
    pub struct IdentityScalarCoercer;

    impl ScalarCoercer for IdentityScalarCoercer {
        #[inline]
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            Ok(value.clone())
        }

        #[inline]
        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            Ok(value.clone())
        }
    }

    // --- Zero-overhead Future<Output = Result<T, Error>> passthrough vs map_future_err ---

    pub struct FutureErr2<Fut, T, E>(PhantomData<fn(Fut, T, E)>);
    pub struct FutureErr1<Fut, T, E>(FutureErr2<Fut, T, E>);

    impl<Fut, T, E> FutureErr1<Fut, T, E> {
        #[inline]
        pub const fn for_fut(_: &Fut) -> Self
        where
            Fut: Future<Output = Result<T, E>>,
        {
            Self(FutureErr2(PhantomData))
        }
    }

    impl<Fut, T, E> Deref for FutureErr1<Fut, T, E> {
        type Target = FutureErr2<Fut, T, E>;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    pub trait FutureErrTier1<Fut> {
        fn __artemis_adapt(&self, fut: Fut) -> Fut;
    }
    impl<Fut, T> FutureErrTier1<Fut> for FutureErr1<Fut, T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        #[inline]
        fn __artemis_adapt(&self, fut: Fut) -> Fut {
            fut
        }
    }

    pub trait FutureErrTier2<Fut> {
        type Item;
        fn __artemis_adapt(
            &self,
            fut: Fut,
        ) -> impl Future<Output = Result<Self::Item, Error>> + Send + use<Self, Fut>;
    }
    impl<Fut, T, E> FutureErrTier2<Fut> for FutureErr2<Fut, T, E>
    where
        Fut: Future<Output = Result<T, E>> + Send,
        E: Into<Error>,
    {
        type Item = T;
        #[inline]
        fn __artemis_adapt(
            &self,
            fut: Fut,
        ) -> impl Future<Output = Result<T, Error>> + Send + use<Fut, T, E> {
            crate::map_future_err(fut)
        }
    }

    #[inline]
    pub fn __fe<Fut, T, E>(fut: &Fut) -> FutureErr1<Fut, T, E>
    where
        Fut: Future<Output = Result<T, E>>,
    {
        FutureErr1::for_fut(fut)
    }

    // --- Compile-time CustomScalar::NAME validation ---

    const fn str_eq(a: &str, b: &str) -> bool {
        let (a, b) = (a.as_bytes(), b.as_bytes());
        if a.len() != b.len() {
            return false;
        }
        let mut i = 0;
        while i < a.len() {
            if a[i] != b[i] {
                return false;
            }
            i += 1;
        }
        true
    }

    pub const fn assert_custom_scalar_name(trait_name: &str, attr_name: Option<&str>) {
        assert!(
            !str_eq(trait_name, "Int")
                && !str_eq(trait_name, "Float")
                && !str_eq(trait_name, "String")
                && !str_eq(trait_name, "Boolean")
                && !str_eq(trait_name, "ID"),
            "`CustomScalar::NAME` cannot be a built-in GraphQL scalar (`Int`, `Float`, `String`, `Boolean`, `ID`)",
        );
        if let Some(expected) = attr_name {
            assert!(
                str_eq(trait_name, expected),
                "`#[graphql(name = \"...\")]` must match `<Self as CustomScalar>::NAME`",
            );
        }
    }
}
