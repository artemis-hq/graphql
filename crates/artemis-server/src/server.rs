//! [`Server`], [`Request`] and request execution.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use artemis_core::persisted::ServerPersistedResolution;
use artemis_core::{
    BatchDispatcher, DocumentCache, EventScope, ExecutionRequest, ExecutionResponse,
    Instrumentation, LocalContext, OperationTypes, OrderedMap, ParseOptions, PersistedOperations,
    RequestData, ResolverRegistry, Schema, TimeoutBudget, Timer, Value, execute,
    request_timeout_response, resolve_timeout,
};
use artemis_dataloader::LoaderRegistry;
use artemis_federation::{EntityResolverRegistry, Subgraph, SubgraphMetadata};

use crate::builder::ServerBuilder;
use crate::composite::{LoaderRegistryDispatcher, compose_dispatchers};
pub(crate) use crate::context::INST_STRIPES;
use crate::context::{Shared, thread_inst_stripe};
use crate::error::ErrorPolicy;
use crate::pipeline::{Pipeline, Route};
use crate::scope::{RequestScope, ScopeStorage, acquire_scope, run_scoped};
use crate::subscription::{EventLoaders, ResponseStream, ServerSchema};
use crate::value::IntoValue;

/// The response to a [`Request`]: `artemis-core`'s spec-shaped execution
/// response (`data`, `errors`, `extensions`), serialisable with
/// [`ExecutionResponse::to_json_string`].
pub type Response = ExecutionResponse;

/// A GraphQL request, independent of any transport.
///
/// A transport (HTTP, WebSocket, a test) fills in the GraphQL-over-HTTP
/// fields and attaches whatever it extracted from its own request
/// (authenticated user, headers) as typed request data.
#[must_use]
pub struct Request {
    /// The GraphQL document.
    pub query: String,
    /// Optional persisted document identifier (`documentId`, GraphQL-over-HTTP
    /// Appendix A).
    pub document_id: Option<String>,
    /// The operation to run when the document has several.
    pub operation_name: Option<String>,
    /// Variable values (coerced against the operation's definitions).
    pub variables: OrderedMap<String, Value>,
    /// The request's `extensions` map, readable from resolvers with
    /// [`crate::Ctx::request_extensions`].
    pub extensions: OrderedMap<String, Value>,
    /// Root value passed as the parent of root-level resolvers (query,
    /// mutation, and subscription source-stream setup); defaults to
    /// [`Value::Null`].
    pub root_value: Value,
    /// Request-scoped injected values (see [`crate::Ctx::data`]).
    pub data: RequestData,
    /// Optional initial subtree-scoped local context available at the root of
    /// execution (see [`crate::Ctx::local`]).
    pub local_context: LocalContext,
    /// The operation types this request may run (default
    /// [`OperationTypes::ALL`]): an operation of another type is refused
    /// before it is validated or executed, with a request error coded
    /// [`artemis_core::codes::OPERATION_NOT_ALLOWED`], on every entry point
    /// ([`Server::execute`], [`Server::subscribe`],
    /// [`Server::execute_incremental`]) and whatever resolved the document
    /// (`query` text, persisted operations, an instrumentation, a cache).
    /// See [`ExecutionRequest::allowed_operations`].
    ///
    /// A transport sets it for requests that must not change state:
    /// `artemis-axum` allows only queries and subscriptions over GET and
    /// HEAD (`OperationTypes::ALL.without(OperationTypes::MUTATION)`).
    pub allowed_operations: OperationTypes,
    /// Optional per-request timeout overriding [`Server::timeout`].
    pub timeout: Option<Duration>,
    /// Optional absolute deadline for this request (when combined with a
    /// timeout, the earlier/stricter deadline wins).
    pub deadline: Option<Instant>,
    /// Optional per-request [`Timer`] override (transports such as
    /// `artemis-axum` attach their runtime timer here when the server has no
    /// custom timer).
    pub timer: Option<Arc<dyn Timer>>,
    /// Optional per-request [`BatchDispatcher`] composed with any
    /// server-registered dataloaders so both dispatch concurrently in the same
    /// executor wave.
    pub dispatcher: Option<Arc<dyn BatchDispatcher>>,
}

impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("query", &self.query)
            .field("document_id", &self.document_id)
            .field("operation_name", &self.operation_name)
            .field("variables", &self.variables)
            .field("extensions", &self.extensions)
            .field("root_value", &self.root_value)
            .field("data", &self.data)
            .field("local_context", &self.local_context)
            .field("allowed_operations", &self.allowed_operations)
            .field("timeout", &self.timeout)
            .field("deadline", &self.deadline)
            .field("has_timer", &self.timer.is_some())
            .field("has_dispatcher", &self.dispatcher.is_some())
            .finish()
    }
}

impl Request {
    /// A request for `query`.
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            document_id: None,
            operation_name: None,
            variables: OrderedMap::new(),
            extensions: OrderedMap::new(),
            root_value: Value::Null,
            data: RequestData::new(),
            local_context: LocalContext::new(),
            allowed_operations: OperationTypes::ALL,
            timeout: None,
            deadline: None,
            timer: None,
            dispatcher: None,
        }
    }

    /// Select the operation to run.
    pub fn operation_name(mut self, name: impl Into<String>) -> Self {
        self.operation_name = Some(name.into());
        self
    }

    /// Set a persisted document identifier (`documentId`, GraphQL-over-HTTP
    /// Appendix A).
    pub fn document_id(mut self, id: impl Into<String>) -> Self {
        self.document_id = Some(id.into());
        self
    }

    /// Set all variables.
    pub fn variables(mut self, variables: OrderedMap<String, Value>) -> Self {
        self.variables = variables;
        self
    }

    /// Set one variable.
    pub fn variable(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.variables.insert(name.into(), value.into());
        self
    }

    /// Set the `extensions` map.
    pub fn extensions(mut self, extensions: OrderedMap<String, Value>) -> Self {
        self.extensions = extensions;
        self
    }

    /// Set the root value passed as the parent of root-level resolvers (query,
    /// mutation, and subscription source-stream setup).
    ///
    /// Accepts any [`IntoValue`] value — a raw [`Value`], an
    /// [`OrderedMap<String, Value>`], or a typed
    /// [`TypedObject`](crate::TypedObject) (such as a `#[derive(SimpleObject)]`
    /// struct or `Arc<T>`). Root resolvers read it with
    /// [`crate::Ctx::parent_value`], [`crate::Ctx::parent_field`],
    /// [`crate::Ctx::parent`], or [`crate::Ctx::parent_arc`].
    pub fn root_value(mut self, value: impl IntoValue) -> Self {
        self.root_value = value.into_value();
        self
    }

    /// Attach a request-scoped value (replacing one of the same type).
    ///
    /// Stored internally in an `Arc<T>` keyed by `TypeId::of::<T>()` and
    /// reached with [`Ctx::data::<T>()`](crate::Ctx::data) (borrowing `&T`) or
    /// [`Ctx::data_arc::<T>()`](crate::Ctx::data_arc) (cloning `Arc<T>`).
    /// Passing an `Arc<T>` here is transparently found by
    /// [`Ctx::data::<T>()`](crate::Ctx::data),
    /// [`Ctx::data_opt::<T>()`](crate::Ctx::data_opt), and
    /// [`Ctx::data_arc::<T>()`](crate::Ctx::data_arc); prefer
    /// [`Request::data_arc`] to avoid the extra outer `Arc` wrapper. Direct
    /// `T` entries take precedence over wrapped `Arc<T>` entries.
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.data.insert(value);
        self
    }

    /// Attach an already `Arc`-wrapped request-scoped value without
    /// double-wrapping it.
    ///
    /// Keyed by the inner type `T`, **not** `Arc<T>`: read it with
    /// [`Ctx::data::<T>()`](crate::Ctx::data) (borrowing `&T`) or
    /// [`Ctx::data_arc::<T>()`](crate::Ctx::data_arc) /
    /// [`Ctx::data_arc_opt::<T>()`](crate::Ctx::data_arc_opt) (cloning `Arc<T>`).
    pub fn data_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.data.insert_arc(value);
        self
    }

    /// Layer a typed value onto the request's initial subtree-scoped
    /// [`LocalContext`].
    ///
    /// Passing an `Arc<T>` here is transparently found by
    /// [`Ctx::local::<T>()`](crate::Ctx::local),
    /// [`Ctx::local_opt::<T>()`](crate::Ctx::local_opt), and
    /// [`Ctx::local_arc::<T>()`](crate::Ctx::local_arc); prefer
    /// [`Request::local_arc`] to avoid the extra outer `Arc` wrapper.
    pub fn local<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.local_context.insert(value);
        self
    }

    /// Layer an already shared `Arc<T>` onto the request's initial
    /// subtree-scoped [`LocalContext`] without an extra outer `Arc` wrapper.
    /// Keyed by `T`, not `Arc<T>`.
    pub fn local_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.local_context.insert_arc(value);
        self
    }

    /// Replace the request's initial subtree-scoped [`LocalContext`].
    pub fn local_context(mut self, local_context: LocalContext) -> Self {
        self.local_context = local_context;
        self
    }

    /// Set the operation types this request may run (see
    /// [`Request::allowed_operations`]).
    pub fn allowed_operations(mut self, allowed: OperationTypes) -> Self {
        self.allowed_operations = allowed;
        self
    }

    /// Set a per-request timeout (overrides [`Server::timeout`] for this
    /// request; if a [`Request::deadline`] is also present, the stricter one
    /// wins).
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set an absolute deadline for this request (useful for forwarding an
    /// end-to-end deadline started at HTTP arrival or parsed from a gateway
    /// header).
    pub const fn deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Attach a custom [`Timer`] (owned, `Arc<T>`, or `Arc<dyn Timer>`) for
    /// this request's timeout.
    pub fn timer(mut self, timer: impl Timer + 'static) -> Self {
        self.timer = Some(timer.into_shared());
        self
    }

    /// Attach a per-request [`BatchDispatcher`] for executor-driven batching.
    ///
    /// Calling this method multiple times or combining it with
    /// [`Request::loader_registry`] composes the dispatchers via
    /// [`crate::CompositeDispatcher`] (assigning directly to the public
    /// `dispatcher` field replaces or clears it). When the server also registers
    /// dataloaders, both dispatchers are composed and dispatched concurrently
    /// in the same wave; when only one is present, zero extra indirection is
    /// added.
    ///
    /// For a subscription, the attached dispatcher is shared by the subscribe
    /// step and every event (see [`Server::subscribe`]).
    pub fn dispatcher(mut self, dispatcher: Arc<dyn BatchDispatcher>) -> Self {
        crate::composite::attach_dispatcher(&mut self.dispatcher, dispatcher);
        self
    }

    /// Attach a per-request [`LoaderRegistry`] for both executor-driven wave
    /// batching and resolver access.
    ///
    /// This inserts `registry` into [`Request::data`] (keyed by
    /// `LoaderRegistry`, readable via `ctx.data::<LoaderRegistry>()` /
    /// `ctx.data_arc::<LoaderRegistry>()` **and** resolved automatically by
    /// [`crate::Ctx::loader`], [`crate::Ctx::loader_named`],
    /// [`crate::EntityCtx::loader`], and [`crate::EntityCtx::loader_named`])
    /// **and** attaches it via [`Request::dispatcher`] (composing with any
    /// previously attached dispatcher or server-registered loaders via
    /// [`crate::CompositeDispatcher`]; assigning directly to the public
    /// `dispatcher` field replaces or clears it).
    ///
    /// # Precedence and manual `Request::data` insertion
    ///
    /// - When the same loader type `L` (or `(name, L)` pair) is registered on
    ///   both [`ServerBuilder`] and `Request::loader_registry`, the
    ///   server-registered loader takes precedence.
    /// - Always use `Request::loader_registry` rather than inserting a
    ///   `LoaderRegistry` into [`Request::data`] manually (via
    ///   [`Request::data`] or [`Request::data_arc`]): manual insertion makes
    ///   the registry visible to `Ctx::loader` / `Ctx::loader_named` without
    ///   attaching a dispatcher, so queued loads will not be dispatched by the
    ///   executor unless you also attach a matching [`Request::dispatcher`].
    ///
    /// Request data holds one value per type: attaching a second registry
    /// makes `ctx.data::<LoaderRegistry>()` (and `Ctx::loader` /
    /// `Ctx::loader_named` fallback lookups) see the second, while the first
    /// is still dispatched for loaders already taken from it. In a
    /// subscription the registry, caches included, is shared by every event
    /// (see [`Server::subscribe`]); register loaders on the
    /// [`ServerBuilder`] for fresh ones per event.
    pub fn loader_registry(mut self, registry: Arc<LoaderRegistry>) -> Self {
        crate::composite::attach_dispatcher(
            &mut self.dispatcher,
            Arc::new(LoaderRegistryDispatcher(Arc::clone(&registry))),
        );
        self.data.insert_arc(registry);
        self
    }
}

/// The server's executable schema and optional federation metadata.
///
/// Storing [`Subgraph`] directly avoids cloning its `sdl` and `metadata` at
/// startup even when schema-wiring hooks or directive wirings mutate resolvers.
pub(crate) enum BuiltSchema {
    Plain(Schema),
    Federated(Subgraph),
}

impl BuiltSchema {
    #[inline]
    pub(crate) fn schema(&self) -> &Schema {
        match self {
            Self::Plain(s) => s,
            Self::Federated(sg) => sg.schema(),
        }
    }

    #[inline]
    pub(crate) fn resolvers_mut(&mut self) -> &mut ResolverRegistry {
        match self {
            Self::Plain(s) => s.resolvers_mut(),
            Self::Federated(sg) => sg.resolvers_mut(),
        }
    }

    #[inline]
    pub(crate) fn set_entity_resolvers(&mut self, registry: EntityResolverRegistry) {
        if let Self::Federated(sg) = self {
            sg.set_entity_resolvers(registry);
        }
    }

    #[inline]
    pub(crate) const fn is_federated(&self) -> bool {
        !matches!(self, Self::Plain(_))
    }

    #[inline]
    pub(crate) fn service_sdl(&self) -> Option<&str> {
        match self {
            Self::Plain(_) => None,
            Self::Federated(sg) => Some(sg.sdl()),
        }
    }

    #[inline]
    pub(crate) fn federation_metadata(&self) -> Option<&SubgraphMetadata> {
        match self {
            Self::Plain(_) => None,
            Self::Federated(sg) => Some(sg.metadata()),
        }
    }
}

pub(crate) type SharedInstrumentations = Arc<[Arc<dyn Instrumentation>]>;

/// Cache-line-aligned stripe holding a lazily-cloned `Arc` handle to a shared
/// instrumentation slice, preventing false sharing between adjacent stripes on
/// 64-byte (`x86_64`) and 128-byte (Apple Silicon / ARM64) cache lines.
#[repr(align(128))]
pub(crate) struct AlignedInstStripe(OnceLock<SharedInstrumentations>);

impl AlignedInstStripe {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self(OnceLock::new())
    }

    #[inline]
    pub(crate) fn get_or_clone(&self, source: &SharedInstrumentations) -> SharedInstrumentations {
        let shared = self.0.get_or_init(|| Arc::from(source.as_ref()));
        Arc::clone(shared)
    }
}

/// Cache-line-aligned striped table for a shared instrumentation slice so
/// concurrent requests never contend or false-share on one `Arc` refcount.
pub(crate) struct StripedInstrumentations {
    source: SharedInstrumentations,
    stripes: Box<[AlignedInstStripe; INST_STRIPES]>,
}

impl StripedInstrumentations {
    pub(crate) fn new(source: SharedInstrumentations) -> Self {
        Self {
            source,
            stripes: Box::new([const { AlignedInstStripe::new() }; INST_STRIPES]),
        }
    }

    #[inline]
    pub(crate) fn get_for_current_thread(&self) -> SharedInstrumentations {
        self.stripes[thread_inst_stripe()].get_or_clone(&self.source)
    }
}

enum ExecInstrumentations {
    ServerDefault,
    Shared(SharedInstrumentations),
    Owned(Vec<Arc<dyn Instrumentation>>),
}
pub(crate) struct ServerInner {
    pub(crate) built: BuiltSchema,
    /// Lazily cached canonical SDL printed from `built.schema().to_sdl()`.
    pub(crate) sdl: OnceLock<String>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) event_loaders: Option<Arc<dyn artemis_core::EventScope>>,
    pub(crate) instrumentations: Option<SharedInstrumentations>,
    /// Per-thread lazily cloned `Arc` handles to the shared instrumentation
    /// slice, cache-line-aligned so concurrent requests do not contend or
    /// false-share on one `Arc` refcount.
    pub(crate) inst_stripes: [AlignedInstStripe; INST_STRIPES],
    /// Pre-built cache-line-aligned striped `[document_cache]` table for plain
    /// queries on `Route::Resolve` (`Pipeline::Persisted`), avoiding a
    /// per-request `Vec` and cross-thread `Arc` refcount contention.
    pub(crate) cache_only_inst: Option<StripedInstrumentations>,
    pub(crate) document_cache: Option<Arc<DocumentCache>>,
    pub(crate) persisted_operations: Option<Arc<PersistedOperations>>,
    /// What `instrumentations` is made of (`spec/Pipeline.tla`): the one
    /// value every route decision and pipeline query reads.
    pub(crate) pipeline: Pipeline,
    pub(crate) parse_options: ParseOptions,
    pub(crate) max_depth: Option<usize>,
    pub(crate) introspection: bool,
    pub(crate) timeout: Option<Duration>,
    pub(crate) timer: Option<Arc<dyn Timer>>,
}

/// An executable GraphQL server: a verified schema with its resolvers,
/// application data, dataloader factories and error policy. Cheap to clone
/// (an `Arc`) and shareable across threads.
///
/// ```
/// use artemis_server::{Request, Server, Value};
///
/// struct Greeting(&'static str);
///
/// let server = Server::builder()
///     .sdl("type Query { hello(name: String = \"world\"): String! }")
///     .app_data(Greeting("Hello"))
///     .query("hello", |ctx| {
///         let greeting = ctx.data::<Greeting>()?;
///         let name: String = ctx.arg("name")?;
///         Ok(format!("{}, {name}!", greeting.0))
///     })
///     .build()
///     .expect("valid server");
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let response = rt.block_on(server.execute(Request::new("{ hello(name: \"Artemis\") }")));
/// assert_eq!(response.to_json_string(), r#"{"data":{"hello":"Hello, Artemis!"}}"#);
/// ```
#[derive(Clone)]
pub struct Server {
    inner: Arc<ServerInner>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("query_type", &self.inner.built.schema().query_type_name())
            .field("federated", &self.is_federated())
            .field("loaders", &self.inner.shared.loaders.len())
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Start a [`ServerBuilder`].
    pub fn builder() -> ServerBuilder {
        ServerBuilder::new()
    }

    pub(crate) fn from_inner(inner: ServerInner) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Execute `request`: a query or a mutation, answered with one response.
    ///
    /// Each call gets its own request scope: fresh per-request [`DataLoader`](artemis_dataloader::DataLoader)s
    /// (so concurrent requests never share caches or batches), the
    /// request's data and extensions, and — when loaders are registered —
    /// the executor's batch dispatcher, which fires one wave of batches
    /// whenever the current level of resolvers has yielded.
    ///
    /// A **subscription** operation is not executed: it returns a stream of
    /// responses, so the response is a request error (no `data`, message
    /// [`artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE`]) telling the caller to use
    /// [`Server::subscribe`]. No subscribe resolver runs.
    ///
    /// The returned future is `Send` and does not depend on any async
    /// runtime.
    pub async fn execute(&self, request: Request) -> Response {
        // `Route::Resolve` only for `Pipeline::Persisted`, which has the
        // persisted operations; if they ever disagreed, the full route is
        // the safe one.
        let (exec, scope) = if self.inner.pipeline.execute_route() == Route::Resolve {
            match self.prepare_persisted_execute(request) {
                Ok(pair) => pair,
                Err(resp) => return resp,
            }
        } else {
            self.execution_request_for_execute(request)
        };
        run_scoped!(scope, execute(self.inner.built.schema(), exec))
    }

    #[inline(never)]
    #[allow(clippy::result_large_err)]
    fn prepare_persisted_execute(
        &self,
        request: Request,
    ) -> Result<(ExecutionRequest, Option<Arc<RequestScope>>), Response> {
        let Some(persisted) = &self.inner.persisted_operations else {
            return Ok(self.execution_request_for_execute(request));
        };
        if resolve_timeout(request.deadline, request.timeout.or(self.inner.timeout))
            .is_some_and(TimeoutBudget::is_expired)
        {
            return Err(request_timeout_response());
        }
        match persisted.__resolve_for_server(
            &request.query,
            request.document_id.as_deref(),
            &request.extensions,
        ) {
            ServerPersistedResolution::Respond(resp) => Err(resp),
            ServerPersistedResolution::ValidatedSharedHit(shared_insts) => Ok(self
                .execution_request_with(
                    request,
                    ExecInstrumentations::Shared(shared_insts),
                    false,
                )),
            ServerPersistedResolution::ValidatedHit(parse_hit) => Ok(self.execution_request_with(
                request,
                ExecInstrumentations::Owned(vec![parse_hit]),
                false,
            )),
            ServerPersistedResolution::PlainQuery => {
                let insts = match &self.inner.cache_only_inst {
                    Some(striped_cache) => {
                        ExecInstrumentations::Shared(striped_cache.get_for_current_thread())
                    }
                    None => ExecInstrumentations::Owned(Vec::new()),
                };
                Ok(self.execution_request_with(request, insts, false))
            }
            ServerPersistedResolution::NeedsFullPipeline(decision) => {
                let (mut exec, scope) = self.execution_request_for_execute(request);
                decision.attach(&mut exec);
                Ok((exec, scope))
            }
        }
    }

    /// Run `request` as a stream of responses: the entry point for
    /// streaming transports (WebSocket, SSE).
    ///
    /// - A **subscription** subscribes now: its subscribe resolver (see
    ///   [`crate::ServerBuilder::subscription`]) creates the source stream,
    ///   and the returned [`ResponseStream`] yields one response per source
    ///   event (mapped by the field's event resolver, if any), executed
    ///   like a query: field errors and null propagation per event.
    /// - A **query** or **mutation** executes now; its response is the only
    ///   item of the stream, or, with an active `@defer` / `@stream`, it
    ///   executes like [`Server::execute_incremental`] (initial result, then
    ///   subsequent payloads).
    /// - A request error (parse, validation, variables, arguments, or the
    ///   subscribe resolver failing, with its error mapped and masked like
    ///   any resolver error) is `Err`: no stream is created.
    ///
    /// The request's data and extensions, and a request scope for the
    /// subscribe resolver's own loads, live as long as the stream (loads the
    /// source stream makes through a loader from that scope are dispatched
    /// while the stream waits for the source). Every
    /// event is executed in a fresh request scope: new dataloaders (so loads
    /// batch within the event and nothing is served from an earlier event's
    /// cache), the subscription's data and extensions. A dispatcher or
    /// registry attached to the request ([`Request::dispatcher`],
    /// [`Request::loader_registry`]) is not recreated: it serves the
    /// subscribe step, the source and every event, so a registry's loaders
    /// keep their caches from one event to the next. A source item that is
    /// an error ends the stream with one response carrying it.
    ///
    /// Dropping (or [closing](artemis_core::ResponseStream::close)) the
    /// stream cancels the subscription: the source stream, any event in
    /// flight and the subscription's scope are dropped at once. The stream
    /// is `'static` and `Send` and keeps the server alive; it does not depend
    /// on any async runtime.
    ///
    /// ```
    /// use artemis_server::{Request, Server, stream};
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { ok: Boolean } type Subscription { countdown(from: Int!): Int! }")
    ///     .query("ok", |_| Ok(true))
    ///     .subscription("countdown", |ctx| {
    ///         let from: i64 = ctx.arg("from")?;
    ///         Ok(stream::iter((0..=from).rev()))
    ///     })
    ///     .build()
    ///     .expect("valid server");
    ///
    /// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// rt.block_on(async {
    ///     let mut events = server
    ///         .subscribe(Request::new("subscription { countdown(from: 1) }"))
    ///         .await
    ///         .expect("subscribed");
    ///     assert_eq!(events.next().await.unwrap().to_json_string(), r#"{"data":{"countdown":1}}"#);
    ///     assert_eq!(events.next().await.unwrap().to_json_string(), r#"{"data":{"countdown":0}}"#);
    ///     assert!(events.next().await.is_none());
    /// });
    /// ```
    #[allow(clippy::result_large_err)] // the request error is the response itself
    pub async fn subscribe(&self, request: Request) -> Result<ResponseStream, Response> {
        let event_scope: Option<Arc<dyn EventScope>> =
            match (&self.inner.event_loaders, &request.dispatcher) {
                (Some(shared), None) => Some(Arc::clone(shared)),
                (Some(_), Some(attached)) => Some(Arc::new(EventLoaders::PerEventAndAttached {
                    server_id: self.inner.shared.server_id,
                    attached: Arc::clone(attached),
                })),
                (None, Some(attached)) => Some(Arc::new(EventLoaders::Attached {
                    attached: Arc::clone(attached),
                })),
                (None, None) => None,
            };
        let mut exec = self.execution_request(request);
        exec.event_scope = event_scope;
        artemis_core::subscribe(ServerSchema(Arc::clone(&self.inner)), exec).await
    }

    /// Execute a query or mutation with incremental delivery (`@defer`,
    /// `@stream`; enable it with
    /// [`ServerBuilder::incremental_delivery`](crate::ServerBuilder::incremental_delivery)):
    /// the stream yields the initial result and then one payload per batch
    /// of deferred fragments and streamed items (see
    /// [`artemis_core::incremental`] for the format). Without an active
    /// directive it yields the single complete response, the same as
    /// [`Server::execute`]'s. A request error (including a subscription
    /// operation: use [`Server::subscribe`]) is `Err`.
    ///
    /// The request scope (dataloaders, request data and extensions) lives
    /// until the last payload: deferred fragments and streamed items load
    /// through the same dataloaders as the initial result (keys cached
    /// there are not loaded again), and loads made by sibling deferred
    /// fragments running together batch into one wave. Errors in deferred
    /// and streamed fields go through the error policy like any other
    /// resolver error.
    ///
    /// Dropping (or [closing](artemis_core::ResponseStream::close)) the
    /// stream cancels all pending work at once, including list-stream item
    /// streams (registered by returning a [`stream::Stream`](crate::stream::Stream)
    /// from [`ServerBuilder::query`](crate::ServerBuilder::query),
    /// [`ServerBuilder::mutation`](crate::ServerBuilder::mutation), or
    /// [`ServerBuilder::resolver`](crate::ServerBuilder::resolver)).
    /// The stream is `'static` and `Send` and keeps the server alive.
    #[allow(clippy::result_large_err)] // the request error is the response itself
    pub async fn execute_incremental(&self, request: Request) -> Result<ResponseStream, Response> {
        let exec = self.execution_request(request);
        artemis_core::execute_incremental(ServerSchema(Arc::clone(&self.inner)), exec).await
    }

    /// Turn `request` into `artemis-core`'s request on the full route
    /// (`Route::Full`, `spec/Pipeline.tla`) with the loader scope stored in
    /// `RequestData` (for streaming entry points whose streams are polled
    /// directly by callers).
    fn execution_request(&self, request: Request) -> ExecutionRequest {
        self.execution_request_with(request, ExecInstrumentations::ServerDefault, true)
            .0
    }

    /// Turn `request` into `artemis-core`'s request on the full route for
    /// [`Server::execute`], keeping the loader scope out of `RequestData` so
    /// requests that never touch a loader avoid both `Arc<RequestScope>` and
    /// `RequestData` heap allocations.
    #[inline]
    fn execution_request_for_execute(
        &self,
        request: Request,
    ) -> (ExecutionRequest, Option<Arc<RequestScope>>) {
        self.execution_request_with(request, ExecInstrumentations::ServerDefault, false)
    }

    /// Build the `ExecutionRequest` with `instrumentations` and the request
    /// scope (`spec/RequestScope.tla`, `spec/SubscriptionScope.tla`).
    #[inline]
    fn execution_request_with(
        &self,
        request: Request,
        instrumentations: ExecInstrumentations,
        scope_in_data: bool,
    ) -> (ExecutionRequest, Option<Arc<RequestScope>>) {
        let Request {
            query,
            document_id,
            operation_name,
            variables,
            extensions,
            root_value,
            mut data,
            local_context,
            allowed_operations,
            timeout,
            deadline,
            timer,
            dispatcher,
        } = request;
        let shared = &self.inner.shared;
        let has_loaders = !shared.loaders.is_empty();
        let mut exec = ExecutionRequest::new(query);
        exec.document_id = document_id;
        exec.operation_name = operation_name;
        exec.variables = variables;
        exec.extensions = extensions;
        exec.root_value = root_value;
        exec.local_context = local_context;
        let (scope_disp, out_scope) =
            match acquire_scope(has_loaders, scope_in_data, shared.server_id) {
                (None, ScopeStorage::None) => (None, None),
                (Some(scope), ScopeStorage::InData) => {
                    data.insert_arc(Arc::clone(&scope));
                    (Some(scope), None)
                }
                (Some(scope), ScopeStorage::ThreadLocal) => {
                    let cloned = Arc::clone(&scope);
                    (Some(cloned), Some(scope))
                }
                _ => unreachable!(),
            };
        exec.dispatcher = compose_dispatchers(scope_disp, dispatcher);
        exec.data = data;
        exec.parse_options = self.inner.parse_options;
        exec.max_depth = self.inner.max_depth;
        exec.introspection = self.inner.introspection;
        exec.allowed_operations = allowed_operations;
        exec.timeout = timeout.or(self.inner.timeout);
        exec.deadline = deadline;
        exec.timer = if exec.timeout.is_some() || exec.deadline.is_some() {
            timer.or_else(|| self.inner.timer.clone())
        } else {
            None
        };
        match instrumentations {
            ExecInstrumentations::ServerDefault => {
                if let Some(insts) = &self.inner.instrumentations {
                    let stripe = thread_inst_stripe();
                    exec = exec.shared_instrumentations(
                        self.inner.inst_stripes[stripe].get_or_clone(insts),
                    );
                }
            }
            ExecInstrumentations::Shared(insts) => {
                exec = exec.shared_instrumentations(insts);
            }
            ExecInstrumentations::Owned(insts) => {
                exec.instrumentations = insts;
            }
        }
        (exec, out_scope)
    }

    /// `true` if any [`Instrumentation`] is installed on this server.
    #[inline]
    pub fn has_instrumentations(&self) -> bool {
        self.inner.instrumentations.is_some()
    }

    /// `true` if Apollo federated tracing (`ftv1`) was enabled via
    /// [`ServerBuilder::federated_tracing`].
    #[inline]
    pub fn has_federated_tracing(&self) -> bool {
        self.inner.pipeline.has_federated_tracing()
    }

    /// The executable schema.
    pub fn schema(&self) -> &Schema {
        self.inner.built.schema()
    }

    /// Canonical, deterministic GraphQL SDL for this server's executable
    /// schema, lazily printed via [`Schema::to_sdl`] and cached on the
    /// [`Server`].
    ///
    /// # Difference from [`Server::service_sdl`]
    ///
    /// - **`sdl()`** is available for **every** server (plain, code-first,
    ///   hybrid, and federated) and prints the **full executable schema** in
    ///   canonical sorted order (user-defined types, directives, descriptions,
    ///   applied directives, default values, and custom root operations;
    ///   omitting built-in GraphQL scalars, built-in directives, and
    ///   introspection `__*` types). On a federated server, this includes the
    ///   executable federation additions (`_Any`, `_Service`, `_Entity`,
    ///   `Query._service`, `Query._entities`, and federation directive/scalar
    ///   definitions).
    /// - **[`service_sdl()`](Self::service_sdl)** returns `Some(&str)` **only**
    ///   for federation subgraphs (`None` for non-federated servers) and
    ///   contains the **subgraph composition SDL** served by `_service { sdl }`
    ///   (the subgraph's own SDL with merged `@link`, without `_Service`,
    ///   `_Entity`, `_Any`, or spec directive definitions, suitable for Apollo
    ///   Router / Rover composition).
    pub fn sdl(&self) -> &str {
        self.inner
            .sdl
            .get_or_init(|| self.inner.built.schema().to_sdl())
            .as_str()
    }

    /// `true` if the server is a federation subgraph.
    pub fn is_federated(&self) -> bool {
        self.inner.built.is_federated()
    }

    /// The subgraph composition SDL served by `_service { sdl }` (federation
    /// only; `None` when federation is disabled).
    ///
    /// For canonical SDL export on any server (including non-federated and
    /// code-first servers), see [`Server::sdl`].
    pub fn service_sdl(&self) -> Option<&str> {
        self.inner.built.service_sdl()
    }

    /// Federation metadata: version, links, entities (federation only).
    pub fn federation_metadata(&self) -> Option<&SubgraphMetadata> {
        self.inner.built.federation_metadata()
    }

    /// The server's error policy.
    pub fn error_policy(&self) -> &ErrorPolicy {
        &self.inner.shared.policy
    }

    /// Maximum selection-set nesting depth enforced on every request
    /// (`None` if disabled via [`ServerBuilder::max_depth`]).
    pub fn max_depth(&self) -> Option<usize> {
        self.inner.max_depth
    }

    /// `true` if GraphQL introspection (`__schema` and `__type`) is enabled
    /// (default `true`; configure via [`ServerBuilder::introspection`]).
    ///
    /// `__typename` is always allowed regardless of this setting.
    pub fn introspection(&self) -> bool {
        self.inner.introspection
    }

    /// Parser limits and grammar options enforced on every request (default
    /// [`crate::DEFAULT_PARSE_OPTIONS`]; configure via
    /// [`ServerBuilder::parse_options`]).
    pub fn parse_options(&self) -> ParseOptions {
        self.inner.parse_options
    }

    /// Server-wide execution timeout (`None` unless configured via
    /// [`ServerBuilder::timeout`]).
    pub fn timeout(&self) -> Option<Duration> {
        self.inner.timeout
    }

    /// Custom [`Timer`] configured via [`ServerBuilder::timer`], if any.
    pub fn timer(&self) -> Option<&Arc<dyn Timer>> {
        self.inner.timer.as_ref()
    }

    /// The server's built-in parse & validation [`DocumentCache`], or `None` if
    /// disabled via [`ServerBuilder::document_cache`].
    pub fn document_cache(&self) -> Option<&Arc<DocumentCache>> {
        self.inner.document_cache.as_ref()
    }

    /// The server's persisted operations configuration (APQ and/or trusted
    /// operation store), or `None` if disabled (the default).
    pub fn persisted_operations(&self) -> Option<&Arc<PersistedOperations>> {
        self.inner.persisted_operations.as_ref()
    }

    /// `true` if some installed hook can resolve a request with no `query`
    /// text (such as an APQ hash or `documentId`): built-in persisted
    /// operations that look requests up (APQ or a trusted store), or an
    /// [`Instrumentation`] whose
    /// [`supplies_documents`](Instrumentation::supplies_documents) is
    /// `true`. A hook that only observes requests (federated tracing,
    /// OpenTelemetry) does not count.
    ///
    /// Transports answer a request without `query` text with
    /// [`artemis_core::persisted_query_not_supported_response`] when this is
    /// `false`.
    pub fn handles_persisted_requests(&self) -> bool {
        self.inner.pipeline.handles_persisted_requests()
    }
}
