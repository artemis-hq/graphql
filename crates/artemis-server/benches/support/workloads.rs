//! Per-request server vs raw-core workloads (context/DI, dispatch,
//! dataloaders, typed objects, scalars, errors, and federation entities).

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use artemis_bench::corpora::federation::{EntityMix, PRODUCTS_SDL, representations};
use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, ExecutionResponse, FieldError, OrderedMap,
    RequestData, ScalarCoercer, Schema, SchemaBuilder, Value, execute,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};
use artemis_federation::SubgraphBuilder;
use artemis_schema_first::SimpleObject;
use artemis_server::{
    AsyncFieldResolver, Ctx, Error, IntoValue, Request, Response, Server, ServerBuilder,
    ToFieldError,
};

/// One request workload, runnable on the server and on raw core.
pub struct Workload {
    pub name: &'static str,
    /// Resolved fields per request (for per-field normalisation).
    pub fields: u64,
    pub server: Server,
    pub server_request: Box<dyn Fn() -> Request + Send + Sync>,
    pub core: Arc<Schema>,
    pub core_request: Box<dyn Fn() -> ExecutionRequest + Send + Sync>,
}

impl Workload {
    pub async fn run_server(&self) -> Response {
        self.server.execute((self.server_request)()).await
    }

    pub async fn run_core(&self) -> ExecutionResponse {
        execute(&self.core, (self.core_request)()).await
    }

    /// Check both paths produce the same response.
    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime) {
        let s = rt.block_on(self.run_server());
        let c = rt.block_on(self.run_core());
        assert_eq!(
            s.to_json_string(),
            c.to_json_string(),
            "{}: server and core responses differ",
            self.name
        );
    }

    pub fn all() -> Vec<Self> {
        vec![
            context_di(),
            dispatch(),
            dataloader(),
            dataloader_async_fn(),
            dataloader_async_resolver(),
            dataloader_typed(),
            dataloader_typed_async_fn(),
            dataloader_typed_async_resolver(),
            scalars(),
            errors(),
            entities(),
        ]
    }
}

pub(super) fn items(n: i64) -> Value {
    Value::List(
        (0..n)
            .map(|i| {
                Value::object([
                    ("id", Value::Int(i)),
                    ("name", Value::from(format!("item {i}"))),
                ])
            })
            .collect(),
    )
}

// -- context & DI -----------------------------------------------------------

pub(super) struct Catalog {
    pub(super) currency: &'static str,
}

pub(super) struct Viewer {
    pub(super) name: &'static str,
}

pub(super) const CONTEXT_SDL: &str = r"
type Query { items(n: Int!): [Item!]! }
type Item { id: Int! name: String! label(prefix: String!): String! price: String! viewer: String }
";
const CONTEXT_QUERY: &str = r#"{ items(n: 50) { id name label(prefix: "no.") price viewer } }"#;

/// Typed arguments, application data and request data on every item.
fn context_di() -> Workload {
    let server = Server::builder()
        .sdl(CONTEXT_SDL)
        .app_data(Catalog { currency: "EUR" })
        .query("items", |ctx| Ok(items(ctx.arg::<i64>("n")?)))
        .resolver("Item", "label", |ctx| {
            let prefix: String = ctx.arg("prefix")?;
            let id: i64 = ctx.parent_field("id")?;
            Ok(format!("{prefix}{id}"))
        })
        .resolver("Item", "price", |ctx| {
            let catalog = ctx.data::<Catalog>()?;
            let id: i64 = ctx.parent_field("id")?;
            Ok(format!("{id} {}", catalog.currency))
        })
        .resolver("Item", "viewer", |ctx| {
            Ok(ctx.data_opt::<Viewer>().map(|v| v.name))
        })
        .build()
        .unwrap();

    let catalog = Arc::new(Catalog { currency: "EUR" });
    let core = SchemaBuilder::new()
        .add_sdl(CONTEXT_SDL)
        .sync_resolver("Query", "items", |ctx| {
            let n = ctx
                .arg_value("n")
                .and_then(Value::as_i64)
                .ok_or_else(|| FieldError::new("n"))?;
            Ok(items(n))
        })
        .sync_resolver("Item", "label", |ctx| {
            let prefix = ctx
                .arg_value("prefix")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Value::String(format!("{prefix}{id}")))
        })
        .sync_resolver("Item", "price", |ctx| {
            let catalog = ctx
                .data_opt::<Catalog>()
                .ok_or_else(|| FieldError::new("catalog"))?;
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Value::String(format!("{id} {}", catalog.currency)))
        })
        .sync_resolver("Item", "viewer", |ctx| {
            Ok(ctx
                .data_opt::<Viewer>()
                .map_or(Value::Null, |v| Value::from(v.name)))
        })
        .build()
        .unwrap();

    Workload {
        name: "context + DI (50 items)",
        fields: 1 + 50 * 5,
        server,
        server_request: Box::new(|| Request::new(CONTEXT_QUERY).data(Viewer { name: "ada" })),
        core: Arc::new(core),
        core_request: Box::new(move || {
            ExecutionRequest::new(CONTEXT_QUERY)
                .data_arc(Arc::clone(&catalog))
                .data(Viewer { name: "ada" })
        }),
    }
}

// -- dynamic resolver dispatch ----------------------------------------------

const DISPATCH_FIELDS: usize = 16;

fn dispatch_sdl() -> String {
    let fields: Vec<String> = (0..DISPATCH_FIELDS)
        .map(|i| format!("f{i}: Int!"))
        .collect();
    format!(
        "type Query {{ rows(n: Int!): [Row!]! }}\ntype Row {{ id: Int! {} }}",
        fields.join(" ")
    )
}

fn dispatch_query() -> String {
    let fields: Vec<String> = (0..DISPATCH_FIELDS).map(|i| format!("f{i}")).collect();
    format!("{{ rows(n: 100) {{ id {} }} }}", fields.join(" "))
}

/// Many resolver-backed fields: pure per-call dispatch overhead.
fn dispatch() -> Workload {
    let sdl = dispatch_sdl();
    let mut sb = Server::builder()
        .sdl(sdl.as_str())
        .query("rows", |ctx| Ok(items(ctx.arg::<i64>("n")?)));
    let mut cb = SchemaBuilder::new()
        .add_sdl(&sdl)
        .sync_resolver("Query", "rows", |ctx| {
            Ok(items(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        });
    for i in 0..DISPATCH_FIELDS {
        let k = i64::try_from(i).unwrap();
        sb = sb.resolver("Row", format!("f{i}"), move |ctx| {
            Ok(ctx.parent_field::<i64>("id")? * k)
        });
        cb = cb.sync_resolver("Row", format!("f{i}"), move |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Value::Int(id * k))
        });
    }
    let query = dispatch_query();
    let q2 = query.clone();
    Workload {
        name: "resolver dispatch (100 x 17)",
        fields: 1 + 100 * (1 + DISPATCH_FIELDS as u64),
        server: sb.build().unwrap(),
        server_request: Box::new(move || Request::new(query.as_str())),
        core: Arc::new(cb.build().unwrap()),
        core_request: Box::new(move || ExecutionRequest::new(q2.as_str())),
    }
}

// -- dataloader -------------------------------------------------------------

#[derive(Clone, Copy)]
pub(super) struct AuthorLoader;

impl BatchLoader for AuthorLoader {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    Value::object([
                        ("id", Value::Int(k)),
                        ("name", Value::from(format!("author {k}"))),
                    ]),
                )
            })
            .collect()))
    }
}

#[derive(Clone, Copy)]
pub(super) struct OrgLoader;

impl BatchLoader for OrgLoader {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    Value::object([("name", Value::from(format!("org {k}")))]),
                )
            })
            .collect()))
    }
}

/// The adapter an application without the framework writes by hand.
struct RegistryDispatcher(Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

pub(super) const LOADER_SDL: &str = r"
type Query { posts(n: Int!): [Post!]! }
type Post { id: Int! author: Author! }
type Author { id: Int! name: String! org: Org! }
type Org { name: String! }
";
const LOADER_QUERY: &str = "{ posts(n: 100) { id author { name org { name } } } }";

pub(super) fn post_items(n: i64) -> Value {
    Value::List(
        (0..n)
            .map(|i| Value::object([("id", Value::Int(i))]))
            .collect(),
    )
}

/// N+1 across two levels: 100 posts → 20 authors → 5 orgs, one batch per
/// level, with a per-request loader registry.
fn dataloader() -> Workload {
    let server = Server::builder()
        .sdl(LOADER_SDL)
        .query("posts", |ctx| Ok(post_items(ctx.arg::<i64>("n")?)));
    let server = server_loaders(server).build().unwrap();

    let core = SchemaBuilder::new()
        .add_sdl(LOADER_SDL)
        .sync_resolver("Query", "posts", |ctx| {
            Ok(post_items(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        });
    let core = core_loaders(core).build().unwrap();

    Workload {
        name: "dataloader N+1 (100 posts, 2 levels)",
        fields: 1 + 100 * 5,
        server,
        server_request: Box::new(|| Request::new(LOADER_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| {
            let reg = Arc::new(
                LoaderRegistry::new()
                    .loader(DataLoader::new(AuthorLoader))
                    .loader(DataLoader::new(OrgLoader)),
            );
            ExecutionRequest::new(LOADER_QUERY)
                .data_arc(Arc::clone(&reg))
                .dispatcher(Arc::new(RegistryDispatcher(reg)))
        }),
    }
}

/// Same N+1 dataloader workload registered with named `async fn(&Ctx<'_>)`
/// resolvers (`resolver_async_fn`, borrowing `&Ctx<'_>` across `.await`).
fn dataloader_async_fn() -> Workload {
    async fn post_author(ctx: &Ctx<'_>) -> Result<Option<Value>, Error> {
        let id = ctx.parent_field::<i64>("id")?;
        Ok(ctx.loader::<AuthorLoader>()?.load(id % 20).await?)
    }

    async fn author_org(ctx: &Ctx<'_>) -> Result<Option<Value>, Error> {
        let id = ctx.parent_field::<i64>("id")?;
        Ok(ctx.loader::<OrgLoader>()?.load(id % 5).await?)
    }

    let server = Server::builder()
        .sdl(LOADER_SDL)
        .loader(AuthorLoader)
        .loader(OrgLoader)
        .query("posts", |ctx| Ok(post_items(ctx.arg::<i64>("n")?)))
        .resolver_async_fn("Post", "author", post_author)
        .resolver_async_fn("Author", "org", author_org)
        .build()
        .unwrap();

    let core = SchemaBuilder::new()
        .add_sdl(LOADER_SDL)
        .sync_resolver("Query", "posts", |ctx| {
            Ok(post_items(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        });
    let core = core_loaders(core).build().unwrap();

    Workload {
        name: "dataloader N+1 (async_fn, 100 posts)",
        fields: 1 + 100 * 5,
        server,
        server_request: Box::new(|| Request::new(LOADER_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| {
            let reg = Arc::new(
                LoaderRegistry::new()
                    .loader(DataLoader::new(AuthorLoader))
                    .loader(DataLoader::new(OrgLoader)),
            );
            ExecutionRequest::new(LOADER_QUERY)
                .data_arc(Arc::clone(&reg))
                .dispatcher(Arc::new(RegistryDispatcher(reg)))
        }),
    }
}

/// Same N+1 dataloader workload registered via `AsyncFieldResolver` (`resolver_impl`)
/// to verify `resolver_async_fn` adds zero overhead over the borrowing trait path.
fn dataloader_async_resolver() -> Workload {
    struct PostAuthor;
    impl AsyncFieldResolver for PostAuthor {
        type Output = Option<Value>;
        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<Self::Output, Error> {
            let id = ctx.parent_field::<i64>("id")?;
            Ok(ctx.loader::<AuthorLoader>()?.load(id % 20).await?)
        }
    }

    struct AuthorOrg;
    impl AsyncFieldResolver for AuthorOrg {
        type Output = Option<Value>;
        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<Self::Output, Error> {
            let id = ctx.parent_field::<i64>("id")?;
            Ok(ctx.loader::<OrgLoader>()?.load(id % 5).await?)
        }
    }

    let server = Server::builder()
        .sdl(LOADER_SDL)
        .loader(AuthorLoader)
        .loader(OrgLoader)
        .query("posts", |ctx| Ok(post_items(ctx.arg::<i64>("n")?)))
        .resolver_impl("Post", "author", PostAuthor)
        .resolver_impl("Author", "org", AuthorOrg)
        .build()
        .unwrap();

    let core = SchemaBuilder::new()
        .add_sdl(LOADER_SDL)
        .sync_resolver("Query", "posts", |ctx| {
            Ok(post_items(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        });
    let core = core_loaders(core).build().unwrap();

    Workload {
        name: "dataloader N+1 (AsyncFieldResolver, 100 posts)",
        fields: 1 + 100 * 5,
        server,
        server_request: Box::new(|| Request::new(LOADER_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| {
            let reg = Arc::new(
                LoaderRegistry::new()
                    .loader(DataLoader::new(AuthorLoader))
                    .loader(DataLoader::new(OrgLoader)),
            );
            ExecutionRequest::new(LOADER_QUERY)
                .data_arc(Arc::clone(&reg))
                .dispatcher(Arc::new(RegistryDispatcher(reg)))
        }),
    }
}

#[derive(SimpleObject, Clone)]
#[graphql(name = "Post", resolvers = "author")]
struct TypedPost {
    pub id: i64,
}

#[derive(SimpleObject, Clone)]
#[graphql(name = "Author", resolvers = "org")]
struct TypedAuthor {
    pub id: i64,
    pub name: String,
}

#[derive(SimpleObject, Clone)]
#[graphql(name = "Org")]
struct TypedOrg {
    pub name: String,
}

#[derive(Clone, Copy)]
struct TypedAuthorLoader;

impl BatchLoader for TypedAuthorLoader {
    type Key = i64;
    type Value = TypedAuthor;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, TypedAuthor>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    TypedAuthor {
                        id: k,
                        name: format!("author {k}"),
                    },
                )
            })
            .collect()))
    }
}

#[derive(Clone, Copy)]
struct TypedOrgLoader;

impl BatchLoader for TypedOrgLoader {
    type Key = i64;
    type Value = TypedOrg;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, TypedOrg>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    TypedOrg {
                        name: format!("org {k}"),
                    },
                )
            })
            .collect()))
    }
}

fn typed_post_items(n: i64) -> Vec<TypedPost> {
    (0..n).map(|id| TypedPost { id }).collect()
}

fn typed_core_workload(name: &'static str, server: Server) -> Workload {
    let core = SchemaBuilder::new()
        .add_sdl(LOADER_SDL)
        .sync_resolver("Query", "posts", |ctx| {
            let n = ctx
                .arg_value("n")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(typed_post_items(n).into_value())
        })
        .async_resolver("Post", "author", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>();
            let id = ctx.parent.downcast_ref::<TypedPost>().map_or(0, |p| p.id);
            async move {
                let reg = reg.ok_or_else(|| FieldError::new("no registry"))?;
                let loader = reg
                    .get::<TypedAuthorLoader>()
                    .ok_or_else(|| FieldError::new("no loader"))?;
                Ok(loader
                    .load(id % 20)
                    .await
                    .map_err(|e| -> FieldError { match e {} })?
                    .map_or(Value::Null, IntoValue::into_value))
            }
        })
        .async_resolver("Author", "org", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>();
            let id = ctx.parent.downcast_ref::<TypedAuthor>().map_or(0, |a| a.id);
            async move {
                let reg = reg.ok_or_else(|| FieldError::new("no registry"))?;
                let loader = reg
                    .get::<TypedOrgLoader>()
                    .ok_or_else(|| FieldError::new("no loader"))?;
                Ok(loader
                    .load(id % 5)
                    .await
                    .map_err(|e| -> FieldError { match e {} })?
                    .map_or(Value::Null, IntoValue::into_value))
            }
        })
        .build()
        .unwrap();

    Workload {
        name,
        fields: 1 + 100 * 5,
        server,
        server_request: Box::new(|| Request::new(LOADER_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| {
            let reg = Arc::new(
                LoaderRegistry::new()
                    .loader(DataLoader::new(TypedAuthorLoader))
                    .loader(DataLoader::new(TypedOrgLoader)),
            );
            ExecutionRequest::new(LOADER_QUERY)
                .data_arc(Arc::clone(&reg))
                .dispatcher(Arc::new(RegistryDispatcher(reg)))
        }),
    }
}

/// Same N+1 dataloader workload with `#[derive(SimpleObject)]` typed parents
/// and detached closure resolvers (`ctx.parent::<T>()`).
fn dataloader_typed() -> Workload {
    let server = Server::builder()
        .sdl(LOADER_SDL)
        .loader(TypedAuthorLoader)
        .loader(TypedOrgLoader)
        .query("posts", |ctx| Ok(typed_post_items(ctx.arg::<i64>("n")?)))
        .resolver("Post", "author", |ctx| {
            let loader = ctx.loader::<TypedAuthorLoader>()?;
            let id = ctx.parent::<TypedPost>()?.id;
            Ok(async move { Ok(loader.load(id % 20).await?) })
        })
        .resolver("Author", "org", |ctx| {
            let loader = ctx.loader::<TypedOrgLoader>()?;
            let id = ctx.parent::<TypedAuthor>()?.id;
            Ok(async move { Ok(loader.load(id % 5).await?) })
        })
        .build()
        .unwrap();
    typed_core_workload("dataloader N+1 (typed, 100 posts)", server)
}

/// Same N+1 dataloader workload with typed parents and `resolver_async_fn`.
fn dataloader_typed_async_fn() -> Workload {
    async fn post_author(ctx: &Ctx<'_>) -> Result<Option<TypedAuthor>, Error> {
        let id = ctx.parent::<TypedPost>()?.id;
        Ok(ctx.loader::<TypedAuthorLoader>()?.load(id % 20).await?)
    }

    async fn author_org(ctx: &Ctx<'_>) -> Result<Option<TypedOrg>, Error> {
        let id = ctx.parent::<TypedAuthor>()?.id;
        Ok(ctx.loader::<TypedOrgLoader>()?.load(id % 5).await?)
    }

    let server = Server::builder()
        .sdl(LOADER_SDL)
        .loader(TypedAuthorLoader)
        .loader(TypedOrgLoader)
        .query("posts", |ctx| Ok(typed_post_items(ctx.arg::<i64>("n")?)))
        .resolver_async_fn("Post", "author", post_author)
        .resolver_async_fn("Author", "org", author_org)
        .build()
        .unwrap();
    typed_core_workload("dataloader N+1 (typed async_fn, 100 posts)", server)
}

/// Same N+1 dataloader workload with typed parents and `AsyncFieldResolver`
/// (`resolver_impl`).
fn dataloader_typed_async_resolver() -> Workload {
    struct TypedPostAuthor;
    impl AsyncFieldResolver for TypedPostAuthor {
        type Output = Option<TypedAuthor>;
        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<Self::Output, Error> {
            let id = ctx.parent::<TypedPost>()?.id;
            Ok(ctx.loader::<TypedAuthorLoader>()?.load(id % 20).await?)
        }
    }

    struct TypedAuthorOrg;
    impl AsyncFieldResolver for TypedAuthorOrg {
        type Output = Option<TypedOrg>;
        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<Self::Output, Error> {
            let id = ctx.parent::<TypedAuthor>()?.id;
            Ok(ctx.loader::<TypedOrgLoader>()?.load(id % 5).await?)
        }
    }

    let server = Server::builder()
        .sdl(LOADER_SDL)
        .loader(TypedAuthorLoader)
        .loader(TypedOrgLoader)
        .query("posts", |ctx| Ok(typed_post_items(ctx.arg::<i64>("n")?)))
        .resolver_impl("Post", "author", TypedPostAuthor)
        .resolver_impl("Author", "org", TypedAuthorOrg)
        .build()
        .unwrap();
    typed_core_workload(
        "dataloader N+1 (typed AsyncFieldResolver, 100 posts)",
        server,
    )
}

/// The server's loader-backed `Post.author` / `Author.org` resolvers.
pub(super) fn server_loaders(builder: ServerBuilder) -> ServerBuilder {
    builder
        .loader(AuthorLoader)
        .loader(OrgLoader)
        .resolver("Post", "author", |ctx| {
            let loader = ctx.loader::<AuthorLoader>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move { Ok(loader.load(id % 20).await?) })
        })
        .resolver("Author", "org", |ctx| {
            let loader = ctx.loader::<OrgLoader>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move { Ok(loader.load(id % 5).await?) })
        })
}

/// The same resolvers wired by hand on core, reading a `LoaderRegistry`
/// from the request data.
pub(super) fn core_loaders(builder: SchemaBuilder) -> SchemaBuilder {
    builder
        .async_resolver("Post", "author", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>();
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            async move {
                let reg = reg.ok_or_else(|| FieldError::new("no registry"))?;
                let loader = reg
                    .get::<AuthorLoader>()
                    .ok_or_else(|| FieldError::new("no loader"))?;
                Ok(loader
                    .load(id % 20)
                    .await
                    .map_err(|e| -> FieldError { match e {} })?
                    .unwrap_or(Value::Null))
            }
        })
        .async_resolver("Author", "org", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>();
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            async move {
                let reg = reg.ok_or_else(|| FieldError::new("no registry"))?;
                let loader = reg
                    .get::<OrgLoader>()
                    .ok_or_else(|| FieldError::new("no loader"))?;
                Ok(loader
                    .load(id % 5)
                    .await
                    .map_err(|e| -> FieldError { match e {} })?
                    .unwrap_or(Value::Null))
            }
        })
}

/// A fresh loader registry (with its dispatcher) for one request or event.
pub(super) fn core_registry(data: RequestData) -> (RequestData, Arc<dyn BatchDispatcher>) {
    let reg = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(AuthorLoader))
            .loader(DataLoader::new(OrgLoader)),
    );
    let mut data = data;
    data.insert_arc(Arc::clone(&reg));
    (data, Arc::new(RegistryDispatcher(reg)))
}

// -- custom scalars ---------------------------------------------------------

const SCALAR_SDL: &str =
    "scalar Money type Query { prices(n: Int!): [Money!]! total(amounts: [Money!]!): Money! }";
const SCALAR_QUERY: &str =
    r#"{ prices(n: 200) total(amounts: ["1.25", "2.50", "3.75", "10.00"]) }"#;

fn money_out(cents: i64) -> Value {
    Value::String(format!("{}.{:02}", cents / 100, cents % 100))
}

fn money_in(v: &Value) -> Option<i64> {
    let (units, cents) = v.as_str()?.split_once('.')?;
    Some(units.parse::<i64>().ok()? * 100 + cents.parse::<i64>().ok()?)
}

struct MoneyCoercer;

impl ScalarCoercer for MoneyCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        value
            .as_i64()
            .map(money_out)
            .ok_or_else(|| FieldError::new("Money"))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        money_in(value)
            .map(Value::Int)
            .ok_or_else(|| FieldError::new("Money"))
    }
}

/// 200 custom-scalar serialisations plus parsed list input.
fn scalars() -> Workload {
    let prices = |n: i64| Value::List((0..n).map(|i| Value::Int(i * 101)).collect());
    let server = Server::builder()
        .sdl(SCALAR_SDL)
        .scalar(
            "Money",
            |v| v.as_i64().map(money_out).ok_or_else(|| Error::new("Money")),
            |v| {
                money_in(v)
                    .map(Value::Int)
                    .ok_or_else(|| Error::new("Money"))
            },
        )
        .query("prices", move |ctx| Ok(prices(ctx.arg::<i64>("n")?)))
        .query("total", |ctx| {
            Ok(ctx.arg::<Vec<i64>>("amounts")?.iter().sum::<i64>())
        })
        .build()
        .unwrap();
    let core = SchemaBuilder::new()
        .add_sdl(SCALAR_SDL)
        .scalar_coercer("Money", MoneyCoercer)
        .sync_resolver("Query", "prices", move |ctx| {
            Ok(prices(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        })
        .sync_resolver("Query", "total", |ctx| {
            let sum = ctx
                .arg_value("amounts")
                .and_then(Value::as_list)
                .map_or(0, |l| l.iter().filter_map(Value::as_i64).sum::<i64>());
            Ok(Value::Int(sum))
        })
        .build()
        .unwrap();
    Workload {
        name: "custom scalars (200 out, 4 in)",
        fields: 2,
        server,
        server_request: Box::new(|| Request::new(SCALAR_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| ExecutionRequest::new(SCALAR_QUERY)),
    }
}

// -- error mapping ----------------------------------------------------------

#[derive(Debug)]
struct OutOfStock(i64);

impl std::fmt::Display for OutOfStock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} out of stock", self.0)
    }
}

impl std::error::Error for OutOfStock {}

impl ToFieldError for OutOfStock {
    fn to_field_error(&self) -> FieldError {
        FieldError::new(format!("Item {} is out of stock", self.0))
            .with_extension("code", Value::from("OUT_OF_STOCK"))
    }
}

const ERROR_SDL: &str = "type Query { items(n: Int!): [Item!]! } type Item { id: Int! stock: Int }";
const ERROR_QUERY: &str = "{ items(n: 50) { id stock } }";

/// 50 field errors from a domain error type mapped to `extensions.code`.
fn errors() -> Workload {
    let server = Server::builder()
        .sdl(ERROR_SDL)
        .map_error_impl::<OutOfStock>()
        .query("items", |ctx| Ok(items(ctx.arg::<i64>("n")?)))
        .resolver("Item", "stock", |ctx| -> Result<i64, Error> {
            Err(OutOfStock(ctx.parent_field("id")?))?
        })
        .build()
        .unwrap();
    let core = SchemaBuilder::new()
        .add_sdl(ERROR_SDL)
        .sync_resolver("Query", "items", |ctx| {
            Ok(items(
                ctx.arg_value("n")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            ))
        })
        .sync_resolver("Item", "stock", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Err(OutOfStock(id).to_field_error())
        })
        .build()
        .unwrap();
    Workload {
        name: "error mapping (50 errors)",
        fields: 1 + 50 * 2,
        server,
        server_request: Box::new(|| Request::new(ERROR_QUERY)),
        core: Arc::new(core),
        core_request: Box::new(|| ExecutionRequest::new(ERROR_QUERY)),
    }
}

// -- federation entities ----------------------------------------------------

const ENTITY_COUNT: usize = 100;

fn representations_value(count: usize, mix: EntityMix) -> Value {
    let src = representations(count, mix);
    let ast = artemis_parser::parse_const_value(&src).expect("valid representations");
    Value::from_const_ast(&ast).expect("constant representations")
}

fn product(rep: artemis_federation::Representation) -> Value {
    let mut fields = rep.into_fields();
    if !fields.contains_key("id") {
        let id = fields
            .get("sku")
            .and_then(Value::as_str)
            .map_or_else(String::new, |s| format!("id-{s}"));
        fields.insert("id".to_owned(), Value::String(id));
    }
    Value::Object(fields)
}

fn products_builder() -> ServerBuilder {
    Server::builder()
        .sdl(PRODUCTS_SDL)
        .query("product", |_| Ok(Value::Null))
        .query("deprecatedProduct", |_| Ok(Value::Null))
        .resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let total: Option<i64> = ctx.parent_field("totalProductsCreated")?;
            let years: Option<i64> = ctx.parent_field("yearsOfEmployment")?;
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Some(t / y),
                _ => None,
            })
        })
        .entity("Product", |_ctx, rep| Ok(product(rep)))
        .entity("ProductResearch", |_ctx, rep| Ok(rep.into_value()))
        .entity("User", |_ctx, rep| Ok(rep.into_value()))
        .entity("DeprecatedProduct", |_ctx, rep| Ok(rep.into_value()))
        .entity("Inventory", |_ctx, rep| Ok(rep.into_value()))
}

fn products_core() -> Schema {
    SubgraphBuilder::new()
        .add_sdl(PRODUCTS_SDL)
        .sync_resolver("Query", "product", |_| Ok(Value::Null))
        .sync_resolver("Query", "deprecatedProduct", |_| Ok(Value::Null))
        .sync_resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let obj = ctx.parent.as_object();
            let total = obj
                .and_then(|o| o.get("totalProductsCreated"))
                .and_then(Value::as_i64);
            let years = obj
                .and_then(|o| o.get("yearsOfEmployment"))
                .and_then(Value::as_i64);
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Value::Int(t / y),
                _ => Value::Null,
            })
        })
        .sync_entity_resolver("Product", |_ctx, rep| Ok(product(rep)))
        .sync_entity_resolver("ProductResearch", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("DeprecatedProduct", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("Inventory", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .unwrap()
        .into_schema()
}

const ENTITIES_QUERY: &str = artemis_bench::corpora::federation::ENTITIES_QUERY;

/// `_entities` with 100 mixed-type representations (incl. `@requires`).
fn entities() -> Workload {
    let reps = representations_value(ENTITY_COUNT, EntityMix::MixedTypes);
    let vars = {
        let mut m = OrderedMap::with_capacity(1);
        m.insert("representations".to_owned(), reps);
        m
    };
    let v2 = vars.clone();
    Workload {
        name: "_entities (100 mixed reps)",
        fields: ENTITY_COUNT as u64,
        server: products_builder().build().unwrap(),
        server_request: Box::new(move || Request::new(ENTITIES_QUERY).variables(vars.clone())),
        core: Arc::new(products_core()),
        core_request: Box::new(move || ExecutionRequest::new(ENTITIES_QUERY).variables(v2.clone())),
    }
}
