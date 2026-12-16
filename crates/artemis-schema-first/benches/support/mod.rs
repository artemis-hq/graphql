//! Shared workloads for the runtime benches: one schema, one store and the
//! same resolver logic, registered twice — by hand with `artemis-server`'s
//! runtime API and with `artemis-schema-first` — so any difference between the
//! two is the macros' overhead (the target is zero).

#![allow(
    dead_code,
    unreachable_pub,
    clippy::missing_panics_doc,
    clippy::unnecessary_wraps,
    clippy::unused_async,
    clippy::unused_async_trait_impl
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_schema_first::{Enum, InputObject, Scalar, SimpleObject, resolvers};
use artemis_server::stream::{Iter, iter};
use artemis_server::{
    Ctx, DetachedFieldResolver, Error, Request, Response, Server, ServerBuilder, Value,
};

/// The benchmarked schema: root fields with arguments and input objects,
/// injected data, async dataloader-backed fields, stateful `&self` async
/// resolvers, parent-field resolvers (typed parent and `#[parent("field")]`
/// for `Enum`/`Scalar`), dataloader-backed / key-fn / batch entities,
/// subscriptions, and list streams.
pub const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

scalar Sku

enum ItemStatus {
  ACTIVE
  ARCHIVED
  DRAFT
}

type Query {
  product(id: ID!): Product
  featured(id: ID!): Product
  products(first: Int = 10, filter: ProductFilter): [Product!]!
  catalogItems(first: Int = 10): [CatalogItem!]!
  viewer: String
  productStream(first: Int = 10): [Product!]!
}

type Subscription {
  productEvents(limit: Int = 10): Product!
}

type Product @key(fields: "id") {
  id: ID!
  name: String!
  price: Int!
  label: String!
  author: Author!
  related(first: Int = 3): [Product!]!
}

type CatalogItem {
  id: ID!
  sku: Sku!
  status: ItemStatus!
  summary: String!
}

type Author @key(fields: "id") {
  id: ID!
  name: String!
}

type Category @key(fields: "id") {
  id: ID!
  name: String!
}

type Tag @key(fields: "id") {
  id: ID!
  label: String!
}

input ProductFilter {
  minPrice: Int
  nameContains: String
}
"#;

#[derive(Scalar, Clone, Debug)]
pub struct Sku(pub String);

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemStatus {
    Active,
    Archived,
    Draft,
}

#[derive(SimpleObject, Clone)]
pub struct CatalogItem {
    pub id: String,
    pub sku: Sku,
    pub status: ItemStatus,
}

#[derive(SimpleObject, Clone)]
pub struct Category {
    pub id: String,
    pub name: String,
}

#[derive(SimpleObject, Clone)]
pub struct Tag {
    pub id: String,
    pub label: String,
}

#[derive(SimpleObject, Clone)]
pub struct Product {
    pub id: String,
    pub name: String,
    pub price: i64,
    #[graphql(skip)]
    pub author_id: String,
}

#[derive(SimpleObject, Clone)]
pub struct Author {
    pub id: String,
    pub name: String,
}

/// The in-memory store.
pub struct Store {
    products: Vec<Product>,
    catalog_items: Vec<CatalogItem>,
}

impl Store {
    pub fn new(n: usize) -> Arc<Self> {
        let products = (0..n)
            .map(|i| {
                let i = i64::try_from(i).unwrap();
                Product {
                    id: format!("p{i}"),
                    name: format!("Product {i}"),
                    price: i * 7 % 100,
                    author_id: format!("a{}", i % 8),
                }
            })
            .collect();
        let catalog_items = (0..n)
            .map(|i| CatalogItem {
                id: format!("c{i}"),
                sku: Sku(format!("SKU-{i:04}")),
                status: match i % 3 {
                    0 => ItemStatus::Active,
                    1 => ItemStatus::Archived,
                    _ => ItemStatus::Draft,
                },
            })
            .collect();
        Arc::new(Self {
            products,
            catalog_items,
        })
    }

    fn get(&self, id: &str) -> Option<&Product> {
        self.products.iter().find(|p| p.id == id)
    }

    fn list(&self, first: usize, min_price: Option<i64>, contains: Option<&str>) -> Vec<Product> {
        self.products
            .iter()
            .filter(|p| {
                min_price.is_none_or(|m| p.price >= m)
                    && contains.is_none_or(|c| p.name.contains(c))
            })
            .take(first)
            .cloned()
            .collect()
    }

    fn list_catalog_items(&self, first: usize) -> Vec<CatalogItem> {
        self.catalog_items.iter().take(first).cloned().collect()
    }
}

/// The request's caller.
pub struct Viewer(pub String);

#[derive(Clone)]
pub struct AuthorLoader;

impl BatchLoader for AuthorLoader {
    type Key = String;
    type Value = Author;
    type Error = Infallible;

    fn load_batch(
        &self,
        ids: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Author>, Infallible>> + Send {
        let found = ids
            .iter()
            .map(|id| {
                let author = Author {
                    id: id.clone(),
                    name: format!("Author {id}"),
                };
                (id.clone(), author)
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

#[derive(Clone)]
pub struct ProductLoader(pub Arc<Store>);

impl BatchLoader for ProductLoader {
    type Key = String;
    type Value = Product;
    type Error = Infallible;

    fn load_batch(
        &self,
        ids: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Product>, Infallible>> + Send {
        let found = ids
            .iter()
            .filter_map(|id| self.0.get(id).map(|p| (id.clone(), p.clone())))
            .collect();
        std::future::ready(Ok(found))
    }
}

#[derive(Clone)]
pub struct CategoryLoader;

impl BatchLoader for CategoryLoader {
    type Key = String;
    type Value = Category;
    type Error = Infallible;

    fn load_batch(
        &self,
        ids: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Category>, Infallible>> + Send {
        let found = ids
            .iter()
            .map(|id| {
                let cat = Category {
                    id: id.clone(),
                    name: format!("Category {id}"),
                };
                (id.clone(), cat)
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

fn label(name: &str, price: i64) -> String {
    format!("{name} (${price})")
}

fn summarize_item(sku: &Sku, status: ItemStatus) -> String {
    format!("{}:{status:?}", sku.0)
}

fn base(store: &Arc<Store>) -> ServerBuilder {
    Server::builder()
        .sdl(SDL)
        .app_data_arc(Arc::clone(store))
        .loader(AuthorLoader)
        .loader(ProductLoader(Arc::clone(store)))
        .loader(CategoryLoader)
        .scalar("Sku", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .incremental_delivery(true)
}

struct HandFeaturedResolver {
    prefix: String,
}

impl DetachedFieldResolver for HandFeaturedResolver {
    type Output = Option<Product>;

    fn resolve<'a>(
        &'a self,
        ctx: &Ctx<'_>,
    ) -> Result<impl Future<Output = Result<Self::Output, Error>> + Send + use<'a>, Error> {
        let id = ctx.arg::<String>("id")?;
        let loader = ctx.loader::<ProductLoader>()?;
        Ok(async move {
            let mut prod = loader.load(id).await?;
            if let Some(p) = &mut prod {
                p.name.insert_str(0, &self.prefix);
            }
            Ok(prod)
        })
    }
}

/// The registrations written by hand, with resolver bodies inlined into
/// the closures (the style of `examples/subgraph`). Both sides use the
/// unified closure API (`query`, `resolver`, returning `Ok(async move { … })`
/// so lookups fail synchronously with `?`); the macro side still saves two
/// allocations on `products(filter:)` because it decodes the argument into
/// the `ProductFilter` input object instead of cloning `Option<Value>`.
pub fn hand_written(store: &Arc<Store>) -> Server {
    base(store)
        .query("product", |ctx| {
            let loader = ctx.loader::<ProductLoader>()?;
            let id = ctx.arg::<String>("id")?;
            Ok(async move { Ok(loader.load(id).await?) })
        })
        .query_impl(
            "featured",
            HandFeaturedResolver {
                prefix: "★ ".to_owned(),
            },
        )
        .query("products", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(10);
            let filter = ctx.arg::<Option<Value>>("filter")?;
            let filter = filter.as_ref().and_then(Value::as_object);
            let min_price = filter
                .and_then(|f| f.get("minPrice"))
                .and_then(Value::as_i64);
            let contains = filter
                .and_then(|f| f.get("nameContains"))
                .and_then(Value::as_str);
            let store = ctx.data::<Store>()?;
            Ok(store.list(first, min_price, contains))
        })
        .query("catalogItems", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(10);
            let store = ctx.data::<Store>()?;
            Ok(store.list_catalog_items(first))
        })
        .query("viewer", |ctx| {
            Ok(ctx.data_opt::<Viewer>().map(|v| v.0.clone()))
        })
        .resolver("Product", "label", |ctx| {
            let p = ctx.parent::<Product>()?;
            Ok(label(&p.name, p.price))
        })
        .resolver("Product", "author", |ctx| {
            let loader = ctx.loader::<AuthorLoader>()?;
            let id = ctx.parent::<Product>()?.author_id.clone();
            Ok(async move {
                loader
                    .load(id.clone())
                    .await?
                    .ok_or_else(|| Error::internal_message(format!("no author {id}")))
            })
        })
        .resolver("CatalogItem", "summary", |ctx| {
            let item = ctx.parent::<CatalogItem>()?;
            Ok(summarize_item(&item.sku, item.status))
        })
        .query("productStream", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(10);
            let store = ctx.data::<Store>()?;
            Ok(iter(store.list(first, None, None)))
        })
        .resolver("Product", "related", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(3);
            let price = ctx.parent::<Product>()?.price;
            let store = ctx.data_arc::<Store>()?;
            Ok(async move { Ok(iter(store.list(first, Some(price), None))) })
        })
        .subscription("productEvents", |ctx| {
            let limit = ctx.arg::<Option<usize>>("limit")?.unwrap_or(10);
            let store = ctx.data_arc::<Store>()?;
            Ok(async move { Ok(iter(store.list(limit, None, None))) })
        })
        .entity_loader::<ProductLoader>("Product", "id")
        .entity("Author", |_ctx, rep| {
            let id = artemis_server::input_field::<String>(rep.fields(), "Author", "id")?;
            Ok(async move {
                Ok(Author {
                    name: format!("Author {id}"),
                    id,
                })
            })
        })
        .entity_loader_with_key::<CategoryLoader>("Category", |rep| {
            rep.get("id")
                .and_then(|v| <String as artemis_server::FromValue>::from_value(v).ok())
        })
        .entity_batch("Tag", |_ctx, reps| async move {
            let mut out = Vec::with_capacity(reps.len());
            for rep in reps {
                let id = artemis_server::input_field::<String>(rep.fields(), "Tag", "id")?;
                out.push(Ok(Tag {
                    label: format!("Tag {id}"),
                    id,
                }));
            }
            Ok(out)
        })
        .build()
        .expect("hand-written server")
}

#[derive(InputObject)]
struct ProductFilter {
    min_price: Option<i64>,
    name_contains: Option<String>,
}

/// The same registrations written with macros.
pub struct MacroResolvers {
    prefix: String,
}

#[resolvers]
#[entity(Product, key = "id", loader = ProductLoader)]
impl MacroResolvers {
    #[query]
    async fn product(
        id: String,
        loader: DataLoader<ProductLoader>,
    ) -> Result<Option<Product>, Error> {
        Ok(loader.load(id).await?)
    }

    #[query]
    async fn featured(
        &self,
        id: String,
        loader: DataLoader<ProductLoader>,
    ) -> Result<Option<Product>, Error> {
        let mut prod = loader.load(id).await?;
        if let Some(p) = &mut prod {
            p.name.insert_str(0, &self.prefix);
        }
        Ok(prod)
    }

    #[query]
    fn products(
        first: Option<usize>,
        filter: Option<ProductFilter>,
        #[data] store: &Store,
    ) -> Vec<Product> {
        let (min_price, contains) = filter.map_or((None, None), |f| (f.min_price, f.name_contains));
        store.list(first.unwrap_or(10), min_price, contains.as_deref())
    }

    #[query]
    fn catalog_items(first: Option<usize>, #[data] store: &Store) -> Vec<CatalogItem> {
        store.list_catalog_items(first.unwrap_or(10))
    }

    #[query]
    fn viewer(#[data] viewer: Option<&Viewer>) -> Option<String> {
        viewer.map(|v| v.0.clone())
    }

    #[resolver(Product)]
    fn label(#[parent] product: &Product) -> String {
        label(&product.name, product.price)
    }

    #[resolver(Product)]
    async fn author(
        #[parent] product: &Product,
        loader: DataLoader<AuthorLoader>,
    ) -> Result<Author, Error> {
        loader
            .load(product.author_id.clone())
            .await?
            .ok_or_else(|| Error::internal_message(format!("no author {}", product.author_id)))
    }

    #[resolver(CatalogItem)]
    fn summary(#[parent("sku")] sku: Sku, #[parent("status")] status: ItemStatus) -> String {
        summarize_item(&sku, status)
    }

    #[query(stream)]
    fn product_stream(
        first: Option<usize>,
        #[data] store: &Store,
    ) -> Iter<std::vec::IntoIter<Product>> {
        iter(store.list(first.unwrap_or(10), None, None))
    }

    #[resolver(Product, stream)]
    async fn related(
        first: Option<usize>,
        #[parent] product: &Product,
        #[data] store: Arc<Store>,
    ) -> Iter<std::vec::IntoIter<Product>> {
        iter(store.list(first.unwrap_or(3), Some(product.price), None))
    }

    #[subscription]
    async fn product_events(
        limit: Option<usize>,
        #[data] store: Arc<Store>,
    ) -> Iter<std::vec::IntoIter<Product>> {
        iter(store.list(limit.unwrap_or(10), None, None))
    }

    #[entity(Author)]
    async fn author_ref(id: String) -> Author {
        Author {
            name: format!("Author {id}"),
            id,
        }
    }

    #[entity_key(Category, loader = CategoryLoader)]
    fn category_key(id: String) -> String {
        id
    }

    #[entity(Tag, batch)]
    async fn tags_batch(#[field("id")] ids: Vec<String>) -> Vec<Tag> {
        ids.into_iter()
            .map(|id| Tag {
                label: format!("Tag {id}"),
                id,
            })
            .collect()
    }
}

/// The registrations generated by the macros.
pub fn macros(store: &Arc<Store>) -> Server {
    base(store)
        .register(MacroResolvers {
            prefix: "★ ".to_owned(),
        })
        .build()
        .expect("macro server")
}

/// Execution mode for a benchmarked request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Query,
    Incremental,
    Subscription,
}

/// A benchmarked request.
pub struct Workload {
    pub name: &'static str,
    pub query: String,
    pub viewer: bool,
    pub mode: Mode,
}

/// A workload's result: one response, or every incremental/subscription payload.
pub enum Outcome {
    One(Response),
    Payloads(Vec<Response>),
}

impl Outcome {
    pub fn errors(&self) -> usize {
        match self {
            Self::One(r) => r.errors.len(),
            Self::Payloads(p) => p.iter().map(|r| r.errors.len()).sum(),
        }
    }

    pub fn to_json_string(&self) -> String {
        match self {
            Self::One(r) => r.to_json_string(),
            Self::Payloads(p) => p
                .iter()
                .map(Response::to_json_string)
                .collect::<Vec<_>>()
                .join("\n"),
        }
    }
}

impl Workload {
    #[allow(clippy::too_many_lines)]
    pub fn all() -> Vec<Self> {
        let reps: Vec<String> = (0..50)
            .map(|i| format!("{{ __typename: \"Product\", id: \"p{i}\" }}"))
            .collect();
        let author_reps: Vec<String> = (0..50)
            .map(|i| format!("{{ __typename: \"Author\", id: \"a{i}\" }}"))
            .collect();
        let cat_reps: Vec<String> = (0..50)
            .map(|i| format!("{{ __typename: \"Category\", id: \"c{i}\" }}"))
            .collect();
        let tag_reps: Vec<String> = (0..50)
            .map(|i| format!("{{ __typename: \"Tag\", id: \"t{i}\" }}"))
            .collect();
        vec![
            Self {
                name: "root arguments + data",
                query: "{ products(first: 20, filter: { minPrice: 10 }) { id name price } viewer }".into(),
                viewer: true,
                mode: Mode::Query,
            },
            Self {
                name: "parent fields (sync)",
                query: "{ products(first: 100) { label } }".into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "parent_field (Enum + Scalar)",
                query: "{ catalogItems(first: 100) { summary } }".into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "dataloader fields (async)",
                query: "{ products(first: 100) { author { name } } }".into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "async root + loader",
                query: r#"{ a: product(id: "p1") { name } b: product(id: "p2") { name } c: product(id: "p404") { name } }"#.into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "stateful &self async",
                query: r#"{ a: featured(id: "p1") { name } b: featured(id: "p2") { name } c: featured(id: "p3") { name } d: featured(id: "p4") { name } e: featured(id: "p5") { name } f: featured(id: "p6") { name } g: featured(id: "p7") { name } h: featured(id: "p8") { name } i: featured(id: "p9") { name } j: featured(id: "p10") { name } }"#.into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "_entities (50, loader)",
                query: format!(
                    "{{ _entities(representations: [{}]) {{ ... on Product {{ id label }} }} }}",
                    reps.join(", ")
                ),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "_entities (50, single async)",
                query: format!(
                    "{{ _entities(representations: [{}]) {{ ... on Author {{ id name }} }} }}",
                    author_reps.join(", ")
                ),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "_entities (50, entity_key)",
                query: format!(
                    "{{ _entities(representations: [{}]) {{ ... on Category {{ id name }} }} }}",
                    cat_reps.join(", ")
                ),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "_entities (50, batch async)",
                query: format!(
                    "{{ _entities(representations: [{}]) {{ ... on Tag {{ id label }} }} }}",
                    tag_reps.join(", ")
                ),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "list stream (collected)",
                query: "{ productStream(first: 100) { id name } }".into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "list stream (@stream)",
                query: "{ productStream(first: 100) @stream(initialCount: 10) { id name } }"
                    .into(),
                viewer: false,
                mode: Mode::Incremental,
            },
            Self {
                name: "list stream per parent (async)",
                query: "{ products(first: 20) { related(first: 5) { id } } }".into(),
                viewer: false,
                mode: Mode::Query,
            },
            Self {
                name: "subscription (20 events)",
                query: "subscription { productEvents(limit: 20) { id name } }".into(),
                viewer: false,
                mode: Mode::Subscription,
            },
        ]
    }

    /// Run this workload on `server`.
    pub async fn run(&self, server: &Server) -> Outcome {
        match self.mode {
            Mode::Query => Outcome::One(server.execute(self.request()).await),
            Mode::Incremental => match server.execute_incremental(self.request()).await {
                Err(response) => Outcome::One(response),
                Ok(mut stream) => {
                    let mut payloads = Vec::new();
                    while let Some(payload) = stream.next().await {
                        payloads.push(payload);
                    }
                    Outcome::Payloads(payloads)
                }
            },
            Mode::Subscription => match server.subscribe(self.request()).await {
                Err(response) => Outcome::One(response),
                Ok(mut stream) => {
                    let mut payloads = Vec::new();
                    while let Some(payload) = stream.next().await {
                        payloads.push(payload);
                    }
                    Outcome::Payloads(payloads)
                }
            },
        }
    }

    pub fn request(&self) -> Request {
        let request = Request::new(self.query.clone());
        if self.viewer {
            request.data(Viewer("ada".into()))
        } else {
            request
        }
    }

    /// Both servers answer this workload identically and without errors.
    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime, hand: &Server, mac: &Server) {
        let a = rt.block_on(self.run(hand));
        let b = rt.block_on(self.run(mac));
        assert_eq!(a.errors(), 0, "{}: {}", self.name, a.to_json_string());
        if self.mode != Mode::Query {
            assert!(
                matches!(a, Outcome::Payloads(ref p) if p.len() > 2),
                "{}",
                self.name
            );
        }
        assert_eq!(a.to_json_string(), b.to_json_string(), "{}", self.name);
    }
}
