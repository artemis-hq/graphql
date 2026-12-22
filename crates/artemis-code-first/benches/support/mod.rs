//! Shared schema, store, and workloads for the `artemis-code-first` startup
//! and runtime benchmarks (`code_first` and `code_first_allocs`).

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unnecessary_wraps,
    clippy::unused_async,
    clippy::unused_async_trait_impl
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::sync::Arc;

use artemis_code_first::{
    CustomScalar, Enum, FederationVersion, Id, InputObject, Interface, Scalar, ScalarCoercer,
    Schema, SimpleObject, Union, object,
};
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::stream::{Iter, iter};
use artemis_server::{Error, FieldError, Request, Response, Server, Value};

// ---------------------------------------------------------------------------
// Custom scalars (newtype + CustomScalar trait)
// ---------------------------------------------------------------------------

fn serialize_cents(v: &Value) -> Result<Value, Error> {
    match v {
        Value::Int(n) => Ok(Value::Int(*n)),
        _ => Err(Error::new("expected int for Cents")),
    }
}

fn parse_cents(v: &Value) -> Result<Value, Error> {
    match v {
        Value::Int(n) => Ok(Value::Int(*n)),
        _ => Err(Error::new("expected int for Cents")),
    }
}

/// Monetary amount in minor units.
#[derive(Scalar, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(
    serialize = serialize_cents,
    parse = parse_cents,
    specified_by = "https://example.com/cents"
)]
pub struct Cents(pub i64);

/// Simulated third-party timestamp wrapper using `#[graphql(custom)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawTimestamp(pub i64);

#[derive(Scalar, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(custom)]
pub struct Timestamp(pub RawTimestamp);

pub struct TimestampCoercer;

impl ScalarCoercer for TimestampCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        value
            .as_i64()
            .map(Value::Int)
            .ok_or_else(|| FieldError::new("expected int timestamp"))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        value
            .as_i64()
            .map(Value::Int)
            .ok_or_else(|| FieldError::new("expected int timestamp"))
    }
}

impl CustomScalar for Timestamp {
    const NAME: &'static str = "Timestamp";

    fn to_value(&self) -> Value {
        Value::Int(self.0.0)
    }

    fn from_scalar_value(value: &Value) -> Result<Self, Error> {
        value
            .as_i64()
            .map(|n| Self(RawTimestamp(n)))
            .ok_or_else(|| Error::new("expected int timestamp"))
    }

    fn coercer() -> impl ScalarCoercer + 'static {
        TimestampCoercer
    }
}

// ---------------------------------------------------------------------------
// Enums, inputs, objects, unions, interfaces
// ---------------------------------------------------------------------------

/// Product availability status.
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Available for purchase.
    Active,
    /// Temporarily out of stock.
    OutOfStock,
    #[deprecated(note = "use ARCHIVED")]
    LegacyHidden,
    #[graphql(name = "ARCHIVED")]
    Archived,
}

/// Filter options for catalog listings.
#[derive(InputObject, Debug, Clone)]
pub struct ProductFilter {
    pub status: Option<Status>,
    pub min_price: Option<Cents>,
    #[graphql(default = 20)]
    pub limit: usize,
    #[graphql(default = true)]
    pub include_tags: bool,
}

/// A catalog category.
#[derive(SimpleObject, Debug, Clone)]
#[graphql(shareable)]
pub struct Category {
    /// Category identifier.
    pub id: Id,
    /// Display name.
    pub name: String,
    pub slug: String,
}

/// A catalog author.
#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "id")]
pub struct Author {
    pub id: Id,
    pub name: String,
    pub bio: Option<String>,
}

/// A catalog product.
#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "id", shareable, tag = "catalog", complex)]
pub struct Product {
    /// Unique identifier.
    pub id: Id,
    /// Display name.
    pub name: String,
    pub price: Cents,
    pub status: Status,
    pub updated_at: Timestamp,
    pub tags: Vec<String>,
    pub category: Category,
    #[graphql(skip)]
    pub author_id: String,
}

/// A customer review.
#[derive(SimpleObject, Debug, Clone)]
pub struct Review {
    pub id: Id,
    pub rating: i32,
    pub body: String,
    pub created_at: Timestamp,
}

/// Unified search hit across catalog types.
#[derive(Union, Debug, Clone)]
pub enum SearchHit {
    Product(Product),
    Author(Author),
    Category(Category),
}

/// Any globally identifiable node.
#[derive(Interface, Debug, Clone)]
#[graphql(
    field(name = "id", ty = "Id", desc = "Unique identifier"),
    field(name = "name", ty = "String", desc = "Display name")
)]
pub enum Node {
    Product(Product),
    Author(Author),
    Category(Category),
}

// ---------------------------------------------------------------------------
// Store and loaders
// ---------------------------------------------------------------------------

pub struct Store {
    pub products: Vec<Product>,
    pub authors: Vec<Author>,
    pub categories: Vec<Category>,
}

impl Store {
    pub fn new(n: usize) -> Arc<Self> {
        let categories: Vec<Category> = (0..8)
            .map(|i| Category {
                id: Id::from(format!("c{i}")),
                name: format!("Category {i}"),
                slug: format!("cat-{i}"),
            })
            .collect();
        let authors: Vec<Author> = (0..8)
            .map(|i| Author {
                id: Id::from(format!("a{i}")),
                name: format!("Author {i}"),
                bio: Some(format!("Bio for author {i}")),
            })
            .collect();
        let statuses = [Status::Active, Status::OutOfStock, Status::Archived];
        let products = (0..n)
            .map(|i| {
                let i_i64 = i64::try_from(i).unwrap();
                Product {
                    id: Id::from(format!("p{i}")),
                    name: format!("Product {i}"),
                    price: Cents((i_i64 * 17 % 100) * 100),
                    status: statuses[i % statuses.len()],
                    updated_at: Timestamp(RawTimestamp(1_700_000_000 + i_i64)),
                    tags: vec![format!("t{}", i % 5), format!("g{}", i % 3)],
                    category: categories[i % categories.len()].clone(),
                    author_id: format!("a{}", i % authors.len()),
                }
            })
            .collect();
        Arc::new(Self {
            products,
            authors,
            categories,
        })
    }

    pub fn get_product(&self, id: &str) -> Option<&Product> {
        self.products.iter().find(|p| p.id.as_str() == id)
    }

    pub fn list_products(
        &self,
        status: Option<Status>,
        min_price: Option<Cents>,
        limit: usize,
    ) -> Vec<Product> {
        self.products
            .iter()
            .filter(|p| {
                status.is_none_or(|s| p.status == s) && min_price.is_none_or(|m| p.price.0 >= m.0)
            })
            .take(limit)
            .cloned()
            .collect()
    }
}

#[derive(Clone)]
pub struct AuthorLoader(pub Arc<Store>);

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
            .filter_map(|id| {
                self.0
                    .authors
                    .iter()
                    .find(|a| a.id.as_str() == id)
                    .map(|a| (id.clone(), a.clone()))
            })
            .collect();
        ready(Ok(found))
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
            .filter_map(|id| self.0.get_product(id).map(|p| (id.clone(), p.clone())))
            .collect();
        ready(Ok(found))
    }
}

// ---------------------------------------------------------------------------
// Code-first #[object] definitions
// ---------------------------------------------------------------------------

#[object(complex)]
#[entity(key = "id", loader = ProductLoader)]
impl Product {
    /// Formatted label computed from fields on `&self`.
    fn label(&self) -> String {
        format!("{} ({}c)", self.name, self.price.0)
    }

    /// Reads `status` and `price` via `#[parent("...")]` (exercises `from_object_field`).
    fn summary(#[parent("status")] status: Status, #[parent("price")] price: Cents) -> String {
        format!("{status:?}:{}", price.0)
    }

    /// Async dataloader-backed author field.
    async fn author(&self, loader: DataLoader<AuthorLoader>) -> Result<Author, Error> {
        loader
            .load(self.author_id.clone())
            .await?
            .ok_or_else(|| Error::internal_message(format!("no author {}", self.author_id)))
    }
}

pub struct Query {
    pub store: Arc<Store>,
    pub prefix: String,
}

#[object]
impl Query {
    /// Fetch one product by ID via dataloader.
    async fn product(id: Id, loader: DataLoader<ProductLoader>) -> Result<Option<Product>, Error> {
        Ok(loader.load(id.into_inner()).await?)
    }

    /// Stateful `&self` async resolver.
    async fn tagged_product(&self, id: Id) -> Option<String> {
        self.store
            .get_product(id.as_str())
            .map(|p| format!("{}:{}", self.prefix, p.name))
    }

    /// Filtered product list with input object defaults.
    fn products(
        &self,
        #[graphql(default = 10)] first: usize,
        filter: Option<ProductFilter>,
    ) -> Vec<Product> {
        let (status, min_price, limit) =
            filter.map_or((None, None, first), |f| (f.status, f.min_price, f.limit));
        self.store.list_products(status, min_price, limit)
    }

    /// Union search hits.
    fn search(&self, #[graphql(default = 5)] limit: usize) -> Vec<SearchHit> {
        let mut out = Vec::with_capacity(limit * 2);
        for p in self.store.products.iter().take(limit) {
            out.push(SearchHit::Product(p.clone()));
        }
        for a in self.store.authors.iter().take(limit) {
            out.push(SearchHit::Author(a.clone()));
        }
        out
    }

    /// Interface nodes.
    fn nodes(&self, #[graphql(default = 5)] limit: usize) -> Vec<Node> {
        let mut out = Vec::with_capacity(limit * 2);
        for p in self.store.products.iter().take(limit) {
            out.push(Node::Product(p.clone()));
        }
        for c in self.store.categories.iter().take(limit) {
            out.push(Node::Category(c.clone()));
        }
        out
    }

    /// Echo a custom scalar timestamp.
    fn echo_timestamp(ts: Timestamp) -> Timestamp {
        ts
    }
}

pub struct Subscription;

#[object(subscription)]
impl Subscription {
    fn ticks(#[graphql(default = 20)] count: i64) -> Iter<std::ops::Range<i64>> {
        iter(0..count)
    }
}

// ---------------------------------------------------------------------------
// Schema & server builders
// ---------------------------------------------------------------------------

pub fn build_schema(store: &Arc<Store>) -> Schema {
    Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(Query {
            store: Arc::clone(store),
            prefix: "cf".to_owned(),
        })
        .subscription(Subscription)
        .register_type::<Review>()
        .build()
}

pub fn build_code_first_server(store: &Arc<Store>) -> Server {
    let schema = build_schema(store);
    Server::builder()
        .loader(AuthorLoader(Arc::clone(store)))
        .loader(ProductLoader(Arc::clone(store)))
        .register(schema)
        .entity_from_representation("Author")
        .build()
        .expect("code-first server")
}

/// Hand-written equivalent using the exact SDL generated by `build_schema` so
/// runtime comparison isolates macro registration overhead.
pub fn build_hand_written_server(store: &Arc<Store>) -> Server {
    let sdl = build_schema(store).to_sdl();
    let store_q = Arc::clone(store);
    let store_s = Arc::clone(store);
    let store_n = Arc::clone(store);
    let store_t = Arc::clone(store);
    Server::builder()
        .sdl(&sdl)
        .loader(AuthorLoader(Arc::clone(store)))
        .loader(ProductLoader(Arc::clone(store)))
        .scalar("Cents", serialize_cents, parse_cents)
        .scalar_impl("Timestamp", TimestampCoercer)
        .query("product", |ctx| {
            let id = ctx.arg::<Id>("id")?;
            let loader = ctx.loader::<ProductLoader>()?;
            Ok(async move { Ok(loader.load(id.into_inner()).await?) })
        })
        .query("taggedProduct", move |ctx| {
            let id = ctx.arg::<Id>("id")?;
            let store = Arc::clone(&store_t);
            Ok(async move {
                Ok(store
                    .get_product(id.as_str())
                    .map(|p| format!("cf:{}", p.name)))
            })
        })
        .query("products", move |ctx| {
            let first = ctx.arg::<usize>("first")?;
            let filter = ctx.arg::<Option<ProductFilter>>("filter")?;
            let (status, min_price, limit) =
                filter.map_or((None, None, first), |f| (f.status, f.min_price, f.limit));
            Ok(store_q.list_products(status, min_price, limit))
        })
        .query("search", move |ctx| {
            let limit = ctx.arg::<usize>("limit")?;
            let mut out = Vec::with_capacity(limit * 2);
            for p in store_s.products.iter().take(limit) {
                out.push(SearchHit::Product(p.clone()));
            }
            for a in store_s.authors.iter().take(limit) {
                out.push(SearchHit::Author(a.clone()));
            }
            Ok(out)
        })
        .query("nodes", move |ctx| {
            let limit = ctx.arg::<usize>("limit")?;
            let mut out = Vec::with_capacity(limit * 2);
            for p in store_n.products.iter().take(limit) {
                out.push(Node::Product(p.clone()));
            }
            for c in store_n.categories.iter().take(limit) {
                out.push(Node::Category(c.clone()));
            }
            Ok(out)
        })
        .query("echoTimestamp", |ctx| ctx.arg::<Timestamp>("ts"))
        .resolver("Product", "label", |ctx| {
            let p = ctx.parent::<Product>()?;
            Ok(format!("{} ({}c)", p.name, p.price.0))
        })
        .resolver("Product", "summary", |ctx| {
            let status = ctx.parent_field::<Status>("status")?;
            let price = ctx.parent_field::<Cents>("price")?;
            Ok(format!("{status:?}:{}", price.0))
        })
        .resolver("Product", "author", |ctx| {
            let loader = ctx.loader::<AuthorLoader>()?;
            let author_id = ctx.parent::<Product>()?.author_id.clone();
            Ok(async move {
                loader
                    .load(author_id.clone())
                    .await?
                    .ok_or_else(|| Error::internal_message(format!("no author {author_id}")))
            })
        })
        .subscription("ticks", |ctx| {
            let count = ctx.arg::<i64>("count")?;
            Ok(iter(0..count))
        })
        .entity_loader::<ProductLoader>("Product", "id")
        .entity_from_representation("Author")
        .build()
        .expect("hand-written server")
}

// ---------------------------------------------------------------------------
// Workloads
// ---------------------------------------------------------------------------

pub struct Workload {
    pub name: &'static str,
    pub query: &'static str,
    pub subscription: bool,
}

impl Workload {
    pub fn all() -> Vec<Self> {
        vec![
            Self {
                name: "cf sync + filter + scalars",
                query: "{ products(filter: { status: ACTIVE, minPrice: 1000, limit: 25 }) { id name price status updatedAt category { name } } echoTimestamp(ts: 1700000042) }",
                subscription: false,
            },
            Self {
                name: "cf complex sync (label)",
                query: "{ products(first: 100) { label } }",
                subscription: false,
            },
            Self {
                name: "cf parent_field (Enum + Scalar)",
                query: "{ products(first: 100) { summary } }",
                subscription: false,
            },
            Self {
                name: "cf stateful &self async",
                query: r#"{ a: taggedProduct(id: "p1") b: taggedProduct(id: "p2") c: taggedProduct(id: "p3") d: taggedProduct(id: "p4") e: taggedProduct(id: "p5") }"#,
                subscription: false,
            },
            Self {
                name: "cf union + interface",
                query: "{ search(limit: 10) { __typename ... on Product { id name } ... on Author { id name } } nodes(limit: 10) { __typename id name } }",
                subscription: false,
            },
            Self {
                name: "cf subscription (20 events)",
                query: "subscription { ticks(count: 20) }",
                subscription: true,
            },
        ]
    }

    pub async fn run(&self, server: &Server) -> String {
        if !self.subscription {
            let resp: Response = server.execute(Request::new(self.query)).await;
            assert!(resp.errors.is_empty(), "{}: {:?}", self.name, resp.errors);
            return resp.to_json_string();
        }
        let mut stream = server
            .subscribe(Request::new(self.query))
            .await
            .expect("subscribe");
        let mut out = String::new();
        while let Some(resp) = stream.next().await {
            assert!(resp.errors.is_empty(), "{}: {:?}", self.name, resp.errors);
            out.push_str(&resp.to_json_string());
            out.push('\n');
        }
        out
    }

    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime, hand: &Server, cf: &Server) {
        let a = rt.block_on(self.run(hand));
        let b = rt.block_on(self.run(cf));
        assert_eq!(a, b, "mismatch on {}", self.name);
    }
}
