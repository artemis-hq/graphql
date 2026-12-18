//! Shared workloads for the runtime benches: one schema, one store and the
//! same resolver logic, registered twice — by hand with `artemis-server`'s
//! runtime API and with `artemis-schema-first` — so any difference between the
//! two is the macros' overhead (the target is zero).

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unnecessary_wraps,
    clippy::unused_async,
    clippy::unused_async_trait_impl
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_schema_first::{InputObject, SimpleObject, resolvers};
use artemis_server::stream::{Iter, iter};
use artemis_server::{Error, Request, Response, Server, ServerBuilder, Value};

/// The benchmarked schema: root fields with arguments and input objects,
/// injected data, async dataloader-backed fields, parent-field resolvers,
/// a dataloader-backed entity, and two list streams (a root one with sync
/// setup, a per-parent one with async setup).
pub const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

type Query {
  product(id: ID!): Product
  products(first: Int = 10, filter: ProductFilter): [Product!]!
  viewer: String
  productStream(first: Int = 10): [Product!]!
}

type Product @key(fields: "id") {
  id: ID!
  name: String!
  price: Int!
  label: String!
  author: Author!
  related(first: Int = 3): [Product!]!
}

type Author {
  id: ID!
  name: String!
}

input ProductFilter {
  minPrice: Int
  nameContains: String
}
"#;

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
        Arc::new(Self { products })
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

fn label(name: &str, price: i64) -> String {
    format!("{name} (${price})")
}

fn base(store: &Arc<Store>) -> ServerBuilder {
    Server::builder()
        .sdl(SDL)
        .app_data_arc(Arc::clone(store))
        .loader(AuthorLoader)
        .loader(ProductLoader(Arc::clone(store)))
        .incremental_delivery(true)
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
        .entity_loader::<ProductLoader>("Product", "id")
        .build()
        .expect("hand-written server")
}

#[derive(InputObject)]
struct ProductFilter {
    min_price: Option<i64>,
    name_contains: Option<String>,
}

/// The same registrations written with macros.
pub struct MacroResolvers;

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
    fn products(
        first: Option<usize>,
        filter: Option<ProductFilter>,
        #[data] store: &Store,
    ) -> Vec<Product> {
        let (min_price, contains) = filter.map_or((None, None), |f| (f.min_price, f.name_contains));
        store.list(first.unwrap_or(10), min_price, contains.as_deref())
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
}

/// The registrations generated by the macros.
pub fn macros(store: &Arc<Store>) -> Server {
    base(store)
        .register(MacroResolvers)
        .build()
        .expect("macro server")
}

/// A benchmarked request.
pub struct Workload {
    pub name: &'static str,
    pub query: String,
    pub viewer: bool,
    /// Executed with `execute_incremental` (`@stream` / `@defer`), every
    /// payload collected.
    pub incremental: bool,
}

/// A workload's result: one response, or every incremental payload.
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
    pub fn all() -> Vec<Self> {
        let reps: Vec<String> = (0..50)
            .map(|i| format!("{{ __typename: \"Product\", id: \"p{i}\" }}"))
            .collect();
        vec![
            Self {
                name: "root arguments + data",
                query: "{ products(first: 20, filter: { minPrice: 10 }) { id name price } viewer }".into(),
                viewer: true,
                incremental: false,
            },
            Self {
                name: "parent fields (sync)",
                query: "{ products(first: 100) { label } }".into(),
                viewer: false,
                incremental: false,
            },
            Self {
                name: "dataloader fields (async)",
                query: "{ products(first: 100) { author { name } } }".into(),
                viewer: false,
                incremental: false,
            },
            Self {
                name: "async root + loader",
                query: r#"{ a: product(id: "p1") { name } b: product(id: "p2") { name } c: product(id: "p404") { name } }"#.into(),
                viewer: false,
                incremental: false,
            },
            Self {
                name: "_entities (50, loader)",
                query: format!(
                    "{{ _entities(representations: [{}]) {{ ... on Product {{ id label }} }} }}",
                    reps.join(", ")
                ),
                viewer: false,
                incremental: false,
            },
            Self {
                name: "list stream (collected)",
                query: "{ productStream(first: 100) { id name } }".into(),
                viewer: false,
                incremental: false,
            },
            Self {
                name: "list stream (@stream)",
                query: "{ productStream(first: 100) @stream(initialCount: 10) { id name } }"
                    .into(),
                viewer: false,
                incremental: true,
            },
            Self {
                name: "list stream per parent (async)",
                query: "{ products(first: 20) { related(first: 5) { id } } }".into(),
                viewer: false,
                incremental: false,
            },
        ]
    }

    /// Run this workload on `server`.
    pub async fn run(&self, server: &Server) -> Outcome {
        if !self.incremental {
            return Outcome::One(server.execute(self.request()).await);
        }
        match server.execute_incremental(self.request()).await {
            Err(response) => Outcome::One(response),
            Ok(mut stream) => {
                let mut payloads = Vec::new();
                while let Some(payload) = stream.next().await {
                    payloads.push(payload);
                }
                Outcome::Payloads(payloads)
            }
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
        if self.incremental {
            assert!(
                matches!(a, Outcome::Payloads(ref p) if p.len() > 2),
                "{}",
                self.name
            );
        }
        assert_eq!(a.to_json_string(), b.to_json_string(), "{}", self.name);
    }
}
