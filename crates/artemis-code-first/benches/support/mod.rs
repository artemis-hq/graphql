//! Shared medium-schema startup and runtime comparison workloads for
//! `artemis-code-first` benches:
//!
//! 1. **Startup**: building a realistic ~25-type federated code-first schema
//!    (`Schema::builder()...build()`, `Schema::to_sdl()`, and full
//!    `Server::builder().register(schema).build()`).
//! 2. **Runtime**: executing queries and subscriptions against the code-first
//!    `Server` vs an equivalent hand-written `artemis-server` `Server` built
//!    from the same SDL and store.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::missing_panics_doc,
    clippy::unnecessary_wraps,
    clippy::unused_async
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use artemis_code_first::{
    Enum, FederationVersion, Id, InputObject, Interface, Scalar, Schema, SimpleObject, Union,
    object,
};
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::stream::{Iter, iter};
use artemis_server::{
    Ctx, DetachedFieldResolver, Error, Request, Response, Server, ServerBuilder, Value,
};

// ---------------------------------------------------------------------------
// Custom scalars & enums
// ---------------------------------------------------------------------------

fn id_pass(v: &Value) -> Result<Value, Error> {
    Ok(v.clone())
}

#[derive(Scalar, Clone, Debug)]
#[graphql(serialize = id_pass, parse = id_pass, specified_by = "https://example.com/sku")]
pub struct Sku(pub String);

#[derive(Scalar, Clone, Debug)]
#[graphql(serialize = id_pass, parse = id_pass)]
pub struct Timestamp(pub i64);

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProductStatus {
    Active,
    Draft,
    #[deprecated(note = "use ARCHIVED")]
    LegacyHidden,
    Archived,
}

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderStatus {
    Pending,
    Paid,
    Shipped,
    Delivered,
    Cancelled,
}

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Currency {
    Usd,
    Eur,
    Gbp,
    Jpy,
}

#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortOrder {
    Asc,
    Desc,
}

// ---------------------------------------------------------------------------
// Input objects (with defaults, nested inputs, enums, scalars)
// ---------------------------------------------------------------------------

#[derive(InputObject, Clone, Debug)]
pub struct PriceRangeInput {
    pub min: Option<i64>,
    pub max: Option<i64>,
    #[graphql(default = 100)]
    pub scale: i64,
}

#[derive(InputObject, Clone, Debug)]
pub struct ProductFilterInput {
    pub status: Option<ProductStatus>,
    pub min_price: Option<i64>,
    pub name_contains: Option<String>,
    pub sku: Option<Sku>,
    pub range: Option<PriceRangeInput>,
    #[graphql(default = 20)]
    pub limit: usize,
    #[graphql(default = false)]
    pub include_archived: bool,
}

#[derive(InputObject, Clone, Debug)]
pub struct PageInput {
    #[graphql(default = 25)]
    pub first: usize,
    pub after: Option<String>,
    #[graphql(default_sdl = "ASC")]
    pub order: SortOrder,
}

#[derive(InputObject, Clone, Debug)]
pub struct CreateReviewInput {
    pub product_id: Id,
    pub rating: i32,
    pub title: String,
    pub body: Option<String>,
}

#[derive(InputObject, Clone, Debug)]
#[graphql(one_of)]
pub struct LookupInput {
    pub id: Option<Id>,
    pub sku: Option<Sku>,
}

// ---------------------------------------------------------------------------
// SimpleObjects (with federation directives, docs, nested objects, complex)
// ---------------------------------------------------------------------------

/// Monetary amount in minor units.
#[derive(SimpleObject, Clone, Debug)]
#[graphql(shareable)]
pub struct Money {
    pub amount: i64,
    pub currency: Currency,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(shareable)]
pub struct Address {
    pub line1: String,
    pub city: String,
    pub country: String,
    pub postal_code: String,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key(fields = "id", resolvable = false), shareable, tag = "catalog")]
pub struct Author {
    pub id: Id,
    pub name: String,
    pub bio: String,
    pub joined_at: Timestamp,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key(fields = "id", resolvable = false), shareable)]
pub struct Category {
    pub id: Id,
    pub slug: String,
    pub title: String,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key = "id", complex, shareable, tag = "catalog")]
pub struct Product {
    pub id: Id,
    pub sku: Sku,
    pub name: String,
    pub price: i64,
    pub status: ProductStatus,
    pub money: Money,
    pub created_at: Timestamp,
    pub tags: Vec<String>,
    #[graphql(skip)]
    pub author_id: String,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key = "id", complex)]
pub struct Review {
    pub id: Id,
    pub rating: i32,
    pub title: String,
    pub body: String,
    pub created_at: Timestamp,
    #[graphql(skip)]
    pub author_id: String,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key(fields = "id", resolvable = false))]
pub struct Customer {
    pub id: Id,
    pub name: String,
    pub email: String,
    pub billing: Address,
    pub shipping: Option<Address>,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(shareable)]
pub struct OrderLine {
    pub product_id: Id,
    pub quantity: i32,
    pub unit_price: Money,
}

#[derive(SimpleObject, Clone, Debug)]
#[graphql(key = "id", complex)]
pub struct Order {
    pub id: Id,
    pub status: OrderStatus,
    pub customer: Customer,
    pub lines: Vec<OrderLine>,
    pub total: Money,
    pub placed_at: Timestamp,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct Warehouse {
    pub id: Id,
    pub code: String,
    pub address: Address,
    pub capacity: i32,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct InventoryRecord {
    pub sku: Sku,
    pub warehouse: Warehouse,
    pub available: i32,
    pub reserved: i32,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct PageInfo {
    pub has_next_page: bool,
    pub end_cursor: Option<String>,
    pub total_count: i64,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct ProductConnection {
    pub items: Vec<Product>,
    pub page_info: PageInfo,
}

// ---------------------------------------------------------------------------
// Unions & Interfaces
// ---------------------------------------------------------------------------

#[derive(Union, Clone, Debug)]
pub enum SearchHit {
    Product(Product),
    Author(Author),
    Category(Category),
}

#[derive(Union, Clone, Debug)]
pub enum AuditSubject {
    Order(Order),
    Review(Review),
    Customer(Customer),
}

#[derive(Interface, Clone, Debug)]
#[graphql(field(name = "id", ty = "Id", desc = "Globally unique identifier"))]
pub enum Node {
    Product(Product),
    Author(Author),
    Category(Category),
    Review(Review),
    Order(Order),
}

#[derive(Interface, Clone, Debug)]
#[graphql(field(name = "createdAt", ty = "Timestamp"))]
pub enum Timestamped {
    Product(Product),
    Review(Review),
}

// ---------------------------------------------------------------------------
// Store & DataLoaders
// ---------------------------------------------------------------------------

pub struct Store {
    products: Vec<Product>,
    authors: Vec<Author>,
}

impl Store {
    pub fn new(n: usize) -> Arc<Self> {
        let authors: Vec<Author> = (0..8)
            .map(|i| Author {
                id: Id::from(format!("a{i}")),
                name: format!("Author a{i}"),
                bio: format!("Bio for author {i}"),
                joined_at: Timestamp(1_700_000_000 + i64::from(i)),
            })
            .collect();
        let products = (0..n)
            .map(|i| {
                let ii = i64::try_from(i).unwrap();
                Product {
                    id: Id::from(format!("p{i}")),
                    sku: Sku(format!("SKU-{i:04}")),
                    name: format!("Product {i}"),
                    price: ii * 7 % 100,
                    status: match i % 3 {
                        0 => ProductStatus::Active,
                        1 => ProductStatus::Draft,
                        _ => ProductStatus::Archived,
                    },
                    money: Money {
                        amount: (ii * 7 % 100) * 100,
                        currency: Currency::Usd,
                    },
                    created_at: Timestamp(1_700_000_000 + ii),
                    tags: vec!["featured".to_owned(), format!("t{}", i % 5)],
                    author_id: format!("a{}", i % 8),
                }
            })
            .collect();
        Arc::new(Self { products, authors })
    }

    fn get(&self, id: &str) -> Option<&Product> {
        self.products.iter().find(|p| p.id.as_str() == id)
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
                    id: Id::from(id.clone()),
                    name: format!("Author {id}"),
                    bio: format!("Bio for {id}"),
                    joined_at: Timestamp(1_700_000_000),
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

// ---------------------------------------------------------------------------
// Complex objects & root types
// ---------------------------------------------------------------------------

fn format_label(name: &str, price: i64) -> String {
    format!("{name} (${price})")
}

#[object(complex)]
#[entity(key = "id", loader = ProductLoader)]
impl Product {
    /// Formatted label.
    fn label(&self) -> String {
        format_label(&self.name, self.price)
    }

    /// Resolve the product's author via `DataLoader`.
    async fn author(&self, loader: DataLoader<AuthorLoader>) -> Result<Author, Error> {
        loader
            .load(self.author_id.clone())
            .await?
            .ok_or_else(|| Error::internal_message(format!("no author {}", self.author_id)))
    }
}

#[object(complex)]
#[entity(from_representation)]
impl Review {
    async fn author(&self, loader: DataLoader<AuthorLoader>) -> Result<Author, Error> {
        loader
            .load(self.author_id.clone())
            .await?
            .ok_or_else(|| Error::internal_message(format!("no author {}", self.author_id)))
    }
}

#[object(complex)]
#[entity(from_representation)]
impl Order {
    fn item_count(&self) -> i32 {
        self.lines.iter().map(|l| l.quantity).sum()
    }
}

pub struct Query {
    pub prefix: String,
}

#[object]
impl Query {
    fn products(
        &self,
        #[graphql(default = 10)] first: usize,
        filter: Option<ProductFilterInput>,
        #[data] store: &Store,
    ) -> Vec<Product> {
        let (min_price, contains) = filter.map_or((None, None), |f| (f.min_price, f.name_contains));
        let _ = &self.prefix;
        store.list(first, min_price, contains.as_deref())
    }

    async fn featured(
        &self,
        id: Id,
        loader: DataLoader<ProductLoader>,
    ) -> Result<Option<Product>, Error> {
        let mut prod = loader.load(id.into_inner()).await?;
        if let Some(p) = &mut prod {
            p.name.insert_str(0, &self.prefix);
        }
        Ok(prod)
    }

    fn search(
        &self,
        #[graphql(default = 20)] limit: usize,
        #[data] store: &Store,
    ) -> Vec<SearchHit> {
        let _ = &self.prefix;
        let mut out = Vec::with_capacity(limit);
        for (i, p) in store.list(limit, None, None).into_iter().enumerate() {
            if i % 3 == 0 {
                out.push(SearchHit::Author(
                    store.authors[i % store.authors.len()].clone(),
                ));
            } else {
                out.push(SearchHit::Product(p));
            }
        }
        out
    }

    fn nodes(&self, #[graphql(default = 20)] limit: usize, #[data] store: &Store) -> Vec<Node> {
        let _ = &self.prefix;
        let mut out = Vec::with_capacity(limit);
        for (i, p) in store.list(limit, None, None).into_iter().enumerate() {
            if i % 3 == 0 {
                out.push(Node::Author(store.authors[i % store.authors.len()].clone()));
            } else {
                out.push(Node::Product(p));
            }
        }
        out
    }

    fn connection(&self, page: Option<PageInput>, #[data] store: &Store) -> ProductConnection {
        let _ = &self.prefix;
        let first = page.map_or(10, |p| p.first);
        let items = store.list(first, None, None);
        let total = i64::try_from(items.len()).unwrap();
        ProductConnection {
            items,
            page_info: PageInfo {
                has_next_page: false,
                end_cursor: None,
                total_count: total,
            },
        }
    }

    fn lookup(&self, _by: LookupInput) -> Option<Product> {
        let _ = &self.prefix;
        None
    }

    fn inventory(&self, _sku: Sku) -> Option<InventoryRecord> {
        let _ = &self.prefix;
        None
    }

    fn audit(&self) -> Vec<AuditSubject> {
        let _ = &self.prefix;
        Vec::new()
    }

    fn recent(&self) -> Vec<Timestamped> {
        let _ = &self.prefix;
        Vec::new()
    }
}

pub struct Mutation;

#[object]
impl Mutation {
    fn create_review(input: CreateReviewInput) -> Review {
        Review {
            id: Id::from(format!("r-{}", input.product_id.as_str())),
            rating: input.rating,
            title: input.title,
            body: input.body.unwrap_or_default(),
            created_at: Timestamp(1_700_000_000),
            author_id: "a0".to_owned(),
        }
    }
}

pub struct Subscription;

#[object(subscription)]
impl Subscription {
    #[allow(unknown_lints, clippy::unused_async_trait_impl)]
    async fn product_events(
        #[graphql(default = 10)] limit: usize,
        #[data] store: Arc<Store>,
    ) -> Iter<std::vec::IntoIter<Product>> {
        iter(store.list(limit, None, None))
    }
}

// ---------------------------------------------------------------------------
// Schema & Server builders
// ---------------------------------------------------------------------------

pub fn build_schema() -> Schema {
    Schema::builder()
        .federation(FederationVersion::V2_3)
        .query(Query {
            prefix: "★ ".to_owned(),
        })
        .mutation(Mutation)
        .subscription(Subscription)
        .build()
}

pub fn build_code_first_server(store: &Arc<Store>) -> Server {
    let schema = build_schema();
    Server::builder()
        .app_data_arc(Arc::clone(store))
        .loader(AuthorLoader)
        .loader(ProductLoader(Arc::clone(store)))
        .register(schema)
        .build()
        .expect("code-first server")
}

struct HandFeatured {
    prefix: String,
}

impl DetachedFieldResolver for HandFeatured {
    type Output = Option<Product>;

    fn resolve<'a>(
        &'a self,
        ctx: &Ctx<'_>,
    ) -> Result<impl Future<Output = Result<Self::Output, Error>> + Send + use<'a>, Error> {
        let id = ctx.arg::<Id>("id")?;
        let loader = ctx.loader::<ProductLoader>()?;
        Ok(async move {
            let mut prod = loader.load(id.into_inner()).await?;
            if let Some(p) = &mut prod {
                p.name.insert_str(0, &self.prefix);
            }
            Ok(prod)
        })
    }
}

/// Hand-written `artemis-server` equivalent over the exact same generated SDL.
#[allow(clippy::too_many_lines)]
pub fn build_hand_server(sdl: &str, store: &Arc<Store>) -> Server {
    ServerBuilder::new()
        .sdl(sdl)
        .app_data_arc(Arc::clone(store))
        .loader(AuthorLoader)
        .loader(ProductLoader(Arc::clone(store)))
        .scalar("Sku", id_pass, id_pass)
        .scalar("Timestamp", id_pass, id_pass)
        .query("products", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(10);
            let filter = ctx.arg::<Option<ProductFilterInput>>("filter")?;
            let (min_price, contains) =
                filter.map_or((None, None), |f| (f.min_price, f.name_contains));
            let store = ctx.data::<Store>()?;
            Ok(store.list(first, min_price, contains.as_deref()))
        })
        .query_impl(
            "featured",
            HandFeatured {
                prefix: "★ ".to_owned(),
            },
        )
        .query("search", |ctx| {
            let limit = ctx.arg::<Option<usize>>("limit")?.unwrap_or(20);
            let store = ctx.data::<Store>()?;
            let mut out = Vec::with_capacity(limit);
            for (i, p) in store.list(limit, None, None).into_iter().enumerate() {
                if i % 3 == 0 {
                    out.push(SearchHit::Author(
                        store.authors[i % store.authors.len()].clone(),
                    ));
                } else {
                    out.push(SearchHit::Product(p));
                }
            }
            Ok(out)
        })
        .query("nodes", |ctx| {
            let limit = ctx.arg::<Option<usize>>("limit")?.unwrap_or(20);
            let store = ctx.data::<Store>()?;
            let mut out = Vec::with_capacity(limit);
            for (i, p) in store.list(limit, None, None).into_iter().enumerate() {
                if i % 3 == 0 {
                    out.push(Node::Author(store.authors[i % store.authors.len()].clone()));
                } else {
                    out.push(Node::Product(p));
                }
            }
            Ok(out)
        })
        .query("connection", |ctx| {
            let page = ctx.arg::<Option<PageInput>>("page")?;
            let first = page.map_or(10, |p| p.first);
            let store = ctx.data::<Store>()?;
            let items = store.list(first, None, None);
            let total = i64::try_from(items.len()).unwrap();
            Ok(ProductConnection {
                items,
                page_info: PageInfo {
                    has_next_page: false,
                    end_cursor: None,
                    total_count: total,
                },
            })
        })
        .query("lookup", |_ctx| Ok(Option::<Product>::None))
        .query("inventory", |_ctx| Ok(Option::<InventoryRecord>::None))
        .query("audit", |_ctx| Ok(Vec::<AuditSubject>::new()))
        .query("recent", |_ctx| Ok(Vec::<Timestamped>::new()))
        .mutation("createReview", |ctx| {
            let input = ctx.arg::<CreateReviewInput>("input")?;
            Ok(Review {
                id: Id::from(format!("r-{}", input.product_id.as_str())),
                rating: input.rating,
                title: input.title,
                body: input.body.unwrap_or_default(),
                created_at: Timestamp(1_700_000_000),
                author_id: "a0".to_owned(),
            })
        })
        .subscription("productEvents", |ctx| {
            let limit = ctx.arg::<Option<usize>>("limit")?.unwrap_or(10);
            let store = ctx.data_arc::<Store>()?;
            Ok(async move { Ok(iter(store.list(limit, None, None))) })
        })
        .resolver("Product", "label", |ctx| {
            let p = ctx.parent::<Product>()?;
            Ok(format_label(&p.name, p.price))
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
        .resolver("Review", "author", |ctx| {
            let loader = ctx.loader::<AuthorLoader>()?;
            let id = ctx.parent::<Review>()?.author_id.clone();
            Ok(async move {
                loader
                    .load(id.clone())
                    .await?
                    .ok_or_else(|| Error::internal_message(format!("no author {id}")))
            })
        })
        .resolver("Order", "itemCount", |ctx| {
            let order = ctx.parent::<Order>()?;
            Ok(order.lines.iter().map(|l| l.quantity).sum::<i32>())
        })
        .entity_loader::<ProductLoader>("Product", "id")
        .entity_from_representation("Review")
        .entity_from_representation("Order")
        .build()
        .expect("hand-written server")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Query,
    Subscription,
}

pub struct Workload {
    pub name: &'static str,
    pub query: &'static str,
    pub mode: Mode,
}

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
        vec![
            Self {
                name: "cf #[object] sync + filter",
                query: "{ products(first: 20, filter: { minPrice: 10 }) { id name price } }",
                mode: Mode::Query,
            },
            Self {
                name: "cf #[object] stateful &self async",
                query: r#"{ a: featured(id: "p1") { name } b: featured(id: "p2") { name } c: featured(id: "p3") { name } d: featured(id: "p4") { name } e: featured(id: "p5") { name } f: featured(id: "p6") { name } g: featured(id: "p7") { name } h: featured(id: "p8") { name } i: featured(id: "p9") { name } j: featured(id: "p10") { name } }"#,
                mode: Mode::Query,
            },
            Self {
                name: "cf #[object(complex)] sync",
                query: "{ products(first: 100) { label } }",
                mode: Mode::Query,
            },
            Self {
                name: "cf #[object(complex)] async loader",
                query: "{ products(first: 100) { author { name } } }",
                mode: Mode::Query,
            },
            Self {
                name: "cf #[derive(Union)] (50 items)",
                query: "{ search(limit: 50) { __typename ... on Product { id name } ... on Author { id name } } }",
                mode: Mode::Query,
            },
            Self {
                name: "cf #[derive(Interface)] (50 items)",
                query: "{ nodes(limit: 50) { __typename id ... on Product { name } ... on Author { name } } }",
                mode: Mode::Query,
            },
            Self {
                name: "cf #[object(subscription)] (20)",
                query: "subscription { productEvents(limit: 20) { id name } }",
                mode: Mode::Subscription,
            },
        ]
    }

    pub async fn run(&self, server: &Server) -> Outcome {
        match self.mode {
            Mode::Query => Outcome::One(server.execute(Request::new(self.query)).await),
            Mode::Subscription => match server.subscribe(Request::new(self.query)).await {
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

    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime, hand: &Server, cf: &Server) {
        let a = rt.block_on(self.run(hand));
        let b = rt.block_on(self.run(cf));
        assert_eq!(a.errors(), 0, "{}: {}", self.name, a.to_json_string());
        assert_eq!(a.to_json_string(), b.to_json_string(), "{}", self.name);
    }
}
