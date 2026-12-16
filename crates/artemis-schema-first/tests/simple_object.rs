//! Runtime tests for `#[derive(SimpleObject)]` and typed parents across both
//! `ServerBuilder` closures and `#[resolvers]` macros:
//! - returning structs directly, inside `Option`, `Vec`, `Result`, streams
//!   (`@stream` and subscriptions), `WithLocal<T>`, and `BatchLoader` /
//!   `entity_loader`;
//! - `#[graphql(skip)]` fields (including types that are neither `IntoValue`
//!   nor `Clone`) never reaching GraphQL responses;
//! - typed parent accessors (`#[parent] p: &T`, `Arc<T>`, owned `T` in sync
//!   and async resolvers; `ctx.parent::<T>()` and `ctx.parent_arc::<T>()`
//!   in closures), alongside `#[parent("field")]`, `ctx.parent_field`, and
//!   `ctx.parent_field_ref`;
//! - precedence when a struct field also has a registered field resolver;
//! - nested `SimpleObject`s, enums, custom scalars, interfaces/unions,
//!   renames, and federation `_entities`.

#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unnecessary_wraps,
    clippy::too_many_lines
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_schema_first::{Enum, Scalar, SimpleObject, resolvers};
use artemis_server::stream::{Iter, Stream, iter};
use artemis_server::{
    Error, IntoValue, LocalContext, Request, Server, TypedObject, Value, WithLocal,
};

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn query_json(server: &Server, query: &str) -> String {
    block_on(server.execute(Request::new(query))).to_json_string()
}

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

const SDL: &str = r#"
extend schema
  @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

scalar Timestamp

enum Status {
  ACTIVE
  ARCHIVED
}

interface Named {
  name: String!
}

union SearchResult = Product | Warehouse

type Query {
  product(sku: ID!): Product
  products: [Product!]!
  productStream: [Product!]!
  fallibleProduct(ok: Boolean!): Product!
  withLocalProduct: Product!
  renamed: RenamedType!
  search: [SearchResult!]!
  named: [Named!]!
  nonClone: NonCloneItem!
  nestedNonClone: OuterNonClone!
  overrideField: Overridden!
  wrongParent: WrongParentHost!
}

type Subscription {
  productUpdated: Product!
}

type Product implements Named @key(fields: "sku") {
  sku: ID!
  name: String!
  status: Status!
  updatedAt: Timestamp!
  badge: String!
  warehouse: Warehouse!
  ownedLabel: String!
  arcLabel: String!
  legacyFieldRead: String!
  localNote: String!
  primaryTag: Tag!
}

type Tag {
  label: String!
  computed: String!
}

type Warehouse {
  code: ID!
  city: String!
}

type RenamedType {
  custom_name: String!
  other_field: Int!
}

type NonCloneItem {
  id: ID!
  secretHits: Int!
}

type OuterNonClone {
  title: String!
  inner: NonCloneItem!
}

type Overridden {
  name: String!
  rawAndDecorated: String!
}

type WrongParentHost {
  bad: String!
}
"#;

/// Custom scalar serialized as a string prefix so we verify `AsFieldValue` /
/// `TakeFieldValue` passes the scalar's internal value through coercion.
#[derive(Scalar, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(serialize = serialize_ts, parse = parse_ts)]
struct Timestamp(i64);

fn serialize_ts(v: &Value) -> Result<Value, Error> {
    let n = v.as_i64().ok_or_else(|| Error::new("expected int"))?;
    Ok(Value::from(format!("ts:{n}")))
}

fn parse_ts(v: &Value) -> Result<Value, Error> {
    let s = v.as_str().ok_or_else(|| Error::new("expected string"))?;
    let n: i64 = s
        .strip_prefix("ts:")
        .and_then(|d| d.parse().ok())
        .ok_or_else(|| Error::new("bad ts"))?;
    Ok(Value::Int(n))
}

#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    Active,
    Archived,
}

/// Non-`IntoValue`, non-`Clone` internal state carried inside a `SimpleObject`.
struct InternalToken {
    label: String,
    reads: AtomicUsize,
}

#[derive(SimpleObject)]
struct NonCloneItem {
    id: String,
    #[graphql(skip)]
    token: InternalToken,
    #[graphql(skip)]
    skipped_flag: bool,
}

#[derive(SimpleObject)]
struct OuterNonClone {
    title: String,
    inner: NonCloneItem,
}

#[derive(SimpleObject, Clone)]
struct Tag {
    label: String,
    #[graphql(skip)]
    weight: i32,
}

#[derive(SimpleObject, Clone)]
struct Product {
    sku: String,
    name: String,
    status: Status,
    updated_at: Timestamp,
    primary_tag: Tag,
    #[graphql(skip)]
    warehouse_code: String,
    #[graphql(skip)]
    internal_rank: u32,
}

#[derive(SimpleObject, Clone)]
struct Warehouse {
    code: String,
    city: String,
}

#[derive(SimpleObject, Clone)]
#[graphql(name = "RenamedType", rename_all = "snake_case")]
struct InternalRenamed {
    #[graphql(name = "custom_name")]
    renamed: String,
    other_field: i32,
}

#[derive(SimpleObject, Clone)]
struct Overridden {
    name: String,
    #[graphql(skip)]
    prefix: String,
}

#[derive(SimpleObject, Clone)]
struct WrongParentHost {
    #[graphql(skip)]
    _marker: u8,
}

#[derive(Clone)]
struct LocalTag(String);

// ---------------------------------------------------------------------------
// Loaders
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ProductLoader;

impl BatchLoader for ProductLoader {
    type Key = String;
    type Value = Product;
    type Error = Infallible;

    async fn load_batch(&self, keys: &[String]) -> Result<HashMap<String, Product>, Infallible> {
        Ok(keys
            .iter()
            .filter(|k| k.as_str() != "missing")
            .map(|sku| (sku.clone(), sample_product(sku)))
            .collect())
    }
}

#[derive(Clone)]
struct WarehouseLoader;

impl BatchLoader for WarehouseLoader {
    type Key = String;
    type Value = Warehouse;
    type Error = Infallible;

    async fn load_batch(&self, keys: &[String]) -> Result<HashMap<String, Warehouse>, Infallible> {
        Ok(keys
            .iter()
            .map(|code| {
                (
                    code.clone(),
                    Warehouse {
                        code: code.clone(),
                        city: format!("City-{code}"),
                    },
                )
            })
            .collect())
    }
}

fn sample_product(sku: &str) -> Product {
    Product {
        sku: sku.to_owned(),
        name: format!("Item {sku}"),
        status: Status::Active,
        updated_at: Timestamp(42),
        primary_tag: Tag {
            label: format!("tag-{sku}"),
            weight: 7,
        },
        warehouse_code: format!("W-{sku}"),
        internal_rank: 99,
    }
}

// ---------------------------------------------------------------------------
// 1. Macro-registered server (`#[resolvers]`)
// ---------------------------------------------------------------------------

struct MacroApi;

#[resolvers]
#[entity(Product, key = "sku", loader = ProductLoader)]
impl MacroApi {
    #[query]
    async fn product(
        sku: String,
        loader: DataLoader<ProductLoader>,
    ) -> Result<Option<Product>, Error> {
        Ok(loader.load(sku).await?)
    }

    #[query]
    fn products() -> Vec<Product> {
        vec![sample_product("a"), sample_product("b")]
    }

    #[query(stream)]
    fn product_stream() -> Iter<std::vec::IntoIter<Product>> {
        iter(vec![sample_product("s1"), sample_product("s2")])
    }

    #[query]
    fn fallible_product(ok: bool) -> Result<Product, Error> {
        if ok {
            Ok(sample_product("ok"))
        } else {
            Err(Error::new("boom"))
        }
    }

    #[query]
    fn with_local_product() -> WithLocal<Product> {
        WithLocal::new(sample_product("loc"), LocalTag("scoped".into()))
    }

    #[query]
    fn renamed() -> InternalRenamed {
        InternalRenamed {
            renamed: "hello".into(),
            other_field: 7,
        }
    }

    #[query]
    fn search() -> Vec<Value> {
        vec![
            sample_product("u1").into_value(),
            Warehouse {
                code: "HOU".into(),
                city: "Houston".into(),
            }
            .into_value(),
        ]
    }

    #[query]
    fn named() -> Vec<Product> {
        vec![sample_product("n1")]
    }

    #[query]
    fn non_clone() -> NonCloneItem {
        NonCloneItem {
            id: "nc1".into(),
            token: InternalToken {
                label: "secret".into(),
                reads: AtomicUsize::new(0),
            },
            skipped_flag: true,
        }
    }

    #[query]
    fn nested_non_clone() -> OuterNonClone {
        OuterNonClone {
            title: "outer".into(),
            inner: NonCloneItem {
                id: "inner-nc".into(),
                token: InternalToken {
                    label: "hidden".into(),
                    reads: AtomicUsize::new(0),
                },
                skipped_flag: false,
            },
        }
    }

    #[query]
    fn override_field() -> Overridden {
        Overridden {
            name: "raw".into(),
            prefix: "pfx".into(),
        }
    }

    #[query]
    fn wrong_parent() -> WrongParentHost {
        WrongParentHost { _marker: 1 }
    }

    #[subscription]
    fn product_updated() -> impl Stream<Item = Product> + Send + use<> {
        iter(vec![sample_product("ev1"), sample_product("ev2")])
    }

    // Sync `#[parent] &T` reading both visible and internal/skip fields.
    #[resolver(Product)]
    fn badge(#[parent] product: &Product) -> String {
        format!("{}:{}", product.sku, product.internal_rank)
    }

    // Async `#[parent] &T` borrowing across an `.await`.
    #[resolver(Product)]
    async fn warehouse(
        #[parent] product: &Product,
        loader: DataLoader<WarehouseLoader>,
    ) -> Result<Warehouse, Error> {
        loader
            .load(product.warehouse_code.clone())
            .await?
            .ok_or_else(|| Error::internal_message("missing warehouse"))
    }

    // Owned `#[parent] T` (clones via `Clone`).
    #[resolver(Product)]
    fn owned_label(#[parent] product: Product) -> String {
        format!("owned:{}", product.sku)
    }

    // Async `#[parent] Arc<T>`.
    #[resolver(Product)]
    async fn arc_label(#[parent] product: Arc<Product>) -> String {
        tokio::task::yield_now().await;
        format!("arc:{}:{}", product.sku, product.warehouse_code)
    }

    // Existing `#[parent("name")]` field access continues to work on `Value::Typed`.
    #[resolver(Product)]
    fn legacy_field_read(#[parent("name")] name: String) -> String {
        format!("legacy:{name}")
    }

    #[resolver(Product)]
    fn local_note(#[parent] product: &Product, #[local] tag: Option<&LocalTag>) -> String {
        format!("{}:{}", product.sku, tag.map_or("none", |t| t.0.as_str()))
    }

    // Nested `SimpleObject` (`Tag` inside `Product`) keeps its typed identity
    // and internal field (`weight`) when cloned into a child resolver.
    #[resolver(Tag)]
    fn computed(#[parent] tag: &Tag) -> String {
        format!("{}#{}", tag.label, tag.weight)
    }

    // Non-`Clone` `SimpleObject` read by reference via `#[parent] &T` in async resolver.
    #[resolver(NonCloneItem)]
    async fn secret_hits(#[parent] item: &NonCloneItem) -> i64 {
        tokio::task::yield_now().await;
        let n = item.token.reads.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(item.token.label, "secret");
        assert!(item.skipped_flag);
        i64::try_from(n).unwrap()
    }

    // Precedence: registered resolver overrides `Overridden.name` while still
    // seeing the struct's original `name` and internal `prefix`.
    #[resolver(Overridden)]
    fn name(#[parent] item: &Overridden) -> String {
        format!("{}:{}", item.prefix, item.name)
    }

    #[resolver(Overridden)]
    fn raw_and_decorated(#[parent] item: &Overridden) -> String {
        format!("raw={}", item.name)
    }

    // Intentional type mismatch to verify the error message.
    #[resolver(WrongParentHost)]
    fn bad(#[parent] wrong: &Product) -> String {
        wrong.sku.clone()
    }
}

fn macro_server() -> Server {
    Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .expose_internal_errors(true)
        .loader(ProductLoader)
        .loader(WarehouseLoader)
        .register((Timestamp::register_scalar, MacroApi))
        .build()
        .expect("macro server")
}

// ---------------------------------------------------------------------------
// 2. Closure-registered server (`ServerBuilder`)
// ---------------------------------------------------------------------------

fn closure_server() -> Server {
    Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .expose_internal_errors(true)
        .loader(ProductLoader)
        .loader(WarehouseLoader)
        .register(Timestamp::register_scalar)
        .query("product", |ctx| {
            let loader = ctx.loader::<ProductLoader>()?;
            let sku = ctx.arg::<String>("sku")?;
            Ok(async move { Ok(loader.load(sku).await?) })
        })
        .query("products", |_| {
            Ok(vec![sample_product("a"), sample_product("b")])
        })
        .query("productStream", |_| {
            Ok(iter(vec![sample_product("s1"), sample_product("s2")]))
        })
        .query("fallibleProduct", |ctx| {
            if ctx.arg::<bool>("ok")? {
                Ok(sample_product("ok"))
            } else {
                Err(Error::new("boom"))
            }
        })
        .query("withLocalProduct", |_| {
            Ok(WithLocal::new(
                sample_product("loc"),
                LocalTag("scoped".into()),
            ))
        })
        .query("renamed", |_| {
            Ok(InternalRenamed {
                renamed: "hello".into(),
                other_field: 7,
            })
        })
        .query("search", |_| {
            Ok(vec![
                sample_product("u1").into_value(),
                Warehouse {
                    code: "HOU".into(),
                    city: "Houston".into(),
                }
                .into_value(),
            ])
        })
        .query("named", |_| Ok(vec![sample_product("n1")]))
        .query("nonClone", |_| {
            Ok(NonCloneItem {
                id: "nc1".into(),
                token: InternalToken {
                    label: "secret".into(),
                    reads: AtomicUsize::new(0),
                },
                skipped_flag: true,
            })
        })
        .query("nestedNonClone", |_| {
            Ok(OuterNonClone {
                title: "outer".into(),
                inner: NonCloneItem {
                    id: "inner-nc".into(),
                    token: InternalToken {
                        label: "hidden".into(),
                        reads: AtomicUsize::new(0),
                    },
                    skipped_flag: false,
                },
            })
        })
        .query("overrideField", |_| {
            Ok(Overridden {
                name: "raw".into(),
                prefix: "pfx".into(),
            })
        })
        .query("wrongParent", |_| Ok(WrongParentHost { _marker: 1 }))
        .subscription("productUpdated", |_| {
            Ok(iter(vec![sample_product("ev1"), sample_product("ev2")]))
        })
        .resolver("Product", "badge", |ctx| {
            let p = ctx.parent::<Product>()?;
            Ok(format!("{}:{}", p.sku, p.internal_rank))
        })
        .resolver("Product", "warehouse", |ctx| {
            let loader = ctx.loader::<WarehouseLoader>()?;
            let p = ctx.parent_arc::<Product>()?;
            Ok(async move {
                loader
                    .load(p.warehouse_code.clone())
                    .await?
                    .ok_or_else(|| Error::internal_message("missing warehouse"))
            })
        })
        .resolver("Product", "ownedLabel", |ctx| {
            let p = ctx.parent::<Product>()?;
            Ok(format!("owned:{}", p.sku))
        })
        .resolver("Product", "arcLabel", |ctx| {
            let p = ctx.parent_arc::<Product>()?;
            Ok(async move {
                tokio::task::yield_now().await;
                Ok(format!("arc:{}:{}", p.sku, p.warehouse_code))
            })
        })
        .resolver("Product", "legacyFieldRead", |ctx| {
            // Exercise both `parent_field_ref` and `parent_field` on a `Value::Typed` parent.
            let borrowed = ctx.parent_field_ref::<&str>("name")?;
            let owned = ctx.parent_field::<String>("name")?;
            assert_eq!(borrowed, owned);
            Ok(format!("legacy:{borrowed}"))
        })
        .resolver("Product", "localNote", |ctx| {
            let p = ctx.parent::<Product>()?;
            let lc: LocalContext = ctx.local_context().clone();
            let note = lc.get::<LocalTag>().map_or("none", |t| t.0.as_str());
            Ok(format!("{}:{note}", p.sku))
        })
        .resolver("Tag", "computed", |ctx| {
            let tag = ctx.parent::<Tag>()?;
            Ok(format!("{}#{}", tag.label, tag.weight))
        })
        .resolver("NonCloneItem", "secretHits", |ctx| {
            let item = ctx.parent_arc::<NonCloneItem>()?;
            Ok(async move {
                tokio::task::yield_now().await;
                let n = item.token.reads.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(item.token.label, "secret");
                assert!(item.skipped_flag);
                Ok(i64::try_from(n).unwrap())
            })
        })
        .resolver("Overridden", "name", |ctx| {
            let item = ctx.parent::<Overridden>()?;
            Ok(format!("{}:{}", item.prefix, item.name))
        })
        .resolver("Overridden", "rawAndDecorated", |ctx| {
            let item = ctx.parent::<Overridden>()?;
            Ok(format!("raw={}", item.name))
        })
        .resolver("WrongParentHost", "bad", |ctx| {
            let wrong = ctx.parent::<Product>()?;
            Ok(wrong.sku.clone())
        })
        .entity_loader::<ProductLoader>("Product", "sku")
        .build()
        .expect("closure server")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn typed_outputs_and_parents_work_identically_in_closures_and_macros() {
    let servers = [("macros", macro_server()), ("closures", closure_server())];

    for (label, server) in &servers {
        // Basic fields, enum, custom scalar, sync/async typed parent, Arc/owned/legacy parent,
        // nested SimpleObject with internal field, and dataloader.
        let res = query_json(
            server,
            r#"{
                found: product(sku: "p1") {
                    __typename sku name status updatedAt badge ownedLabel arcLabel legacyFieldRead
                    warehouse { code city }
                    primaryTag { label computed }
                }
                missing: product(sku: "missing") { sku }
            }"#,
        );
        assert_eq!(
            res,
            r#"{"data":{"found":{"__typename":"Product","sku":"p1","name":"Item p1","status":"ACTIVE","updatedAt":"ts:42","badge":"p1:99","ownedLabel":"owned:p1","arcLabel":"arc:p1:W-p1","legacyFieldRead":"legacy:Item p1","warehouse":{"code":"W-p1","city":"City-W-p1"},"primaryTag":{"label":"tag-p1","computed":"tag-p1#7"}},"missing":null}}"#,
            "{label}: product"
        );

        // Vec<T>, Result<T, Error>, WithLocal<T>, renames.
        let res = query_json(
            server,
            "{
                products { sku warehouse { code } }
                fallibleProduct(ok: true) { sku }
                withLocalProduct { sku localNote }
                renamed { custom_name other_field }
            }",
        );
        assert_eq!(
            res,
            r#"{"data":{"products":[{"sku":"a","warehouse":{"code":"W-a"}},{"sku":"b","warehouse":{"code":"W-b"}}],"fallibleProduct":{"sku":"ok"},"withLocalProduct":{"sku":"loc","localNote":"loc:scoped"},"renamed":{"custom_name":"hello","other_field":7}}}"#,
            "{label}: containers"
        );

        // Unions and interfaces resolve concrete type from `TypedObject::type_name()`.
        let res = query_json(
            server,
            "{
                search {
                    __typename
                    ... on Product { sku }
                    ... on Warehouse { code city }
                }
                named { __typename name ... on Product { sku } }
            }",
        );
        assert_eq!(
            res,
            r#"{"data":{"search":[{"__typename":"Product","sku":"u1"},{"__typename":"Warehouse","code":"HOU","city":"Houston"}],"named":[{"__typename":"Product","name":"Item n1","sku":"n1"}]}}"#,
            "{label}: abstract types"
        );

        // Non-Clone SimpleObject (both direct and nested).
        let res = query_json(
            server,
            "{
                nonClone { id secretHits }
                nestedNonClone { title inner { id } }
            }",
        );
        assert_eq!(
            res,
            r#"{"data":{"nonClone":{"id":"nc1","secretHits":1},"nestedNonClone":{"title":"outer","inner":{"id":"inner-nc"}}}}"#,
            "{label}: non-clone"
        );

        // Precedence: registered resolver overrides struct field, while still
        // reading the struct's original field value via typed parent.
        let res = query_json(server, "{ overrideField { name rawAndDecorated } }");
        assert_eq!(
            res, r#"{"data":{"overrideField":{"name":"pfx:raw","rawAndDecorated":"raw=raw"}}}"#,
            "{label}: precedence"
        );

        // Federation `_entities` via `entity_loader` returning `SimpleObject`.
        let res = query_json(
            server,
            r#"{ _entities(representations: [{ __typename: "Product", sku: "e1" }, { __typename: "Product", sku: "missing" }]) { ... on Product { sku badge warehouse { city } } } }"#,
        );
        assert_eq!(
            res,
            r#"{"data":{"_entities":[{"sku":"e1","badge":"e1:99","warehouse":{"city":"City-W-e1"}},null]}}"#,
            "{label}: entities"
        );

        // Mismatched parent type produces a clear error naming actual type.
        let res = block_on(server.execute(Request::new("{ wrongParent { bad } }")));
        assert_eq!(res.errors.len(), 1, "{label}: wrongParent error count");
        assert!(
            res.errors[0].message.contains("WrongParentHost"),
            "{label}: unexpected error: {}",
            res.errors[0].message
        );

        // List stream (collected + incremental `@stream`).
        let res = query_json(server, "{ productStream { sku warehouse { code } } }");
        assert_eq!(
            res,
            r#"{"data":{"productStream":[{"sku":"s1","warehouse":{"code":"W-s1"}},{"sku":"s2","warehouse":{"code":"W-s2"}}]}}"#,
            "{label}: collected stream"
        );

        let payloads: Vec<String> = block_on(async {
            let mut stream = server
                .execute_incremental(Request::new(
                    "{ productStream @stream(initialCount: 1) { sku } }",
                ))
                .await
                .expect("incremental stream");
            let mut out = Vec::new();
            while let Some(p) = stream.next().await {
                out.push(p.to_json_string());
            }
            out
        });
        assert!(
            payloads.len() >= 2,
            "{label}: expected multiple @stream payloads, got {payloads:?}"
        );
        assert!(
            payloads[0].contains(r#""sku":"s1""#),
            "{label}: {payloads:?}"
        );
        assert!(
            payloads.iter().skip(1).any(|p| p.contains(r#""sku":"s2""#)),
            "{label}: {payloads:?}"
        );

        // Subscription returning `Stream<Item = Product>`.
        let events: Vec<String> = block_on(async {
            let mut stream = server
                .subscribe(Request::new(
                    "subscription { productUpdated { sku badge warehouse { code } } }",
                ))
                .await
                .expect("subscription");
            let mut out = Vec::new();
            while let Some(ev) = stream.next().await {
                out.push(ev.to_json_string());
            }
            out
        });
        assert_eq!(
            events,
            vec![
                r#"{"data":{"productUpdated":{"sku":"ev1","badge":"ev1:99","warehouse":{"code":"W-ev1"}}}}"#,
                r#"{"data":{"productUpdated":{"sku":"ev2","badge":"ev2:99","warehouse":{"code":"W-ev2"}}}}"#,
            ],
            "{label}: subscription"
        );
    }
}

#[test]
fn internal_and_skipped_fields_never_leak_through_typed_object_api() {
    let p = sample_product("k1");
    assert_eq!(p.type_name(), "Product");
    assert!(p.field("sku").is_some());
    assert!(p.field("warehouseCode").is_none());
    assert!(p.field("warehouse_code").is_none());
    assert!(p.field("internalRank").is_none());
    assert!(p.field("internal_rank").is_none());

    let map = p.to_value_object();
    assert!(map.get("sku").is_some());
    assert!(map.get("updatedAt").is_some());
    assert!(map.get("warehouseCode").is_none());
    assert!(map.get("warehouse_code").is_none());
    assert!(map.get("internalRank").is_none());
    assert!(map.get("internal_rank").is_none());

    let v = p.into_value();
    assert_eq!(v.downcast_ref::<Product>().unwrap().warehouse_code, "W-k1");
    assert!(v.field("warehouseCode").is_none());
    assert!(v.field("internalRank").is_none());
}

#[test]
fn enum_and_scalar_from_object_field_fast_path() {
    use artemis_server::{FromValue, ObjectField};

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
    enum Status {
        Active,
        Archived,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Scalar)]
    struct Code(String);

    #[derive(SimpleObject)]
    struct Record {
        status: Status,
        code: Code,
    }

    let rec = Record {
        status: Status::Archived,
        code: Code("XYZ".to_owned()),
    };
    let status_fv = rec.field("status").expect("status field");
    assert_eq!(
        Status::from_object_field(status_fv).expect("status"),
        Status::Archived
    );
    let code_fv = rec.field("code").expect("code field");
    assert_eq!(
        Code::from_object_field(code_fv).expect("code"),
        Code("XYZ".to_owned())
    );

    // Error paths match `from_value`.
    let bad_enum = Status::from_object_field(ObjectField::Str("UNKNOWN"));
    assert!(bad_enum.is_err());
    let wrong_enum_ty = Status::from_object_field(ObjectField::Int(7));
    assert!(wrong_enum_ty.is_err());
    let wrong_scalar_ty = Code::from_object_field(ObjectField::Boolean(true));
    assert!(wrong_scalar_ty.is_err());

    // Value::Enum & Value::String also work through ObjectField::Owned.
    assert_eq!(
        Status::from_object_field(ObjectField::Owned(Value::Enum("ACTIVE".into()))).expect("enum"),
        Status::Active
    );
    assert_eq!(
        Code::from_object_field(ObjectField::Owned(Code("ABC".into()).into_value())).expect("code"),
        Code("ABC".to_owned())
    );
}

#[test]
fn nested_default_non_clone_simple_object_preserves_typed_identity_on_take() {
    #[derive(Default, SimpleObject)]
    struct NonCloneDefaultInner {
        id: String,
        #[graphql(skip)]
        secret: usize,
    }

    #[derive(SimpleObject)]
    struct OuterDefault {
        inner: NonCloneDefaultInner,
    }

    let mut outer = OuterDefault {
        inner: NonCloneDefaultInner {
            id: "inner-1".to_owned(),
            secret: 42,
        },
    };
    let fv = outer.take_field("inner").expect("inner field").into_value();
    let inner = fv
        .downcast_ref::<NonCloneDefaultInner>()
        .expect("Default non-Clone nested SimpleObject should be taken as Value::Typed");
    assert_eq!(inner.id, "inner-1");
    assert_eq!(inner.secret, 42);
}
