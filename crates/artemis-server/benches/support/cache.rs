//! Document cache workloads (hit / miss / off) plus shared builders reused by
//! persisted-operations benchmarks.

use artemis_core::Value;
use artemis_server::{Request, Server, ServerBuilder};

use super::startup::SHOP_SDL;
use super::workloads::{CONTEXT_SDL, Catalog, Viewer, items};

/// Workloads isolating the parse & validation cache: cache hit, cache miss
/// (distinct documents), and cache off (`ServerBuilder::document_cache(None)`).
pub struct CacheWorkload {
    pub name: &'static str,
    pub hit_server: Server,
    pub miss_server: Server,
    pub off_server: Server,
    pub query: String,
    pub miss_queries: Vec<String>,
}

impl CacheWorkload {
    pub fn all() -> Vec<Self> {
        vec![cache_small(), cache_complex()]
    }

    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime) {
        let hit = rt.block_on(self.hit_server.execute(Request::new(self.query.as_str())));
        let off = rt.block_on(self.off_server.execute(Request::new(self.query.as_str())));
        assert!(hit.errors.is_empty(), "{}: {:?}", self.name, hit.errors);
        assert_eq!(hit.to_json_string(), off.to_json_string(), "{}", self.name);
        let miss = rt.block_on(
            self.miss_server
                .execute(Request::new(self.miss_queries[0].as_str())),
        );
        assert!(miss.errors.is_empty(), "{}: {:?}", self.name, miss.errors);
    }
}

pub(super) fn small_context_server_builder() -> ServerBuilder {
    Server::builder()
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
}

pub(super) fn shop_server_builder() -> ServerBuilder {
    Server::builder()
        .sdl(SHOP_SDL)
        .query("products", |_| {
            Ok(Value::List(vec![Value::object([
                ("id", Value::from("p1")),
                ("name", Value::from("Widget")),
                ("price", Value::from("$10")),
                (
                    "category",
                    Value::object([
                        ("id", Value::from("c1")),
                        ("name", Value::from("Tools")),
                        ("products", Value::List(Vec::new())),
                    ]),
                ),
                ("reviews", Value::List(Vec::new())),
            ])]))
        })
        .query("product", |_| Ok(Value::Null))
        .query("categories", |_| Ok(Vec::<Value>::new()))
        .query("viewer", |_| Ok(Value::Null))
        .mutation("addToCart", |_| Ok(Value::Null))
        .mutation("checkout", |_| Ok(Value::Null))
        .resolver("Product", "reviews", |_| Ok(Vec::<Value>::new()))
        .resolver("Category", "products", |_| Ok(Vec::<Value>::new()))
        .resolver("User", "orders", |_| Ok(Vec::<Value>::new()))
}

pub(super) fn shop_page_query(alias: &str) -> String {
    format!(
        r"
            query ShopPage($first: Int = 5) {{
              {alias}: products(first: $first) {{
                ...ProductCore
                category {{ ...CategoryFields }}
                reviews(first: 2) {{ ...ReviewFields }}
              }}
              categories {{ ...CategoryFields }}
              viewer {{
                id
                name
                cart {{ id total items {{ quantity product {{ ...ProductCore }} }} }}
                orders(first: 2) {{ id total items {{ quantity product {{ id name price }} }} }}
              }}
            }}
            fragment ProductCore on Product {{ id name price }}
            fragment CategoryFields on Category {{ id name products(first: 2) {{ ...ProductCore }} }}
            fragment ReviewFields on Review {{ id rating body author {{ id name }} }}
            "
    )
}

fn cache_small() -> CacheWorkload {
    let build = |cache_cfg: Option<artemis_server::DocumentCacheConfig>| {
        small_context_server_builder()
            .document_cache(cache_cfg)
            .build()
            .unwrap()
    };

    let query = r#"{ items(n: 1) { id name label(prefix: "no.") price viewer } }"#.to_owned();
    let miss_queries = (0..2048)
        .map(|i| {
            format!(r#"{{ q{i}: items(n: 1) {{ id name label(prefix: "no.") price viewer }} }}"#)
        })
        .collect();

    CacheWorkload {
        name: "small query (6 fields)",
        hit_server: build(Some(artemis_server::DocumentCacheConfig::default())),
        miss_server: build(Some(artemis_server::DocumentCacheConfig::default())),
        off_server: build(None),
        query,
        miss_queries,
    }
}

fn cache_complex() -> CacheWorkload {
    let build = |cache_on: bool| {
        let mut b = shop_server_builder();
        if !cache_on {
            b = b.document_cache(None);
        }
        b.build().unwrap()
    };

    let query = shop_page_query("featured");
    let miss_queries = (0..2048)
        .map(|i| shop_page_query(&format!("featured_{i}")))
        .collect();

    CacheWorkload {
        name: "complex query (3 fragments)",
        hit_server: build(true),
        miss_server: build(true),
        off_server: build(false),
        query,
        miss_queries,
    }
}
