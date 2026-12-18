//! Compile-fail UI tests for implicit-state machine #9 findings
//! (`crates/artemis-macros-impl/spec/ObjectAttrs.tla`, `Params.tla`, `Expansion.tla`):
//! each invalid combination reports a clean error spanned on user code with no
//! cascading "cannot find attribute", dangling `__artemis_this`, or missing
//! trait-bound errors.
#![allow(unused)]

use std::collections::HashMap;
use std::convert::Infallible;

use artemis_code_first::{Interface, SimpleObject, Union, object};
use artemis_dataloader::BatchLoader;
use artemis_server::stream::{Stream, iter};

#[derive(Clone)]
struct ProductLoader;

impl BatchLoader for ProductLoader {
    type Key = String;
    type Value = Product;
    type Error = Infallible;

    async fn load_batch(&self, _keys: &[String]) -> Result<HashMap<String, Product>, Infallible> {
        Ok(HashMap::new())
    }
}

struct Db;

#[derive(SimpleObject, Clone)]
struct Product {
    sku: String,
}

// 1. Complex object #[entity] taking `&self` must be rejected cleanly (never
//    emitting a dangling `Arc::clone(&__artemis_this)`).
#[object(complex)]
impl Product {
    #[entity]
    fn bad_self_entity(&self, sku: String) -> Product {
        Product { sku }
    }
}

// 2. `desc` on `complex` / `extends` must be rejected instead of silently dropped.
struct ExtTarget;

#[object(extends, name = "Product", desc = "silently dropped before")]
impl ExtTarget {}

#[derive(SimpleObject, Clone)]
struct ComplexDescTarget {
    id: String,
}

#[object(complex, desc = "silently dropped on complex")]
impl ComplexDescTarget {}

// 3. `#[object(subscription)]` rejects `implements`, `#[entity]` (item or method),
//    `#[graphql(stream)]`, and federation entity directives.
struct BadSub;

#[object(subscription, implements = "Node", key = "id")]
#[entity(from_representation)]
impl BadSub {
    #[graphql(stream)]
    fn ticks() -> impl Stream<Item = i64> + Send + 'static {
        iter(0..1)
    }

    #[entity]
    fn load(id: String) -> Product {
        Product { sku: id }
    }
}

// 4. Method `#[entity]` parse error still strips `#[graphql]`, `#[data]`, `#[field]`
//    so rustc adds zero secondary "cannot find attribute" errors.
struct BrokenEntity;

#[object(extends, name = "Product")]
impl BrokenEntity {
    #[entity(loader = ProductLoader)]
    #[graphql(desc = "ignored")]
    fn broken_entity(#[data] db: &Db, #[field("sku")] sku: String) -> Product {
        let _ = db;
        Product { sku }
    }
}

// 5. `skip` flushes errors and strips `#[subscription]` / `#[entity]`;
//    duplicate keys, invalid directives, and `default` + `default_sdl` are rejected.
struct BadMethods;

#[object(name = "A", name = "B", one_of)]
impl BadMethods {
    #[graphql(skip, bogus)]
    fn skip_with_err() {}

    #[graphql(skip, name = "x")]
    fn skip_with_name() {}

    #[subscription]
    #[graphql(skip)]
    fn skip_with_sub() {}

    #[entity]
    #[graphql(skip)]
    fn skip_with_entity(sku: String) -> Product {
        Product { sku }
    }

    #[entity]
    #[entity(batch)]
    fn duplicate_entity(sku: String) -> Product {
        Product { sku }
    }

    fn dual_default(#[graphql(default = 1, default_sdl = "2")] x: i64) -> i64 {
        x
    }

    #[graphql(one_of)]
    fn bad_field_dir(#[graphql(key = "id")] x: i64) -> i64 {
        x
    }
}

// 6. Broken `Union` and `Interface` still emit fallback `OutputType` / `GraphQLType`
//    impls so referencing them in an `#[object]` adds no cascading trait errors;
//    `Interface` arg `default` + `default_sdl` is rejected.
#[derive(Union)]
#[graphql(key = "id")]
enum BadUnion {
    Unit,
}

#[derive(Interface)]
#[graphql(one_of)]
#[graphql(field(
    name = "f",
    ty = "i64",
    arg(name = "x", ty = "i64", default = 1, default_sdl = "2")
))]
enum BadInterface {
    Book(Product),
}

struct UsesBrokenDerives;

#[object]
impl UsesBrokenDerives {
    fn u() -> BadUnion {
        unreachable!()
    }

    fn i() -> BadInterface {
        unreachable!()
    }
}

fn main() {}
