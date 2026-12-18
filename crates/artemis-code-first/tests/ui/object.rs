//! Compile-fail diagnostics for `#[object]` (aligned with `#[resolvers]`).
#![allow(unused)]

use std::collections::HashMap;
use std::convert::Infallible;

use artemis_code_first::{SimpleObject, object};
use artemis_dataloader::BatchLoader;
use artemis_server::stream::{Stream, iter};
use artemis_server::{Error, Representation};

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

#[derive(SimpleObject, Clone)]
struct Product {
    sku: String,
}

struct Db;

struct BadModes;

#[object(complex, extends)]
impl BadModes {
    fn a() -> i64 {
        1
    }
}

struct BadRename;

#[object(rename_fields = "snake_case")]
impl BadRename {
    fn a() -> i64 {
        1
    }
}

struct BadParams;

#[object]
impl BadParams {
    fn renamed_via_graphql(#[graphql(name = "x")] y: String) -> String {
        y
    }

    fn graphql_on_data(#[data] #[graphql(default = 1)] db: &Db) -> i64 {
        let _ = db;
        1
    }

    #[subscription]
    fn sub_method() -> impl Stream<Item = i64> + Send + 'static {
        iter(0..1)
    }

    fn misplaced_stream() -> impl Stream<Item = i64> + Send + 'static {
        iter(0..1)
    }
}

struct WrongEntityTarget;

#[object(extends, name = "Product")]
#[entity(Other, key = "sku", loader = ProductLoader)]
impl WrongEntityTarget {}

struct BadBatchEntity;

#[object(extends, name = "Product")]
impl BadBatchEntity {
    #[entity(batch)]
    fn bad_return(reps: Vec<Representation>) -> Option<Product> {
        let _ = reps;
        None
    }
}

struct BadEntityKey;

#[object(extends, name = "Product")]
impl BadEntityKey {
    #[entity_key(loader = ProductLoader)]
    async fn async_key(sku: String) -> Result<String, Error> {
        Ok(sku)
    }
}

struct UnitReturns;

#[object]
impl UnitReturns {
    fn omitted_return() {}

    fn explicit_unit() -> () {}

    fn fallible_unit() -> Result<(), Error> {
        Ok(())
    }
}

fn main() {}
