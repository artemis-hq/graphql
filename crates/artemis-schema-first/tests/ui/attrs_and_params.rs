//! Attribute arguments, placement, and parameter roles (no schema needed).
#![allow(unused)]

use std::sync::Arc;

use artemis_dataloader::DataLoader;
use artemis_schema_first::{entity, query, resolver, resolvers};
use artemis_server::{Ctx, Value};

#[query(nmae = "hello")]
fn hello() -> i32 {
    0
}

#[resolver]
fn no_type() -> i32 {
    0
}

#[resolver("Book.title")]
fn quoted() -> i32 {
    0
}

#[query]
struct NotAFunction;

#[resolvers]
struct NotAnImpl;

struct R;

#[resolvers]
impl R {
    #[query(schema = "x.graphql")]
    fn method_schema() -> i32 {
        0
    }

    #[query]
    #[mutation]
    fn twice() -> i32 {
        0
    }

    #[query]
    fn dup() -> i32 {
        0
    }

    #[query("dup")]
    fn dup_again() -> i32 {
        0
    }
}

struct Db;

#[query]
async fn borrows_data(#[data] db: &Db) -> i32 {
    0
}

#[query]
async fn takes_ctx(ctx: &Ctx<'_>) -> i32 {
    0
}

#[query]
fn borrowed_arg(name: &str) -> i32 {
    0
}

#[query]
fn generic<T>(value: T) -> i32 {
    0
}

#[query]
fn field_in_resolver(#[field] id: String) -> i32 {
    0
}

#[entity(User)]
fn arg_in_entity(#[arg] id: String) -> Value {
    Value::Null
}

#[query]
fn two_roles(#[data] #[arg] id: String) -> i32 {
    0
}

#[query]
fn bad_loader(#[loader] l: Arc<Db>) -> i32 {
    0
}

#[query]
fn pattern((a, b): (i32, i32)) -> i32 {
    a + b
}

// Async `#[parent]` borrowing raw `&Value` is rejected (must be owned
// `Value` or a typed `&MyStruct` / `Arc<MyStruct>`).
#[resolver(Product)]
async fn async_raw_parent_ref(#[parent] raw: &Value) -> String {
    let _ = raw;
    String::new()
}

struct Owned;

#[resolvers]
impl Owned {
    #[query]
    fn by_value(self) -> i32 {
        0
    }
}

fn main() {}
