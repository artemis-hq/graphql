//! Compile-fail diagnostics for `#[derive(Representation)]` and `#[rep]`.
#![allow(unused)]

use artemis_schema_first::{Representation, entity, query, resolver, subscription};
use artemis_server::Value;

#[derive(Representation)]
enum NotAStruct {
    A,
}

#[derive(Representation)]
struct TupleRep(String);

#[derive(Representation)]
struct GenericRep<T> {
    id: T,
}

#[derive(Representation)]
#[graphql(deny_unknown_fields = true, unknown_opt)]
struct BadContainerAttrs {
    #[graphql(name = "same")]
    first: String,
    #[graphql(name = "same")]
    second: String,
    #[graphql(typename, name = "t", default)]
    kind: String,
    #[graphql(skip, name = "s", default = 1)]
    skipped: i64,
    #[graphql(typename, skip)]
    conflict: String,
}

#[derive(Representation)]
struct ValidKey {
    id: String,
}

#[query]
fn rep_on_query(#[rep] key: ValidKey) -> i32 {
    0
}

#[resolver(Book)]
fn rep_on_resolver(#[rep] key: ValidKey) -> i32 {
    0
}

#[subscription]
fn rep_on_subscription(#[rep] key: ValidKey) -> impl artemis_server::stream::Stream<Item = i32> {
    artemis_server::stream::iter(0..1)
}

#[entity(Book)]
fn rep_by_ref(#[rep] key: &ValidKey) -> Value {
    Value::Null
}

#[entity(Book, batch)]
fn batch_rep_non_vec(#[rep] key: ValidKey) -> Vec<Value> {
    Vec::new()
}

#[entity(Book, batch)]
fn batch_rep_vec_ref(#[rep] keys: Vec<&ValidKey>) -> Vec<Value> {
    Vec::new()
}

fn main() {}
