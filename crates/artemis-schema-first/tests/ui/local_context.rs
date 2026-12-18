//! `#[local]` and `LocalContext` parameter diagnostics (async borrows, wrapped
//! `LocalContext` under `#[local]`, `EntityLoader`, `Subscription`, duplicate
//! parameter attributes, and unexpected `#[local]` arguments).
#![allow(unused)]

use std::collections::HashMap;
use std::sync::Arc;

use artemis_dataloader::BatchLoader;
use artemis_schema_first::{entity_key, query, resolvers, subscription};
use artemis_server::stream::{Stream, iter};
use artemis_server::{LocalContext, Value};

#[derive(Clone)]
struct Tenant(String);

#[derive(Clone)]
struct OrgLoader;

impl BatchLoader for OrgLoader {
    type Key = String;
    type Value = Value;
    type Error = String;

    async fn load_batch(&self, _keys: &[String]) -> Result<HashMap<String, Value>, String> {
        Ok(HashMap::new())
    }
}

#[query]
async fn async_local_ref(#[local] t: &Tenant) -> i32 {
    0
}

#[query]
async fn async_local_opt_ref(#[local] t: Option<&Tenant>) -> i32 {
    0
}

#[query]
async fn async_lctx_ref(lc: &LocalContext) -> i32 {
    0
}

#[query]
async fn async_attr_lctx_ref(#[local] lc: &LocalContext) -> i32 {
    0
}

#[query]
fn sync_wrapped_opt_ref(#[local] lc: Option<&LocalContext>) -> i32 {
    0
}

#[query]
async fn async_wrapped_arc(#[local] lc: Arc<LocalContext>) -> i32 {
    0
}

#[entity_key(Org, loader = OrgLoader)]
fn loader_local_attr(#[local] t: &Tenant, id: String) -> String {
    id
}

#[entity_key(Org, loader = OrgLoader)]
fn loader_lctx_val(lc: LocalContext, id: String) -> String {
    id
}

#[subscription]
fn sub_parent_and_local(
    #[parent] p: Value,
    #[local] t: Option<&Tenant>,
) -> impl Stream<Item = i32> + Send + use<> {
    iter([1])
}

#[subscription]
async fn sub_async_lctx_ref(lc: &LocalContext) -> impl Stream<Item = i32> + Send + use<> {
    iter([1])
}

#[query]
fn duplicate_local_data(#[local] #[data] t: &Tenant) -> i32 {
    0
}

#[query]
fn duplicate_local_local(#[local] #[local] t: &Tenant) -> i32 {
    0
}

#[query]
fn local_with_arg(#[local("tenant")] t: &Tenant) -> i32 {
    0
}

struct R;

#[resolvers]
impl R {
    // Broken marker still strips #[local] so rustc adds no "cannot find attribute" error.
    #[query(nmae = "x")]
    fn broken_marker_strips_local(#[local] t: &Tenant) -> i32 {
        0
    }
}

fn main() {}
