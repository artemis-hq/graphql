//! `#[extract]` and `ContextData` parameter diagnostics.
#![allow(unused)]

use std::collections::HashMap;
use std::sync::Arc;

use artemis_dataloader::BatchLoader;
use artemis_schema_first::{entity_key, query, resolvers};
use artemis_server::{ContextData, Value};

struct Market;

#[derive(Clone)]
struct ItemLoader;

impl BatchLoader for ItemLoader {
    type Key = String;
    type Value = Value;
    type Error = String;

    async fn load_batch(&self, _keys: &[String]) -> Result<HashMap<String, Value>, String> {
        Ok(HashMap::new())
    }
}

#[query]
fn sync_extract_ref(#[extract] m: &Market) -> i32 {
    0
}

#[query]
async fn async_extract_ref(#[extract] m: &Market) -> i32 {
    0
}

#[query]
async fn async_extract_opt_ref(#[extract] m: Option<&Market>) -> i32 {
    0
}

#[query]
fn extract_with_arg(#[extract("market")] m: Market) -> i32 {
    0
}

#[query]
fn duplicate_extract_data(#[extract] #[data] m: Market) -> i32 {
    0
}

#[query]
fn bare_context_data_ref(d: &ContextData) -> i32 {
    0
}

#[query]
fn data_attr_context_data_ref(#[data] d: &ContextData) -> i32 {
    0
}

#[query]
fn data_attr_context_data_opt(#[data] d: Option<ContextData>) -> i32 {
    0
}

#[query]
fn data_attr_context_data_arc(#[data] d: Arc<ContextData>) -> i32 {
    0
}

#[entity_key(Item, loader = ItemLoader)]
fn loader_extract_attr(#[extract] m: Market, id: String) -> String {
    id
}

#[entity_key(Item, loader = ItemLoader)]
fn loader_context_data(d: ContextData, id: String) -> String {
    id
}

struct R;

#[resolvers]
impl R {
    // Broken marker still strips #[extract] so rustc adds no "cannot find attribute" error.
    #[query(nmae = "x")]
    fn broken_marker_strips_extract(#[extract] m: Market) -> i32 {
        0
    }
}

fn main() {}
