//! Shared dataloader, query, and schema fixtures for `core` and `allocs`
//! benchmarks (also reused by `incremental_fixtures`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use artemis_core::{BatchDispatcher, BoxFuture, FieldError, Schema, SchemaBuilder, Value};
use artemis_dataloader::{BatchLoader, LoaderRegistry};

pub(crate) struct RegistryDispatcher(pub(crate) Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

pub(crate) struct FastBatchLoader {
    pub(crate) prefix: &'static str,
}

impl FastBatchLoader {
    pub(crate) const fn new(prefix: &'static str) -> Self {
        Self { prefix }
    }
}

impl BatchLoader for FastBatchLoader {
    type Key = i64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl std::future::Future<Output = Result<HashMap<i64, Self::Value>, Self::Error>> + Send
    {
        let prefix = self.prefix;
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{prefix}-{k}")))
            .collect()))
    }
}

pub(crate) const SMALL_FRAG_QUERY: &str = "\
    { tree(depth: 3) { ...NodeOuter } }\n\
    fragment NodeOuter on Node { id child { ...NodeMid } }\n\
    fragment NodeMid on Node { id child { ...NodeLeaf } }\n\
    fragment NodeLeaf on Node { id label }\n";

pub(crate) fn deep_plain_query(depth: usize) -> String {
    let mut s = format!("{{ tree(depth: {depth}) {{ ");
    for _ in 0..depth.saturating_sub(2) {
        s.push_str("id child { ");
    }
    s.push_str("id");
    for _ in 0..depth.saturating_sub(2) {
        s.push_str(" }");
    }
    let _ = write!(s, " }} }}");
    s
}

pub(crate) fn deep_frag_query(num_frags: usize) -> String {
    let depth = num_frags * 2;
    let mut s = format!("{{ tree(depth: {depth}) {{ id ...F0 }} }}\n");
    for i in 0..num_frags.saturating_sub(1) {
        let _ = writeln!(
            s,
            "fragment F{i} on Node {{ child {{ id child {{ ...F{} }} }} }}",
            i + 1
        );
    }
    let last = num_frags.saturating_sub(1);
    let _ = writeln!(s, "fragment F{last} on Node {{ child {{ id }} }}");
    s
}

pub(crate) fn build_dl_schema(list_len: i64) -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!]! }
            type Item { id: Int! label: String! }
            ",
        )
        .sync_resolver("Query", "items", move |_| {
            Ok(Value::List(
                (0..list_len)
                    .map(|i| Value::object([("id", Value::Int(i))]))
                    .collect(),
            ))
        })
        .async_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let reg = ctx.data_arc::<LoaderRegistry>().unwrap();
            async move {
                let loader = reg.get::<FastBatchLoader>().unwrap();
                let v = loader
                    .load(id)
                    .await
                    .map_err(FieldError::new)?
                    .unwrap_or_default();
                Ok(Value::String(v))
            }
        })
        .build()
        .expect("valid dataloader schema")
}
