//! Shared dataloader, query, and schema fixtures for `core` and `allocs`
//! benchmarks (also reused by `incremental_fixtures`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use artemis_core::{
    BatchDispatcher, BoxFuture, FieldError, FieldResolver, OwnedResolveContext, ResolveContext,
    ResolveFuture, ResolvedValue, Schema, SchemaBuilder, Value,
};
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

/// Define an always-ready loader mapping key `k` to `format!($format, k)`.
///
/// The prefix is part of a constant format string rather than a loader field:
/// loaders run inside measured closures, and `format!` sizes its buffer from
/// the literal text, so a runtime prefix would change the reported bytes.
macro_rules! fast_batch_loader {
    ($name:ident, $format:literal) => {
        pub(crate) struct $name;

        impl BatchLoader for $name {
            type Key = i64;
            type Value = String;
            type Error = String;

            fn load_batch(
                &self,
                keys: &[i64],
            ) -> impl std::future::Future<Output = Result<HashMap<i64, Self::Value>, Self::Error>> + Send
            {
                std::future::ready(Ok(keys.iter().map(|&k| (k, format!($format, k))).collect()))
            }
        }
    };
}

fast_batch_loader!(ItemBatchLoader, "item-{}");
fast_batch_loader!(LabelBatchLoader, "label-{}");

/// Directive declarations for the Apollo Federation v2 directives applied by
/// the shared `artemis_bench::corpora::graphql` SDLs (`SMALL_SDL`,
/// `medium_sdl`, `large_sdl`). `artemis-federation`'s `SubgraphBuilder`
/// supplies these via `@link`; plain `artemis-core` validates applied
/// directives against explicit definitions, so the core benches prepend them.
const FEDERATION_DIRECTIVE_DECLS: &str = "\
directive @link(url: String!, import: [String]) repeatable on SCHEMA
directive @key(fields: String!, resolvable: Boolean = true) repeatable on OBJECT | INTERFACE
directive @shareable repeatable on FIELD_DEFINITION | OBJECT
directive @tag(name: String!) repeatable on FIELD_DEFINITION | OBJECT | INTERFACE | UNION | ARGUMENT_DEFINITION | SCALAR | ENUM | ENUM_VALUE | INPUT_OBJECT | INPUT_FIELD_DEFINITION

";

/// Prepends standard directive declarations for Federation v2 directives used
/// in the shared benchmark SDL corpora so `Schema::from_sdl` validates them.
pub(crate) fn with_directive_decls(sdl: &str) -> String {
    let mut out = String::with_capacity(FEDERATION_DIRECTIVE_DECLS.len() + sdl.len());
    out.push_str(FEDERATION_DIRECTIVE_DECLS);
    out.push_str(sdl);
    out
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

/// Async field resolver modeling `artemis-server`'s `BorrowingAsyncFn`:
/// moves [`OwnedResolveContext`] into a single `async move` future via
/// [`FieldResolver::resolve_owned`].
pub(crate) struct OwnedDetailResolver;

impl FieldResolver for OwnedDetailResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let id = ctx
            .parent
            .as_object()
            .and_then(|o| o.get("id"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        ResolveFuture::pending(async move {
            Ok(ResolvedValue::new(Value::object([(
                "label",
                Value::String(format!("async-{id}")),
            )])))
        })
    }

    fn resolve_owned<'a>(
        &'a self,
        ctx: &mut Option<OwnedResolveContext<'a>>,
    ) -> Option<ResolveFuture<'a>> {
        let ctx = ctx.take()?;
        Some(ResolveFuture::pending(async move {
            let id = ctx
                .parent()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            Ok(ResolvedValue::new(Value::object([(
                "label",
                Value::String(format!("async-{id}")),
            )])))
        }))
    }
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
                let loader = reg.get::<ItemBatchLoader>().unwrap();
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
