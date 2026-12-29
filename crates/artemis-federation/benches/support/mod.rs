//! Shared setup for the `artemis-federation` benches.

#![allow(dead_code, unreachable_pub)]

use artemis_bench::corpora::federation::{EntityMix, PRODUCTS_SDL, representations};
use artemis_core::{BoxFuture, ExecutionRequest, OrderedMap, ResolvedValue, Value};
use artemis_federation::{
    EntityBatchResult, EntityContext, EntityResolver, Representation, Subgraph, SubgraphBuilder,
};

/// Build the compatibility-suite `products` subgraph with cheap resolvers so
/// the benches measure routing, coercion, and completion rather than data access.
pub fn products_subgraph() -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(PRODUCTS_SDL)
        .sync_resolver("Query", "product", |_| Ok(Value::Null))
        .sync_resolver("Query", "deprecatedProduct", |_| Ok(Value::Null))
        .sync_resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let obj = ctx.parent.as_object();
            let total = obj
                .and_then(|o| o.get("totalProductsCreated"))
                .and_then(Value::as_i64);
            let years = obj
                .and_then(|o| o.get("yearsOfEmployment"))
                .and_then(Value::as_i64);
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Value::Int(t / y),
                _ => Value::Null,
            })
        })
        .sync_entity_resolver("Product", |_ctx, rep| {
            let mut fields = rep.into_fields();
            if !fields.contains_key("id") {
                let id = fields
                    .get("sku")
                    .and_then(Value::as_str)
                    .map_or_else(String::new, |s| format!("id-{s}"));
                fields.insert("id".to_owned(), Value::String(id));
            }
            Ok(Value::Object(fields))
        })
        .sync_entity_resolver("ProductResearch", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("DeprecatedProduct", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("Inventory", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("products subgraph builds")
}

/// Same `products` subgraph, but with `ProductResearch` using an async batch
/// resolver alongside sync per-item resolvers for `Product` and `User` so the
/// mixed sync+async `_entities` dispatch path is exercised.
pub fn products_mixed_async_subgraph() -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(PRODUCTS_SDL)
        .sync_resolver("Query", "product", |_| Ok(Value::Null))
        .sync_resolver("Query", "deprecatedProduct", |_| Ok(Value::Null))
        .sync_resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let obj = ctx.parent.as_object();
            let total = obj
                .and_then(|o| o.get("totalProductsCreated"))
                .and_then(Value::as_i64);
            let years = obj
                .and_then(|o| o.get("yearsOfEmployment"))
                .and_then(Value::as_i64);
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Value::Int(t / y),
                _ => Value::Null,
            })
        })
        .sync_entity_resolver("Product", |_ctx, rep| {
            let mut fields = rep.into_fields();
            if !fields.contains_key("id") {
                let id = fields
                    .get("sku")
                    .and_then(Value::as_str)
                    .map_or_else(String::new, |s| format!("id-{s}"));
                fields.insert("id".to_owned(), Value::String(id));
            }
            Ok(Value::Object(fields))
        })
        .async_entity_batch_resolver("ProductResearch", |_ctx, reps| async move {
            Ok(reps
                .into_iter()
                .map(|r| Ok(artemis_core::ResolvedValue::new(r.into_value())))
                .collect())
        })
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("DeprecatedProduct", |_ctx, rep| Ok(rep.into_value()))
        .sync_entity_resolver("Inventory", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("mixed async products subgraph builds")
}

/// Echoes representations through `resolve_entities_sync`, so every batch is
/// dispatched as a batch and completes synchronously.
struct BatchSyncEcho;

impl EntityResolver for BatchSyncEcho {
    fn resolve_entities_sync(
        &self,
        _ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Ok(Ok(representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect()))
    }

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        _representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        unreachable!("every batch completes in resolve_entities_sync")
    }
}

/// `products` entities resolved by synchronous *batch* resolvers, exercising
/// the all-ready multi-batch `_entities` path (no async, no fallback).
pub fn products_batch_sync_subgraph() -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(PRODUCTS_SDL)
        .sync_resolver("Query", "product", |_| Ok(Value::Null))
        .sync_resolver("Query", "deprecatedProduct", |_| Ok(Value::Null))
        .sync_resolver("User", "averageProductsCreatedPerYear", |_| Ok(Value::Null))
        .entity_resolver_impl("Product", BatchSyncEcho)
        .entity_resolver_impl("ProductResearch", BatchSyncEcho)
        .entity_resolver_impl("User", BatchSyncEcho)
        .entity_resolver_impl("DeprecatedProduct", BatchSyncEcho)
        .entity_resolver_impl("Inventory", BatchSyncEcho)
        .build()
        .expect("batch sync products subgraph builds")
}

/// An `_entities` request carrying `count` representations of `mix`.
pub fn entities_request(count: usize, mix: EntityMix) -> ExecutionRequest {
    let src = representations(count, mix);
    let ast = artemis_parser::parse_const_value(&src).expect("valid representations");
    let list = Value::from_const_ast(&ast).expect("constant representations");
    let mut vars = OrderedMap::with_capacity(1);
    vars.insert("representations".to_owned(), list);
    ExecutionRequest::new("").variables(vars).validate(false)
}
