//! Shared setup for the `artemis-federation` benches.

#![allow(dead_code, unreachable_pub)]

use artemis_bench::corpora::federation::{EntityMix, PRODUCTS_SDL, representations};
use artemis_core::{ExecutionRequest, OrderedMap, Value};
use artemis_federation::{Subgraph, SubgraphBuilder};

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

/// An `_entities` request carrying `count` representations of `mix`.
pub fn entities_request(count: usize, mix: EntityMix) -> ExecutionRequest {
    let src = representations(count, mix);
    let ast = artemis_parser::parse_const_value(&src).expect("valid representations");
    let list = Value::from_const_ast(&ast).expect("constant representations");
    let mut vars = OrderedMap::with_capacity(1);
    vars.insert("representations".to_owned(), list);
    ExecutionRequest::new("").variables(vars).validate(false)
}
