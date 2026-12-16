//! Shared setup for the `artemis-federation` benches.

#![allow(dead_code, unreachable_pub)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;

use artemis_bench::corpora::federation::{EntityMix, PRODUCTS_SDL, representations};
use artemis_core::{ExecutionRequest, OrderedMap, Value};
use artemis_dataloader::BatchLoader;
use artemis_federation::{
    FederatedTracingOptions, FederatedTracingRequest, Subgraph, SubgraphBuilder,
};
use artemis_server::{Request, Server};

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

/// An `_entities` request carrying `count` representations of `mix`.
pub fn entities_request(count: usize, mix: EntityMix) -> ExecutionRequest {
    let vars = entities_variables(count, mix);
    ExecutionRequest::new("").variables(vars).validate(false)
}

/// Coerced variables map carrying `count` representations of `mix`.
pub fn entities_variables(count: usize, mix: EntityMix) -> OrderedMap<String, Value> {
    let src = representations(count, mix);
    let ast = artemis_parser::parse_const_value(&src).expect("valid representations");
    let list = Value::from_const_ast(&ast).expect("constant representations");
    let mut vars = OrderedMap::with_capacity(1);
    vars.insert("representations".to_owned(), list);
    vars
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ProductKey {
    Id(String),
    SkuPackage(String, String),
}

#[derive(Clone)]
struct ProductEntityLoader;

impl BatchLoader for ProductEntityLoader {
    type Key = ProductKey;
    type Value = Value;
    type Error = Infallible;

    fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<HashMap<Self::Key, Self::Value>, Self::Error>> + Send {
        let mut out = HashMap::with_capacity(keys.len());
        for key in keys {
            let val = match key {
                ProductKey::Id(id) => Value::object([("id", Value::String(id.clone()))]),
                ProductKey::SkuPackage(sku, pkg) => Value::object([
                    ("id", Value::String(format!("id-{sku}"))),
                    ("sku", Value::String(sku.clone())),
                    ("package", Value::String(pkg.clone())),
                ]),
            };
            out.insert(key.clone(), val);
        }
        std::future::ready(Ok(out))
    }
}

/// Realistic end-to-end `artemis-server` federation subgraph over `PRODUCTS_SDL`:
/// - `User` resolved per item synchronously (`ServerBuilder::entity`) with `@requires` field resolver
/// - `ProductResearch` resolved through an async batch resolver (`ServerBuilder::entity_batch`)
/// - `Product` resolved through an entity dataloader (`ServerBuilder::entity_loader_with_key`)
/// - `federated_tracing(FederatedTracingOptions::new())` enabled so requests toggle `ftv1` via `FederatedTracingRequest::Ftv1`
pub fn realistic_entities_server() -> Server {
    Server::builder()
        .sdl(PRODUCTS_SDL)
        .federated_tracing(FederatedTracingOptions::new())
        .loader(ProductEntityLoader)
        .query("product", |_| Ok(Value::Null))
        .query("deprecatedProduct", |_| Ok(Value::Null))
        .resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let total: Option<i64> = ctx.parent_field("totalProductsCreated")?;
            let years: Option<i64> = ctx.parent_field("yearsOfEmployment")?;
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Some(t / y),
                _ => None,
            })
        })
        .entity("User", |_ctx, rep| Ok(rep.into_value()))
        .entity_batch("ProductResearch", |_ctx, reps| async move {
            let mut out = Vec::with_capacity(reps.len());
            for rep in reps {
                let mut fields = rep.into_fields();
                fields.insert("outcome".to_owned(), Value::from("confirmed"));
                out.push(Ok(Value::Object(fields)));
            }
            Ok(out)
        })
        .entity_loader_with_key::<ProductEntityLoader>("Product", |rep| {
            if let Some(id) = rep.get("id").and_then(Value::as_str) {
                return Some(ProductKey::Id(id.to_owned()));
            }
            let sku = rep.get("sku").and_then(Value::as_str)?;
            let pkg = rep.get("package").and_then(Value::as_str)?;
            Some(ProductKey::SkuPackage(sku.to_owned(), pkg.to_owned()))
        })
        .entity_from_representation("DeprecatedProduct")
        .entity_from_representation("Inventory")
        .build()
        .expect("realistic products server builds")
}

/// Build an `artemis-server` `_entities` request with optional `ftv1` tracing.
pub fn server_entities_request(
    query: &str,
    vars: &OrderedMap<String, Value>,
    ftv1: bool,
) -> Request {
    let req = Request::new(query).variables(vars.clone());
    if ftv1 {
        req.data(FederatedTracingRequest::Ftv1)
    } else {
        req
    }
}
