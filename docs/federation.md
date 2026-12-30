# Federation

A server whose SDL links the federation spec (`extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", ...)`)
is built as an Apollo Federation 2 subgraph by `artemis-federation`. A schema
without a federation `@link` (for example one that only uses `@key` or
`@extends`) is treated as a Federation v1 subgraph, where v2-only directives
such as `@shareable` are rejected as unknown.
Supported Federation 2 versions are `v2.0` through `v2.11`
(`artemis_server::schema::FederationVersion::V2_0`..`V2_11`, default `V2_3`).

The builder adds the federation directive definitions, `_Any`, `_Service`,
`_Entity`, `Query._service` and `Query._entities`, and checks `@key`,
`@requires` and `@provides` field sets against the schema. Composition and
query planning belong to the router and are out of scope.

When a subgraph is assembled from multiple SDL documents with separate
federation `@link` directives, `artemis_federation::merge_federation_links` /
`merge_federation_links_in_documents` merge them (selecting the highest
compatible `v2.x` version and checking namespace and alias compatibility), and
`artemis_federation::auto_import_federation_directives` also appends missing
`import: [...]` entries for applied Federation 2 directives.
`ServerBuilder::default_sdl` merges federation `@link` directives
automatically.

## You need

```toml
[dependencies]
artemis-server = "0.2.0"
artemis-schema-first = "0.2.0"   # for #[derive(SimpleObject)]
artemis-dataloader = "0.2.0"     # for entity_loader

[dev-dependencies]
artemis-test = "0.2.0"
```

## Entities

Each resolvable entity type (`@key` without `resolvable: false`) needs a
reference resolver. Building without one fails. The resolver receives the
representation the router sends: `__typename`, the key fields, and any
fields named by `@requires`.

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::{Server, Value};
use artemis_test::{EntityRepresentation, Tester};

const SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3",
                        import: ["@key", "@external", "@requires"])
    type Query { topProduct: Product }
    type Product @key(fields: "upc") {
        upc: String!
        weight: Int @external
        shippingEstimate: Int @requires(fields: "weight")
    }
"#;

#[derive(SimpleObject)]
struct Product {
    upc: String,
    shipping_estimate: i64,
}

let server = Server::builder()
    .sdl(SDL)
    .query("topProduct", |_| Ok(None::<Product>))
    .entity("Product", |_ctx, rep| {
        // `@requires(fields: "weight")`: the router sends `weight` in the
        // representation.
        let upc = rep.get("upc").and_then(Value::as_str).unwrap_or_default().to_owned();
        let weight = rep.get("weight").and_then(Value::as_i64).unwrap_or(0);
        Ok(Product {
            upc,
            shipping_estimate: weight / 2,
        })
    })
    .build()
    .unwrap();
let tester = Tester::new(server);

tester
    .entities(
        [EntityRepresentation::new("Product").field("upc", "1").field("weight", 10)],
        "... on Product { upc shippingEstimate }",
    )
    .execute_blocking()
    .assert_ok()
    .assert_data(r#"{"_entities":[{"upc":"1","shippingEstimate":5}]}"#);

// `_service { sdl }` is the SDL as loaded (printed), without the
// additions; the executable schema has them.
artemis_test::block_on(tester.assert_subgraph_sdl(&[SDL]));
```

Representations are routed by `__typename` and batched per type:

| Builder call | Schema-first macro | Called |
|---|---|---|
| `entity` / `entity_async_fn` / `entity_impl` | `#[entity(Type)]` on a function | once per representation (sync/async closure, named `async fn(&EntityCtx<'_>, Representation)`, or `AsyncEntityResolver` / `EntityResolver`) |
| `entity_batch` / `entity_batch_async_fn` | `#[entity(Type, batch)]` on a function | once per type per request, with every representation |
| `entity_loader::<L>(type, "key")` | `#[entity(Type, key = "sku", loader = L)]` on `#[resolvers]` / unit struct | through this request's `DataLoader<L>`, converting the named `@key` field via `FromValue` |
| `entity_loader_with_key::<L>(type, key_fn)` | none | through this request's `DataLoader<L>`: `key_fn` projects a representation to `Option<L::Key>` (for compound keys or custom conversions) |
| `entity_loader_try_with_key::<L>(type, key_fn)` | `#[entity(Type, key = ["a", "b"], loader = L)]`, or `#[entity_key(Type, loader = L)]` on a key-projection function | the same with `Result<L::Key, Error>`, so a conversion error reaches the error policy |
| `entity_from_representation` | `#[entity(Type, from_representation)]` on `#[resolvers]` / unit struct | the representation itself is the entity (no lookup) |
| `entity_resolver_for_types(types, resolver)` | — | one shared `EntityResolver` / `AsyncEntityResolver` (shared by `Arc`) for every listed entity type |
| `default_entity_resolver(resolver)` | — | fallback `EntityResolver` / `AsyncEntityResolver` for any resolvable entity type without an explicit registration (satisfies `Requirements::entity_resolvers`) |

`entity_loader` is usually best: pass the entity type and the `@key` field
name (checked against the SDL at startup) and `ServerBuilder` reads that
field through `FromValue`. `_entities` and ordinary fields that load the
same keys go through one loader, so they share a batch and a cache
(`examples/subgraph` does this for `Product`). Results come back in
representation order. A representation that fails (an unknown type, a
missing or mistyped key field, or a key the projection rejects) becomes a
per-item error at `_entities.<i>`.

```rust
use std::collections::HashMap;
use std::future::Future;

use artemis_dataloader::BatchLoader;
use artemis_schema_first::SimpleObject;
use artemis_server::{Id, Server};
use artemis_test::{EntityRepresentation, Tester};

#[derive(SimpleObject, Clone)]
struct Product {
    sku: Id,
    name: String,
}

#[derive(Clone)]
struct ProductLoader;

impl BatchLoader for ProductLoader {
    type Key = String;
    type Value = Product;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        skus: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Product>, Self::Error>> + Send {
        let found = skus
            .iter()
            .filter(|s| s.as_str() == "apollo-1")
            .map(|s| {
                (
                    s.clone(),
                    Product {
                        sku: Id::from(s.as_str()),
                        name: "Apollo".into(),
                    },
                )
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

let server = Server::builder()
    .sdl(r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean }
        type Product @key(fields: "sku") { sku: ID! name: String! }
    "#)
    .loader(ProductLoader)
    .query("ping", |_| Ok(true))
    .entity_loader::<ProductLoader>("Product", "sku")
    .build()
    .unwrap();

Tester::new(server)
    .entities(
        [EntityRepresentation::new("Product").field("sku", "apollo-1")],
        "... on Product { sku name }",
    )
    .execute_blocking()
    .assert_ok()
    .assert_data(r#"{"_entities":[{"sku":"apollo-1","name":"Apollo"}]}"#);
```

### Typed representations

For compound or nested `@key`s, several `@key`s, or `@requires` fields, read
the whole representation into a struct with `#[derive(Representation)]`
(`FromRepresentation`) instead of field by field. `__typename` and fields the
struct does not name are ignored, unless `#[graphql(deny_unknown_fields)]` is
set:

```rust
use artemis_schema_first::{InputObject, Representation, entity, query};
use artemis_server::{Server, Value};
use artemis_test::{EntityRepresentation, Tester};

#[derive(InputObject)]
struct MarketContext {
    country: String,
}

#[derive(Representation)]
struct VariantKey {
    sku: String,
    market_context: Option<MarketContext>,
}

#[query]
fn ping() -> bool { true }

#[entity(Variant)]
fn variant(#[rep] key: VariantKey) -> Value {
    let country = key.market_context.map_or("any".to_owned(), |m| m.country);
    Value::object([("sku", Value::from(key.sku)), ("country", Value::from(country))])
}

let server = Server::builder()
    .sdl(r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean }
        type Variant @key(fields: "sku") { sku: ID! country: String! }
    "#)
    .register((register_ping, register_variant))
    .build()
    .unwrap();

Tester::new(server)
    .entities(
        [EntityRepresentation::new("Variant").field("sku", "v1")],
        "... on Variant { sku country }",
    )
    .execute_blocking()
    .assert_ok()
    .assert_data(r#"{"_entities":[{"sku":"v1","country":"any"}]}"#);
```

`#[rep] key: T` works in `#[entity(Type)]` and `#[entity_key]` functions, and
`#[rep] keys: Vec<T>` in `#[entity(Type, batch)]`. The builder equivalents are
`entity_typed`, `entity_batch_typed`, `entity_loader_typed` and
`entity_loader_try_with_key`. A representation that does not match fails its
own slot with `BAD_USER_INPUT` and the path of the offending field
(`marketContext.country`), and a batch resolver only receives the valid ones.

`FederationMode` (`ServerBuilder::federation`) forces federation on or off
when auto-detection is not what you want.

## Federated tracing (`ftv1`)

Apollo Router and Gateway request subgraph field-level traces by sending the
HTTP header `apollo-federation-include-trace: ftv1`. Enable inline tracing on
a server with a single builder call,
`ServerBuilder::federated_tracing(FederatedTracingOptions::new())` (configure
`FederatedTracingOptions` for error masking, selective field tracing, or a
custom activation predicate):

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::{
    FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingOptions, FederatedTracingRequest, Server,
    Value, decode_ftv1,
};
use artemis_test::Tester;

const SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { ping: String! }
    type Product @key(fields: "upc") { upc: String! name: String! }
"#;

#[derive(SimpleObject)]
struct Product {
    upc: String,
    name: String,
}

let server = Server::builder()
    .sdl(SDL)
    .query("ping", |_| Ok("pong"))
    .entity("Product", |_ctx, rep| {
        let upc = rep.get("upc").and_then(Value::as_str).unwrap_or("").to_owned();
        let name = format!("Widget {upc}");
        Ok(Product { upc, name })
    })
    .federated_tracing(FederatedTracingOptions::new())
    .build()
    .unwrap();
let tester = Tester::new(server);

let resp = tester
    .query("{ ping }")
    .data(FederatedTracingRequest::Ftv1)
    .execute_blocking();
let trace = resp.ftv1_trace();
assert!(trace.root.is_some());

// Outside tests, decode raw `extensions.ftv1`.
let encoded = resp.response().extensions.get(FEDERATED_TRACING_EXTENSION_KEY).and_then(Value::as_str).unwrap();
assert_eq!(decode_ftv1(encoded).unwrap(), trace);

// Without the context value, tracing is skipped with zero allocation and no extension.
let plain = tester.execute_blocking("{ ping }");
assert!(plain.try_ftv1_trace().unwrap().is_none());
```

`decode_ftv1` takes the base64 string and `decode_ftv1_bytes` the raw
protobuf bytes; neither needs `prost` or `base64` in your crate.

- **Context-driven, transport-wired.** Instrumentations never read HTTP
  headers directly; `FederatedTracingInstrumentation` checks for the typed
  `FederatedTracingRequest::Ftv1` value in `RequestData`. Both `artemis-axum`'s
  `GraphQL` service and its `GraphQLRequest` extractor (via
  `GraphQLRequest::execute`) automatically parse
  `apollo-federation-include-trace: ftv1` into `FederatedTracingRequest::Ftv1`
  whenever `ServerBuilder::federated_tracing` is enabled, so no manual header
  handling or context hook is needed. Callers using
  `GraphQLRequest::into_parts` can read `GraphQLRequest::federated_trace`, and
  handlers that bypass `GraphQLRequest` can call
  `artemis_axum::federated_tracing_request(&headers)`.
- **Off by default.** Federated tracing is opt-in (matching `federation-jvm`
  and Artemis's zero-overhead-by-default server builder) so a subgraph reached
  without a trusted router does not expose resolver timings or schema type
  names to unsolicited headers. When enabled, requests without the header
  return `RequestAction::Skip` from `on_request_start` and incur zero
  allocations and zero per-field work.
- **Errors, `_entities` and null propagation.** Field errors, non-null
  propagation errors, and per-representation `_entities` errors are attached to
  their exact path node (including list-index nodes); parse, validation, and
  depth-limit errors before execution are attached to the root node.
- **Selective field tracing.** Large fan-out subgraphs can shrink traces with
  `FederatedTracingOptions::include_trivial_fields(false)` (default `true`),
  which omits successful fields without a custom resolver (default property
  lookups and built-in introspection), matching `federation-jvm`'s
  `includeTrivialFields`. `should_trace_field(|ctx| ...)` adds a per-field
  predicate over `FieldInstrumentationContext`, run at most once per field and
  only on traced requests. Custom-resolved fields under skipped parents keep their
  exact path through bare container nodes (no type or timing), and errors on
  skipped fields are still recorded at their response paths.
- **Subscriptions and `@defer`/`@stream`.** Inline `ftv1` traces belong to
  single subgraph HTTP responses. Active `@defer`/`@stream` incremental
  responses and subscriptions emit no `extensions.ftv1` (matching Apollo
  Server's `ApolloServerPluginInlineTrace`), and subscriptions disable
  per-field recording once subscribed. Request errors before streaming starts
  still attach an error trace when the header is present.

## What was and was not verified

- **Verified in this repository.** The Apollo subgraph-compatibility
  `products` schema is ported as in-process tests in
  `artemis-federation/tests/federation/subgraph_compatibility.rs` and
  `artemis-server/tests/federation/subgraph.rs`. They cover `@key` variants,
  `@requires`, `@provides`, `@external`, `@shareable`, `@override`,
  `@inaccessible`, `@tag`, `@interfaceObject` and `@composeDirective`
  handling, and `_service`, `_entities` with per-item errors and null
  propagation. `ftv1` traces are verified against `reports.proto` and
  independent `prost` + `base64` decoders in `artemis-federation/tests/federation/ftv1.rs`
  and end to end over HTTP in `artemis-axum/tests/http/ftv1.rs`.
- **Not verified.** Composition with `rover supergraph compose`, execution
  through a real Apollo Router, and ingestion of `ftv1` traces by Apollo
  Studio have not been run. The example's `rover_composes` test is
  `#[ignore]`d and needs `rover` installed. The compatibility suite was not
  run as the published harness. See [known limitations](known-limitations.md).
