//! Port of Apollo's subgraph compatibility suite
//! (`apollographql/apollo-federation-subgraph-compatibility`).
//!
//! The suite runs a reference `products` subgraph behind a router next to
//! its `users` and `inventory` subgraphs. Here the `products` subgraph is
//! built with `artemis-federation` and each check is replayed at the
//! subgraph boundary: `_service { sdl }` for the schema-level checks, and
//! the `_entities` / root queries the router sends for the query checks,
//! executed through `artemis-core`.
//!
//! What is *not* covered here: composing the SDL with the other two
//! subgraphs and running the queries through a real router (the
//! `#[ignore]`d `rover_composes` test composes this subgraph's SDL with
//! `rover` when it is installed), and the optional `ftv1` inline-tracing
//! check.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{FieldError, Value};
use artemis_federation::{
    EntityContext, Representation, Subgraph, SubgraphBuilder, TransformedSubgraph, Version,
};
use common::{field, reps, run, run_ok, v};

/// The `products` subgraph schema from the compatibility suite.
const PRODUCTS_SDL: &str = r#"
extend schema
  @link(
    url: "https://specs.apollo.dev/federation/v2.3"
    import: [
      "@composeDirective"
      "@extends"
      "@external"
      "@key"
      "@inaccessible"
      "@interfaceObject"
      "@override"
      "@provides"
      "@requires"
      "@shareable"
      "@tag"
    ]
  )
  @link(url: "https://myspecs.dev/myCustomDirective/v1.0", import: ["@custom"])
  @composeDirective(name: "@custom")

directive @custom on OBJECT

type Product
  @custom
  @key(fields: "id")
  @key(fields: "sku package")
  @key(fields: "sku variation { id }") {
  id: ID!
  sku: String
  package: String
  variation: ProductVariation
  dimensions: ProductDimension
  createdBy: User @provides(fields: "totalProductsCreated")
  notes: String @tag(name: "internal")
  research: [ProductResearch!]!
}

type DeprecatedProduct @key(fields: "sku package") {
  sku: String!
  package: String!
  reason: String
  createdBy: User
}

type ProductVariation {
  id: ID!
}

type ProductResearch @key(fields: "study { caseNumber }") {
  study: CaseStudy!
  outcome: String
}

type CaseStudy {
  caseNumber: ID!
  description: String
}

type ProductDimension @shareable {
  size: String
  weight: Float
  unit: String @inaccessible
}

extend type Query {
  product(id: ID!): Product
  deprecatedProduct(sku: String!, package: String!): DeprecatedProduct
    @deprecated(reason: "Use product query instead")
}

extend type User @key(fields: "email") {
  averageProductsCreatedPerYear: Int
    @requires(fields: "totalProductsCreated yearsOfEmployment")
  email: ID! @external
  name: String @override(from: "users")
  totalProductsCreated: Int @external
  yearsOfEmployment: Int! @external
}

type Inventory @interfaceObject @key(fields: "id") {
  id: ID!
  deprecatedProducts: [DeprecatedProduct!]!
}
"#;

fn user() -> Value {
    v(r#"{
        __typename: "User",
        email: "support@apollographql.com",
        name: "Jane Smith",
        totalProductsCreated: 1337
    }"#)
}

fn research() -> Vec<Value> {
    vec![
        v(
            r#"{ __typename: "ProductResearch", study: { caseNumber: "1234", description: "Federation Study" }, outcome: null }"#,
        ),
        v(
            r#"{ __typename: "ProductResearch", study: { caseNumber: "1235", description: "Studio Study" }, outcome: null }"#,
        ),
    ]
}

fn deprecated_product() -> Value {
    let Value::Object(mut obj) = v(r#"{
        __typename: "DeprecatedProduct",
        sku: "apollo-federation-v1",
        package: "@apollo/federation-v1",
        reason: "Migrate to Federation V2"
    }"#) else {
        unreachable!()
    };
    obj.insert("createdBy".to_owned(), user());
    Value::Object(obj)
}

fn products() -> Vec<Value> {
    let research = research();
    let mut out = Vec::new();
    for (src, r) in [
        (
            r#"{ __typename: "Product", id: "apollo-federation", sku: "federation", package: "@apollo/federation",
                 variation: { id: "OSS" }, dimensions: { size: "small", weight: 1.0, unit: "kg" }, notes: "Notes" }"#,
            &research[0],
        ),
        (
            r#"{ __typename: "Product", id: "apollo-studio", sku: "studio", package: "",
                 variation: { id: "platform" }, dimensions: { size: "small", weight: 1.0, unit: "kg" }, notes: "Notes" }"#,
            &research[1],
        ),
    ] {
        let Value::Object(mut obj) = v(src) else {
            unreachable!()
        };
        obj.insert("createdBy".to_owned(), user());
        obj.insert("research".to_owned(), Value::List(vec![r.clone()]));
        out.push(Value::Object(obj));
    }
    out
}

fn str_field<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    field(value, name).and_then(Value::as_str)
}

fn find_product(rep: &Representation) -> Value {
    let products = products();
    let found = if let Some(id) = rep.get("id").and_then(Value::as_str) {
        products
            .into_iter()
            .find(|p| str_field(p, "id") == Some(id))
    } else if let (Some(sku), Some(package)) = (
        rep.get("sku").and_then(Value::as_str),
        rep.get("package").and_then(Value::as_str),
    ) {
        products
            .into_iter()
            .find(|p| str_field(p, "sku") == Some(sku) && str_field(p, "package") == Some(package))
    } else if let (Some(sku), Some(variation)) = (
        rep.get("sku").and_then(Value::as_str),
        rep.get("variation")
            .and_then(|v| field(v, "id"))
            .and_then(Value::as_str),
    ) {
        products.into_iter().find(|p| {
            str_field(p, "sku") == Some(sku)
                && field(p, "variation").and_then(|v| str_field(v, "id")) == Some(variation)
        })
    } else {
        None
    };
    found.unwrap_or(Value::Null)
}

/// Build the `products` subgraph, counting entity batches per type.
fn products_subgraph(batches: &Arc<AtomicUsize>) -> Subgraph {
    let product_batches = Arc::clone(batches);
    SubgraphBuilder::new()
        .add_sdl(PRODUCTS_SDL)
        .sync_resolver("Query", "product", |ctx| {
            let id = ctx
                .arg_value("id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            Ok(products()
                .into_iter()
                .find(|p| str_field(p, "id") == Some(id))
                .unwrap_or(Value::Null))
        })
        .sync_resolver("Query", "deprecatedProduct", |ctx| {
            let dp = deprecated_product();
            let sku = ctx.arg_value("sku").and_then(Value::as_str);
            let package = ctx.arg_value("package").and_then(Value::as_str);
            Ok(
                if sku == str_field(&dp, "sku") && package == str_field(&dp, "package") {
                    dp
                } else {
                    Value::Null
                },
            )
        })
        .sync_resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let total = field(ctx.parent, "totalProductsCreated").and_then(Value::as_i64);
            let years = field(ctx.parent, "yearsOfEmployment").and_then(Value::as_i64);
            Ok(match (total, years) {
                #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
                (Some(t), Some(y)) if y != 0 => Value::Int((t as f64 / y as f64).round() as i64),
                _ => Value::Null,
            })
        })
        .async_entity_batch_resolver(
            "Product",
            move |_ctx: EntityContext<'_>, reps: Vec<Representation>| {
                product_batches.fetch_add(1, Ordering::SeqCst);
                async move { Ok(reps.iter().map(|r| Ok(find_product(r).into())).collect()) }
            },
        )
        .sync_entity_resolver("DeprecatedProduct", |_ctx, rep| {
            let dp = deprecated_product();
            Ok(
                if rep.get("sku") == field(&dp, "sku")
                    && rep.get("package") == field(&dp, "package")
                {
                    dp
                } else {
                    Value::Null
                },
            )
        })
        .sync_entity_resolver("ProductResearch", |_ctx, rep| {
            let case = rep
                .get("study")
                .and_then(|s| field(s, "caseNumber"))
                .and_then(Value::as_str);
            Ok(research()
                .into_iter()
                .find(|r| field(r, "study").and_then(|s| str_field(s, "caseNumber")) == case)
                .unwrap_or(Value::Null))
        })
        .sync_entity_resolver("User", |_ctx, rep| {
            let Some(email) = rep.get("email").cloned() else {
                return Err(FieldError::new("User representation without email"));
            };
            let mut out = v(r#"{ name: "Jane Smith", totalProductsCreated: 1337 }"#);
            let Value::Object(map) = &mut out else {
                unreachable!()
            };
            map.insert("email".to_owned(), email);
            for f in ["totalProductsCreated", "yearsOfEmployment"] {
                if let Some(val) = rep.get(f).filter(|v| !v.is_null()) {
                    map.insert(f.to_owned(), val.clone());
                }
            }
            Ok(out)
        })
        .sync_entity_resolver("Inventory", |_ctx, rep| {
            Ok(
                if rep.get("id").and_then(Value::as_str) == Some("apollo-oss") {
                    Value::object([
                        ("id", Value::from("apollo-oss")),
                        (
                            "deprecatedProducts",
                            Value::List(vec![deprecated_product()]),
                        ),
                    ])
                } else {
                    Value::Null
                },
            )
        })
        .require_entity_resolvers(true)
        .build()
        .unwrap_or_else(|e| panic!("products subgraph should build:\n{e}"))
}

fn subgraph() -> Subgraph {
    products_subgraph(&Arc::new(AtomicUsize::new(0)))
}

const ENTITIES: &str =
    "query($representations: [_Any!]!) { _entities(representations: $representations) { ";

fn entities(subgraph: &Subgraph, representations: &str, selection: &str) -> String {
    run_ok(
        subgraph.schema(),
        &format!("{ENTITIES}{selection} }} }}"),
        Some(&reps(representations)),
    )
}

fn service_sdl(subgraph: &Subgraph) -> String {
    let response = run(subgraph.schema(), "{ _service { sdl } }", None);
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.expect("data");
    field(field(&data, "_service").expect("_service"), "sdl")
        .and_then(Value::as_str)
        .expect("sdl string")
        .to_owned()
}

// ---------------------------------------------------------------------------
// _service
// ---------------------------------------------------------------------------

#[test]
fn service_sdl_is_the_subgraph_schema() {
    let subgraph = subgraph();
    let sdl = service_sdl(&subgraph);
    assert_eq!(sdl, subgraph.sdl());
    // It is valid SDL that re-transforms to the same entities.
    let again = TransformedSubgraph::from_sdl(&sdl).expect("_service.sdl re-transforms");
    assert_eq!(
        again.metadata.entities.keys().collect::<Vec<_>>(),
        subgraph.metadata().entities.keys().collect::<Vec<_>>()
    );
    // The transform's additions stay out of the SDL served to composition.
    for added in [
        "_Service",
        "_Entity",
        "_Any",
        "_entities",
        "_service",
        "directive @key",
    ] {
        assert!(!sdl.contains(added), "sdl should not contain {added}");
    }
}

#[test]
fn service_query_through_introspection_of_types() {
    let subgraph = subgraph();
    let json = run_ok(
        subgraph.schema(),
        r#"{
          entity: __type(name: "_Entity") { kind possibleTypes { name } }
          any: __type(name: "_Any") { kind }
          service: __type(name: "_Service") { fields { name } }
          fieldSet: __type(name: "FieldSet") { kind }
        }"#,
        None,
    );
    assert_eq!(
        json,
        concat!(
            r#"{"entity":{"kind":"UNION","possibleTypes":[{"name":"Product"},{"name":"DeprecatedProduct"},"#,
            r#"{"name":"ProductResearch"},{"name":"User"},{"name":"Inventory"}]},"#,
            r#""any":{"kind":"SCALAR"},"service":{"fields":[{"name":"sdl"}]},"#,
            r#""fieldSet":null}"#
        )
    );
}

// ---------------------------------------------------------------------------
// @link
// ---------------------------------------------------------------------------

#[test]
fn link() {
    let subgraph = subgraph();
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains(r#"@link(url: "https://specs.apollo.dev/federation/v2.3""#));
    assert!(sdl.contains(
        r#"@link(url: "https://myspecs.dev/myCustomDirective/v1.0", import: ["@custom"])"#
    ));
    let meta = subgraph.metadata();
    assert_eq!(meta.spec.version(), Some(Version::new(2, 3)));
    assert_eq!(meta.links.links.len(), 2);
    // Every imported directive keeps its bare name.
    for name in [
        "key",
        "requires",
        "provides",
        "external",
        "shareable",
        "interfaceObject",
    ] {
        assert!(
            subgraph.schema().directive(name).is_some(),
            "@{name} should be defined"
        );
    }
    // Not imported: namespaced.
    assert!(
        subgraph
            .schema()
            .directive("federation__authenticated")
            .is_none()
    );
    assert!(
        subgraph
            .schema()
            .directive("federation__requiresScopes")
            .is_none()
    );
    assert!(subgraph.schema().type_def("federation__FieldSet").is_some());
    assert!(subgraph.schema().directive("link").is_some());
}

// ---------------------------------------------------------------------------
// @key
// ---------------------------------------------------------------------------

#[test]
fn key_single() {
    let subgraph = subgraph();
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "Product", id: "apollo-federation" }]"#,
            "... on Product { sku package variation { id } }",
        ),
        r#"{"_entities":[{"sku":"federation","package":"@apollo/federation","variation":{"id":"OSS"}}]}"#
    );
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains(r#"@key(fields: "id")"#));
}

#[test]
fn key_multiple() {
    let subgraph = subgraph();
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "Product", sku: "federation", package: "@apollo/federation" }]"#,
            "... on Product { id }",
        ),
        r#"{"_entities":[{"id":"apollo-federation"}]}"#
    );
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "Product", sku: "studio", variation: { id: "platform" } }]"#,
            "... on Product { id }",
        ),
        r#"{"_entities":[{"id":"apollo-studio"}]}"#
    );
    let product = subgraph.metadata().entity("Product").expect("Product");
    assert_eq!(
        product
            .keys
            .iter()
            .map(|k| k.fields.source())
            .collect::<Vec<_>>(),
        ["id", "sku package", "sku variation { id }"]
    );
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains(r#"@key(fields: "sku package")"#));
    assert!(sdl.contains(r#"@key(fields: "sku variation { id }")"#));
}

#[test]
fn key_composite() {
    let subgraph = subgraph();
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "ProductResearch", study: { caseNumber: "1234" } }]"#,
            "... on ProductResearch { study { caseNumber description } outcome }",
        ),
        r#"{"_entities":[{"study":{"caseNumber":"1234","description":"Federation Study"},"outcome":null}]}"#
    );
}

#[test]
fn key_on_deprecated_product() {
    let subgraph = subgraph();
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "DeprecatedProduct", sku: "apollo-federation-v1", package: "@apollo/federation-v1" }]"#,
            "... on DeprecatedProduct { sku package reason createdBy { email } }",
        ),
        r#"{"_entities":[{"sku":"apollo-federation-v1","package":"@apollo/federation-v1","reason":"Migrate to Federation V2","createdBy":{"email":"support@apollographql.com"}}]}"#
    );
}

// ---------------------------------------------------------------------------
// @requires / @external
// ---------------------------------------------------------------------------

#[test]
fn requires() {
    let subgraph = subgraph();
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "User", email: "support@apollographql.com", totalProductsCreated: 1337, yearsOfEmployment: 10 }]"#,
            "... on User { averageProductsCreatedPerYear }",
        ),
        r#"{"_entities":[{"averageProductsCreatedPerYear":134}]}"#
    );
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains(r#"@requires(fields: "totalProductsCreated yearsOfEmployment")"#));
}

#[test]
fn external() {
    let subgraph = subgraph();
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains("email: ID! @external"));
    assert!(sdl.contains("totalProductsCreated: Int @external"));
    assert!(sdl.contains("yearsOfEmployment: Int! @external"));
    // The router fetches external fields through the owning subgraph; this
    // subgraph still resolves them from the representation.
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "User", email: "support@apollographql.com" }]"#,
            "... on User { email totalProductsCreated }",
        ),
        r#"{"_entities":[{"email":"support@apollographql.com","totalProductsCreated":1337}]}"#
    );
}

// ---------------------------------------------------------------------------
// @provides
// ---------------------------------------------------------------------------

#[test]
fn provides() {
    let subgraph = subgraph();
    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{ product(id: "apollo-federation") { createdBy { email totalProductsCreated } } }"#,
            None,
        ),
        r#"{"product":{"createdBy":{"email":"support@apollographql.com","totalProductsCreated":1337}}}"#
    );
    assert!(service_sdl(&subgraph).contains(r#"@provides(fields: "totalProductsCreated")"#));
}

// ---------------------------------------------------------------------------
// @shareable / @tag / @inaccessible / @override
// ---------------------------------------------------------------------------

#[test]
fn shareable() {
    let subgraph = subgraph();
    assert!(service_sdl(&subgraph).contains("type ProductDimension @shareable"));
    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{ product(id: "apollo-federation") { dimensions { size weight } } }"#,
            None,
        ),
        r#"{"product":{"dimensions":{"size":"small","weight":1}}}"#
    );
}

#[test]
fn tag() {
    let subgraph = subgraph();
    assert!(service_sdl(&subgraph).contains(r#"notes: String @tag(name: "internal")"#));
}

#[test]
fn inaccessible() {
    let subgraph = subgraph();
    assert!(service_sdl(&subgraph).contains("unit: String @inaccessible"));
    // @inaccessible hides the field from the supergraph API, not the subgraph.
    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{ product(id: "apollo-federation") { dimensions { unit } } }"#,
            None,
        ),
        r#"{"product":{"dimensions":{"unit":"kg"}}}"#
    );
}

#[test]
fn override_() {
    let subgraph = subgraph();
    assert!(service_sdl(&subgraph).contains(r#"name: String @override(from: "users")"#));
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "User", email: "support@apollographql.com" }]"#,
            "... on User { name }",
        ),
        r#"{"_entities":[{"name":"Jane Smith"}]}"#
    );
}

// ---------------------------------------------------------------------------
// @composeDirective / @interfaceObject
// ---------------------------------------------------------------------------

#[test]
fn compose_directive() {
    let subgraph = subgraph();
    let sdl = service_sdl(&subgraph);
    assert!(sdl.contains(r#"@composeDirective(name: "@custom")"#));
    assert!(sdl.contains("directive @custom on OBJECT"));
    assert!(sdl.contains("type Product @custom"));
}

#[test]
fn interface_object() {
    let subgraph = subgraph();
    let inventory = subgraph.metadata().entity("Inventory").expect("Inventory");
    assert!(inventory.interface_object);
    assert!(
        service_sdl(&subgraph).contains("type Inventory @interfaceObject @key(fields: \"id\")")
    );
    assert_eq!(
        entities(
            &subgraph,
            r#"[{ __typename: "Inventory", id: "apollo-oss" }]"#,
            "... on Inventory { id deprecatedProducts { sku package reason createdBy { email name totalProductsCreated } } }",
        ),
        r#"{"_entities":[{"id":"apollo-oss","deprecatedProducts":[{"sku":"apollo-federation-v1","package":"@apollo/federation-v1","reason":"Migrate to Federation V2","createdBy":{"email":"support@apollographql.com","name":"Jane Smith","totalProductsCreated":1337}}]}]}"#
    );
}

// ---------------------------------------------------------------------------
// Root queries and batching as the router uses them
// ---------------------------------------------------------------------------

#[test]
fn product_and_deprecated_product_queries() {
    let subgraph = subgraph();
    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{
              product(id: "apollo-studio") { id sku research { study { caseNumber } } }
              deprecatedProduct(sku: "apollo-federation-v1", package: "@apollo/federation-v1") { reason }
            }"#,
            None,
        ),
        r#"{"product":{"id":"apollo-studio","sku":"studio","research":[{"study":{"caseNumber":"1235"}}]},"deprecatedProduct":{"reason":"Migrate to Federation V2"}}"#
    );
}

#[test]
fn mixed_batch_is_routed_per_type_in_order() {
    let batches = Arc::new(AtomicUsize::new(0));
    let subgraph = products_subgraph(&batches);
    let json = entities(
        &subgraph,
        r#"[
          { __typename: "Product", id: "apollo-studio" },
          { __typename: "User", email: "support@apollographql.com", totalProductsCreated: 10, yearsOfEmployment: 5 },
          { __typename: "Product", sku: "federation", package: "@apollo/federation" },
          { __typename: "ProductResearch", study: { caseNumber: "1235" } },
          { __typename: "Product", id: "does-not-exist" },
          { __typename: "Product", sku: "federation", variation: { id: "OSS" } }
        ]"#,
        "__typename ... on Product { id } ... on User { averageProductsCreatedPerYear } ... on ProductResearch { outcome study { description } }",
    );
    assert_eq!(
        json,
        concat!(
            r#"{"_entities":[{"__typename":"Product","id":"apollo-studio"},"#,
            r#"{"__typename":"User","averageProductsCreatedPerYear":2},"#,
            r#"{"__typename":"Product","id":"apollo-federation"},"#,
            r#"{"__typename":"ProductResearch","outcome":null,"study":{"description":"Studio Study"}},"#,
            "null,",
            r#"{"__typename":"Product","id":"apollo-federation"}]}"#
        )
    );
    // Four Product representations, one batch.
    assert_eq!(batches.load(Ordering::SeqCst), 1);
}

/// Composition check against Apollo's tooling. Requires `rover` on `PATH`
/// (not installed in CI); run with
/// `cargo test -p artemis-federation --test federation rover_composes -- --ignored`.
#[test]
#[ignore = "requires the `rover` CLI and network access to download composition"]
fn rover_composes() {
    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let dir =
        TempDir(std::env::temp_dir().join(format!("artemis-fed-compose-{}", std::process::id())));
    std::fs::create_dir_all(&dir.0).expect("temp dir");
    let sdl_path = dir.0.join("products.graphql");
    std::fs::write(&sdl_path, subgraph().sdl()).expect("write sdl");
    let config = format!(
        "federation_version: =2.3.2\nsubgraphs:\n  products:\n    routing_url: http://localhost:4001\n    schema:\n      file: {}\n",
        sdl_path.display()
    );
    let config_path = dir.0.join("supergraph.yaml");
    std::fs::write(&config_path, config).expect("write config");
    let output = std::process::Command::new("rover")
        .args([
            "supergraph",
            "compose",
            "--elv2-license",
            "accept",
            "--config",
        ])
        .arg(&config_path)
        .output()
        .expect("run rover");
    assert!(
        output.status.success(),
        "rover supergraph compose failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let supergraph = String::from_utf8_lossy(&output.stdout);
    assert!(supergraph.contains("join__Graph"));
}
