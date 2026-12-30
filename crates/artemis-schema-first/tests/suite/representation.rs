//! End-to-end tests for `#[derive(Representation)]` and the `#[rep]`
//! parameter extractor on `#[entity]`, `#[entity(batch)]`, and `#[entity_key]`.

// Async test resolvers exercise async registration paths without awaiting I/O.
#![allow(clippy::unused_async, clippy::unnecessary_wraps)]

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_dataloader::BatchLoader;
use artemis_schema_first::{
    InputObject, Representation as DeriveRepresentation, entity_key, resolvers,
};
use artemis_server::{
    Error, FromRepresentation, Representation, RepresentationExt, Request, Server, Value, codes,
};

use crate::block_on;

const SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@requires"])
    input MarketContextInput { country: String! language: String! currency: String! }
    input SelectionInput { name: String! value: String! }
    type MarketContext { country: String! language: String! currency: String! }
    type Query { ping: Boolean }
    type ProductVariant @key(fields: "sku marketContext { country language currency }") @key(fields: "internalSku") {
        sku: String!
        internalSku: String!
        marketContext: MarketContext
        label: String!
        shippingHint: String @external
        display: String @requires(fields: "shippingHint")
    }
    type AsyncVariant @key(fields: "sku") {
        sku: String!
        label: String!
    }
    type BatchVariant @key(fields: "sku") {
        sku: String!
        label: String!
    }
    type LoadedVariant @key(fields: "sku") {
        sku: String!
        label: String!
    }
    type StrictVariant @key(fields: "sku") {
        sku: String!
    }
"#;

#[derive(InputObject, Debug, Clone, PartialEq, Eq, Hash)]
struct MarketContextInput {
    country: String,
    language: String,
    currency: String,
}

#[derive(InputObject, Debug, Clone, PartialEq, Eq, Hash)]
struct SelectionInput {
    name: String,
    value: String,
}

#[derive(DeriveRepresentation, Debug, Clone, PartialEq, Eq, Hash)]
struct VariantKey {
    #[graphql(typename)]
    kind: String,
    internal_sku: Option<String>,
    #[graphql(name = "sku")]
    external_sku: Option<String>,
    market_context: Option<MarketContextInput>,
    #[graphql(default)]
    selections: Vec<SelectionInput>,
    #[graphql(default = 1)]
    version: i64,
    #[graphql(skip)]
    note: String,
}

#[derive(DeriveRepresentation, Debug, Clone)]
#[graphql(deny_unknown_fields)]
struct StrictKey {
    sku: String,
}

#[derive(Clone)]
struct VariantLoader(Arc<AtomicUsize>);

impl BatchLoader for VariantLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        let found = keys
            .iter()
            .filter(|k| k.as_str() != "missing")
            .map(|k| {
                (
                    k.clone(),
                    Value::object([
                        ("sku", Value::from(k.as_str())),
                        ("label", Value::from(format!("loaded:{k}"))),
                    ]),
                )
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

struct VariantResolvers {
    suffix: &'static str,
}

#[resolvers]
impl VariantResolvers {
    #[query]
    fn ping() -> bool {
        true
    }

    #[entity(ProductVariant)]
    fn product_variant(
        &self,
        #[rep] key: VariantKey,
        raw: Representation,
        #[field("shippingHint")] hint: Option<String>,
    ) -> Result<Value, Error> {
        assert_eq!(key.kind, "ProductVariant");
        assert_eq!(raw.type_name(), "ProductVariant");
        assert_eq!(key.note, "");
        let sku = key
            .external_sku
            .clone()
            .or_else(|| key.internal_sku.clone())
            .ok_or_else(|| Error::new("missing key").with_code(codes::BAD_USER_INPUT))?;
        let internal = key.internal_sku.unwrap_or_else(|| sku.clone());
        let country = key
            .market_context
            .as_ref()
            .map_or("ANY", |m| m.country.as_str());
        Ok(Value::object([
            ("sku", Value::from(sku)),
            ("internalSku", Value::from(internal)),
            (
                "label",
                Value::from(format!(
                    "{country}:v{}:s{}{}",
                    key.version,
                    key.selections.len(),
                    self.suffix
                )),
            ),
            ("display", Value::from(hint.unwrap_or_default())),
        ]))
    }

    #[entity(AsyncVariant)]
    async fn async_variant(&self, #[rep] key: VariantKey) -> Result<Value, Error> {
        std::future::ready(()).await;
        let sku = key
            .external_sku
            .or(key.internal_sku)
            .ok_or_else(|| Error::new("missing key").with_code(codes::BAD_USER_INPUT))?;
        Ok(Value::object([
            ("sku", Value::from(sku)),
            ("label", Value::from(format!("async{}", self.suffix))),
        ]))
    }

    #[entity(BatchVariant, batch)]
    async fn batch_variant(&self, #[rep] keys: Vec<VariantKey>) -> Vec<Value> {
        std::future::ready(()).await;
        keys.into_iter()
            .map(|k| {
                let sku = k.external_sku.or(k.internal_sku).unwrap_or_default();
                Value::object([
                    ("sku", Value::from(sku)),
                    ("label", Value::from(format!("batch{}", self.suffix))),
                ])
            })
            .collect()
    }

    #[entity(StrictVariant)]
    fn strict_variant(#[rep] key: StrictKey) -> Value {
        Value::object([("sku", Value::from(key.sku))])
    }
}

#[entity_key(LoadedVariant, loader = VariantLoader)]
fn loaded_variant_key(
    #[rep] key: VariantKey,
    #[field("internalSku")] internal: Option<String>,
    rep: &Representation,
) -> Option<String> {
    assert_eq!(rep.type_name(), key.kind);
    key.external_sku.or(internal)
}

fn build_server() -> (Server, Arc<AtomicUsize>) {
    let batches = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(SDL)
        .loader(VariantLoader(Arc::clone(&batches)))
        .register((
            VariantResolvers { suffix: "!" },
            register_loaded_variant_key,
        ))
        .build()
        .expect("server builds");
    (server, batches)
}

#[test]
fn derive_representation_direct_deserialize_and_defaults() {
    let sample = Representation::new(Value::object([
        ("__typename", Value::from("ProductVariant")),
        ("sku", Value::from("S-1")),
        ("shippingHint", Value::from("fragile")),
    ]))
    .unwrap();
    let parsed: VariantKey = sample.deserialize().unwrap();
    assert_eq!(parsed.kind, "ProductVariant");
    assert_eq!(parsed.external_sku.as_deref(), Some("S-1"));
    assert_eq!(parsed.version, 1);
    assert!(VariantKey::from_representation(&sample).is_ok());
}

#[test]
fn derive_representation_and_rep_param_work_end_to_end() {
    let (server, batches) = build_server();

    let query = r#"{
        _entities(representations: [
            { __typename: "ProductVariant", sku: "SKU-1", marketContext: { country: "US", language: "en", currency: "USD" }, selections: [{ name: "color", value: "red" }], shippingHint: "express" },
            { __typename: "ProductVariant", internalSku: "INT-2", version: 2 },
            { __typename: "ProductVariant", sku: "BAD", marketContext: { country: 99, language: "en", currency: "USD" } },
            { __typename: "AsyncVariant", sku: "A-1" },
            { __typename: "BatchVariant", sku: "B-1" },
            { __typename: "BatchVariant", sku: "B-2", selections: "not-a-list" },
            { __typename: "BatchVariant", internalSku: "B-3" },
            { __typename: "LoadedVariant", sku: "L-1" },
            { __typename: "LoadedVariant", sku: "L-2", marketContext: { country: "CA" } },
            { __typename: "LoadedVariant" },
            { __typename: "LoadedVariant", internalSku: "L-3" },
            { __typename: "StrictVariant", sku: "ST-1" },
            { __typename: "StrictVariant", sku: "ST-2", unexpected: true }
        ]) {
            __typename
            ... on ProductVariant { sku internalSku label display }
            ... on AsyncVariant { sku label }
            ... on BatchVariant { sku label }
            ... on LoadedVariant { sku label }
            ... on StrictVariant { sku }
        }
    }"#;

    let resp = block_on(server.execute(Request::new(query)));
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"_entities":["#,
            r#"{"__typename":"ProductVariant","sku":"SKU-1","internalSku":"SKU-1","label":"US:v1:s1!","display":"express"},"#,
            r#"{"__typename":"ProductVariant","sku":"INT-2","internalSku":"INT-2","label":"ANY:v2:s0!","display":""},"#,
            "null,",
            r#"{"__typename":"AsyncVariant","sku":"A-1","label":"async!"},"#,
            r#"{"__typename":"BatchVariant","sku":"B-1","label":"batch!"},"#,
            "null,",
            r#"{"__typename":"BatchVariant","sku":"B-3","label":"batch!"},"#,
            r#"{"__typename":"LoadedVariant","sku":"L-1","label":"loaded:L-1"},"#,
            "null,null,",
            r#"{"__typename":"LoadedVariant","sku":"L-3","label":"loaded:L-3"},"#,
            r#"{"__typename":"StrictVariant","sku":"ST-1"},"#,
            "null",
            r#"]}"#
        )
    );
    assert_eq!(batches.load(Ordering::SeqCst), 1);

    let errs: Vec<_> = resp
        .errors
        .iter()
        .map(|e| {
            (
                e.path.iter().map(ToString::to_string).collect::<Vec<_>>(),
                e.message.as_str(),
                e.extensions.get("code").and_then(Value::as_str),
            )
        })
        .collect();
    assert_eq!(
        errs,
        [
            (
                vec!["_entities".to_owned(), "2".to_owned()],
                "representation for \"ProductVariant\" has invalid field \"marketContext.country\": expected String, found Int",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "5".to_owned()],
                "representation for \"BatchVariant\" has invalid field \"selections\": expected input object SelectionInput, found String",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "8".to_owned()],
                "representation for \"LoadedVariant\" is missing required field \"marketContext.language\"",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "9".to_owned()],
                "representation of LoadedVariant does not contain its key fields",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "12".to_owned()],
                "representation for \"StrictVariant\" has unknown field \"unexpected\"",
                Some(codes::BAD_USER_INPUT),
            ),
        ]
    );
}
