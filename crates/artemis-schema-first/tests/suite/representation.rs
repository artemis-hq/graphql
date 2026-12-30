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

mod derive_internal_error_preservation {
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::fmt;
    use std::future::Future;
    use std::io;
    use std::sync::{Arc, Mutex};

    use artemis_dataloader::BatchLoader;
    use artemis_schema_first::{
        InputObject, Representation as DeriveRepresentation, entity_key, resolvers,
    };
    use artemis_server::{
        Error, ErrorOrigin, FieldError, FromValue, Request, Server, ToFieldError, Value, codes,
    };

    use crate::block_on;

    #[derive(Debug)]
    struct DomainFault(&'static str);

    impl fmt::Display for DomainFault {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for DomainFault {}

    impl ToFieldError for DomainFault {
        fn to_field_error(&self) -> FieldError {
            FieldError::new(format!("domain: {}", self.0))
                .with_extension("code", Value::from("DOMAIN_FAULT"))
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct StrictCode(String);

    impl FromValue for StrictCode {
        fn from_value(value: &Value) -> Result<Self, Error> {
            let s = String::from_value(value)?;
            match s.as_str() {
                "io" => Err(io::Error::other("secret derive io /var/keys").into()),
                "mapped" => Err(DomainFault("token expired").into()),
                "public" => Err(Error::new("invalid code format")),
                _ => Ok(Self(s)),
            }
        }
    }

    #[derive(InputObject, Debug, Clone)]
    struct DeepLeaf {
        #[graphql(unchecked)]
        code: StrictCode,
    }

    #[derive(InputObject, Debug, Clone)]
    struct DerivedOuterInput {
        leaf: Box<DeepLeaf>,
        #[graphql(unchecked)]
        opt: Option<StrictCode>,
        #[graphql(default, unchecked)]
        items: Vec<StrictCode>,
    }

    #[derive(DeriveRepresentation, Debug, Clone)]
    struct DerivedRepKey {
        sku: String,
        nested: Option<DerivedOuterInput>,
    }

    struct Api;

    #[resolvers]
    impl Api {
        #[query]
        fn check_input(input: DerivedOuterInput) -> String {
            format!(
                "{}:{}:{}",
                input.leaf.code.0,
                input.opt.map_or("none".to_owned(), |v| v.0),
                input.items.len()
            )
        }

        #[entity(Widget)]
        fn widget(#[rep] key: DerivedRepKey) -> Value {
            let code = key
                .nested
                .map_or_else(|| "none".to_owned(), |n| n.leaf.code.0);
            Value::object([("sku", Value::from(key.sku)), ("label", Value::from(code))])
        }
    }

    const DERIVE_SDL: &str = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        input DeepLeaf { code: String! }
        input DerivedOuterInput {
            leaf: DeepLeaf!
            opt: String
            items: [String!]
        }

        type Widget @key(fields: "sku") {
            sku: String!
            label: String!
        }

        type Query {
            checkInput(input: DerivedOuterInput!): String
        }
    "#;

    fn assert_err(
        err: &artemis_core::GraphQLError,
        expected_msg: &str,
        expected_code: &str,
        expected_origin: &str,
    ) {
        assert_eq!(err.message, expected_msg);
        assert_eq!(
            err.extensions.get("code").and_then(Value::as_str),
            Some(expected_code)
        );
        assert_eq!(
            err.extensions.get("origin"),
            Some(&Value::from(expected_origin))
        );
    }

    #[test]
    fn derived_input_object_and_representation_preserve_internal_errors() {
        for expose in [false, true] {
            let logged = Arc::new(Mutex::new(Vec::new()));
            let hl = Arc::clone(&logged);
            let origins = Arc::new(Mutex::new(Vec::new()));
            let og = Arc::clone(&origins);

            let server = Server::builder()
                .sdl(DERIVE_SDL)
                .map_error_impl::<DomainFault>()
                .expose_internal_errors(expose)
                .on_internal_error(move |e| hl.lock().unwrap().push(e.to_string()))
                .transform_field_error(move |err, origin| {
                    let label = match origin {
                        ErrorOrigin::Public => "public",
                        ErrorOrigin::Mapped => "mapped",
                        ErrorOrigin::UnmappedInternal => "unmapped",
                    };
                    og.lock().unwrap().push(label);
                    err.extensions
                        .insert("origin".to_owned(), Value::from(label));
                })
                .register(Api)
                .build()
                .unwrap();

            let expected_io_msg = if expose {
                "secret derive io /var/keys"
            } else {
                "Internal server error"
            };

            let resp = block_on(server.execute(Request::new(
                r#"{
                    ioBox: checkInput(input: { leaf: { code: "io" } })
                    ioOpt: checkInput(input: { leaf: { code: "ok" }, opt: "io" })
                    mappedVec: checkInput(input: { leaf: { code: "ok" }, items: ["ok", "mapped"] })
                    pubBox: checkInput(input: { leaf: { code: "public" } })
                    _entities(representations: [
                        { __typename: "Widget", sku: "W1", nested: { leaf: { code: "io" } } },
                        { __typename: "Widget", sku: "W2", nested: { leaf: { code: "mapped" } } },
                        { __typename: "Widget", sku: "W3", nested: { leaf: { code: "public" } } }
                    ]) {
                        ... on Widget { sku label }
                    }
                }"#,
            )));

            assert_eq!(resp.errors.len(), 7, "{:?}", resp.errors);
            for idx in [0, 1, 4] {
                assert_err(
                    &resp.errors[idx],
                    expected_io_msg,
                    codes::INTERNAL_SERVER_ERROR,
                    "unmapped",
                );
            }
            for idx in [2, 5] {
                assert_err(
                    &resp.errors[idx],
                    "domain: token expired",
                    "DOMAIN_FAULT",
                    "mapped",
                );
            }
            assert_err(
                &resp.errors[3],
                r#"argument "input": DerivedOuterInput.leaf: DeepLeaf.code: invalid code format"#,
                codes::BAD_USER_INPUT,
                "public",
            );
            assert_err(
                &resp.errors[6],
                r#"representation for "Widget" has invalid field "nested.leaf.code": invalid code format"#,
                codes::BAD_USER_INPUT,
                "public",
            );

            assert_eq!(
                *logged.lock().unwrap(),
                [
                    "secret derive io /var/keys",
                    "secret derive io /var/keys",
                    "secret derive io /var/keys",
                ]
            );
            assert_eq!(
                *origins.lock().unwrap(),
                [
                    "unmapped", "unmapped", "mapped", "public", "unmapped", "mapped", "public"
                ]
            );
        }
    }

    #[derive(Clone)]
    struct PartLoader;

    impl BatchLoader for PartLoader {
        type Key = (StrictCode, String);
        type Value = Value;
        type Error = Infallible;

        fn load_batch(
            &self,
            keys: &[Self::Key],
        ) -> impl Future<Output = Result<HashMap<Self::Key, Value>, Infallible>> + Send {
            let found = keys
                .iter()
                .map(|key| {
                    let part = Value::object([("code", Value::from(key.0.0.as_str()))]);
                    (key.clone(), part)
                })
                .collect();
            std::future::ready(Ok(found))
        }
    }

    struct Parts;

    #[resolvers]
    #[entity(Declared, key = ["code", "region"], loader = PartLoader)]
    impl Parts {
        #[query]
        fn ping() -> bool {
            true
        }

        #[entity_key(Projected, loader = PartLoader)]
        fn projected(code: StrictCode, region: String) -> (StrictCode, String) {
            (code, region)
        }
    }

    #[entity_key(Optional, loader = PartLoader)]
    fn optional(code: StrictCode, region: Option<String>) -> Option<(StrictCode, String)> {
        region.map(|region| (code, region))
    }

    /// Compound `key = [..]` and `#[entity_key]` projections report an internal
    /// conversion error through the policy, as a single `key = ".."` does, and
    /// every public failure as a missing key.
    #[test]
    fn entity_key_projections_preserve_internal_errors() {
        const PARTS_SDL: &str = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean! }
            type Declared @key(fields: "code region") { code: String! region: String! }
            type Projected @key(fields: "code region") { code: String! region: String! }
            type Optional @key(fields: "code region") { code: String! region: String }
        "#;

        for ty in ["Declared", "Projected", "Optional"] {
            let logged = Arc::new(Mutex::new(Vec::new()));
            let log = Arc::clone(&logged);
            let server = Server::builder()
                .sdl(PARTS_SDL)
                .loader(PartLoader)
                .map_error_impl::<DomainFault>()
                .on_internal_error(move |e| log.lock().unwrap().push(e.to_string()))
                .register((Parts, register_optional))
                .build()
                .unwrap();
            let resp = block_on(server.execute(Request::new(format!(
                r#"{{ _entities(representations: [
                    {{ __typename: "{ty}", code: "ok", region: "eu" }},
                    {{ __typename: "{ty}", code: "io", region: "eu" }},
                    {{ __typename: "{ty}", code: "mapped", region: "eu" }},
                    {{ __typename: "{ty}", code: "public", region: "eu" }},
                    {{ __typename: "{ty}", code: "ok" }}
                ]) {{ ... on {ty} {{ code }} }} }}"#
            ))));

            let missing = format!("representation of {ty} does not contain its key fields");
            let errors: Vec<_> = resp
                .errors
                .iter()
                .map(|e| {
                    (
                        e.path[1].to_string(),
                        e.message.as_str(),
                        e.extensions.get("code").and_then(Value::as_str).unwrap(),
                    )
                })
                .collect();
            assert_eq!(
                errors,
                [
                    (
                        "1".to_owned(),
                        "Internal server error",
                        codes::INTERNAL_SERVER_ERROR
                    ),
                    ("2".to_owned(), "domain: token expired", "DOMAIN_FAULT"),
                    ("3".to_owned(), missing.as_str(), codes::BAD_USER_INPUT),
                    ("4".to_owned(), missing.as_str(), codes::BAD_USER_INPUT),
                ],
                "{ty}"
            );
            assert_eq!(
                *logged.lock().unwrap(),
                ["secret derive io /var/keys"],
                "{ty}"
            );
            assert!(
                resp.to_json_string()
                    .contains(r#""_entities":[{"code":"ok"},null"#),
                "{ty}: valid siblings still load: {}",
                resp.to_json_string()
            );
        }
    }
}
