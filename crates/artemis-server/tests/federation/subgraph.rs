//! Federation through the server: the Apollo subgraph-compatibility
//! `products` subgraph (the schema ported in `artemis-federation`'s
//! `subgraph_compatibility` tests, shared via `artemis-bench`'s corpora),
//! registered with the server's runtime API, with `Product` entities served
//! by a dataloader.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use crate::common::{data, run, v};
use artemis_bench::corpora::federation::PRODUCTS_SDL;
use artemis_server::{
    EntityCtx, Error, ErrorOrigin, FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingOptions,
    FederatedTracingRequest, FieldError, Representation, Request, SelectedField,
    SelectionSetLookahead, Server, Value, codes, decode_ftv1,
};

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value.as_object().and_then(|o| o.get(name))
}

fn str_field<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    field(value, name).and_then(Value::as_str)
}

fn user() -> Value {
    v(
        r#"{ __typename: "User", email: "support@apollographql.com", name: "Jane Smith", totalProductsCreated: 1337 }"#,
    )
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

fn products() -> Vec<Value> {
    let research = research();
    [
        r#"{ __typename: "Product", id: "apollo-federation", sku: "federation", package: "@apollo/federation",
             variation: { id: "OSS" }, dimensions: { size: "small", weight: 1.0, unit: "kg" }, notes: "Notes" }"#,
        r#"{ __typename: "Product", id: "apollo-studio", sku: "studio", package: "",
             variation: { id: "platform" }, dimensions: { size: "small", weight: 1.0, unit: "kg" }, notes: "Notes" }"#,
    ]
    .into_iter()
    .zip(research)
    .map(|(src, r)| {
        let Value::Object(mut obj) = v(src) else {
            unreachable!()
        };
        obj.insert("createdBy".to_owned(), user());
        obj.insert("research".to_owned(), Value::List(vec![r]));
        Value::Object(obj)
    })
    .collect()
}

/// A product lookup by any of `Product`'s three keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ProductKey {
    Id(String),
    SkuPackage(String, String),
    SkuVariation(String, String),
}

impl ProductKey {
    fn of(rep: &Representation) -> Option<Self> {
        let s = |name: &str| rep.get(name).and_then(Value::as_str).map(str::to_owned);
        if let Some(id) = s("id") {
            return Some(Self::Id(id));
        }
        let sku = s("sku")?;
        if let Some(package) = s("package") {
            return Some(Self::SkuPackage(sku, package));
        }
        let variation = rep
            .get("variation")
            .and_then(|v| str_field(v, "id"))?
            .to_owned();
        Some(Self::SkuVariation(sku, variation))
    }

    fn matches(&self, p: &Value) -> bool {
        match self {
            Self::Id(id) => str_field(p, "id") == Some(id),
            Self::SkuPackage(sku, package) => {
                str_field(p, "sku") == Some(sku) && str_field(p, "package") == Some(package)
            }
            Self::SkuVariation(sku, variation) => {
                str_field(p, "sku") == Some(sku)
                    && field(p, "variation").and_then(|v| str_field(v, "id")) == Some(variation)
            }
        }
    }
}

/// Batch loader over the product "database", recording every batch.
#[derive(Clone, Default)]
struct ProductLoader {
    batches: Arc<Mutex<Vec<usize>>>,
}

impl artemis_dataloader::BatchLoader for ProductLoader {
    type Key = ProductKey;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[ProductKey],
    ) -> impl Future<Output = Result<HashMap<ProductKey, Value>, Self::Error>> + Send {
        self.batches.lock().unwrap().push(keys.len());
        let all = products();
        std::future::ready(Ok(keys
            .iter()
            .filter_map(|k| {
                all.iter()
                    .find(|p| k.matches(p))
                    .map(|p| (k.clone(), p.clone()))
            })
            .collect()))
    }
}

fn products_server(loader: &ProductLoader) -> Server {
    Server::builder()
        .sdl_named("products.graphql", PRODUCTS_SDL)
        .loader(loader.clone())
        .query("product", |ctx| {
            let loader = ctx.loader::<ProductLoader>()?;
            let id = ctx.arg::<String>("id")?;
            Ok(async move { Ok(loader.load(ProductKey::Id(id)).await?) })
        })
        .query("deprecatedProduct", |_| Ok(Option::<Value>::None))
        .resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let total: Option<i64> = ctx.parent_field("totalProductsCreated")?;
            let years: Option<i64> = ctx.parent_field("yearsOfEmployment")?;
            #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Some((t as f64 / y as f64).round() as i64),
                _ => None,
            })
        })
        .entity_loader_with_key::<ProductLoader>("Product", ProductKey::of)
        .entity("DeprecatedProduct", |_, _| Ok(Option::<Value>::None))
        .entity("ProductResearch", |_ctx, rep| {
            let case = rep
                .get("study")
                .and_then(|s| str_field(s, "caseNumber"))
                .map(str::to_owned);
            Ok(research().into_iter().find(|r| {
                field(r, "study").and_then(|s| str_field(s, "caseNumber")) == case.as_deref()
            }))
        })
        .entity_batch("User", |ctx: EntityCtx<'_>, reps: Vec<Representation>| {
            assert_eq!(ctx.type_name(), "User");
            async move {
                Ok(reps
                    .into_iter()
                    .map(|rep| {
                        let email = rep.get("email").cloned().ok_or_else(|| {
                            Error::new("User representation without email")
                                .with_code(codes::BAD_USER_INPUT)
                        })?;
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
                    .collect())
            }
        })
        .entity("Inventory", |_, _| Ok(Option::<Value>::None))
        .build()
        .unwrap_or_else(|e| panic!("products subgraph should build:\n{e}"))
}

const ENTITIES: &str =
    "query($representations: [_Any!]!) { _entities(representations: $representations) { ";

fn entities(server: &Server, representations: &str, selection: &str) -> String {
    data(
        server,
        Request::new(format!("{ENTITIES}{selection} }} }}"))
            .variable("representations", v(representations)),
    )
}

#[test]
fn federation_is_detected_and_service_sdl_is_served() {
    let server = products_server(&ProductLoader::default());
    assert!(server.is_federated());
    let sdl = server.service_sdl().expect("subgraph sdl");
    let response = data(&server, Request::new("{ _service { sdl } }"));
    assert_eq!(
        response,
        Value::object([("_service", Value::object([("sdl", Value::from(sdl))]))]).to_json_string()
    );
    for directive in [
        r#"@key(fields: "sku variation { id }")"#,
        r#"@provides(fields: "totalProductsCreated")"#,
        r#"@requires(fields: "totalProductsCreated yearsOfEmployment")"#,
        "type Inventory @interfaceObject",
        r#"@composeDirective(name: "@custom")"#,
    ] {
        assert!(sdl.contains(directive), "missing {directive}");
    }
    let meta = server.federation_metadata().unwrap();
    assert_eq!(
        meta.entities.keys().collect::<Vec<_>>(),
        [
            "Product",
            "DeprecatedProduct",
            "ProductResearch",
            "User",
            "Inventory"
        ]
    );
}

#[test]
fn mixed_batches_route_per_type_through_one_loader_batch() {
    let loader = ProductLoader::default();
    let server = products_server(&loader);
    let json = entities(
        &server,
        r#"[
          { __typename: "Product", id: "apollo-studio" },
          { __typename: "User", email: "support@apollographql.com", totalProductsCreated: 10, yearsOfEmployment: 5 },
          { __typename: "Product", sku: "federation", package: "@apollo/federation" },
          { __typename: "ProductResearch", study: { caseNumber: "1235" } },
          { __typename: "Product", id: "does-not-exist" },
          { __typename: "Product", sku: "federation", variation: { id: "OSS" } },
          { __typename: "Product", id: "apollo-studio" }
        ]"#,
        "__typename ... on Product { id } ... on User { averageProductsCreatedPerYear } ... on ProductResearch { study { description } }",
    );
    assert_eq!(
        json,
        concat!(
            r#"{"_entities":[{"__typename":"Product","id":"apollo-studio"},"#,
            r#"{"__typename":"User","averageProductsCreatedPerYear":2},"#,
            r#"{"__typename":"Product","id":"apollo-federation"},"#,
            r#"{"__typename":"ProductResearch","study":{"description":"Studio Study"}},"#,
            "null,",
            r#"{"__typename":"Product","id":"apollo-federation"},"#,
            r#"{"__typename":"Product","id":"apollo-studio"}]}"#
        )
    );
    // Five Product representations, four distinct keys, one loader batch.
    assert_eq!(loader.batches.lock().unwrap().clone(), [4]);
}

#[test]
fn entity_loader_cache_is_shared_with_field_resolvers_in_a_request() {
    let loader = ProductLoader::default();
    let server = products_server(&loader);
    let response = run(
        &server,
        Request::new(
            r#"query($r: [_Any!]!) {
                a: product(id: "apollo-federation") { sku }
                _entities(representations: $r) { ... on Product { sku } }
            }"#,
        )
        .variable(
            "r",
            v(r#"[{ __typename: "Product", id: "apollo-federation" }]"#),
        ),
    );
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    // `product` and `_entities` both load `Id("apollo-federation")` on the
    // same level: one batch with one key.
    assert_eq!(loader.batches.lock().unwrap().clone(), [1]);
}

#[test]
fn bad_representations_fail_per_item() {
    let server = products_server(&ProductLoader::default());
    let response = run(
        &server,
        Request::new(format!(
            "{ENTITIES}... on Product {{ id }} ... on User {{ name }} }} }}"
        ))
        .variable(
            "representations",
            v(r#"[{ __typename: "Product", nope: 1 }, { __typename: "User" }, { __typename: "Product", id: "apollo-studio" }]"#),
        ),
    );
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null,{"id":"apollo-studio"}]}"#
    );
    let errors: Vec<_> = response
        .errors
        .iter()
        .map(|e| {
            (
                e.message.as_str(),
                e.path.iter().map(ToString::to_string).collect::<Vec<_>>(),
                e.extensions.get("code").and_then(Value::as_str),
            )
        })
        .collect();
    assert_eq!(
        errors,
        [
            (
                "representation of Product does not contain its key fields",
                vec!["_entities".to_owned(), "0".to_owned()],
                Some(codes::BAD_USER_INPUT)
            ),
            (
                "User representation without email",
                vec!["_entities".to_owned(), "1".to_owned()],
                Some(codes::BAD_USER_INPUT)
            ),
        ]
    );
}

#[derive(Clone)]
struct IntIdLoader;

impl artemis_dataloader::BatchLoader for IntIdLoader {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .filter(|&&k| k > 0)
            .map(|&k| {
                (
                    k,
                    Value::object([
                        ("id", Value::Int(k)),
                        ("label", Value::from(format!("item-{k}"))),
                    ]),
                )
            })
            .collect()))
    }
}

#[test]
fn entity_loader_by_name_converts_via_from_value_and_errors_per_item() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ok: Boolean }
            type Item @key(fields: "id") { id: Int! label: String! }
            "#,
        )
        .loader(IntIdLoader)
        .query("ok", |_| Ok(true))
        .entity_loader::<IntIdLoader>("Item", "id")
        .build()
        .expect("server builds");

    let response = run(
        &server,
        Request::new(format!("{ENTITIES}... on Item {{ id label }} }} }}")).variable(
            "representations",
            v(r#"[
                { __typename: "Item", id: 1 },
                { __typename: "Item" },
                { __typename: "Item", id: "not-an-int" },
                { __typename: "Item", id: 0 },
                { __typename: "Item", id: 2 }
            ]"#),
        ),
    );
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":1,"label":"item-1"},null,null,null,{"id":2,"label":"item-2"}]}"#
    );
    let errors: Vec<_> = response
        .errors
        .iter()
        .map(|e| {
            (
                e.message.as_str(),
                e.path.iter().map(ToString::to_string).collect::<Vec<_>>(),
                e.extensions.get("code").and_then(Value::as_str),
            )
        })
        .collect();
    assert_eq!(
        errors,
        [
            (
                "representation of Item does not contain its key fields",
                vec!["_entities".to_owned(), "1".to_owned()],
                Some(codes::BAD_USER_INPUT),
            ),
            (
                "representation of Item does not contain its key fields",
                vec!["_entities".to_owned(), "2".to_owned()],
                Some(codes::BAD_USER_INPUT),
            ),
        ]
    );
}

#[test]
fn multi_sdl_merges_federation_links_in_server_builder() {
    let platform_globals = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@shareable"])
        scalar DateTime
    "#;
    let service_sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key", "@external", "@requires"])
        type Query { ping: String! }
        type Account @key(fields: "id") {
            id: ID!
            createdAt: DateTime @shareable
            email: String @external
            greeting: String @requires(fields: "email")
        }
    "#;

    let server = Server::builder()
        .sdl_named("platform-globals.graphqls", platform_globals)
        .sdl_named("subgraph.graphqls", service_sdl)
        .query("ping", |_| Ok("pong"))
        .entity("Account", |_ctx, rep| {
            let id = rep.get("id").cloned().unwrap_or(Value::Null);
            let email = rep.get("email").cloned().unwrap_or(Value::Null);
            Ok(Value::object([
                ("id", id),
                ("email", email),
                ("createdAt", Value::from("2026-01-01T00:00:00Z")),
            ]))
        })
        .resolver("Account", "greeting", |ctx| {
            let email: Option<String> = ctx.parent_field("email")?;
            Ok(format!("hello {}", email.unwrap_or_default()))
        })
        .build()
        .unwrap_or_else(|e| panic!("multi-SDL federated server should build:\n{e}"));

    assert!(server.is_federated());
    let sdl = server.service_sdl().expect("service sdl");
    assert_eq!(
        sdl.matches("https://specs.apollo.dev/federation/").count(),
        1,
        "{sdl}"
    );
    assert!(
        sdl.contains(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key", "@shareable", "@external", "@requires"])"#
        ),
        "{sdl}"
    );
    assert_eq!(sdl.matches("extend schema").count(), 1, "{sdl}");

    let json = entities(
        &server,
        r#"[{ __typename: "Account", id: "1", email: "ada@example.com" }]"#,
        "... on Account { id createdAt greeting }",
    );
    assert_eq!(
        json,
        r#"{"_entities":[{"id":"1","createdAt":"2026-01-01T00:00:00Z","greeting":"hello ada@example.com"}]}"#
    );
}

fn assert_entity_ctx_copy<T: Clone + Copy>() {}

fn collect_selected_fields_for_type(
    set: &artemis_parser::SelectionSet,
    target_type: &str,
    fragments: &HashMap<String, &artemis_parser::FragmentDefinition>,
    out: &mut Vec<String>,
) {
    for sel in &set.selections {
        match sel {
            artemis_parser::Selection::Field(f) => out.push(f.name.as_str().to_owned()),
            artemis_parser::Selection::InlineFragment(inline) => {
                if inline
                    .type_condition
                    .as_ref()
                    .is_none_or(|tc| tc.as_str() == target_type)
                {
                    collect_selected_fields_for_type(
                        &inline.selection_set,
                        target_type,
                        fragments,
                        out,
                    );
                }
            }
            artemis_parser::Selection::FragmentSpread(spread) => {
                if let Some(frag) = fragments.get(spread.name.as_str())
                    && frag.type_condition.as_str() == target_type
                {
                    collect_selected_fields_for_type(
                        &frag.selection_set,
                        target_type,
                        fragments,
                        out,
                    );
                }
            }
        }
    }
}

fn assert_server_merged_entities_ast(ctx: &EntityCtx<'_>) {
    assert_eq!(ctx.field_node().name.as_str(), "_entities");
    assert_eq!(ctx.field_nodes().len(), 2);
    assert!(std::ptr::eq(ctx.field_node(), ctx.field_nodes()[0]));
    assert!(std::ptr::eq(
        ctx.field_node(),
        ctx.entity_context().field_node
    ));
    assert!(std::ptr::eq(
        ctx.operation(),
        ctx.entity_context().operation
    ));
    assert!(std::ptr::eq(
        ctx.fragments(),
        ctx.entity_context().fragments
    ));

    let op = ctx.operation();
    assert_eq!(op.operation_type, artemis_parser::OperationType::Query);
    assert!(!op.shorthand);
    assert_eq!(
        op.name.as_ref().map(artemis_parser::Name::as_str),
        Some("LoadWidgets")
    );

    let fragments = ctx.fragments();
    assert_eq!(fragments.len(), 2);
    assert!(fragments.contains_key("WidgetExtra"));
    assert!(fragments.contains_key("GadgetExtra"));
}

async fn resolve_gadget(ctx: &EntityCtx<'_>, rep: Representation) -> Result<Value, Error> {
    assert_eq!(ctx.type_name(), "Gadget");
    assert_server_merged_entities_ast(ctx);
    let id = rep.get("id").cloned().unwrap_or(Value::Null);
    Ok(Value::object([
        ("id", id),
        ("code", Value::from("g-async")),
    ]))
}

#[test]
fn entity_ctx_exposes_ast_fields_operation_and_fragments() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    assert_entity_ctx_copy::<EntityCtx<'_>>();

    let checks = Arc::new(AtomicUsize::new(0));
    let w_checks = Arc::clone(&checks);
    let s_checks = Arc::clone(&checks);

    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type Widget @key(fields: "id") { id: ID! label: String secret: String }
            type Gadget @key(fields: "id") { id: ID! code: String }
            type Sprocket @key(fields: "id") { id: ID! weight: Int }
            "#,
        )
        .query("ping", |_| Ok(true))
        .entity("Widget", move |ctx, rep| {
            assert_eq!(ctx.type_name(), "Widget");
            assert_server_merged_entities_ast(&ctx);
            w_checks.fetch_add(1, Ordering::Relaxed);

            let mut selected = Vec::new();
            for node in ctx.field_nodes() {
                if let Some(ss) = &node.selection_set {
                    collect_selected_fields_for_type(ss, "Widget", ctx.fragments(), &mut selected);
                }
            }
            let id = rep.get("id").cloned().unwrap_or(Value::Null);
            let mut obj = vec![("id", id), ("label", Value::from("w-sync"))];
            if selected.iter().any(|name| name == "secret") {
                obj.push(("secret", Value::from("projected")));
            }
            Ok(Value::object(obj))
        })
        .entity_async_fn("Gadget", resolve_gadget)
        .entity_batch("Sprocket", move |ctx: EntityCtx<'_>, reps| {
            assert_eq!(ctx.type_name(), "Sprocket");
            assert_server_merged_entities_ast(&ctx);
            s_checks.fetch_add(1, Ordering::Relaxed);
            async move {
                Ok(reps
                    .into_iter()
                    .map(|rep| {
                        let id = rep.get("id").cloned().unwrap_or(Value::Null);
                        Ok(Value::object([("id", id), ("weight", Value::Int(7))]))
                    })
                    .collect())
            }
        })
        .build()
        .expect("server builds");

    let query = r"
        query LoadWidgets($representations: [_Any!]!) {
            _entities(representations: $representations) {
                __typename
                ... on Widget { id label }
                ... on Gadget { id }
                ... on Sprocket { id weight }
            }
            _entities(representations: $representations) {
                ...WidgetExtra
                ...GadgetExtra
            }
        }
        fragment WidgetExtra on Widget { secret }
        fragment GadgetExtra on Gadget { code }
    ";

    let response = run(
        &server,
        Request::new(query).variable(
            "representations",
            v(r#"[
                { __typename: "Widget", id: "1" },
                { __typename: "Gadget", id: "2" },
                { __typename: "Sprocket", id: "3" }
            ]"#),
        ),
    );
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.unwrap().to_json_string(),
        concat!(
            r#"{"_entities":["#,
            r#"{"__typename":"Widget","id":"1","label":"w-sync","secret":"projected"},"#,
            r#"{"__typename":"Gadget","id":"2","code":"g-async"},"#,
            r#"{"__typename":"Sprocket","id":"3","weight":7}"#,
            r#"]}"#,
        )
    );
    assert_eq!(checks.load(Ordering::Relaxed), 2);
}

async fn resolve_gadget_lookahead(
    ctx: &EntityCtx<'_>,
    rep: Representation,
) -> Result<Value, Error> {
    let ss: SelectionSetLookahead<'_> = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "Gadget");
    assert!(ss.contains("id"));
    assert!(ss.contains("code"));
    assert!(!ss.contains("secret"));
    assert!(!ss.contains("weight"));
    let id = rep.get("id").cloned().unwrap_or(Value::Null);
    Ok(Value::object([
        ("id", id),
        ("code", Value::from("g-async")),
    ]))
}

fn resolve_widget_lookahead(ctx: EntityCtx<'_>, rep: &Representation) -> Value {
    let ss = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "Widget");
    assert_eq!(ss.field_nodes().len(), 2);
    assert!(ss.contains("label"));
    assert!(ss.contains("secret"));
    assert!(ss.contains("meta/tag"));
    assert!(!ss.contains("skipped"));
    assert!(!ss.contains("code"));

    let names: Vec<_> = ss
        .immediate_fields()
        .into_iter()
        .map(|f: SelectedField<'_>| f.name())
        .collect();
    assert!(names.contains(&"secret"));

    let id = rep.get("id").cloned().unwrap_or(Value::Null);
    let mut fields = vec![("id", id), ("label", Value::from("w-sync"))];
    if ss.contains("secret") {
        fields.push(("secret", Value::from("projected")));
    }
    if ss.contains("meta/tag") {
        fields.push(("meta", Value::object([("tag", Value::from("meta-tag"))])));
    }
    Value::object(fields)
}

#[test]
fn entity_ctx_selection_set_works_across_sync_async_and_batch_resolvers() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type Meta { tag: String }
            type Widget @key(fields: "id") { id: ID! label: String secret: String skipped: String meta: Meta }
            type Gadget @key(fields: "id") { id: ID! code: String }
            type Sprocket @key(fields: "id") { id: ID! weight: Int }
            "#,
        )
        .query("ping", |_| Ok(true))
        .entity("Widget", |ctx, rep| Ok(resolve_widget_lookahead(ctx, &rep)))
        .entity_async_fn("Gadget", resolve_gadget_lookahead)
        .entity_batch("Sprocket", |ctx: EntityCtx<'_>, reps| {
            let ss = ctx.selection_set();
            assert_eq!(ss.parent_return_type(), "Sprocket");
            assert!(ss.contains_for_type("Sprocket", "weight"));
            assert!(!ss.contains_for_type("Sprocket", "secret"));
            assert!(ss.immediate_fields_for_type("Widget").is_empty());
            let include_weight = ss.contains("weight");
            async move {
                Ok(reps
                    .into_iter()
                    .map(|rep| {
                        let id = rep.get("id").cloned().unwrap_or(Value::Null);
                        let mut fields = vec![("id", id)];
                        if include_weight {
                            fields.push(("weight", Value::Int(7)));
                        }
                        Ok(Value::object(fields))
                    })
                    .collect())
            }
        })
        .build()
        .expect("server builds");

    let query = r"
        query ($representations: [_Any!]!, $withMeta: Boolean!) {
            _entities(representations: $representations) {
                __typename
                ... on Widget {
                    id
                    label
                    skipped @skip(if: true)
                    meta @include(if: $withMeta) { tag }
                }
                ... on Gadget { id }
                ... on Sprocket { id weight }
            }
            _entities(representations: $representations) {
                ...WidgetExtra
                ...GadgetExtra
            }
        }
        fragment WidgetExtra on Widget { secret }
        fragment GadgetExtra on Gadget { code }
    ";

    let response = run(
        &server,
        Request::new(query)
            .variable(
                "representations",
                v(r#"[
                    { __typename: "Widget", id: "1" },
                    { __typename: "Gadget", id: "2" },
                    { __typename: "Sprocket", id: "3" }
                ]"#),
            )
            .variable("withMeta", Value::Boolean(true)),
    );
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.expect("data").to_json_string(),
        concat!(
            r#"{"_entities":["#,
            r#"{"__typename":"Widget","id":"1","label":"w-sync","meta":{"tag":"meta-tag"},"secret":"projected"},"#,
            r#"{"__typename":"Gadget","id":"2","code":"g-async"},"#,
            r#"{"__typename":"Sprocket","id":"3","weight":7}"#,
            r#"]}"#,
        )
    );
}

#[test]
fn server_builder_wires_selective_federated_tracing_options() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { user: User! }
            type User { id: ID! bio: String! }
            "#,
        )
        .query("user", |_| Ok(Value::object([("id", Value::from("1"))])))
        .resolver("User", "bio", |_| Ok("custom"))
        .federated_tracing(FederatedTracingOptions::new().include_trivial_fields(false))
        .build()
        .expect("valid federated server");

    let untraced = run(&server, Request::new("{ user { id bio } }"));
    assert!(
        untraced
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );

    let traced = run(
        &server,
        Request::new("{ user { id bio } }").data(FederatedTracingRequest::Ftv1),
    );
    let raw = traced
        .extensions
        .get(FEDERATED_TRACING_EXTENSION_KEY)
        .and_then(Value::as_str)
        .expect("extensions.ftv1");
    let trace = decode_ftv1(raw).expect("valid ftv1 trace");
    let user = trace.root.as_ref().unwrap().child_field("user").unwrap();
    assert!(user.child_field("id").is_none());
    assert_eq!(user.child_field("bio").unwrap().parent_type, "User");
}

#[test]
fn server_builder_allow_nested_external_requires() {
    use artemis_server::{DiagnosticCode, FederationValidationOptions, ServerBuilder};

    let sdl = r#"
        extend schema @link(
            url: "https://specs.apollo.dev/federation/v2.3",
            import: ["@key", "@external", "@requires"]
        )
        type Query { ok: Boolean }
        type Pricing { amount: Int! }
        type Protection @key(fields: "serviceId") {
            serviceId: ID!
            listingVariant: ListingVariant
            pricing: Pricing @requires(fields: "listingVariant { listing { primaryClass { classId } } }")
        }
        type ListingVariant @key(fields: "id", resolvable: false) {
            id: ID!
            listing: Listing @external
        }
        type Listing {
            primaryClass: ProductClass @external
        }
        type ProductClass {
            classId: Int! @external
        }
    "#;

    let make_builder = || {
        ServerBuilder::new()
            .sdl(sdl)
            .query("ok", |_| Ok(true))
            .entity("Protection", |_ctx, rep| {
                let service_id = rep.get("serviceId").cloned().unwrap_or(Value::Null);
                let listing_variant = rep.get("listingVariant").cloned().unwrap_or(Value::Null);
                Ok(Value::object([
                    ("serviceId", service_id),
                    ("listingVariant", listing_variant),
                ]))
            })
            .resolver("Protection", "pricing", |ctx| {
                let class_id = ctx
                    .parent_value()
                    .as_object()
                    .and_then(|o| o.get("listingVariant"))
                    .and_then(Value::as_object)
                    .and_then(|o| o.get("listing"))
                    .and_then(Value::as_object)
                    .and_then(|o| o.get("primaryClass"))
                    .and_then(Value::as_object)
                    .and_then(|o| o.get("classId"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                Ok(Value::object([("amount", Value::Int(class_id * 10))]))
            })
    };

    // Strict default rejects non-@key, non-@external root field in `@requires`.
    let err = make_builder().build().unwrap_err();
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::Federation
                && d.message.contains("REQUIRES_FIELDS_MISSING_EXTERNAL")
                && d.message.contains("Protection.listingVariant")),
        "{err}"
    );

    // Explicit default options remain strict.
    let err = make_builder()
        .federation_validation_options(FederationValidationOptions::default())
        .build()
        .unwrap_err();
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::Federation
                && d.message.contains("REQUIRES_FIELDS_MISSING_EXTERNAL")),
        "{err}"
    );

    // Convenience setter enables nested `@external` traversal and executes cleanly.
    let server = make_builder()
        .allow_nested_external_requires(true)
        .build()
        .expect("server should build with allow_nested_external_requires(true)");

    let json = entities(
        &server,
        r#"[{
            __typename: "Protection",
            serviceId: "svc-1",
            listingVariant: { listing: { primaryClass: { classId: 42 } } }
        }]"#,
        "... on Protection { serviceId pricing { amount } }",
    );
    assert_eq!(
        json,
        r#"{"_entities":[{"serviceId":"svc-1","pricing":{"amount":420}}]}"#
    );

    // Explicit options struct also builds cleanly.
    let opts = FederationValidationOptions::new().allow_nested_external_requires(true);
    let _server = make_builder()
        .federation_validation_options(opts)
        .build()
        .expect("server should build with FederationValidationOptions");
}

#[derive(Debug, Clone)]
struct LoaderBackendError(&'static str);

impl std::fmt::Display for LoaderBackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for LoaderBackendError {}

#[derive(Clone)]
struct FailingItemLoader;

impl artemis_dataloader::BatchLoader for FailingItemLoader {
    type Key = i64;
    type Value = Value;
    type Error = LoaderBackendError;

    fn load_batch(
        &self,
        _keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        std::future::ready(Err(LoaderBackendError("loader backend down")))
    }
}

fn entity_error_server() -> Server {
    let origin_label = |origin: ErrorOrigin| match origin {
        ErrorOrigin::Public => "public",
        ErrorOrigin::Mapped => "mapped",
        ErrorOrigin::UnmappedInternal => "unmapped",
    };

    Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ok: Boolean }
            type SyncEnt @key(fields: "id") { id: ID! }
            type AsyncEnt @key(fields: "id") { id: ID! }
            type BatchEnt @key(fields: "id") { id: ID! }
            type WholeBatchEnt @key(fields: "id") { id: ID! }
            type LoadedEnt @key(fields: "id") { id: Int! }
            "#,
        )
        .loader(FailingItemLoader)
        .query("ok", |_| Ok(true))
        .fallback_error_mapper(|_| {
            FieldError::new("entity unavailable")
                .with_extension("errorType", Value::from("UNAVAILABLE"))
        })
        .transform_field_error(move |err, origin| {
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_label(origin)));
        })
        .entity("SyncEnt", |_ctx, _rep| -> Result<Value, Error> {
            Err(std::io::Error::other("sync secret").into())
        })
        .entity("AsyncEnt", |_ctx, _rep| async {
            Err::<Value, Error>(std::io::Error::other("async secret").into())
        })
        .entity_batch("BatchEnt", |_ctx, reps| async move {
            Ok(reps
                .into_iter()
                .map(|rep| {
                    if rep.get("id").and_then(Value::as_str) == Some("pub") {
                        Err::<Value, Error>(Error::new("bad batch item"))
                    } else {
                        Err::<Value, Error>(std::io::Error::other("item secret").into())
                    }
                })
                .collect())
        })
        .entity_batch("WholeBatchEnt", |_ctx, _reps| async {
            Err::<Vec<Result<Value, Error>>, Error>(
                std::io::Error::other("whole batch secret").into(),
            )
        })
        .entity_loader::<FailingItemLoader>("LoadedEnt", "id")
        .build()
        .expect("server builds")
}

#[test]
fn entity_resolvers_apply_fallback_and_transformers() {
    let server = entity_error_server();

    // Per-item errors across sync, async, and entity_batch resolvers.
    let per_item = run(
        &server,
        Request::new(format!("{ENTITIES}__typename }} }}")).variable(
            "representations",
            v(r#"[
                { __typename: "SyncEnt", id: "1" },
                { __typename: "AsyncEnt", id: "2" },
                { __typename: "BatchEnt", id: "pub" },
                { __typename: "BatchEnt", id: "int" }
            ]"#),
        ),
    );
    assert_eq!(per_item.errors.len(), 4, "{:?}", per_item.errors);
    let summary: Vec<_> = per_item
        .errors
        .iter()
        .map(|e| {
            (
                e.message.as_str(),
                e.extensions.get("errorType").and_then(Value::as_str),
                e.extensions.get("origin").and_then(Value::as_str),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("entity unavailable", Some("UNAVAILABLE"), Some("unmapped")),
            ("entity unavailable", Some("UNAVAILABLE"), Some("unmapped")),
            ("bad batch item", None, Some("public")),
            ("entity unavailable", Some("UNAVAILABLE"), Some("unmapped")),
        ]
    );

    // Whole-batch failure in entity_batch.
    let whole_batch = run(
        &server,
        Request::new(format!("{ENTITIES}__typename }} }}")).variable(
            "representations",
            v(r#"[{ __typename: "WholeBatchEnt", id: "1" }]"#),
        ),
    );
    assert_eq!(whole_batch.errors.len(), 1, "{:?}", whole_batch.errors);
    assert_eq!(whole_batch.errors[0].message, "entity unavailable");
    assert_eq!(
        whole_batch.errors[0].extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );

    // LoaderEntity missing-key-fields error passes through transform_field_error.
    let missing_key = run(
        &server,
        Request::new(format!("{ENTITIES}__typename }} }}"))
            .variable("representations", v(r#"[{ __typename: "LoadedEnt" }]"#)),
    );
    assert_eq!(missing_key.errors.len(), 1, "{:?}", missing_key.errors);
    assert_eq!(
        missing_key.errors[0].message,
        "representation of LoadedEnt does not contain its key fields"
    );
    assert_eq!(
        missing_key.errors[0].extensions.get("code"),
        Some(&Value::from(codes::BAD_USER_INPUT))
    );
    assert_eq!(
        missing_key.errors[0].extensions.get("origin"),
        Some(&Value::from("public"))
    );

    // LoaderEntity backend batch failure flows through fallback + transformer.
    let loader_err = run(
        &server,
        Request::new(format!("{ENTITIES}__typename }} }}")).variable(
            "representations",
            v(r#"[{ __typename: "LoadedEnt", id: 7 }]"#),
        ),
    );
    assert_eq!(loader_err.errors.len(), 1, "{:?}", loader_err.errors);
    assert_eq!(loader_err.errors[0].message, "entity unavailable");
    assert_eq!(
        loader_err.errors[0].extensions.get("errorType"),
        Some(&Value::from("UNAVAILABLE"))
    );
    assert_eq!(
        loader_err.errors[0].extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );
}
