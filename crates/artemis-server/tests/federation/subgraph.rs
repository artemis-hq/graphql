//! `artemis-server` federation subgraph integration tests: federation
//! detection, `_service { sdl }`, dataloader-backed entity resolvers, shared
//! per-request cache, multi-SDL `@link` merging, `EntityCtx` AST/lookahead,
//! selective `ftv1`, error policy, and typed `FromRepresentation` builders.
//!
//! Full Apollo `products` subgraph compatibility is covered in
//! `artemis-federation`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use crate::common::{data, run, v};
use artemis_server::{
    EntityCtx, Error, ErrorOrigin, FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingOptions,
    FederatedTracingRequest, FieldError, FromRepresentation, Representation, Request,
    SelectedField, SelectionSetLookahead, Server, Value, codes, decode_ftv1, input_field,
    input_object, representation_deny_unknown_fields, representation_field,
    representation_field_or_else,
};

const COMPACT_SUBGRAPH_SDL: &str = r#"
    extend schema @link(
        url: "https://specs.apollo.dev/federation/v2.3",
        import: ["@key", "@external", "@requires"]
    )
    type Query {
        product(id: ID!): Product
    }
    type Product @key(fields: "id") @key(fields: "sku package") {
        id: ID!
        sku: String!
        package: String!
    }
    type User @key(fields: "email") {
        email: ID!
        name: String!
        totalProductsCreated: Int @external
        yearsOfEmployment: Int @external
        averageProductsCreatedPerYear: Int
            @requires(fields: "totalProductsCreated yearsOfEmployment")
    }
"#;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ProductKey {
    Id(String),
    SkuPackage(String, String),
}

impl ProductKey {
    fn of(rep: &Representation) -> Option<Self> {
        let s = |name: &str| rep.get(name).and_then(Value::as_str).map(str::to_owned);
        if let Some(id) = s("id") {
            return Some(Self::Id(id));
        }
        Some(Self::SkuPackage(s("sku")?, s("package")?))
    }
}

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
        let catalog = [
            ("apollo-federation", "federation", "@apollo/federation"),
            ("apollo-studio", "studio", ""),
        ];
        std::future::ready(Ok(keys
            .iter()
            .filter_map(|k| {
                let &(id, sku, pkg) = catalog.iter().find(|&&(id, sku, pkg)| match k {
                    ProductKey::Id(want) => id == want,
                    ProductKey::SkuPackage(s, p) => sku == s && pkg == p,
                })?;
                Some((
                    k.clone(),
                    Value::object([
                        ("id", Value::from(id)),
                        ("sku", Value::from(sku)),
                        ("package", Value::from(pkg)),
                    ]),
                ))
            })
            .collect()))
    }
}

fn compact_subgraph_server(loader: &ProductLoader) -> Server {
    Server::builder()
        .sdl_named("subgraph.graphql", COMPACT_SUBGRAPH_SDL)
        .loader(loader.clone())
        .query("product", |ctx| {
            let loader = ctx.loader::<ProductLoader>()?;
            let id = ctx.arg::<String>("id")?;
            Ok(async move { Ok(loader.load(ProductKey::Id(id)).await?) })
        })
        .resolver("User", "averageProductsCreatedPerYear", |ctx| {
            let total: Option<i64> = ctx.parent_field("totalProductsCreated")?;
            let years: Option<i64> = ctx.parent_field("yearsOfEmployment")?;
            Ok(match (total, years) {
                (Some(t), Some(y)) if y != 0 => Some(t / y),
                _ => None,
            })
        })
        .entity_loader_with_key::<ProductLoader>("Product", ProductKey::of)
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
                        let mut out = v(r#"{ name: "Jane Smith" }"#);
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
        .build()
        .unwrap_or_else(|e| panic!("subgraph should build:\n{e}"))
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
    let server = compact_subgraph_server(&ProductLoader::default());
    assert!(server.is_federated());
    let sdl = server.service_sdl().expect("subgraph sdl");
    let response = data(&server, Request::new("{ _service { sdl } }"));
    assert_eq!(
        response,
        Value::object([("_service", Value::object([("sdl", Value::from(sdl))]))]).to_json_string()
    );
    let meta = server.federation_metadata().unwrap();
    assert_eq!(
        meta.entities.keys().collect::<Vec<_>>(),
        ["Product", "User"]
    );
}

#[test]
fn mixed_batches_route_per_type_through_one_loader_batch() {
    let loader = ProductLoader::default();
    let server = compact_subgraph_server(&loader);
    let json = entities(
        &server,
        r#"[
          { __typename: "Product", id: "apollo-studio" },
          { __typename: "User", email: "support@apollographql.com", totalProductsCreated: 10, yearsOfEmployment: 5 },
          { __typename: "Product", sku: "federation", package: "@apollo/federation" },
          { __typename: "Product", id: "does-not-exist" },
          { __typename: "Product", id: "apollo-studio" }
        ]"#,
        "__typename ... on Product { id } ... on User { averageProductsCreatedPerYear }",
    );
    assert_eq!(
        json,
        concat!(
            r#"{"_entities":[{"__typename":"Product","id":"apollo-studio"},"#,
            r#"{"__typename":"User","averageProductsCreatedPerYear":2},"#,
            r#"{"__typename":"Product","id":"apollo-federation"},"#,
            "null,",
            r#"{"__typename":"Product","id":"apollo-studio"}]}"#
        )
    );
    // Four Product representations, three distinct keys, one loader batch.
    assert_eq!(loader.batches.lock().unwrap().clone(), [3]);
}

#[test]
fn entity_loader_cache_is_shared_with_field_resolvers_in_a_request() {
    let loader = ProductLoader::default();
    let server = compact_subgraph_server(&loader);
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
    assert_eq!(loader.batches.lock().unwrap().clone(), [1]);
}

#[test]
fn bad_representations_fail_per_item() {
    let server = compact_subgraph_server(&ProductLoader::default());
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
// ---------------------------------------------------------------------------
// Typed Federation `@key` representations (`FromRepresentation` + `ServerBuilder::*_typed`)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct MarketContext {
    country: String,
    language: String,
    currency: String,
}

impl artemis_server::FromValue for MarketContext {
    fn from_value(value: &Value) -> Result<Self, Error> {
        let obj = input_object(value, "MarketContextInput")?;
        Ok(Self {
            country: input_field(obj, "MarketContextInput", "country")?,
            language: input_field(obj, "MarketContextInput", "language")?,
            currency: input_field(obj, "MarketContextInput", "currency")?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct VariantKey {
    sku: Option<String>,
    internal_sku: Option<String>,
    market_context: Option<MarketContext>,
    selections: Vec<String>,
}

impl FromRepresentation for VariantKey {
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        Ok(Self {
            sku: representation_field(rep, "VariantKey", "sku")?,
            internal_sku: representation_field(rep, "VariantKey", "internalSku")?,
            market_context: representation_field(rep, "VariantKey", "marketContext")?,
            selections: representation_field_or_else(rep, "VariantKey", "selections", Vec::new)?,
        })
    }
}

struct StrictVariantKey {
    sku: String,
}

impl FromRepresentation for StrictVariantKey {
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        representation_deny_unknown_fields(rep, "StrictVariantKey", &["sku"])?;
        Ok(Self {
            sku: representation_field(rep, "StrictVariantKey", "sku")?,
        })
    }
}

#[derive(Clone, Default)]
struct VariantLoader {
    batches: Arc<Mutex<Vec<usize>>>,
}

impl artemis_dataloader::BatchLoader for VariantLoader {
    type Key = VariantKey;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[VariantKey],
    ) -> impl Future<Output = Result<HashMap<VariantKey, Value>, Self::Error>> + Send {
        self.batches.lock().unwrap().push(keys.len());
        let map = keys
            .iter()
            .filter_map(|k| {
                let id = k.sku.as_deref().or(k.internal_sku.as_deref())?;
                if id == "missing" {
                    return None;
                }
                let country = k
                    .market_context
                    .as_ref()
                    .map_or("NONE", |m| m.country.as_str());
                Some((
                    k.clone(),
                    Value::object([
                        ("sku", Value::from(id)),
                        ("label", Value::from(format!("{id}@{country}"))),
                    ]),
                ))
            })
            .collect();
        std::future::ready(Ok(map))
    }
}

const TYPED_REP_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@requires"])
    input MarketContextInput { country: String! language: String! currency: String! }
    type Query { ping: Boolean }
    type SyncVariant @key(fields: "sku") {
        sku: String!
        label: String!
        weight: Int @external
        summary: String @requires(fields: "weight")
    }
    type AsyncVariant @key(fields: "sku") { sku: String! label: String! }
    type BatchVariant @key(fields: "sku") { sku: String! label: String! }
    type LoadedVariant @key(fields: "sku") { sku: String! label: String! }
    type StrictVariant @key(fields: "sku") { sku: String! }
    type WiredVariant @key(fields: "sku") { sku: String! label: String! }
"#;

async fn resolve_async_variant_named(
    ctx: &EntityCtx<'_>,
    key: VariantKey,
) -> Result<Option<Value>, Error> {
    assert_eq!(ctx.type_name(), "AsyncVariant");
    std::future::ready(()).await;
    let id = key
        .sku
        .or(key.internal_sku)
        .ok_or_else(|| Error::new("missing sku").with_code(codes::BAD_USER_INPUT))?;
    Ok(Some(Value::object([
        ("sku", Value::from(id.as_str())),
        ("label", Value::from(format!("async:{id}"))),
    ])))
}

async fn resolve_batch_variant_named(
    ctx: &EntityCtx<'_>,
    keys: Vec<VariantKey>,
) -> Result<Vec<Result<Value, Error>>, Error> {
    assert_eq!(ctx.type_name(), "WiredVariant");
    std::future::ready(()).await;
    Ok(keys
        .into_iter()
        .map(|k| {
            let id = k
                .sku
                .or(k.internal_sku)
                .ok_or_else(|| Error::new("missing sku").with_code(codes::BAD_USER_INPUT))?;
            Ok(Value::object([
                ("sku", Value::from(id.as_str())),
                ("label", Value::from(format!("batch:{id}"))),
            ]))
        })
        .collect())
}

fn build_typed_rep_server() -> (Server, VariantLoader, Arc<Mutex<usize>>) {
    let loader = VariantLoader::default();
    let named_loader = loader.clone();
    let batch_calls = Arc::new(Mutex::new(0usize));
    let batch_calls_ref = Arc::clone(&batch_calls);

    let server = Server::builder()
        .sdl(TYPED_REP_SDL)
        .loader(loader.clone())
        .loader_factory_named("variants", move || {
            artemis_dataloader::DataLoader::new(named_loader.clone())
        })
        .query("ping", |_| Ok(true))
        .entity_typed("SyncVariant", |_ctx, key: VariantKey| {
            let sku = key.sku.or(key.internal_sku).ok_or_else(|| {
                Error::new("need sku or internalSku").with_code(codes::BAD_USER_INPUT)
            })?;
            let country = key
                .market_context
                .as_ref()
                .map_or("DEFAULT", |m| m.country.as_str());
            Ok(Value::object([
                ("sku", Value::from(sku.as_str())),
                ("label", Value::from(format!("{sku}:{country}"))),
                (
                    "summary",
                    Value::from(format!("sel={}", key.selections.len())),
                ),
            ]))
        })
        .entity_typed_async_fn("AsyncVariant", resolve_async_variant_named)
        .entity_batch_typed("BatchVariant", move |_ctx, keys: Vec<VariantKey>| {
            *batch_calls_ref.lock().unwrap() += 1;
            async move {
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let sku = k.sku.or(k.internal_sku).unwrap_or_default();
                        Ok(Value::object([
                            ("sku", Value::from(sku.as_str())),
                            ("label", Value::from(format!("b:{sku}"))),
                        ]))
                    })
                    .collect())
            }
        })
        .entity_loader_typed::<VariantLoader>("LoadedVariant")
        .entity_typed("StrictVariant", |_ctx, key: StrictVariantKey| {
            Ok(Value::object([("sku", Value::from(key.sku))]))
        })
        .wire_schema(|ctx| {
            ctx.entity_batch_typed_async_fn("WiredVariant", resolve_batch_variant_named);
        })
        .build()
        .expect("server builds");

    (server, loader, batch_calls)
}

#[test]
fn typed_representation_builders_isolate_errors_and_ignore_requires_fields() {
    let (server, loader, batch_calls) = build_typed_rep_server();

    // Nested composite key, extra `@requires` ignored, invalid sibling isolated.
    let resp = run(
        &server,
        Request::new(
            "{ENTITIES}... on SyncVariant { sku label summary } ... on AsyncVariant { sku label } ... on BatchVariant { sku label } ... on LoadedVariant { sku label } ... on StrictVariant { sku } ... on WiredVariant { sku label } } }"
                .replace("{ENTITIES}", ENTITIES),
        )
        .variable(
            "representations",
            v(r#"[
                { __typename: "SyncVariant", sku: "A1", weight: 42, marketContext: { country: "US", language: "en", currency: "USD" } },
                { __typename: "SyncVariant", sku: "BAD", marketContext: { country: 123, language: "en", currency: "USD" } },
                { __typename: "AsyncVariant", internalSku: "I2" },
                { __typename: "BatchVariant", sku: "B1" },
                { __typename: "BatchVariant", sku: "B2", marketContext: { country: "US", language: "en" } },
                { __typename: "BatchVariant", sku: "B3" },
                { __typename: "LoadedVariant", sku: "L1", marketContext: { country: "DE", language: "de", currency: "EUR" } },
                { __typename: "LoadedVariant", sku: "L2", marketContext: "nope" },
                { __typename: "LoadedVariant", sku: "missing" },
                { __typename: "LoadedVariant", internalSku: "L3" },
                { __typename: "StrictVariant", sku: "S1", extra: 9 },
                { __typename: "WiredVariant", sku: "W1" }
            ]"#),
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"_entities":["#,
            r#"{"sku":"A1","label":"A1:US","summary":"sel=0"},"#,
            "null,",
            r#"{"sku":"I2","label":"async:I2"},"#,
            r#"{"sku":"B1","label":"b:B1"},"#,
            "null,",
            r#"{"sku":"B3","label":"b:B3"},"#,
            r#"{"sku":"L1","label":"L1@DE"},"#,
            "null,null,",
            r#"{"sku":"L3","label":"L3@NONE"},"#,
            "null,",
            r#"{"sku":"W1","label":"batch:W1"}"#,
            r#"]}"#
        )
    );
    // Valid LoadedVariant entries coalesced into a single batch of 3 keys.
    assert_eq!(loader.batches.lock().unwrap().clone(), [3]);
    assert_eq!(*batch_calls.lock().unwrap(), 1);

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
                vec!["_entities".to_owned(), "1".to_owned()],
                "representation for \"SyncVariant\" has invalid field \"marketContext.country\": expected String, found Int",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "4".to_owned()],
                "representation for \"BatchVariant\" is missing required field \"marketContext.currency\"",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "7".to_owned()],
                "representation for \"LoadedVariant\" has invalid field \"marketContext\": expected input object MarketContextInput, found String",
                Some(codes::BAD_USER_INPUT),
            ),
            (
                vec!["_entities".to_owned(), "10".to_owned()],
                "representation for \"StrictVariant\" has unknown field \"extra\"",
                Some(codes::BAD_USER_INPUT),
            ),
        ]
    );
}

#[test]
fn typed_batch_all_invalid_skips_callback() {
    let (server, _loader, batch_calls) = build_typed_rep_server();
    let all_bad = run(
        &server,
        Request::new(format!("{ENTITIES}... on BatchVariant {{ sku }} }} }}")).variable(
            "representations",
            v(r#"[
                { __typename: "BatchVariant", marketContext: 1 },
                { __typename: "BatchVariant", sku: 99 }
            ]"#),
        ),
    );
    assert_eq!(
        all_bad.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null]}"#
    );
    assert_eq!(all_bad.errors.len(), 2);
    assert_eq!(*batch_calls.lock().unwrap(), 0);
}

#[test]
fn typed_named_loader_and_try_with_key_work() {
    let loader = VariantLoader::default();
    let named = loader.clone();
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type NamedLoaded @key(fields: "sku") { sku: String! label: String! }
            type TryLoaded @key(fields: "sku") { sku: String! label: String! }
            "#,
        )
        .loader_factory_named("variants", move || {
            artemis_dataloader::DataLoader::new(named.clone())
        })
        .query("ping", |_| Ok(true))
        .entity_loader_named_typed::<VariantLoader>("NamedLoaded", "variants")
        .entity_loader_named_try_with_key::<VariantLoader>("TryLoaded", "variants", |rep| {
            let key = VariantKey::from_representation(rep)?;
            if key.sku.is_none() && key.internal_sku.is_none() {
                return Err(
                    Error::new("expected sku or internalSku").with_code(codes::BAD_USER_INPUT)
                );
            }
            Ok(key)
        })
        .build()
        .expect("server builds");

    let resp = run(
        &server,
        Request::new(format!(
            "{ENTITIES}... on NamedLoaded {{ sku label }} ... on TryLoaded {{ sku label }} }} }}"
        ))
        .variable(
            "representations",
            v(r#"[
                { __typename: "NamedLoaded", sku: "N1" },
                { __typename: "TryLoaded", internalSku: "T1" },
                { __typename: "TryLoaded" }
            ]"#),
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"sku":"N1","label":"N1@NONE"},{"sku":"T1","label":"T1@NONE"},null]}"#
    );
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "expected sku or internalSku");
    assert_eq!(
        resp.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::BAD_USER_INPUT)
    );
}

/// A batch resolver returning the wrong number of items must not discard the
/// `BAD_USER_INPUT` errors of representations that never reached it, and must
/// report the counts it actually saw.
#[test]
fn typed_batch_wrong_count_keeps_sibling_parse_errors() {
    async fn named(
        _ctx: &EntityCtx<'_>,
        _keys: Vec<StrictVariantKey>,
    ) -> Result<Vec<Result<Value, Error>>, Error> {
        Ok(vec![Ok(Value::empty_object())])
    }
    let server = Server::builder()
        .sdl(TYPED_REP_SDL)
        .query("ping", |_| Ok(true))
        .entity_typed("SyncVariant", |_, _: VariantKey| Ok(Value::Null))
        .entity_typed("AsyncVariant", |_, _: VariantKey| Ok(Value::Null))
        .entity_typed("LoadedVariant", |_, _: VariantKey| Ok(Value::Null))
        .entity_typed("StrictVariant", |_, _: VariantKey| Ok(Value::Null))
        .entity_batch_typed("BatchVariant", |_, _keys: Vec<StrictVariantKey>| async {
            Ok(vec![Ok(Value::empty_object())])
        })
        .entity_batch_typed_async_fn("WiredVariant", named)
        .build()
        .expect("server builds");
    for ty in ["BatchVariant", "WiredVariant"] {
        let resp = run(
            &server,
            Request::new(format!("{ENTITIES}__typename }} }}")).variable(
                "representations",
                v(&format!(
                    r#"[
                        {{ __typename: "{ty}", sku: "A" }},
                        {{ __typename: "{ty}", sku: 7 }},
                        {{ __typename: "{ty}", sku: "B" }}
                    ]"#
                )),
            ),
        );
        let messages: Vec<_> = resp.errors.iter().map(|e| e.message.as_str()).collect();
        let count =
            format!("Entity resolver for \"{ty}\" returned 1 results for 2 representations");
        let invalid = format!(
            "representation for \"{ty}\" has invalid field \"sku\": expected String, found Int"
        );
        assert_eq!(messages, [count.as_str(), invalid.as_str(), count.as_str()]);
        assert_eq!(
            resp.errors[1]
                .extensions
                .get("code")
                .and_then(Value::as_str),
            Some(codes::BAD_USER_INPUT)
        );
    }
}

/// End-to-end intersection of `entity_loader_typed` + `TryLoader`
/// (`PER_KEY_ERRORS = true`) + `LoaderObserver` + `map_error` +
/// `fallback_error_mapper` + `transform_field_error`.
mod entity_loader_typed_try_integration {
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::{Arc, Mutex};

    use artemis_dataloader::{BatchEndEvent, BatchLoader, BatchStartEvent, LoaderObserver};
    use artemis_server::{
        Error, ErrorOrigin, FieldError, FromRepresentation, Representation, Request, Server,
        TryBatchLoader, TryLoader, Value, codes, representation_field,
    };

    use super::ENTITIES;
    use crate::common::{run, v};

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct CatalogKey {
        sku: String,
    }

    impl FromRepresentation for CatalogKey {
        fn from_representation(rep: &Representation) -> Result<Self, Error> {
            Ok(Self {
                sku: representation_field(rep, "CatalogItem", "sku")?,
            })
        }
    }

    #[derive(Clone, Debug)]
    struct DomainCatalogError(&'static str);

    impl std::fmt::Display for DomainCatalogError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for DomainCatalogError {}

    #[derive(Clone, Debug)]
    struct SecretBackendError(&'static str);

    impl std::fmt::Display for SecretBackendError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for SecretBackendError {}

    #[derive(Clone, Debug)]
    enum PerKeyCatalogError {
        Domain(&'static str),
        Internal(&'static str),
    }

    impl From<PerKeyCatalogError> for Error {
        fn from(err: PerKeyCatalogError) -> Self {
            match err {
                PerKeyCatalogError::Domain(msg) => Self::internal(DomainCatalogError(msg)),
                PerKeyCatalogError::Internal(msg) => Self::internal(SecretBackendError(msg)),
            }
        }
    }

    #[derive(Clone, Default)]
    struct CatalogTryLoader {
        dispatched_batches: Arc<Mutex<Vec<Vec<String>>>>,
    }

    impl TryBatchLoader for CatalogTryLoader {
        type Key = CatalogKey;
        type Value = Value;
        type Error = PerKeyCatalogError;

        fn load_batch_try(
            &self,
            keys: &[CatalogKey],
        ) -> impl Future<
            Output = Result<HashMap<CatalogKey, Result<Value, Self::Error>>, Self::Error>,
        > + Send {
            self.dispatched_batches
                .lock()
                .unwrap()
                .push(keys.iter().map(|k| k.sku.clone()).collect());
            let mut out = HashMap::new();
            for key in keys {
                match key.sku.as_str() {
                    "missing-in-db" => {}
                    "fail-internal" => {
                        out.insert(
                            key.clone(),
                            Err(PerKeyCatalogError::Internal("db password leaked")),
                        );
                    }
                    "fail-domain" => {
                        out.insert(key.clone(), Err(PerKeyCatalogError::Domain("sku archived")));
                    }
                    sku => {
                        out.insert(
                            key.clone(),
                            Ok(Value::object([
                                ("sku", Value::from(sku)),
                                ("name", Value::from(format!("Item {sku}"))),
                            ])),
                        );
                    }
                }
            }
            std::future::ready(Ok(out))
        }
    }

    // Confirm `TryLoader<CatalogTryLoader>` opts into per-key error isolation.
    const _: () = assert!(<TryLoader<CatalogTryLoader> as BatchLoader>::PER_KEY_ERRORS);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct RecordedBatchEnd {
        key_count: usize,
        ok_count: usize,
        missing_count: usize,
        err_count: usize,
        batch_failed: bool,
    }

    #[derive(Clone, Default)]
    struct BatchProbe {
        starts: Arc<Mutex<Vec<usize>>>,
        ends: Arc<Mutex<Vec<RecordedBatchEnd>>>,
    }

    impl LoaderObserver for BatchProbe {
        fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
            self.starts.lock().unwrap().push(event.key_count);
        }

        fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
            self.ends.lock().unwrap().push(RecordedBatchEnd {
                key_count: event.key_count,
                ok_count: event.ok_count,
                missing_count: event.missing_count,
                err_count: event.err_count,
                batch_failed: event.batch_failed,
            });
        }
    }

    fn build_catalog_server() -> (Server, CatalogTryLoader, BatchProbe) {
        let origin_label = |origin: ErrorOrigin| match origin {
            ErrorOrigin::Public => "public",
            ErrorOrigin::Mapped => "mapped",
            ErrorOrigin::UnmappedInternal => "unmapped",
        };
        let loader = CatalogTryLoader::default();
        let probe = BatchProbe::default();
        let server = Server::builder()
            .sdl(
                r#"
                extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                type Query { ping: Boolean }
                type CatalogItem @key(fields: "sku") {
                    sku: String!
                    name: String!
                }
                "#,
            )
            .loader_try(loader.clone())
            .loader_observer(probe.clone())
            .query("ping", |_| Ok(true))
            .map_error::<DomainCatalogError, _>(|err| {
                FieldError::new(err.0).with_extension("code", Value::from("CATALOG_ARCHIVED"))
            })
            .fallback_error_mapper(|_| {
                FieldError::new("catalog backend unavailable")
                    .with_extension("code", Value::from("CATALOG_UNAVAILABLE"))
            })
            .transform_field_error(move |err, origin| {
                err.extensions
                    .insert("origin".to_owned(), Value::from(origin_label(origin)));
            })
            .entity_loader_typed::<TryLoader<CatalogTryLoader>>("CatalogItem")
            .build()
            .expect("server builds");
        (server, loader, probe)
    }

    #[test]
    fn entity_loader_typed_try_loader_observer_fallback_and_error_origins() {
        let (server, loader, probe) = build_catalog_server();

        let resp = run(
            &server,
            Request::new(format!("{ENTITIES}... on CatalogItem {{ sku name }} }} }}")).variable(
                "representations",
                v(r#"[
                    { __typename: "CatalogItem", sku: "valid-1" },
                    { __typename: "CatalogItem", sku: "missing-in-db" },
                    { __typename: "CatalogItem", sku: 42 },
                    { __typename: "CatalogItem" },
                    { __typename: "CatalogItem", sku: "fail-internal" },
                    { __typename: "CatalogItem", sku: "fail-domain" },
                    { __typename: "CatalogItem", sku: "valid-2" }
                ]"#),
            ),
        );

        assert_eq!(
            resp.data.unwrap().to_json_string(),
            concat!(
                r#"{"_entities":["#,
                r#"{"sku":"valid-1","name":"Item valid-1"},"#,
                "null,null,null,null,null,",
                r#"{"sku":"valid-2","name":"Item valid-2"}"#,
                r#"]}"#
            )
        );

        // All five parseable keys coalesced into one batch despite sibling parse/missing-key errors.
        assert_eq!(
            *loader.dispatched_batches.lock().unwrap(),
            vec![vec![
                "valid-1".to_owned(),
                "missing-in-db".to_owned(),
                "fail-internal".to_owned(),
                "fail-domain".to_owned(),
                "valid-2".to_owned(),
            ]]
        );
        assert_eq!(*probe.starts.lock().unwrap(), vec![5]);
        assert_eq!(
            *probe.ends.lock().unwrap(),
            vec![RecordedBatchEnd {
                key_count: 5,
                ok_count: 2,
                missing_count: 1,
                err_count: 2,
                batch_failed: false,
            }]
        );

        let errors: Vec<_> = resp
            .errors
            .iter()
            .map(|e| {
                (
                    e.path.iter().map(ToString::to_string).collect::<Vec<_>>(),
                    e.message.as_str(),
                    e.extensions.get("code").and_then(Value::as_str),
                    e.extensions.get("origin").and_then(Value::as_str),
                )
            })
            .collect();
        assert_eq!(
            errors,
            [
                (
                    vec!["_entities".to_owned(), "2".to_owned()],
                    "representation for \"CatalogItem\" has invalid field \"sku\": expected String, found Int",
                    Some(codes::BAD_USER_INPUT),
                    Some("public"),
                ),
                (
                    vec!["_entities".to_owned(), "3".to_owned()],
                    "representation for \"CatalogItem\" is missing required field \"sku\"",
                    Some(codes::BAD_USER_INPUT),
                    Some("public"),
                ),
                (
                    vec!["_entities".to_owned(), "4".to_owned()],
                    "catalog backend unavailable",
                    Some("CATALOG_UNAVAILABLE"),
                    Some("unmapped"),
                ),
                (
                    vec!["_entities".to_owned(), "5".to_owned()],
                    "sku archived",
                    Some("CATALOG_ARCHIVED"),
                    Some("mapped"),
                ),
            ]
        );
    }
}
